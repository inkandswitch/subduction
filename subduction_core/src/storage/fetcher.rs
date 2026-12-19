//! Fetch capability for authorized read access to sedimentrees.

use core::marker::PhantomData;

use alloc::{sync::Arc, vec::Vec};

use future_form::FutureForm;
use sedimentree_core::{
    collections::Set,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_crypto::verified_meta::VerifiedMeta;

use super::{state::Scan, traits::Storage};

mod inventory;
pub(crate) use inventory::{Metadata, Records};

/// A capability granting fetch access to a specific sedimentree's data.
///
/// This type bundles:
/// - Proof that fetch access was authorized
/// - The storage backend to fetch from
///
/// Created via [`Subduction::authorize_fetch`][crate::subduction::Subduction].
pub struct Fetcher<Async: FutureForm, Store: Storage<Async>> {
    storage: Arc<Store>,
    sedimentree_id: SedimentreeId,
    coordination: super::state::TreeCoordination,
    _marker: PhantomData<Async>,
}

impl<Async: FutureForm, Store: Storage<Async>> Fetcher<Async, Store> {
    /// Create a new fetcher capability.
    ///
    /// This should only be called after authorization has been verified.
    pub(super) const fn new(
        storage: Arc<Store>,
        sedimentree_id: SedimentreeId,
        coordination: super::state::TreeCoordination,
    ) -> Self {
        Self {
            storage,
            sedimentree_id,
            coordination,
            _marker: PhantomData,
        }
    }

    /// Coordinate storage reads with writes and deletes for this tree.
    /// This is internal bookkeeping, not permission to mutate storage.
    pub(crate) const fn coordination(&self) -> &super::state::TreeCoordination {
        &self.coordination
    }

    pub(crate) fn storage(&self) -> &Store {
        &self.storage
    }

    /// Get the sedimentree ID this capability grants access to.
    #[must_use]
    pub const fn sedimentree_id(&self) -> SedimentreeId {
        self.sedimentree_id
    }

    /// Whether this sedimentree is registered in storage, including an
    /// explicitly registered empty tree. This is a single-key lookup, not
    /// a hydration scan.
    #[must_use]
    pub fn contains_sedimentree_id(&self) -> Async::Future<'_, Result<bool, Store::Error>> {
        self.storage.contains_sedimentree_id(self.sedimentree_id)
    }

    /// Full reads go through these scans, not the individual table accessors
    /// below: a watched tree must observe its entire inventory before use.
    pub(crate) async fn scan_metadata(&self) -> Result<Scan<Metadata>, Store::Error> {
        Scan::load(&self.coordination, self.metadata()).await
    }

    pub(crate) async fn scan_records(&self) -> Result<Scan<Records>, Store::Error> {
        Scan::load(&self.coordination, self.records()).await
    }

    /// Read the same inventory immediately: never waits for pending writes.
    /// Watches observe this read only when no write is pending, because a
    /// read that overlaps a write can't certify what it saw.
    pub(crate) async fn read_records_immediately(&self) -> Result<Records, Store::Error> {
        Scan::read_immediately(&self.coordination, self.records()).await
    }

    async fn metadata(&self) -> Result<Metadata, Store::Error> {
        #[cfg(feature = "metrics")]
        let hydration = crate::metrics::HydrationGuard::new();
        let data = Metadata {
            commits: self.load_loose_commit_metas().await?,
            fragments: self.load_fragment_metas().await?,
        };
        #[cfg(feature = "metrics")]
        if !data.commits.is_empty() || !data.fragments.is_empty() {
            hydration.complete();
        }
        Ok(data)
    }

    async fn records(&self) -> Result<Records, Store::Error> {
        // Let backends with concurrent readers (e.g. redb) overlap both scans.
        let (commits, fragments) =
            futures::future::try_join(self.load_loose_commits(), self.load_fragments()).await?;
        Ok(Records { commits, fragments })
    }

    // ==================== Commits ====================

    /// List all commit IDs for this sedimentree.
    #[must_use]
    pub fn list_commit_ids(&self) -> Async::Future<'_, Result<Set<CommitId>, Store::Error>> {
        self.storage.list_commit_ids(self.sedimentree_id)
    }

    /// Load all loose commits with their blobs for this sedimentree.
    #[must_use]
    pub fn load_loose_commits(
        &self,
    ) -> Async::Future<'_, Result<Vec<VerifiedMeta<LooseCommit>>, Store::Error>> {
        self.storage.load_loose_commits(self.sedimentree_id)
    }

    /// Load all loose-commit payloads (no blobs) for this sedimentree — the
    /// metadata-only hydration read. See
    /// [`Storage::load_loose_commit_metas`](super::traits::Storage::load_loose_commit_metas).
    #[must_use]
    pub fn load_loose_commit_metas(
        &self,
    ) -> Async::Future<'_, Result<Vec<LooseCommit>, Store::Error>> {
        self.storage.load_loose_commit_metas(self.sedimentree_id)
    }

    /// Load a single loose commit by [`CommitId`].
    #[must_use]
    pub fn load_loose_commit(
        &self,
        commit_id: CommitId,
    ) -> Async::Future<'_, Result<Option<VerifiedMeta<LooseCommit>>, Store::Error>> {
        self.storage
            .load_loose_commit(self.sedimentree_id, commit_id)
    }

    // ==================== Fragments ====================

    /// Load a fragment with its blob by fragment head [`CommitId`].
    ///
    /// Returns `None` if no fragment exists with the given identity.
    #[must_use]
    pub fn load_fragment(
        &self,
        fragment_head: CommitId,
    ) -> Async::Future<'_, Result<Option<VerifiedMeta<Fragment>>, Store::Error>> {
        self.storage
            .load_fragment(self.sedimentree_id, fragment_head)
    }

    /// List all fragment head [`CommitId`] values for this sedimentree.
    #[must_use]
    pub fn list_fragment_ids(&self) -> Async::Future<'_, Result<Set<CommitId>, Store::Error>> {
        self.storage.list_fragment_ids(self.sedimentree_id)
    }

    /// Load all fragments with their blobs for this sedimentree.
    #[must_use]
    pub fn load_fragments(
        &self,
    ) -> Async::Future<'_, Result<Vec<VerifiedMeta<Fragment>>, Store::Error>> {
        self.storage.load_fragments(self.sedimentree_id)
    }

    /// Load all fragment payloads (no blobs) for this sedimentree — the
    /// metadata-only hydration read. See
    /// [`Storage::load_fragment_metas`](super::traits::Storage::load_fragment_metas).
    #[must_use]
    pub fn load_fragment_metas(&self) -> Async::Future<'_, Result<Vec<Fragment>, Store::Error>> {
        self.storage.load_fragment_metas(self.sedimentree_id)
    }
}

impl<Async: FutureForm, Store: Storage<Async>> Clone for Fetcher<Async, Store> {
    fn clone(&self) -> Self {
        Self {
            storage: self.storage.clone(),
            sedimentree_id: self.sedimentree_id,
            coordination: self.coordination.clone(),
            _marker: PhantomData,
        }
    }
}

impl<Async: FutureForm, Store: Storage<Async>> core::fmt::Debug for Fetcher<Async, Store> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Fetcher")
            .field("sedimentree_id", &self.sedimentree_id)
            .finish_non_exhaustive()
    }
}
