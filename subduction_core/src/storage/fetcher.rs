//! Fetch capability for authorized read access to sedimentrees.

use core::marker::PhantomData;

use alloc::sync::Arc;

use future_form::FutureForm;
use sedimentree_core::{collections::Set, id::SedimentreeId, loose_commit::id::CommitId};

use super::{
    state::Scan,
    traits::{RecordHeaders, Records, Storage},
};

mod inventory;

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

    /// Whether this sedimentree has at least one record in storage. A single
    /// lookup on production backends, not a hydration scan.
    #[must_use]
    pub fn contains_sedimentree_id(&self) -> Async::Future<'_, Result<bool, Store::Error>> {
        self.storage.contains_sedimentree_id(self.sedimentree_id)
    }

    /// Full reads go through these scans, not the point reads below: a
    /// watched tree must observe its entire inventory before use.
    pub(crate) async fn scan_metadata(&self) -> Result<Scan<RecordHeaders>, Store::Error> {
        Scan::load(&self.coordination, self.headers()).await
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

    async fn headers(&self) -> Result<RecordHeaders, Store::Error> {
        #[cfg(feature = "metrics")]
        let hydration = crate::metrics::HydrationGuard::new();
        let headers = self
            .storage
            .load_all_record_headers(self.sedimentree_id)
            .await?;
        #[cfg(feature = "metrics")]
        if !headers.is_empty() {
            hydration.complete();
        }
        Ok(headers)
    }

    async fn records(&self) -> Result<Records, Store::Error> {
        self.storage.load_all_records(self.sedimentree_id).await
    }

    /// Load the requested commits (by id) and fragments (by head), with
    /// their blobs. Only the records found are returned. See
    /// [`Storage::load_records`].
    #[must_use]
    pub fn load_records(
        &self,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<Records, Store::Error>> {
        self.storage
            .load_records(self.sedimentree_id, commits, fragments)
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
