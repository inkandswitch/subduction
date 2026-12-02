//! Fetch capability for authorized read access to sedimentrees.

use core::marker::PhantomData;

use alloc::sync::Arc;

use future_form::FutureForm;
use sedimentree_core::{collections::Set, id::SedimentreeId, loose_commit::id::CommitId};

use super::traits::{RecordHeaders, Records, Storage};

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

    /// Load every record in this sedimentree, with blobs.
    #[must_use]
    pub fn load_all_records(&self) -> Async::Future<'_, Result<Records, Store::Error>> {
        self.storage.load_all_records(self.sedimentree_id)
    }

    /// Load every record header (no blobs) in this sedimentree: the
    /// hydration read. See [`Storage::load_all_record_headers`].
    #[must_use]
    pub fn load_all_record_headers(
        &self,
    ) -> Async::Future<'_, Result<RecordHeaders, Store::Error>> {
        self.storage.load_all_record_headers(self.sedimentree_id)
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
