//! Local deletion uses the same managed completion boundary as put capabilities.
use super::{
    fetcher::Fetcher,
    mutation::{self, MutationError, Operation, Submission},
    traits::Storage,
};
use future_form::FutureForm;
use sedimentree_core::{collections::Set, id::SedimentreeId, loose_commit::id::CommitId};

/// Local-only deletion capability. Never hand this to peers.
pub struct Destroyer<Async: FutureForm, Store: Storage<Async>> {
    fetcher: Fetcher<Async, Store>,
    submission: Submission<Async, Store>,
}
impl<Async: FutureForm, Store: Storage<Async>> Destroyer<Async, Store> {
    pub(super) const fn new(
        fetcher: Fetcher<Async, Store>,
        submission: Submission<Async, Store>,
    ) -> Self {
        Self {
            fetcher,
            submission,
        }
    }
    /// Tree to which this capability applies.
    #[must_use]
    pub const fn sedimentree_id(&self) -> SedimentreeId {
        self.fetcher.sedimentree_id()
    }
    async fn apply(&self, operation: Operation) -> Result<(), MutationError<Store::Error>> {
        mutation::apply(&self.submission, self.fetcher.clone(), operation)
            .await
            .map(|_| ())
    }
    /// Delete commits (by id) and fragments (by head), with their blobs.
    /// Missing ids are ignored; the tree stays registered.
    /// # Errors
    /// Backend failure or interrupted driver; effects may be partial.
    pub async fn delete_records(
        &self,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Result<(), MutationError<Store::Error>> {
        self.apply(Operation::Delete(commits, fragments)).await
    }
    /// Delete every record and the tree's registration.
    /// # Errors
    /// Backend failure or interrupted driver; effects may be partial.
    pub async fn delete_sedimentree(&self) -> Result<(), MutationError<Store::Error>> {
        self.apply(Operation::DeleteTree).await
    }
}
impl<Async: FutureForm, Store: Storage<Async>> Clone for Destroyer<Async, Store> {
    fn clone(&self) -> Self {
        Self {
            fetcher: self.fetcher.clone(),
            submission: self.submission.clone(),
        }
    }
}
impl<Async: FutureForm, Store: Storage<Async>> core::fmt::Debug for Destroyer<Async, Store> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Destroyer")
            .field("sedimentree_id", &self.sedimentree_id())
            .finish_non_exhaustive()
    }
}
