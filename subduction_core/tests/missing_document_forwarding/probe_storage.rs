//! Storage that pauses the first existence probe, before reading its result.

use std::sync::atomic::{AtomicBool, Ordering};

use future_form::Sendable;
use futures::future::BoxFuture;
use sedimentree_core::{
    collections::Set,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::storage::{
    memory::MemoryStorage,
    traits::{RecordHeaders, Records, Storage},
};
use subduction_crypto::verified_meta::VerifiedMeta;

#[derive(Debug)]
pub(super) struct ProbeStorage {
    inner: MemoryStorage,
    pause_next: AtomicBool,
    entered: async_channel::Sender<()>,
    resume: async_channel::Receiver<()>,
}

impl ProbeStorage {
    pub(super) fn new() -> (Self, async_channel::Receiver<()>, async_channel::Sender<()>) {
        let (entered, observed) = async_channel::bounded(1);
        let (release, resume) = async_channel::bounded(1);
        (
            Self {
                inner: MemoryStorage::new(),
                pause_next: AtomicBool::new(true),
                entered,
                resume,
            },
            observed,
            release,
        )
    }
}

impl Storage<Sendable> for ProbeStorage {
    type Error = <MemoryStorage as Storage<Sendable>>::Error;

    fn save_records(
        &self,
        id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> BoxFuture<'_, Result<usize, Self::Error>> {
        Storage::<Sendable>::save_records(&self.inner, id, commits, fragments)
    }

    fn load_records(
        &self,
        id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> BoxFuture<'_, Result<Records, Self::Error>> {
        Storage::<Sendable>::load_records(&self.inner, id, commits, fragments)
    }

    fn load_all_records(&self, id: SedimentreeId) -> BoxFuture<'_, Result<Records, Self::Error>> {
        Storage::<Sendable>::load_all_records(&self.inner, id)
    }

    fn load_all_record_headers(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<RecordHeaders, Self::Error>> {
        Storage::<Sendable>::load_all_record_headers(&self.inner, id)
    }

    fn delete_records(
        &self,
        id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::delete_records(&self.inner, id, commits, fragments)
    }

    fn delete_sedimentree(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::delete_sedimentree(&self.inner, id)
    }

    fn load_all_sedimentree_ids(&self) -> BoxFuture<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Storage::<Sendable>::load_all_sedimentree_ids(&self.inner)
    }

    fn contains_sedimentree_id(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<bool, Self::Error>> {
        Box::pin(async move {
            if self.pause_next.swap(false, Ordering::SeqCst) {
                self.entered
                    .send(())
                    .await
                    .expect("test should observe probe");
                self.resume.recv().await.expect("test should release probe");
            }
            Storage::<Sendable>::contains_sedimentree_id(&self.inner, id).await
        })
    }
}
