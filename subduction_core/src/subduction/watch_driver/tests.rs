//! Closing storage must interrupt initial-read preparation, not just delivery.
#![allow(clippy::expect_used)]

use crate::{
    connection::test_utils::{InstantTimeout, MockConnection, test_signer},
    policy::open::OpenPolicy,
    spawn::Spawn,
    storage::memory::MemoryStorage,
    subduction::builder::SubductionBuilder,
    watch::LoadError,
};
use alloc::sync::Arc;
use future_form::Sendable;
use futures::{
    FutureExt, StreamExt,
    future::{AbortHandle, Abortable, BoxFuture},
};
use sedimentree_core::id::SedimentreeId;

/// Let the test poll the actual node-owned stream task deterministically.
#[derive(Clone)]
struct ManualSpawn(async_channel::Sender<BoxFuture<'static, ()>>);
impl Spawn<Sendable> for ManualSpawn {
    fn spawn(&self, task: BoxFuture<'static, ()>) -> AbortHandle {
        let (abort, registration) = AbortHandle::new_pair();
        assert!(
            self.0
                .try_send(alloc::boxed::Box::pin(async move {
                    let _ = Abortable::new(task, registration).await;
                }))
                .is_ok()
        );
        abort
    }
}

#[tokio::test]
async fn finite_fetch_waits_for_storage_without_a_watch_or_spawned_task() {
    let (tasks, pending) = async_channel::unbounded();
    let (node, _handler, _listener, _manager) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(ManualSpawn(tasks))
        .timer(InstantTimeout)
        .build::<Sendable, MockConnection>();
    let id = SedimentreeId::new([94; 32]);
    let fetcher = node.storage.local_fetcher(id);
    let mutation = fetcher.coordination().track_mutation();
    let fetch = node.fetch_blobs(id, crate::timeout::call::CallTimeout::Uncapped);
    futures::pin_mut!(fetch);
    assert!(fetch.as_mut().now_or_never().is_none());
    assert!(fetch.as_mut().now_or_never().is_none());
    assert!(!mutation.observed());
    assert!(pending.is_empty());
    node.storage.state.close();
    assert!(matches!(
        fetch.await,
        Err(crate::subduction::error::IoError::Load(LoadError::Closed))
    ));
}

#[tokio::test]
async fn shutdown_and_driver_loss_interrupt_preparation_without_certifying_a_read() {
    for lose_driver in [false, true] {
        let (tasks, pending) = async_channel::unbounded();
        let (node, _handler, _listener, _manager) = SubductionBuilder::new()
            .signer(test_signer())
            .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
            .spawner(ManualSpawn(tasks))
            .timer(InstantTimeout)
            .build::<Sendable, MockConnection>();
        let id = SedimentreeId::new([93; 32]);
        let fetcher = node.storage.local_fetcher(id);
        let tracked = fetcher.coordination().track_mutation();
        let mut stream = node.load_and_watch(id);
        let mut driver = pending.try_recv().expect("node-owned stream task");
        // The snapshot yields once, then waits in prepare_read for the mutation.
        assert!(driver.as_mut().now_or_never().is_none());
        assert!(driver.as_mut().now_or_never().is_none());
        assert!(stream.next().now_or_never().is_none());

        if lose_driver {
            drop(tracked);
        } else {
            // The mutation is still pending; its completion cannot wake us.
            node.storage.state.close();
        }
        assert!(driver.now_or_never().is_some(), "closure wakes the driver");
        // No StorageChecked (or other data) may precede the terminal error.
        assert!(matches!(
            stream.next().now_or_never(),
            Some(Some(Err(LoadError::Closed)))
        ));
        assert!(matches!(stream.next().now_or_never(), Some(None)));
    }
}

#[tokio::test]
async fn shutdown_does_not_wait_for_room_in_the_watch_channel() {
    let (tasks, pending) = async_channel::unbounded();
    let (node, _handler, _listener, _manager) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(ManualSpawn(tasks))
        .timer(InstantTimeout)
        .build::<Sendable, MockConnection>();
    let mut stream = node.load_and_watch(SedimentreeId::new([95; 32]));
    let mut driver = pending.try_recv().expect("node-owned stream task");

    // Yield once for the scan, then queue StorageChecked without polling the reader.
    assert!(driver.as_mut().now_or_never().is_none());
    assert!(driver.as_mut().now_or_never().is_none());
    node.shutdown();
    assert!(
        driver.now_or_never().is_some(),
        "a full channel cannot stall shutdown"
    );
    assert!(matches!(
        stream.next().now_or_never(),
        Some(Some(Ok(crate::watch::WatchEvent::StorageChecked)))
    ));
    assert!(matches!(
        stream.next().now_or_never(),
        Some(Some(Err(LoadError::Closed)))
    ));
    assert!(matches!(stream.next().now_or_never(), Some(None)));
}
