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
async fn delivery_backpressure_bounds_full_peer_snapshots_to_one_progress_result() {
    use super::{LoadProgress, Output, load};
    use crate::{
        connection::test_utils::new_test_subduction,
        peer::id::PeerId,
        watch::{PeerState, PeerSyncState, WatchEvent, WatchNotification},
    };
    use alloc::vec;
    use core::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    let (node, _listener, _manager) = new_test_subduction();
    let id = SedimentreeId::new([94; 32]);
    let fetcher = node.storage.local_fetcher(id);
    let watch = node.storage.state.watch(id);
    let (sender, receiver) = async_channel::bounded(1);
    let mut output = Output {
        sender,
        terminal: Arc::new(spin::Mutex::new(None)),
    };
    let peer = PeerId::new([1; 32]);
    let handled = Arc::new(AtomicUsize::new(0));
    let count = handled.clone();
    let rounds = futures::stream::iter(vec![
        Ok(LoadProgress {
            supplied: false,
            peers: Some(vec![PeerState {
                peer_id: peer,
                status: PeerSyncState::Synced,
            }]),
        }),
        Ok(LoadProgress {
            supplied: false,
            peers: Some(vec![]),
        }),
    ])
    .inspect(move |_| {
        count.fetch_add(1, Ordering::SeqCst);
    });
    let driver =
        tokio::spawn(
            async move { load(&fetcher, &watch, &mut output, rounds, false, false).await },
        );
    let snapshot = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
        .await
        .expect("snapshot deadline")
        .expect("snapshot");
    assert!(
        matches!(snapshot.event, WatchNotification::Event(WatchEvent::PeerStates { peers }) if peers.len() == 1)
    );
    assert_eq!(
        handled.load(Ordering::SeqCst),
        1,
        "do not accumulate another full snapshot while delivering this result"
    );
    snapshot.accepted.send(()).expect("consume snapshot");
    let next = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
        .await
        .expect("next snapshot deadline")
        .expect("next snapshot");
    assert!(
        matches!(&next.event, WatchNotification::Event(WatchEvent::PeerStates { peers }) if peers.is_empty())
    );
    assert_eq!(handled.load(Ordering::SeqCst), 2);
    drop(next);
    assert!(matches!(
        driver.await.expect("driver"),
        Err(LoadError::Closed)
    ));
    node.shutdown();
}
