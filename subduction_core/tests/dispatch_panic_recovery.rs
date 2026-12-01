//! A panicking dispatch task must not wedge the listener.
//!
//! Each peer's connection reader holds a per-peer dispatch semaphore
//! (`MAX_INFLIGHT_DISPATCH_PER_PEER` permits) and acquires a permit before
//! admitting a request; the permit rides the queue into the spawned handler
//! task and is released when that task drops — on the normal path *and* on
//! unwind. So even a flood of panicking handler tasks cannot permanently
//! exhaust a peer's permits, and the reader keeps admitting work.
//!
//! This test drives more than `MAX_INFLIGHT_DISPATCH_PER_PEER` panicking
//! messages from one peer through a real listener, then a normal message, and
//! asserts the normal one is still handled. Without the permit's drop-release,
//! the panics would never return their slots, the peer's semaphore would pin at
//! the cap, and the final message would never be admitted.

#![allow(clippy::expect_used, clippy::panic)]

use core::time::Duration;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use future_form::Sendable;
use futures::future::BoxFuture;
use sedimentree_core::{depth::CountLeadingZeroBytes, id::SedimentreeId};
use subduction_core::{
    authenticated::Authenticated,
    connection::{
        message::SyncMessage,
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn, test_signer},
    },
    effects::config::Config,
    handler::sync::SyncHandler,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    remote_heads::{RemoteHeads, RemoteHeadsNotifier, RemoteHeadsStream},
    storage::memory::MemoryStorage,
    subduction::builder::{Built, Composed, SubductionBuilder},
};
use subduction_crypto::signer::memory::MemorySigner;
use testresult::TestResult;

type Conn = ChannelMockConnection<SyncMessage>;
type InnerHandler = SyncHandler<
    Sendable,
    Config<MemoryStorage, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn>,
    Conn,
    CountLeadingZeroBytes,
>;

/// The sedimentree id whose `HeadsUpdate` makes the handler panic.
const POISON_ID: SedimentreeId = SedimentreeId::new([0xFFu8; 32]);

/// A handler that panics on a designated poison message and otherwise delegates
/// to the inner [`SyncHandler`], counting every message it handles to the end.
struct PanicHandler {
    inner: Arc<InnerHandler>,
    handled: Arc<AtomicUsize>,
}

impl subduction_core::handler::Handler<Sendable, Conn> for PanicHandler {
    type Message = SyncMessage;
    type HandlerError =
        <InnerHandler as subduction_core::handler::Handler<Sendable, Conn>>::HandlerError;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<Conn, Sendable>,
        message: Self::Message,
    ) -> <Sendable as future_form::FutureForm>::Future<'a, Result<(), Self::HandlerError>> {
        <Sendable as future_form::FutureForm>::from_future(async move {
            if matches!(&message, SyncMessage::HeadsUpdate { id, .. } if *id == POISON_ID) {
                panic!("poison message: simulated dispatch-task panic");
            }

            let result: Result<(), Self::HandlerError> = self.inner.handle(conn, message).await;
            self.handled.fetch_add(1, Ordering::SeqCst);
            result
        })
    }

    fn on_peer_connect(
        &self,
        peer: PeerId,
    ) -> <Sendable as future_form::FutureForm>::Future<'_, ()> {
        self.inner.on_peer_connect(peer)
    }

    fn on_peer_disconnect(
        &self,
        peer: PeerId,
    ) -> <Sendable as future_form::FutureForm>::Future<'_, ()> {
        self.inner.on_peer_disconnect(peer)
    }
}

impl RemoteHeadsNotifier<Sendable> for PanicHandler {
    fn notify_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> BoxFuture<'_, ()> {
        Box::pin(async move { self.inner.notify_remote_heads(id, peer, heads).await })
    }

    fn subscribe_remote_heads(&self) -> RemoteHeadsStream {
        self.inner.subscribe_remote_heads()
    }

    fn close_remote_heads(&self) {
        self.inner.close_remote_heads();
    }
}

/// Poll `cond` until it holds or `limit` elapses; returns whether it held.
async fn wait_for(limit: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed() < limit {
        if cond() {
            return true;
        }

        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    cond()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn panicking_dispatch_tasks_do_not_wedge_the_listener() -> TestResult {
    // Comfortably above the per-peer cap `MAX_INFLIGHT_DISPATCH_PER_PEER` (512):
    // without the permit's drop-release, this many un-returned slots would pin
    // the peer's semaphore.
    const POISON_COUNT: usize = 1100;

    let handled = Arc::new(AtomicUsize::new(0));
    let handled_for_handler = Arc::clone(&handled);

    let Composed {
        built:
            Built {
                subduction: sd,
                listener,
                manager,
                ..
            },
        ..
    } = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build_composed::<Sendable, Conn, PanicHandler, ()>(|sync_handler| {
            (
                Arc::new(PanicHandler {
                    inner: sync_handler,
                    handled: handled_for_handler,
                }),
                (),
            )
        });

    let listener_task = tokio::spawn(listener);
    let manager_task = tokio::spawn(manager);

    let (conn, handle) = ChannelMockConnection::new_with_handle(PeerId::new([1u8; 32]));
    sd.add_connection(conn.authenticated()).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Flood the listener with panicking messages. Each spawns a dispatch task
    // that panics; the runtime isolates the panic to that task.
    for _ in 0..POISON_COUNT {
        handle
            .inbound_tx
            .send(SyncMessage::HeadsUpdate {
                id: POISON_ID,
                heads: RemoteHeads::default(),
            })
            .await?;
    }

    // Then a single non-poison message whose handling we can observe.
    let normal_id = SedimentreeId::new([7u8; 32]);
    handle
        .inbound_tx
        .send(SyncMessage::HeadsUpdate {
            id: normal_id,
            heads: RemoteHeads::default(),
        })
        .await?;

    // With the completion guard, the panics release their in-flight slots, so
    // the listener never wedges and the normal message is handled to the end.
    let progressed = wait_for(Duration::from_secs(5), || {
        handled.load(Ordering::SeqCst) >= 1
    })
    .await;
    assert!(
        progressed,
        "listener stopped processing after panicking dispatch tasks: no normal \
         message was handled within the timeout (handled = {}); the in-flight \
         count was not released on panic",
        handled.load(Ordering::SeqCst)
    );

    listener_task.abort();
    manager_task.abort();
    Ok(())
}
