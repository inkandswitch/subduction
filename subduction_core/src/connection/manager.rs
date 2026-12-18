//! Task-per-connection manager for handling multiple connections.
//!
//! This module provides [`ConnectionManager`] which spawns an independent task
//! for each connection. This provides:
//! - **Isolation**: A panic or failure in one connection doesn't affect others
//! - **Parallelism**: On multi-threaded runtimes, connections can run on different threads
//! - **Active removal**: Connections can be aborted immediately
//!
//! Each reader registration gets a fresh [`LinkId`], including replacements.

use alloc::{
    sync::{Arc, Weak},
    vec::Vec,
};
use futures::future::{AbortRegistration, Abortable};

use async_lock::{Mutex, Semaphore, SemaphoreGuardArc};
use future_form::{FutureForm, Local, Sendable, future_form};
use futures::stream::AbortHandle;
use sedimentree_core::{
    codec::{decode::Decode, encode::Encode},
    collections::Map,
};

use super::Connection;
use crate::{peer::id::PeerId, spawn::Spawn, subduction::links::LinkId};

/// Maximum number of inbound handler-dispatch slots kept in flight per peer.
///
/// Each peer gets its own [`Semaphore`] with this many permits, shared across
/// all of that peer's connections. A reader acquires a permit before admitting
/// a request (see [`connection_loop`]) and holds it until the spawned handler
/// completes, capping a peer's concurrent (queued or running) handlers.
///
/// At the cap the reader stops pulling from the connection, so a flooding or
/// slow peer backpressures its own transport rather than consuming a shared
/// dispatch budget.
pub(crate) const MAX_INFLIGHT_DISPATCH_PER_PEER: usize = 512;

/// Get or create the per-peer dispatch [`Semaphore`], shared across all of a
/// peer's connections.
///
/// The registry holds [`Weak`] references: a peer's semaphore stays alive only
/// while one of its `connection_loop`s — or a still-running dispatch task
/// holding a permit — keeps an `Arc`. Once the last holder drops, the `Weak`
/// dangles and is pruned on the next miss, so the registry can't grow unbounded
/// across peer churn. A reconnecting peer whose tasks are still draining
/// re-shares the same semaphore, so its in-flight budget carries across the
/// handoff.
fn slots_for(peer: PeerId, registry: &mut Map<PeerId, Weak<Semaphore>>) -> Arc<Semaphore> {
    if let Some(live) = registry.get(&peer).and_then(Weak::upgrade) {
        return live;
    }

    // Miss: this peer has no live semaphore. Drop any other dangling entries
    // before inserting so peers that departed for good can't accumulate.
    registry.retain(|_, weak| weak.strong_count() > 0);

    let slots = Arc::new(Semaphore::new(MAX_INFLIGHT_DISPATCH_PER_PEER));
    registry.insert(peer, Arc::downgrade(&slots));
    slots
}

/// Commands that can be sent to the [`ConnectionManager`].
#[derive(Debug)]
pub struct Command<Conn> {
    /// Registry-assigned identity of this reader.
    pub id: LinkId,
    /// The wire to read.
    pub conn: Conn,
    /// Authenticated peer for the dispatch budget.
    pub peer: PeerId,
    /// Detaching the link cancels its reader, even before handoff.
    pub reader: AbortRegistration,
}

/// An inbound message admitted past the per-peer dispatch gate, waiting in
/// the shared message queue for the listener to spawn its handler.
///
/// The [`SemaphoreGuardArc`] is the peer's dispatch permit: acquired in
/// [`connection_loop`] before enqueueing, moved into the dispatch task, and
/// released on drop when the handler completes.
pub struct QueuedDispatch<Conn, WireMsg> {
    /// Registration on which the message arrived.
    pub id: LinkId,
    /// The connection the message arrived on.
    pub conn: Conn,
    /// The decoded wire message.
    pub msg: WireMsg,
    /// The peer's dispatch permit, held until the handler completes.
    pub permit: SemaphoreGuardArc,
    /// When the message entered the queue; measures queue dwell.
    #[cfg(feature = "metrics")]
    pub enqueued_at: std::time::Instant,
}

impl<Conn: core::fmt::Debug, WireMsg> core::fmt::Debug for QueuedDispatch<Conn, WireMsg> {
    // Deliberately skips `msg` (it can embed commit/blob bytes) and the
    // permit (no useful representation).
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("QueuedDispatch")
            .field("conn", &self.conn)
            .finish_non_exhaustive()
    }
}

/// Manages connections by spawning an independent task for each one.
///
/// Unlike [`SelectAll`]-based approaches, each connection runs in its own task,
/// providing isolation and (on multi-threaded runtimes) true parallelism.
pub struct ConnectionManager<
    Async: FutureForm,
    Conn,
    WireMsg: Encode + Decode,
    Spawner: Spawn<Async>,
> {
    spawner: Spawner,

    /// Readers not yet finished; aborted together on manager shutdown.
    tasks: Arc<Mutex<Vec<(LinkId, AbortHandle)>>>,

    /// Inbound commands (add/remove connections).
    commands: async_channel::Receiver<Command<Conn>>,

    /// Outbound (non-response) messages from all connections (bounded —
    /// provides backpressure).
    ///
    /// Each message carries a [`SemaphoreGuardArc`] from its peer's dispatch
    /// semaphore, acquired in [`connection_loop`] and held until the spawned
    /// handler completes, which caps in-flight dispatches per peer.
    messages: async_channel::Sender<QueuedDispatch<Conn, WireMsg>>,

    /// Fast path for response messages (bounded at high capacity).
    ///
    /// `BatchSyncResponse` messages are routed here instead of through
    /// `messages`, so that responses to our own requests are never blocked
    /// by a full request queue. Bounded at 8192 to cap memory usage if a
    /// peer floods fake responses; legitimate use never exceeds a few
    /// hundred concurrent in-flight requests.
    responses: async_channel::Sender<(LinkId, PeerId, WireMsg)>,

    /// Predicate to identify response messages that should use the fast path.
    is_response: fn(&WireMsg) -> bool,

    /// Notification when a connection closes (either normally or due to error).
    ///
    /// Tags the event with the registration that actually lost its reader.
    closed: async_channel::Sender<(LinkId, PeerId)>,

    _marker: core::marker::PhantomData<Async>,
}

impl<Async: FutureForm, Conn, WireMsg: Encode + Decode, Spawner: Spawn<Async>>
    ConnectionManager<Async, Conn, WireMsg, Spawner>
{
    /// Create a new [`ConnectionManager`].
    #[must_use]
    pub fn new(
        spawner: Spawner,
        commands: async_channel::Receiver<Command<Conn>>,
        messages: async_channel::Sender<QueuedDispatch<Conn, WireMsg>>,
        responses: async_channel::Sender<(LinkId, PeerId, WireMsg)>,
        is_response: fn(&WireMsg) -> bool,
        closed: async_channel::Sender<(LinkId, PeerId)>,
    ) -> Self {
        Self {
            spawner,
            tasks: Arc::new(Mutex::new(Vec::new())),
            commands,
            messages,
            responses,
            is_response,
            closed,
            _marker: core::marker::PhantomData,
        }
    }

    /// Get the number of active connections.
    pub async fn connection_count(&self) -> usize {
        self.tasks.lock().await.len()
    }
}

/// Trait for running the connection manager.
///
/// This trait enables generic code to call `run()` on `ConnectionManager<Async, Conn, WireMsg, Spawner>`
/// without knowing whether Async is `Sendable` or `Local`.
pub trait RunManager<Conn, WireMsg: Encode + Decode>: FutureForm + Sized {
    /// Build a failure-cleanup task owning its connection. The task uses the
    /// existing borrowed async disconnect operation and logs any failure.
    /// Its caller must submit it to the configured, lifecycle-tracked spawner.
    fn disconnect_task(conn: Conn) -> Self::Future<'static, ()>;

    /// Run the manager, processing commands to add/remove connections.
    fn run_manager<Spawner: Spawn<Self> + Send + Sync + 'static>(
        manager: ConnectionManager<Self, Conn, WireMsg, Spawner>,
    ) -> Self::Future<'static, ()>
    where
        Conn: Connection<Self, WireMsg> + Clone + 'static;
}

impl<
    Async: FutureForm + RunManager<Conn, WireMsg>,
    Conn,
    WireMsg: Encode + Decode,
    Spawner: Spawn<Async> + Send + Sync + 'static,
> ConnectionManager<Async, Conn, WireMsg, Spawner>
{
    /// Run the manager, processing commands to add/remove connections.
    pub fn run(self) -> Async::Future<'static, ()>
    where
        Conn: Connection<Async, WireMsg> + Clone + 'static,
    {
        Async::run_manager(self)
    }
}

// Implementations of RunManager for Sendable and Local
#[future_form(
    Sendable where Conn: Connection<Sendable, WireMsg> + Clone + Send + Sync + 'static, Conn::RecvError: Send, WireMsg: Send + Sync + 'static,
    Local where Conn: Connection<Local, WireMsg> + Clone + 'static, WireMsg: 'static
)]
impl<Async: FutureForm, Conn, WireMsg: Encode + Decode> RunManager<Conn, WireMsg> for Async {
    fn disconnect_task(conn: Conn) -> Self::Future<'static, ()> {
        Async::from_future(async move {
            if let Err(error) = conn.disconnect().await {
                tracing::warn!(%error, "failed to disconnect removed connection");
            }
        })
    }

    #[allow(clippy::too_many_lines)]
    fn run_manager<Spawner: Spawn<Self> + Send + Sync + 'static>(
        manager: ConnectionManager<Self, Conn, WireMsg, Spawner>,
    ) -> Self::Future<'static, ()> {
        Async::from_future(async move {
            // Per-peer dispatch semaphores, shared across a peer's connections.
            // Owned by this single command loop, so no extra synchronization is
            // needed; spawned `connection_loop`s only hold an `Arc` clone.
            let mut dispatch_registry: Map<PeerId, Weak<Semaphore>> = Map::new();

            while let Ok(cmd) = manager.commands.recv().await {
                let Command {
                    id: conn_id,
                    conn,
                    peer: peer_id,
                    reader,
                } = cmd;
                tracing::debug!(conn = %conn_id, peer = %peer_id, "adding connection");

                let tasks = manager.tasks.clone();
                let messages = manager.messages.clone();
                let responses = manager.responses.clone();
                let is_response = manager.is_response;
                let closed = manager.closed.clone();

                let dispatch_slots = slots_for(peer_id, &mut dispatch_registry);

                let fut = Async::from_future(async move {
                    let result = Abortable::new(
                        connection_loop(
                            conn,
                            peer_id,
                            conn_id,
                            messages,
                            responses,
                            is_response,
                            dispatch_slots,
                        ),
                        reader,
                    )
                    .await;

                    // Normal completion cleanup - remove from tasks
                    // list. The guard must drop before the `closed`
                    // send: it can park (bounded, listener-drained),
                    // and parking while holding `tasks` deadlocks
                    // the command loop above.
                    {
                        let mut tasks_guard = tasks.lock().await;
                        if let Some(pos) = tasks_guard.iter().position(|(id, _)| *id == conn_id) {
                            tasks_guard.swap_remove(pos);
                        }
                    }

                    // Explicitly detached links do not report a second, unexpected loss.
                    if result.is_ok() {
                        let _ = closed.send((conn_id, peer_id)).await;
                    }

                    tracing::debug!(conn = %conn_id, peer = %peer_id, "connection closed normally");
                });

                // Publish the reader record before its completion
                // cleanup can run, including on another worker thread.
                let mut tasks = manager.tasks.lock().await;
                let handle = manager.spawner.spawn(fut);
                tasks.push((conn_id, handle));
            }
            tracing::debug!("command channel closed, shutting down");

            // Abort outstanding `connection_loop`s and drop our `Conn` clones
            // so transports with `Clone`d channel senders (e.g. WebSocket)
            // can close their inbound channels.
            let mut tasks_guard = manager.tasks.lock().await;
            let n = tasks_guard.len();
            if n > 0 {
                tracing::debug!(count = n, "aborting connection_loop tasks");
                for (_, handle) in tasks_guard.iter() {
                    handle.abort();
                }
                tasks_guard.clear();
            }
        })
    }
}

// WARN, not the default INFO: the span names the peer on the reader's warnings
// (such as a skipped frame), and a filter drops any span below its level.
#[tracing::instrument(name = "connection", level = "warn", skip_all, fields(peer = %peer_id))]
async fn connection_loop<
    Async: FutureForm,
    Conn: Connection<Async, WireMsg>,
    WireMsg: Encode + Decode,
>(
    conn: Conn,
    peer_id: PeerId,
    id: LinkId,
    messages: async_channel::Sender<QueuedDispatch<Conn, WireMsg>>,
    responses: async_channel::Sender<(LinkId, PeerId, WireMsg)>,
    is_response: fn(&WireMsg) -> bool,
    dispatch_slots: Arc<Semaphore>,
) {
    loop {
        match conn.recv().await {
            Ok(msg) => {
                tracing::trace!(peer = %peer_id, "connection received message");
                if is_response(&msg) {
                    // Responses use the fast path and are never throttled: they
                    // resolve a pending caller rather than spawning a handler.
                    if responses.send((id, peer_id, msg)).await.is_err() {
                        tracing::warn!(peer = %peer_id, "connection response channel closed");
                        break;
                    }
                } else {
                    // Acquire this peer's dispatch slot before forwarding. At
                    // the cap this awaits, pausing `conn.recv()` for this peer
                    // only; the permit rides the queue and releases when the
                    // handler completes. With metrics, take a try-first fast
                    // path so contention (the rate limiter engaging) is recorded
                    // without touching the uncontended path.
                    #[cfg(feature = "metrics")]
                    let permit = if let Some(permit) = dispatch_slots.try_acquire_arc() {
                        permit
                    } else {
                        let wait_start = std::time::Instant::now();
                        let permit = dispatch_slots.acquire_arc().await;
                        crate::metrics::dispatch_permit_waited(wait_start.elapsed().as_secs_f64());
                        permit
                    };
                    #[cfg(not(feature = "metrics"))]
                    let permit = dispatch_slots.acquire_arc().await;
                    let queued = QueuedDispatch {
                        id,
                        conn: conn.clone(),
                        msg,
                        permit,
                        #[cfg(feature = "metrics")]
                        enqueued_at: std::time::Instant::now(),
                    };
                    if messages.send(queued).await.is_err() {
                        tracing::warn!(peer = %peer_id, "connection message channel closed");
                        break;
                    }
                }
            }
            Err(e) => {
                tracing::debug!(peer = %peer_id, error = %e, "connection recv error");
                break;
            }
        }
    }
}

impl<Async: FutureForm, Conn, WireMsg: Encode + Decode, Spawner: Spawn<Async>> core::fmt::Debug
    for ConnectionManager<Async, Conn, WireMsg, Spawner>
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ConnectionManager").finish_non_exhaustive()
    }
}

/// A future representing the running [`ConnectionManager`].
///
/// This allows the caller to monitor and control the lifecycle of the manager.
pub struct ManagerFuture<Async: FutureForm> {
    fut: core::pin::Pin<alloc::boxed::Box<futures::stream::Abortable<Async::Future<'static, ()>>>>,
}

impl<Async: FutureForm> ManagerFuture<Async> {
    /// Create a new manager future from an abortable future.
    pub fn new(fut: futures::stream::Abortable<Async::Future<'static, ()>>) -> Self {
        Self {
            fut: alloc::boxed::Box::pin(fut),
        }
    }

    /// Check if the manager future has been aborted.
    #[must_use]
    pub fn is_aborted(&self) -> bool {
        self.fut.is_aborted()
    }
}

impl<Async: FutureForm> core::future::Future for ManagerFuture<Async> {
    type Output = Result<(), futures::stream::Aborted>;

    fn poll(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Self::Output> {
        self.fut.as_mut().poll(cx)
    }
}

impl<Async: FutureForm> Unpin for ManagerFuture<Async> {}

impl<Async: FutureForm> core::fmt::Debug for ManagerFuture<Async> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ManagerFuture")
            .field("is_aborted", &self.is_aborted())
            .finish()
    }
}
