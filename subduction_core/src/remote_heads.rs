//! Remote heads tracking and notification.
//!
//! [`RemoteHeads`] carries a peer's current heads for a sedimentree,
//! alongside a monotonic counter for ordering in the face of
//! out-of-order delivery on non-TCP transports.
//!
//! ```text
//!                                                      ┌─► queue ─► RemoteHeadsStream (Rust Stream, JS async iterator)
//! notify ─► [per-peer lock] filter + record ─► fan-out ┤
//!                                                      └─► queue ─► pump ─► RemoteHeadsObserver::on_remote_heads(..).await
//! ```
//!
//! - [`FilteredHeadsNotifier`] keeps only changes and fans them out to every
//!   subscriber's queue.
//! - Each [`RemoteHeadsStream`] owns a coalescing queue: at most one pending
//!   report per `(peer, sedimentree)`, so a slow consumer sees the latest heads
//!   rather than a backlog, and never slows the protocol.
//! - A [`RemoteHeadsObserver`] is an async callback driven from a stream by
//!   [`RunRemoteHeadsObserver`].
//! - [`RemoteHeadsNotifier`] is the handler-level entry point.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Weak},
    vec::Vec,
};
use core::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
};

use async_lock::Mutex;
use future_form::{FutureForm, Local, Sendable, future_form};
use futures::{Stream, StreamExt, task::AtomicWaker};
use sedimentree_core::{
    collections::{Entry, Map},
    id::SedimentreeId,
    loose_commit::id::CommitId,
};

use crate::peer::id::PeerId;

/// A remote peer's heads for a sedimentree, with a monotonic counter
/// for ordering in the face of out-of-order delivery.
///
/// The counter is scoped per-peer and incremented on each message carrying
/// heads, so one sequence spans every sedimentree that peer talks about.
/// Receivers therefore track the high-water mark per `(peer, sedimentree)`;
/// a strictly greater counter orders an update, but does not on its own make
/// it worth reporting (see [`FilteredHeadsNotifier`]). A counter of `0` means
/// "no heads reported" — what [`RemoteHeads::default`] carries on `NotFound`
/// and `Unauthorized` responses — and is ignored.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RemoteHeads {
    /// Monotonic per-peer counter — higher means newer.
    pub counter: u64,

    /// The heads (tip commits) of the sedimentree.
    pub heads: Vec<CommitId>,
}

impl RemoteHeads {
    /// Returns `true` if there are no heads.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.heads.is_empty()
    }
}

/// A change to a remote peer's heads for a sedimentree, as yielded by
/// [`RemoteHeadsStream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteHeadsEvent {
    /// The sedimentree whose heads changed.
    pub id: SedimentreeId,

    /// The peer reporting them.
    pub peer: PeerId,

    /// The new heads, sorted and deduplicated.
    pub heads: RemoteHeads,
}

/// Async callback for changes to remote peers' heads.
///
/// Called with `(sedimentree_id, peer_id, heads)` when a peer's heads for a
/// sedimentree change. Heads arrive on `HeadsUpdate`, `sender_heads`, and
/// `responder_heads`; repeats are suppressed so an observer that syncs in
/// response terminates.
///
/// The observer runs on its own consumer of the notifier, never in message
/// dispatch or under a lock, so it may await and may call back into
/// Subduction (for example `sync_with_peer`). Calls are sequential: the next
/// one starts after the previous future completes. While it runs, newer
/// reports for the same `(peer, sedimentree)` replace older pending ones, so
/// a slow observer sees the latest heads, not every intermediate state.
///
/// Drive one from [`Subduction::remote_heads`] on its own task with
/// [`RunRemoteHeadsObserver::run_remote_heads_observer`]; it returns once the
/// stream ends (after [`Subduction::shutdown`]), and a panic ends only that
/// task. Hold the node weakly from the observer: a strong reference keeps the
/// node alive after your last handle is dropped.
///
/// `heads.heads` arrives sorted and deduplicated.
///
/// [`Subduction::shutdown`]: crate::subduction::Subduction::shutdown
/// [`Subduction::remote_heads`]: crate::subduction::Subduction::remote_heads
pub trait RemoteHeadsObserver<Async: FutureForm> {
    /// Called when a remote peer's heads for a sedimentree change.
    fn on_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> Async::Future<'_, ()>;
}

/// Drives a [`RemoteHeadsObserver`] from a [`RemoteHeadsStream`] until the
/// stream ends, without naming `Send` bounds in generic code.
pub trait RunRemoteHeadsObserver<Obs>: FutureForm + Sized {
    /// Call `observer` for each event on `stream`, one at a time.
    fn run_remote_heads_observer(
        stream: RemoteHeadsStream,
        observer: Obs,
    ) -> Self::Future<'static, ()>;
}

#[future_form(
    Sendable where Obs: RemoteHeadsObserver<Sendable> + Send + Sync + 'static,
    Local where Obs: RemoteHeadsObserver<Local> + 'static
)]
impl<Async: FutureForm, Obs> RunRemoteHeadsObserver<Obs> for Async {
    fn run_remote_heads_observer(
        mut stream: RemoteHeadsStream,
        observer: Obs,
    ) -> Self::Future<'static, ()> {
        Async::from_future(async move {
            while let Some(RemoteHeadsEvent { id, peer, heads }) = stream.next().await {
                observer.on_remote_heads(id, peer, heads).await;
            }
        })
    }
}

/// Filters remote heads reports to changes and fans them out to subscribers.
///
/// State is keyed per `(peer, sedimentree)` because a peer's counter is
/// shared across all its trees.
///
/// ```text
/// incoming RemoteHeads ──► FilteredHeadsNotifier::notify
///                              │
///                              ├─ counter <= last for (peer, tree)? → drop (stale)
///                              │
///                              ├─ heads equal to last reported?     → drop (no change)
///                              │
///                              └─ otherwise                         → enqueue for every subscriber
/// ```
///
/// Clones share state. Dropping the last clone ends every subscriber's
/// stream.
#[derive(Debug, Clone, Default)]
pub struct FilteredHeadsNotifier {
    peers: Arc<Mutex<Map<PeerId, Arc<Mutex<PeerFilter>>>>>,
    subscribers: Arc<Subscribers>,
}

/// Filter state for one peer.
#[derive(Debug, Default)]
struct PeerFilter {
    reported: Map<SedimentreeId, Reported>,

    /// Recorded trees by when they were last reported, oldest first, so the
    /// least recently reported one is evicted at the cap.
    recency: BTreeMap<u64, SedimentreeId>,

    /// Source of [`Reported::touched`]; rises with every recorded report.
    clock: u64,

    /// The highest counter among evicted entries. A report for an untracked
    /// tree at or below it is refused, so an evicted tree can't take an old
    /// report as new: the peer's counter rises across all its trees, so its
    /// current reports always clear the floor.
    evicted_floor: u64,

    /// Set once eviction has been logged for this session.
    eviction_logged: bool,
}

/// What was last reported for one `(peer, sedimentree)` pair.
#[derive(Debug)]
struct Reported {
    counter: u64,
    heads: HeadsDigest,

    /// When this pair was last recorded; its key in [`PeerFilter::recency`].
    touched: u64,
}

/// BLAKE3 digest of a canonical (sorted, deduplicated) heads list.
///
/// Stored instead of the heads themselves so an entry has constant size and
/// [`MAX_TREES_PER_PEER`] bounds memory, not just entry count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HeadsDigest([u8; 32]);

impl HeadsDigest {
    fn of(heads: &[CommitId]) -> Self {
        let mut hasher = blake3::Hasher::new();
        for head in heads {
            hasher.update(head.as_bytes());
        }
        Self(*hasher.finalize().as_bytes())
    }
}

/// Sort and deduplicate `heads` in place, and digest the result.
///
/// Senders build `heads` from a `Set` with unspecified order; canonicalizing
/// makes equal sets compare equal, and `heads` is delivered in this form.
fn canonicalize(heads: &mut Vec<CommitId>) -> HeadsDigest {
    heads.sort_unstable();
    heads.dedup();
    HeadsDigest::of(heads)
}

/// How many `(peer, sedimentree)` entries one peer may occupy, in the filter
/// and in each subscriber's queue. A memory bound, not a tuning knob.
///
/// A peer can only report on trees this node holds (`SyncHandler` drops a
/// `HeadsUpdate` for any other tree), so reaching the cap takes a peer that
/// talks about more of our trees than this. The filter then forgets that
/// peer's least recently reported tree to record the new one, rather than
/// going silent for the session. A forgotten tree's next report counts as a
/// change, so an observer may be called again for heads it has seen. A
/// report at or below the highest evicted counter is refused, so a delayed
/// report can't bring back heads older than the ones forgotten; the cost is
/// that a delayed first report for a tree never seen before is refused too.
///
/// A stalled subscriber holding the cap drops reports for further trees from
/// that peer; the filter has already recorded them, so that subscriber sees
/// those trees again only when their heads next change.
pub const MAX_TREES_PER_PEER: usize = 4096;

impl FilteredHeadsNotifier {
    /// Create a notifier with no subscribers.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Subscribe to changes reported from now on.
    ///
    /// Dropping the stream unsubscribes. The stream ends after
    /// [`close`](Self::close) or once the last clone of this notifier is
    /// dropped; after either, it yields what is still pending, then `None`.
    #[must_use]
    pub fn subscribe(&self) -> RemoteHeadsStream {
        let queue = Arc::new(Queue::new(Arc::clone(&self.subscribers.shutdown)));
        self.subscribers.join(&queue);
        RemoteHeadsStream {
            queue: Some(queue),
            shutdown: None,
        }
    }

    /// End every subscriber's stream, and stop accepting reports.
    ///
    /// Streams yield what is already pending, then `None`; observers driven
    /// from them return. Idempotent, and does not wait for anything.
    pub fn close(&self) {
        self.subscribers.shutdown.close();
    }

    /// Record `heads` and enqueue it for every subscriber if it is newer and
    /// different from the last report for `(peer, id)`.
    ///
    /// Enqueues under the peer's lock, so each queue sees a pair's reports in
    /// the order they were recorded. No subscriber code runs here.
    pub async fn notify(&self, id: SedimentreeId, peer: PeerId, mut heads: RemoteHeads) {
        // Zero is the placeholder on responses that carry no heads
        // (`NotFound`, `Unauthorized`).
        if heads.counter == 0 {
            tracing::trace!(peer = %peer, tree = ?id, "heads update carries no counter; ignoring");
            return;
        }

        let filter = self.peers.lock().await.entry(peer).or_default().clone();
        let mut filter = filter.lock().await;
        let PeerFilter {
            reported,
            recency,
            clock,
            evicted_floor,
            eviction_logged,
        } = &mut *filter;

        match reported.entry(id) {
            Entry::Occupied(mut entry) => {
                let last = entry.get_mut();
                // Checked before canonicalizing, so a stale report costs
                // nothing.
                if heads.counter <= last.counter {
                    return;
                }

                *clock += 1;
                recency.remove(&last.touched);
                recency.insert(*clock, id);
                last.touched = *clock;
                last.counter = heads.counter;
                let digest = canonicalize(&mut heads.heads);
                if last.heads == digest {
                    return;
                }

                last.heads = digest;
            }
            Entry::Vacant(slot) => {
                if heads.counter <= *evicted_floor {
                    tracing::trace!(peer = %peer, tree = ?id, "heads report at or below the eviction floor; ignoring");
                    return;
                }

                *clock += 1;
                recency.insert(*clock, id);
                slot.insert(Reported {
                    counter: heads.counter,
                    heads: canonicalize(&mut heads.heads),
                    touched: *clock,
                });

                if reported.len() > MAX_TREES_PER_PEER
                    && let Some((_, oldest)) = recency.pop_first()
                {
                    if let Some(evicted) = reported.remove(&oldest) {
                        *evicted_floor = (*evicted_floor).max(evicted.counter);
                    }
                    if *eviction_logged {
                        tracing::trace!(peer = %peer, evicted = ?oldest, "heads notifier at cap; forgot the least recent tree");
                    } else {
                        *eviction_logged = true;
                        tracing::info!(
                            peer = %peer,
                            cap = MAX_TREES_PER_PEER,
                            "heads notifier at its per-peer cap; forgetting the least recently reported trees"
                        );
                    }
                }
            }
        }

        self.subscribers
            .publish(&RemoteHeadsEvent { id, peer, heads })
            .await;
    }

    /// Forget everything recorded for `peer`.
    ///
    /// Entries are per-session; call from [`Handler::on_peer_connect`] (and
    /// [`forget_peer`](Self::forget_peer) from
    /// [`Handler::on_peer_disconnect`]) so a reconnecting peer's first report
    /// is delivered, even if it restarted unobserved and its counter started
    /// over. Reports already queued for subscribers are kept.
    ///
    /// Clears the peer's filter in place, under its lock, rather than
    /// replacing it: a `notify` still running for the peer's old connection
    /// finishes first, and one for the new connection starts after, so the
    /// two cannot publish out of order. With a sender whose counter keeps
    /// rising across restarts (seeded, see [`PeerCounter`]), a report from
    /// the old connection that arrives after one from the new connection is
    /// then filtered as stale. The emptied entry stays; once the peer has
    /// disconnected, [`forget_peer`](Self::forget_peer) removes it.
    ///
    /// [`Handler::on_peer_connect`]: crate::handler::Handler::on_peer_connect
    /// [`Handler::on_peer_disconnect`]: crate::handler::Handler::on_peer_disconnect
    /// [`PeerCounter`]: crate::peer::counter::PeerCounter
    pub async fn reset_peer(&self, peer: PeerId) {
        let Some(filter) = self.peers.lock().await.get(&peer).cloned() else {
            return;
        };

        let mut filter = filter.lock().await;
        filter.reported.clear();
        filter.recency.clear();
        filter.evicted_floor = 0;
        filter.eviction_logged = false;
    }

    /// Forget `peer` after its last connection closed.
    ///
    /// Removes the peer's entry when no `notify` holds it, so a peer that
    /// leaves costs nothing (under an open connection policy, a client can
    /// cycle through fresh identities). While a `notify` for the peer is
    /// still running it holds the entry, which is then cleared in place
    /// instead, as [`reset_peer`](Self::reset_peer) does, keeping that report
    /// ordered before any from a later session.
    pub async fn forget_peer(&self, peer: PeerId) {
        let mut peers = self.peers.lock().await;
        let Some(filter) = peers.get(&peer) else {
            return;
        };

        // `notify` clones the entry under this lock, so with the lock held
        // nothing can start using it.
        if Arc::strong_count(filter) == 1 {
            peers.remove(&peer);
            return;
        }

        let filter = Arc::clone(filter);
        drop(peers);
        let mut filter = filter.lock().await;
        filter.reported.clear();
        filter.recency.clear();
        filter.evicted_floor = 0;
        filter.eviction_logged = false;
    }
}

/// Subscriber queues. Dropped with the last notifier clone, which ends every
/// stream.
///
/// New subscribers arrive through an unbounded channel so that subscribing
/// is synchronous and lock-free (a builder can subscribe while constructing);
/// the next [`publish`](Self::publish) moves them into `live`.
#[derive(Debug)]
struct Subscribers {
    joining_tx: async_channel::Sender<Weak<Queue>>,
    joining_rx: async_channel::Receiver<Weak<Queue>>,
    live: Mutex<Vec<Weak<Queue>>>,

    /// Shared with every queue, so closing reaches them all without the lock.
    shutdown: Arc<Shutdown>,
}

impl Default for Subscribers {
    fn default() -> Self {
        let (joining_tx, joining_rx) = async_channel::unbounded();
        Self {
            joining_tx,
            joining_rx,
            live: Mutex::default(),
            shutdown: Arc::default(),
        }
    }
}

/// Ends every stream of one notifier at once.
#[derive(Debug, Default)]
struct Shutdown {
    closed: AtomicBool,
    event: event_listener::Event,
}

impl Shutdown {
    fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.event.notify(usize::MAX);
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

impl Subscribers {
    fn join(&self, queue: &Arc<Queue>) {
        // Unbounded, and both ends live as long as `self`, so this cannot fail.
        if self.joining_tx.try_send(Arc::downgrade(queue)).is_err() {
            tracing::error!("remote heads subscriber channel closed; subscriber dropped");
        }

        // Admit and prune here too, so subscriptions made and dropped while
        // no heads arrive do not pile up in the channel. If `publish` holds
        // the lock, it admits them instead.
        if let Some(mut live) = self.live.try_lock() {
            self.admit(&mut live);
        }
    }

    async fn publish(&self, event: &RemoteHeadsEvent) {
        if self.shutdown.is_closed() {
            return;
        }

        // Push outside the lock, so notifications for different peers do not
        // queue behind one another. Per-pair order is kept by the caller's
        // per-peer lock.
        let queues: Vec<Arc<Queue>> = {
            let mut live = self.live.lock().await;
            self.admit(&mut live);
            live.iter().filter_map(Weak::upgrade).collect()
        };
        for queue in queues {
            queue.push(event).await;
        }
    }

    /// Move joined subscribers into `live`, and forget dropped ones.
    fn admit(&self, live: &mut Vec<Weak<Queue>>) {
        live.extend(core::iter::from_fn(|| self.joining_rx.try_recv().ok()));
        live.retain(|queue| queue.strong_count() > 0);
    }
}

impl Drop for Subscribers {
    fn drop(&mut self) {
        self.shutdown.close();
    }
}

/// One subscriber's pending reports, coalesced per `(peer, sedimentree)`.
///
/// The waker and the shutdown signal live outside the lock, so closing (from
/// `Drop` or the synchronous `close`) never needs it.
#[derive(Debug)]
struct Queue {
    state: Mutex<QueueState>,

    /// The consumer waiting for the next report.
    waker: AtomicWaker,

    /// The notifier's shutdown; the stream ends after draining once set.
    shutdown: Arc<Shutdown>,
}

#[derive(Debug, Default)]
struct QueueState {
    /// Latest undelivered heads per pair.
    pending: Map<(PeerId, SedimentreeId), RemoteHeads>,

    /// Pairs in `pending`, in the order they first became pending.
    order: VecDeque<(PeerId, SedimentreeId)>,

    /// Entries in `pending` per peer, bounded by [`MAX_TREES_PER_PEER`].
    per_peer: Map<PeerId, usize>,

    /// Set once an overflow has been logged for this queue.
    overflow_warned: bool,
}

impl Queue {
    fn new(shutdown: Arc<Shutdown>) -> Self {
        Self {
            state: Mutex::default(),
            waker: AtomicWaker::new(),
            shutdown,
        }
    }

    async fn push(&self, event: &RemoteHeadsEvent) {
        {
            let mut state = self.state.lock().await;
            let QueueState {
                pending,
                order,
                per_peer,
                overflow_warned,
            } = &mut *state;

            let key = (event.peer, event.id);
            match pending.entry(key) {
                Entry::Occupied(mut slot) => {
                    slot.insert(event.heads.clone());
                }
                Entry::Vacant(slot) => {
                    let count = per_peer.entry(event.peer).or_default();
                    if *count < MAX_TREES_PER_PEER {
                        *count += 1;
                        slot.insert(event.heads.clone());
                        order.push_back(key);
                    } else if !*overflow_warned {
                        *overflow_warned = true;
                        tracing::warn!(
                            peer = %event.peer,
                            cap = MAX_TREES_PER_PEER,
                            "remote heads subscriber is behind; dropping reports for new trees"
                        );
                    }
                }
            }
        }

        // Always, even when the report was dropped: a reader that found the
        // lock busy is waiting for this wake.
        self.waker.wake();
    }

    fn pop(state: &mut QueueState) -> Option<RemoteHeadsEvent> {
        let (peer, id) = state.order.pop_front()?;
        let heads = state.pending.remove(&(peer, id))?;
        if let Entry::Occupied(mut count) = state.per_peer.entry(peer) {
            *count.get_mut() -= 1;
            if *count.get() == 0 {
                count.remove();
            }
        }

        Some(RemoteHeadsEvent { id, peer, heads })
    }
}

/// Changes to remote peers' heads, from a [`FilteredHeadsNotifier`] or a
/// handler's [`RemoteHeadsNotifier::subscribe_remote_heads`].
///
/// Each stream has its own queue holding at most one pending report per
/// `(peer, sedimentree)`: a newer report replaces an undelivered older one,
/// so a slow consumer sees the latest heads and never holds up the protocol
/// or other subscribers. Reports for different pairs are yielded in the
/// order they first became pending.
///
/// Coalescing compares a report with what is pending, not with what this
/// stream last yielded: if a pair's heads go A → B → A while the reader is
/// busy, it receives A again.
///
/// Sees changes from the moment it is created; there is no snapshot of
/// earlier heads. Ends once the notifier is closed (for example by
/// [`Subduction::shutdown`]) or dropped, and the queue is drained.
///
/// [`Subduction::shutdown`]: crate::subduction::Subduction::shutdown
///
/// To check for a pending report without waiting, poll once with
/// [`FutureExt::now_or_never`](futures::FutureExt::now_or_never) on
/// [`StreamExt::next`]. This is a hint: while a report is being enqueued it
/// can return `None` even if one is pending.
pub struct RemoteHeadsStream {
    queue: Option<Arc<Queue>>,

    /// Wakes this stream when the notifier is closed.
    shutdown: Option<Pin<Box<event_listener::EventListener>>>,
}

impl RemoteHeadsStream {
    /// A stream that has already ended, for handlers that report no heads.
    #[must_use]
    pub const fn ended() -> Self {
        Self {
            queue: None,
            shutdown: None,
        }
    }
}

impl core::fmt::Debug for RemoteHeadsStream {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("RemoteHeadsStream")
            .field("ended", &self.queue.is_none())
            .finish_non_exhaustive()
    }
}

impl Stream for RemoteHeadsStream {
    type Item = RemoteHeadsEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let Some(queue) = this.queue.as_ref() else {
            return Poll::Ready(None);
        };

        // Register before looking, so a push or close after the check still
        // wakes us.
        queue.waker.register(cx.waker());
        // Once closed, the flag (checked below) is enough; a fresh listener
        // would never fire.
        if !queue.shutdown.is_closed() {
            let shutdown = this
                .shutdown
                .get_or_insert_with(|| Box::pin(queue.shutdown.event.listen()));
            if shutdown.as_mut().poll(cx).is_ready() {
                this.shutdown = None;
            }
        }

        // Only pushers contend for the lock, and each wakes us after
        // releasing it, so a busy lock means a wake is on its way. Waiting on
        // the lock instead would leave a half-acquired lock in the stream if
        // the caller stops polling (`select!`, `now_or_never`), stalling
        // pushers queued behind it.
        let Some(mut state) = queue.state.try_lock() else {
            return Poll::Pending;
        };

        if let Some(event) = Queue::pop(&mut state) {
            return Poll::Ready(Some(event));
        }

        if queue.shutdown.is_closed() {
            // Stay ended: a push that raced with close must not surface after
            // `None`.
            drop(state);
            this.queue = None;
            this.shutdown = None;
            return Poll::Ready(None);
        }

        Poll::Pending
    }
}

/// Trait for handlers that can notify the application of remote heads updates.
///
/// [`Subduction`] calls this when it receives `responder_heads` in a
/// [`BatchSyncResponse`] during sync. Handlers that also process
/// subscription pushes and `HeadsUpdate` messages (like [`SyncHandler`])
/// should call this from their own dispatch logic too.
///
/// Implementing this trait allows all remote-heads notifications to flow
/// through a single path regardless of which protocol step produced them.
///
/// [`Subduction`]: crate::subduction::Subduction
/// [`BatchSyncResponse`]: crate::connection::message::BatchSyncResponse
/// [`SyncHandler`]: crate::handler::sync::SyncHandler
pub trait RemoteHeadsNotifier<Async: FutureForm> {
    /// Notify the application of a remote peer's current heads for a sedimentree.
    fn notify_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> Async::Future<'_, ()>;

    /// Subscribe to the changes this handler reports, from now on.
    ///
    /// Handlers that report no heads return [`RemoteHeadsStream::ended`].
    fn subscribe_remote_heads(&self) -> RemoteHeadsStream;

    /// End every stream from [`subscribe_remote_heads`](Self::subscribe_remote_heads),
    /// so observers driven from them return. Called by
    /// [`Subduction::shutdown`](crate::subduction::Subduction::shutdown);
    /// wrapping handlers must forward it.
    fn close_remote_heads(&self);
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::indexing_slicing, clippy::panic)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use futures::{FutureExt, executor::block_on, future::BoxFuture};

    use super::*;

    fn peer(n: u8) -> PeerId {
        PeerId::new([n; 32])
    }

    fn tree(n: u8) -> SedimentreeId {
        SedimentreeId::new([n; 32])
    }

    fn tree_from(n: usize) -> SedimentreeId {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&n.to_le_bytes());
        SedimentreeId::new(bytes)
    }

    fn heads(counter: u64, ids: &[u8]) -> RemoteHeads {
        RemoteHeads {
            counter,
            heads: ids.iter().map(|n| CommitId::new([*n; 32])).collect(),
        }
    }

    /// Everything pending right now, without waiting.
    fn drain(stream: &mut RemoteHeadsStream) -> Vec<RemoteHeadsEvent> {
        core::iter::from_fn(|| stream.next().now_or_never().flatten()).collect()
    }

    /// Peers stamp one counter sequence across every tree, so a message about
    /// tree Y must not mask a fresh, lower-counter message about tree X.
    #[tokio::test]
    async fn a_later_tree_does_not_mask_an_earlier_one() {
        let notifier = FilteredHeadsNotifier::new();
        let mut stream = notifier.subscribe();

        notifier
            .notify(tree(b'y'), peer(1), heads(6, &[0xBB]))
            .await;
        notifier
            .notify(tree(b'x'), peer(1), heads(5, &[0xAA]))
            .await;

        assert_eq!(drain(&mut stream).len(), 2);
    }

    /// Reference model of the documented rules. A report is a change iff its
    /// counter is non-zero, advanced for `(peer, tree)`, and its canonical
    /// heads differ from the last change; `reset_peer` forgets that peer.
    /// A subscriber's queue holds the latest change per pair, in the order
    /// pairs first became pending, and drains in that order.
    #[test]
    fn prop_stream_yields_coalesced_changes() {
        use sedimentree_core::collections::Map as ModelMap;

        const PEERS: u8 = 3;
        const TREES: u8 = 3;
        const HEADS: u8 = 4;

        #[derive(Debug, Clone, bolero::TypeGenerator)]
        enum Op {
            Notify {
                peer: u8,
                tree: u8,
                counter: u8,
                heads: Vec<u8>,
            },
            RemovePeer {
                peer: u8,
            },
            Drain,
        }

        let peers: Vec<PeerId> = (0..PEERS).map(peer).collect();
        let trees: Vec<SedimentreeId> = (0..TREES).map(tree).collect();
        let commits: Vec<CommitId> = (0..HEADS).map(|h| CommitId::new([h; 32])).collect();

        bolero::check!()
            .with_type::<Vec<Op>>()
            .for_each(|ops: &Vec<Op>| {
                let notifier = FilteredHeadsNotifier::new();
                let mut stream = notifier.subscribe();

                let mut filter: ModelMap<(usize, usize), (u64, Vec<CommitId>)> = ModelMap::new();
                let mut queue: Vec<((usize, usize), Vec<CommitId>)> = Vec::new();

                let drain_and_check =
                    |stream: &mut RemoteHeadsStream,
                     queue: &mut Vec<((usize, usize), Vec<CommitId>)>| {
                        let actual: Vec<(SedimentreeId, PeerId, Vec<CommitId>)> = drain(stream)
                            .into_iter()
                            .map(|e| (e.id, e.peer, e.heads.heads))
                            .collect();
                        let expected: Vec<(SedimentreeId, PeerId, Vec<CommitId>)> = queue
                            .drain(..)
                            .map(|((pi, ti), heads)| (trees[ti], peers[pi], heads))
                            .collect();
                        assert_eq!(actual, expected);
                    };

                for op in ops.iter().take(32) {
                    match op {
                        Op::Drain => drain_and_check(&mut stream, &mut queue),
                        Op::RemovePeer { peer } => {
                            let pi = usize::from(*peer % PEERS);
                            filter.retain(|(p, _), _| *p != pi);
                            block_on(notifier.reset_peer(peers[pi]));
                        }
                        Op::Notify {
                            peer,
                            tree,
                            counter,
                            heads,
                        } => {
                            let key = (usize::from(*peer % PEERS), usize::from(*tree % TREES));
                            let counter = u64::from(*counter);

                            let raw: Vec<CommitId> = heads
                                .iter()
                                .take(6)
                                .map(|h| commits[usize::from(*h % HEADS)])
                                .collect();
                            let mut canonical = raw.clone();
                            canonical.sort_unstable();
                            canonical.dedup();

                            let changed = counter != 0
                                && match filter.entry(key) {
                                    Entry::Occupied(mut e) => {
                                        let (last_counter, last_heads) = e.get_mut();
                                        counter > *last_counter && {
                                            *last_counter = counter;
                                            let differs = *last_heads != canonical;
                                            last_heads.clone_from(&canonical);
                                            differs
                                        }
                                    }
                                    Entry::Vacant(v) => {
                                        v.insert((counter, canonical.clone()));
                                        true
                                    }
                                };

                            if changed {
                                match queue.iter_mut().find(|(k, _)| *k == key) {
                                    Some((_, pending)) => *pending = canonical,
                                    None => queue.push((key, canonical)),
                                }
                            }

                            block_on(notifier.notify(
                                trees[key.1],
                                peers[key.0],
                                RemoteHeads {
                                    counter,
                                    heads: raw,
                                },
                            ));
                        }
                    }
                }

                drain_and_check(&mut stream, &mut queue);
            });
    }

    /// Past the cap, a new tree evicts the peer's least recently reported
    /// one instead of being dropped: every tree is delivered, memory stays
    /// bounded, and an evicted tree's next report counts as a change.
    #[tokio::test]
    async fn cap_evicts_the_least_recently_reported_tree() {
        let notifier = FilteredHeadsNotifier::new();
        let mut stream = notifier.subscribe();
        let p = peer(1);

        let mut delivered = 0;
        for t in 0..=MAX_TREES_PER_PEER {
            notifier.notify(tree_from(t), p, heads(1, &[1])).await;
            delivered += drain(&mut stream).len();
        }
        assert_eq!(
            delivered,
            MAX_TREES_PER_PEER + 1,
            "the tree past the cap is delivered too"
        );

        let recorded = |notifier: &FilteredHeadsNotifier| {
            let peers = notifier.peers.try_lock().expect("uncontended");
            let filter = peers.get(&p).expect("peer present");
            let filter = filter.try_lock().expect("uncontended");
            assert_eq!(filter.reported.len(), filter.recency.len());
            (filter.reported.len(), filter.eviction_logged)
        };
        assert_eq!(recorded(&notifier), (MAX_TREES_PER_PEER, true));

        // Tree 0 was the least recent, so it was forgotten. A delayed report
        // at or below the evicted counter is refused rather than taken as new.
        notifier.notify(tree_from(0), p, heads(1, &[9])).await;
        assert!(
            drain(&mut stream).is_empty(),
            "stale report for an evicted tree"
        );

        // A current report clears the floor; the same heads count as a change.
        notifier.notify(tree_from(0), p, heads(2, &[1])).await;
        assert_eq!(drain(&mut stream).len(), 1, "an evicted tree reports again");

        // A recent tree is still recorded, so unchanged heads still filter.
        notifier
            .notify(tree_from(MAX_TREES_PER_PEER), p, heads(3, &[1]))
            .await;
        assert!(drain(&mut stream).is_empty());

        // Re-reporting tree 0 evicted the next least recent, tree 1.
        notifier.notify(tree_from(1), p, heads(4, &[1])).await;
        assert_eq!(drain(&mut stream).len(), 1);
        assert_eq!(recorded(&notifier), (MAX_TREES_PER_PEER, true));

        // A new session may count from 1 again, so the floor resets too.
        notifier.reset_peer(p).await;
        notifier.notify(tree_from(5), p, heads(1, &[1])).await;
        assert_eq!(drain(&mut stream).len(), 1);
        assert_eq!(recorded(&notifier), (1, false), "reset with the session");
    }

    /// A peer that has gone leaves no entry behind, and its next session
    /// starts fresh.
    #[tokio::test]
    async fn forget_peer_removes_the_entry() {
        let notifier = FilteredHeadsNotifier::new();
        let mut stream = notifier.subscribe();
        let p = peer(3);

        notifier.notify(tree(1), p, heads(5, &[1])).await;
        assert_eq!(drain(&mut stream).len(), 1);
        notifier.forget_peer(p).await;
        assert!(
            !notifier
                .peers
                .try_lock()
                .expect("uncontended")
                .contains_key(&p),
            "no entry for a peer that has gone"
        );

        notifier.notify(tree(1), p, heads(1, &[1])).await;
        assert_eq!(drain(&mut stream).len(), 1, "a new session starts fresh");
    }

    /// Once a stream has returned `None`, it stays ended: a push that raced
    /// with close does not surface afterwards.
    #[tokio::test]
    async fn an_ended_stream_stays_ended() {
        let notifier = FilteredHeadsNotifier::new();
        let mut stream = notifier.subscribe();
        let queue = Arc::clone(stream.queue.as_ref().expect("subscribed"));

        notifier.close();
        assert_eq!(stream.next().await, None);

        // A push from a `notify` that passed the closed check before close.
        queue
            .push(&RemoteHeadsEvent {
                id: tree(1),
                peer: peer(1),
                heads: heads(1, &[1]),
            })
            .await;
        assert_eq!(stream.next().await, None);
    }

    /// A subscriber that stops reading holds at most one report per pair,
    /// and at most `MAX_TREES_PER_PEER` pairs per peer; reports for further
    /// trees are dropped. Other subscribers are unaffected.
    #[tokio::test]
    async fn stalled_subscriber_is_bounded_and_isolated() {
        let notifier = FilteredHeadsNotifier::new();
        let mut stalled = notifier.subscribe();
        let mut live = notifier.subscribe();
        let p = peer(2);

        let mut live_seen = 0;
        for t in 0..MAX_TREES_PER_PEER {
            for counter in 1..=2 {
                notifier
                    .notify(
                        tree_from(t),
                        p,
                        heads(counter, &[u8::try_from(counter).expect("small")]),
                    )
                    .await;
                live_seen += drain(&mut live).len();
            }
        }
        assert_eq!(live_seen, 2 * MAX_TREES_PER_PEER);

        // A new session frees the filter's budget, but the stalled queue is
        // still full: it drops the new tree while the live reader gets it.
        notifier.reset_peer(p).await;
        notifier
            .notify(tree_from(MAX_TREES_PER_PEER), p, heads(3, &[3]))
            .await;
        assert_eq!(drain(&mut live).len(), 1);

        let backlog = drain(&mut stalled);
        assert_eq!(backlog.len(), MAX_TREES_PER_PEER, "one per pair, capped");
        assert!(
            backlog.iter().all(|e| e.heads.counter == 2),
            "each pending report is the latest for its pair"
        );

        // Caught up: new trees are accepted again.
        notifier
            .notify(tree_from(MAX_TREES_PER_PEER + 1), p, heads(4, &[4]))
            .await;
        assert_eq!(drain(&mut stalled).len(), 1);
    }

    /// A reset while a report from the old connection is still in `notify`
    /// must not let the new connection's report publish first. With a
    /// seeded sender the new counter is higher, so the newer heads end last.
    #[tokio::test]
    async fn reset_does_not_reorder_an_in_flight_report() {
        let notifier = Arc::new(FilteredHeadsNotifier::new());
        let mut stream = notifier.subscribe();
        let p = peer(1);
        notifier.notify(tree(1), p, heads(1, &[1])).await;
        assert_eq!(drain(&mut stream).len(), 1);

        let filter = Arc::clone(notifier.peers.lock().await.get(&p).expect("peer recorded"));
        let held = filter.lock().await;

        let spawn = |task: BoxFuture<'static, ()>| tokio::spawn(task);
        let old = spawn({
            let notifier = Arc::clone(&notifier);
            Box::pin(async move { notifier.notify(tree(1), p, heads(100, &[0xA0])).await })
        });
        tokio::task::yield_now().await;
        let reset = spawn({
            let notifier = Arc::clone(&notifier);
            Box::pin(async move { notifier.reset_peer(p).await })
        });
        tokio::task::yield_now().await;
        let new = spawn({
            let notifier = Arc::clone(&notifier);
            Box::pin(async move { notifier.notify(tree(1), p, heads(1_000, &[0xB0])).await })
        });
        tokio::task::yield_now().await;
        drop(held);

        for task in [old, reset, new] {
            tokio::time::timeout(core::time::Duration::from_secs(5), task)
                .await
                .expect("no stall")
                .expect("task");
        }

        let last = drain(&mut stream).pop().expect("a report");
        assert_eq!(
            last.heads.counter, 1_000,
            "the new connection's heads end last"
        );
    }

    /// A reader that polls while a push holds its queue lock, then stops
    /// polling (a lost `select!` branch, `now_or_never`), must not stall
    /// later pushers. Waiting on the lock from the stream would park a
    /// listener that absorbs the unlock notification and is never polled.
    #[tokio::test]
    async fn abandoned_poll_does_not_stall_pushers() {
        let notifier = Arc::new(FilteredHeadsNotifier::new());
        let mut stream = notifier.subscribe();
        let queue = Arc::clone(stream.queue.as_ref().expect("live stream"));

        let held = queue.state.lock().await;
        assert!(stream.next().now_or_never().is_none(), "lock is busy");

        let pusher = tokio::spawn({
            let notifier = Arc::clone(&notifier);
            async move { notifier.notify(tree(1), peer(1), heads(1, &[1])).await }
        });
        tokio::task::yield_now().await;
        drop(held);

        tokio::time::timeout(core::time::Duration::from_secs(5), pusher)
            .await
            .expect("pusher must not stall behind the abandoned poll")
            .expect("pusher task");
        assert_eq!(drain(&mut stream).len(), 1);
    }

    /// Dropping a stream unsubscribes it; dropping the notifier ends streams
    /// once their pending reports are drained.
    #[tokio::test]
    async fn stream_lifecycle() {
        let notifier = FilteredHeadsNotifier::new();
        let dropped = notifier.subscribe();
        let mut kept = notifier.subscribe();
        drop(dropped);

        notifier.notify(tree(1), peer(1), heads(1, &[1])).await;
        assert_eq!(notifier.subscribers.live.lock().await.len(), 1);

        drop(notifier);
        assert_eq!(kept.next().await.map(|e| e.heads.counter), Some(1));
        assert_eq!(kept.next().await, None);
        assert_eq!(RemoteHeadsStream::ended().next().await, None);
    }

    /// `close` ends every stream after what is already pending, including a
    /// reader parked in `next()`; later reports are dropped and later
    /// subscribers end at once.
    #[tokio::test]
    async fn close_ends_streams_after_draining() {
        let notifier = FilteredHeadsNotifier::new();
        let mut drained = notifier.subscribe();
        let mut parked = notifier.subscribe();
        notifier.notify(tree(1), peer(1), heads(1, &[1])).await;
        assert_eq!(parked.next().await.map(|e| e.heads.counter), Some(1));

        let waiting = tokio::spawn(async move { parked.next().await });
        tokio::task::yield_now().await;
        notifier.close();
        notifier.notify(tree(2), peer(1), heads(2, &[2])).await;

        assert_eq!(
            tokio::time::timeout(core::time::Duration::from_secs(5), waiting)
                .await
                .expect("parked reader was not woken")
                .expect("reader panicked"),
            None
        );
        assert_eq!(drained.next().await.map(|e| e.heads.counter), Some(1));
        assert_eq!(drained.next().await, None, "nothing after close");
        assert_eq!(notifier.subscribe().next().await, None);
    }

    /// Concurrent notifications for one `(peer, tree)` must reach a consumer
    /// in the order they were recorded, ending with the newest; a stale last
    /// report would be permanent.
    ///
    /// Needs worker threads: on `current_thread` an uncontended
    /// `async_lock::Mutex` never yields, so every `notify` runs to completion
    /// and an enqueue-after-unlock implementation would pass.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_updates_arrive_in_recorded_order() {
        const ROUNDS: usize = 200;
        const UPDATES: u8 = 64;

        for round in 0..ROUNDS {
            let notifier = Arc::new(FilteredHeadsNotifier::new());
            let mut stream = notifier.subscribe();

            let consumer = tokio::spawn(async move {
                let mut counters = Vec::new();
                while let Some(event) = stream.next().await {
                    counters.push(event.heads.counter);
                    if event.heads.counter == u64::from(UPDATES) {
                        break;
                    }
                }
                counters
            });

            let tasks: Vec<_> = (1..=UPDATES)
                .map(|counter| {
                    let notifier = Arc::clone(&notifier);
                    tokio::spawn(async move {
                        notifier
                            .notify(tree(9), peer(9), heads(u64::from(counter), &[counter]))
                            .await;
                    })
                })
                .collect();
            for task in tasks {
                task.await.expect("notify task panicked");
            }

            let counters = tokio::time::timeout(core::time::Duration::from_secs(5), consumer)
                .await
                .expect("newest report never arrived")
                .expect("consumer panicked");
            assert!(
                counters.windows(2).all(|w| w[0] < w[1]),
                "round {round}: reports out of order: {counters:?}"
            );
        }
    }

    /// An observer may await and call back into the notifier (as an app that
    /// syncs in response does) without deadlocking: its own report is
    /// queued and delivered after it returns.
    #[tokio::test]
    async fn observer_may_reenter_the_notifier() {
        #[derive(Clone)]
        struct Resyncing {
            notifier: FilteredHeadsNotifier,
            seen: Arc<StdMutex<Vec<u64>>>,
        }

        impl RemoteHeadsObserver<Sendable> for Resyncing {
            fn on_remote_heads(
                &self,
                id: SedimentreeId,
                peer: PeerId,
                heads: RemoteHeads,
            ) -> BoxFuture<'_, ()> {
                Box::pin(async move {
                    self.seen.lock().expect("poisoned").push(heads.counter);
                    tokio::task::yield_now().await;
                    if heads.counter < 5 {
                        let next = heads.counter + 1;
                        self.notifier
                            .notify(
                                id,
                                peer,
                                super::tests::heads(next, &[u8::try_from(next).expect("small")]),
                            )
                            .await;
                    }
                })
            }
        }

        let notifier = FilteredHeadsNotifier::new();
        let seen = Arc::new(StdMutex::new(Vec::new()));
        let stream = notifier.subscribe();
        let pump = tokio::spawn(Sendable::run_remote_heads_observer(
            stream,
            Resyncing {
                notifier: notifier.clone(),
                seen: Arc::clone(&seen),
            },
        ));

        notifier.notify(tree(3), peer(3), heads(1, &[1])).await;
        tokio::time::timeout(core::time::Duration::from_secs(5), async {
            while seen.lock().expect("poisoned").last() != Some(&5) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("re-entrant observer stalled");

        assert_eq!(*seen.lock().expect("poisoned"), [1, 2, 3, 4, 5]);
        pump.abort();
    }
}
