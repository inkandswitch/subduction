//! Default sync protocol handler for Subduction.
//!
//! [`SyncHandler`] implements the [`Handler`] trait for the standard
//! Subduction sync protocol. It processes [`SyncMessage`] variants
//! (commits, fragments, batch sync, heads updates, subscriptions) using
//! shared state passed at construction time.
//!
//! This handler is self-contained: it holds its own [`Arc`] references
//! to the shared data structures and duplicates the helper methods it
//! needs from [`Subduction`]. This allows custom handlers to replace
//! it entirely without inheriting any `Subduction` internals.
//!
//! [`Handler`]: super::Handler
//! [`Subduction`]: crate::subduction::Subduction
//! [`SyncMessage`]: crate::connection::message::SyncMessage
//! [`Arc`]: alloc::sync::Arc

use alloc::{sync::Arc, vec::Vec};
use async_lock::Mutex;
use core::fmt::Debug;
use future_form::{FutureForm, Local, Sendable, future_form};
use nonempty::NonEmpty;
use sedimentree_core::{
    blob::Blob,
    collections::{Map, Set},
    crypto::{digest::Digest, fingerprint::Fingerprint},
    depth::DepthMetric,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::{FingerprintSummary, Sedimentree, minimized::MinimizedSedimentree},
};
use subduction_crypto::{signed::Signed, verified_meta::VerifiedMeta};
use tracing::Instrument;

use crate::{
    authenticated::Authenticated,
    connection::{
        Connection,
        message::{
            BatchSyncRequest, BatchSyncResponse, RequestId, RequestedData, SyncDiff, SyncMessage,
            SyncResult,
        },
    },
    effects::{
        minimized_tree_store::HasMinimizedTreeStore, policy::HasStoragePolicy, spawner::HasSpawner,
        storage::HasStorage,
    },
    minimized_tree_store::MinimizedTreeStore,
    peer::id::PeerId,
    spawn::Spawn,
    storage::{
        mutation::MutationError, powerbox::StoragePowerbox, putter::Putter, state::cache::Resident,
    },
    subduction::{
        error::{IoError, ListenError},
        ingest, peers,
    },
};

use super::Handler;
use crate::{
    peer::counter::PeerCounter,
    remote_heads::{
        FilteredHeadsNotifier, NoRemoteHeadsObserver, RemoteHeads, RemoteHeadsNotifier,
        RemoteHeadsObserver,
    },
};

/// The default sync protocol handler for Subduction.
///
/// Processes the standard [`SyncMessage`] protocol: commits, fragments,
/// batch sync requests/responses, heads updates, and subscription
/// management.
///
/// # Construction
///
/// Built automatically by [`SubductionBuilder::build`], or manually
/// via [`SyncHandler::new`] for custom setups. Holds `Arc` clones of
/// the shared state that [`Subduction`] also references.
///
/// [`SubductionBuilder::build`]: crate::subduction::builder::SubductionBuilder::build
/// [`Subduction`]: crate::subduction::Subduction
#[allow(clippy::type_complexity)]
pub struct SyncHandler<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Metric: DepthMetric,
    R: RemoteHeadsObserver = NoRemoteHeadsObserver,
> {
    minimized_tree_store: E::MinimizedTreeStore,
    connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>>,
    subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>>,
    storage: StoragePowerbox<E::Storage, E::Policy, Async>,
    depth_metric: Metric,
    heads_notifier: FilteredHeadsNotifier<R>,
    send_counter: PeerCounter,
    spawner: E::Spawner,
    /// Windowed per-peer counts of inbound `BatchSyncRequest`s; see
    /// [`requestor_tally`](crate::metrics::requestor_tally). `Arc`-shared so
    /// an operator loop can drain it without reaching through the handler.
    #[cfg(feature = "metrics")]
    requestor_tally: Arc<crate::metrics::requestor_tally::RequestorTally>,
}

impl<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Metric: DepthMetric,
    R: RemoteHeadsObserver,
> Debug for SyncHandler<Async, E, Conn, Metric, R>
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SyncHandler").finish_non_exhaustive()
    }
}

impl<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Metric: DepthMetric + Clone,
    R: RemoteHeadsObserver + Clone,
> Clone for SyncHandler<Async, E, Conn, Metric, R>
{
    fn clone(&self) -> Self {
        Self {
            minimized_tree_store: self.minimized_tree_store.clone(),
            connections: self.connections.clone(),
            subscriptions: self.subscriptions.clone(),
            storage: self.storage.clone(),
            depth_metric: self.depth_metric.clone(),
            heads_notifier: self.heads_notifier.clone(),
            send_counter: self.send_counter.clone(),
            spawner: self.spawner.clone(),
            #[cfg(feature = "metrics")]
            requestor_tally: Arc::clone(&self.requestor_tally),
        }
    }
}

impl<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Metric: DepthMetric,
> SyncHandler<Async, E, Conn, Metric, NoRemoteHeadsObserver>
{
    /// Create a new `SyncHandler` from shared state.
    ///
    /// The `Arc`s should be clones of the same references passed to
    /// [`Subduction::new`], so mutations through the handler are visible
    /// to `Subduction` and vice versa.
    ///
    /// [`Subduction::new`]: crate::subduction::Subduction::new
    #[allow(clippy::type_complexity)]
    pub fn new(
        minimized_tree_store: E::MinimizedTreeStore,
        connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>>,
        subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>>,
        storage: StoragePowerbox<E::Storage, E::Policy, Async>,
        depth_metric: Metric,
        spawner: E::Spawner,
    ) -> Self {
        Self {
            minimized_tree_store,
            connections,
            subscriptions,
            storage,
            depth_metric,
            heads_notifier: FilteredHeadsNotifier::new(NoRemoteHeadsObserver),
            send_counter: PeerCounter::default(),
            spawner,
            #[cfg(feature = "metrics")]
            requestor_tally: Arc::default(),
        }
    }
}

impl<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Metric: DepthMetric,
    R: RemoteHeadsObserver,
> SyncHandler<Async, E, Conn, Metric, R>
{
    /// Create a new `SyncHandler` with a custom remote heads observer.
    ///
    /// See [`RemoteHeadsObserver`] for the callback's obligations.
    #[allow(clippy::type_complexity)]
    pub fn with_remote_heads_observer(
        minimized_tree_store: E::MinimizedTreeStore,
        connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>>,
        subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>>,
        storage: StoragePowerbox<E::Storage, E::Policy, Async>,
        depth_metric: Metric,
        remote_heads_observer: R,
        spawner: E::Spawner,
    ) -> Self {
        Self {
            minimized_tree_store,
            connections,
            subscriptions,
            storage,
            depth_metric,
            heads_notifier: FilteredHeadsNotifier::new(remote_heads_observer),
            send_counter: PeerCounter::default(),
            spawner,
            #[cfg(feature = "metrics")]
            requestor_tally: Arc::default(),
        }
    }

    /// Replace the send counter (builder-style).
    ///
    /// Must be called before the handler (or its counter) is cloned:
    /// clones share the counter map, so a later swap would fork the
    /// sequence. Used by `SubductionBuilder` to inject a seeded counter;
    /// see [`PeerCounter::with_seed`].
    #[must_use]
    pub fn with_send_counter(mut self, send_counter: PeerCounter) -> Self {
        self.send_counter = send_counter;
        self
    }

    /// The shared per-peer tally of inbound `BatchSyncRequest`s, for an
    /// operator loop to drain periodically; see
    /// [`requestor_tally`](crate::metrics::requestor_tally) for why this
    /// exists instead of a peer-labeled metric.
    #[cfg(feature = "metrics")]
    #[must_use]
    pub fn requestor_tally(&self) -> Arc<crate::metrics::requestor_tally::RequestorTally> {
        Arc::clone(&self.requestor_tally)
    }

    /// Returns the shared connections map.
    ///
    /// Use this to share the connection map with other handlers (e.g.,
    /// [`EphemeralHandler`]) that need to send messages to connected peers.
    ///
    /// [`EphemeralHandler`]: subduction_ephemeral::handler::EphemeralHandler
    #[allow(clippy::type_complexity)]
    pub fn connections(&self) -> Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>> {
        self.connections.clone()
    }

    /// Returns a shared reference to the per-peer send counter.
    ///
    /// Pass a clone to [`Subduction`] so that outgoing messages stamped
    /// by either `SyncHandler` or `Subduction` share the same monotonic
    /// counter per peer.
    ///
    /// [`Subduction`]: crate::subduction::Subduction
    pub const fn send_counter(&self) -> &PeerCounter {
        &self.send_counter
    }
}

// ---------------------------------------------------------------------------
// Handler implementation
// ---------------------------------------------------------------------------

#[future_form(
    Sendable where
        E::MinimizedTreeStore: Send + Sync,
        <E::MinimizedTreeStore as MinimizedTreeStore<Sendable>>::Error: Send,
        <E::MinimizedTreeStore as MinimizedTreeStore<Sendable>>::Generation: Send + Sync,
        E::Policy: Send + Sync,
        E::Spawner: Send + Sync + 'static,
        E::Storage: Send + Sync,
        E::FetchDisallowed: Send + 'static,
        E::PutDisallowed: Send + 'static,
        E::StorageError: Send + 'static,
        Conn: Connection<Sendable, SyncMessage> + PartialEq + Clone + Send + Sync + Debug + 'static,
        Conn::SendError: Send + 'static,
        Conn::RecvError: Send + 'static,
        Conn::DisconnectionError: Send + 'static,
        Metric: DepthMetric + Send + Sync,
        R: RemoteHeadsObserver + Send + Sync,
    Local where
        E::Spawner: 'static,
        Conn: Connection<Local, SyncMessage> + PartialEq + Clone + Debug + 'static,
        Metric: DepthMetric,
        R: RemoteHeadsObserver
)]
impl<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn,
    Metric,
    R,
> Handler<Async, Conn> for SyncHandler<Async, E, Conn, Metric, R>
{
    type Message = SyncMessage;
    type HandlerError = ListenError<Async, E::Storage, Conn, SyncMessage>;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<Conn, Async>,
        message: Self::Message,
    ) -> Async::Future<'a, Result<(), Self::HandlerError>> {
        Async::from_future(async move {
            // Ingest + storage run here, on the per-peer dispatch permit. The
            // subscription fan-out is spawned OFF the permit so a slow
            // subscriber backpressures a detached task instead of stalling
            // inbound dispatch for this peer.
            if let Some(fanout) = self.dispatch(conn, message).await? {
                self.spawner.spawn(Async::from_future(fanout.run()));
            }
            Ok(())
        })
    }

    fn on_peer_connect(&self, peer: PeerId) -> Async::Future<'_, ()> {
        // A new connection may come from a restarted process whose counter
        // started over; its old marks would drop its reports as stale.
        Async::from_future(async move { self.heads_notifier.remove_peer(peer).await })
    }

    fn on_peer_disconnect(&self, peer: PeerId) -> Async::Future<'_, ()> {
        // The send counter survives (see `PeerCounter`); notifier entries are
        // per-session.
        Async::from_future(async move { self.heads_notifier.remove_peer(peer).await })
    }
}

// ---------------------------------------------------------------------------
// RemoteHeadsNotifier implementation
// ---------------------------------------------------------------------------

#[future_form(
    Sendable where
        E::MinimizedTreeStore: Send + Sync,
        <E::MinimizedTreeStore as MinimizedTreeStore<Sendable>>::Error: Send,
        <E::MinimizedTreeStore as MinimizedTreeStore<Sendable>>::Generation: Send + Sync,
        E::Policy: Send + Sync,
        E::Spawner: Send + Sync + 'static,
        E::Storage: Send + Sync,
        E::FetchDisallowed: Send + 'static,
        E::PutDisallowed: Send + 'static,
        E::StorageError: Send + 'static,
        Conn: Connection<Sendable, SyncMessage> + PartialEq + Clone + Send + Sync + Debug + 'static,
        Conn::SendError: Send + 'static,
        Conn::RecvError: Send + 'static,
        Conn::DisconnectionError: Send + 'static,
        Metric: DepthMetric + Send + Sync,
        R: RemoteHeadsObserver + Send + Sync,
    Local where
        E::Spawner: 'static,
        Conn: Connection<Local, SyncMessage> + PartialEq + Clone + Debug + 'static,
        Metric: DepthMetric,
        R: RemoteHeadsObserver
)]
impl<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Metric: DepthMetric,
    R: RemoteHeadsObserver,
> RemoteHeadsNotifier<Async> for SyncHandler<Async, E, Conn, Metric, R>
{
    fn notify_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> Async::Future<'_, ()> {
        Async::from_future(async move { self.heads_notifier.notify(id, peer, heads).await })
    }
}

/// Deferred subscription fan-out for freshly-ingested commits or fragments,
/// whether pushed to us or returned to one of our own requests (then with no
/// ack to send).
///
/// Built on the ingest path but **run off it**: [`SyncHandler`]'s `handle`
/// spawns [`run`](FanOut::run) via the handler's [`Spawn`], so a slow
/// subscriber backpressures a detached task instead of holding the per-peer
/// dispatch permit. Per-peer send counters are stamped in order *before* the
/// spawn; `run` only performs the wire sends.
#[allow(clippy::type_complexity)]
struct FanOut<Conn, Async>
where
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Async: FutureForm,
{
    /// `HeadsUpdate` ack to the originating peer (1.5-RTT second half).
    /// `None` when the trigger was a response to our own request.
    ack: Option<(Authenticated<Conn, Async>, SyncMessage)>,
    /// Per-subscriber pushes, send counters already stamped in order.
    pushes: Vec<(Authenticated<Conn, Async>, SyncMessage)>,
}

impl<Conn, Async> FanOut<Conn, Async>
where
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Async: FutureForm,
{
    /// Ack the originating peer, then fan the update out to subscribers
    /// concurrently. A send failure is logged, not acted on; the dead transport
    /// is torn down by the listen loop's canonical path. A slow or absent peer
    /// just misses the live push and reconciles via batch sync.
    async fn run(self) {
        if let Some((ack_conn, ack_msg)) = &self.ack
            && let Err(e) = ack_conn.send(ack_msg).await
        {
            tracing::warn!(peer = %ack_conn.peer_id(), error = %e, "peer disconnected while sending HeadsUpdate");
        }

        let results = futures::future::join_all(
            self.pushes
                .iter()
                .map(|(conn, msg)| async move { (conn, conn.send(msg).await) }),
        )
        .await;

        #[cfg(feature = "metrics")]
        let mut pushed: u64 = 0;
        #[cfg(feature = "metrics")]
        let mut failed: u64 = 0;
        for (conn, result) in results {
            match result {
                Ok(()) => {
                    #[cfg(feature = "metrics")]
                    {
                        pushed += 1;
                    }
                }
                Err(e) => {
                    tracing::warn!(peer = %conn.peer_id(), error = %e, "peer disconnected");
                    #[cfg(feature = "metrics")]
                    {
                        failed += 1;
                    }
                }
            }
        }

        #[cfg(feature = "metrics")]
        crate::metrics::subscription_pushes(pushed, failed);
    }
}

// ---------------------------------------------------------------------------
// Dispatch + recv_* methods (self-contained copies from Subduction)
// ---------------------------------------------------------------------------

impl<
    Async: FutureForm,
    E: HasMinimizedTreeStore<Async> + HasStoragePolicy<Async> + HasSpawner<Async> + HasStorage<Async>,
    Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'static,
    Metric: DepthMetric,
    R: RemoteHeadsObserver,
> SyncHandler<Async, E, Conn, Metric, R>
{
    #[allow(clippy::too_many_lines)]
    async fn dispatch(
        &self,
        conn: &Authenticated<Conn, Async>,
        message: SyncMessage,
    ) -> Result<Option<FanOut<Conn, Async>>, ListenError<Async, E::Storage, Conn, SyncMessage>>
    {
        let from = conn.peer_id();

        let span = tracing::debug_span!(
            "dispatch",
            peer = %from,
            msg = message.variant_name(),
            tree = ?message.sedimentree_id(),
            req = ?message.request_id(),
        );

        #[cfg(feature = "metrics")]
        crate::metrics::message_dispatched(message.variant_name());

        #[cfg(feature = "metrics")]
        let _timer = crate::metrics::DispatchTimer::new(message.variant_name());

        self.dispatch_inner(from, message, conn)
            .instrument(span)
            .await
    }

    /// Inner dispatch body, run inside the per-message correlation span.
    async fn dispatch_inner(
        &self,
        from: PeerId,
        message: SyncMessage,
        conn: &Authenticated<Conn, Async>,
    ) -> Result<Option<FanOut<Conn, Async>>, ListenError<Async, E::Storage, Conn, SyncMessage>>
    {
        // Note: remote heads arrive via three paths:
        //
        // 1. `responder_heads` in `BatchSyncResponse` — handled by
        //    `Subduction::sync_with_all_peers` via `RemoteHeadsNotifier`.
        //
        // 2. `sender_heads` on subscription-push `LooseCommit`/`Fragment`
        //    messages — reported by `recv_commit` / `recv_fragment` after
        //    verification, authorization, and storage.
        //
        // 3. `HeadsUpdate` messages (post-ingestion ack from the 1.5 RTT
        //    second half) — handled here in dispatch.
        let fanout = match message {
            SyncMessage::LooseCommit {
                id,
                commit,
                blob,
                sender_heads,
            } => {
                self.recv_commit(&from, id, &commit, blob, sender_heads, conn)
                    .await?
            }
            SyncMessage::Fragment {
                id,
                fragment,
                blob,
                sender_heads,
            } => {
                self.recv_fragment(&from, id, &fragment, blob, sender_heads, conn)
                    .await?
            }
            SyncMessage::BatchSyncRequest(BatchSyncRequest {
                id,
                fingerprint_summary,
                req_id,
                subscribe,
            }) => {
                #[cfg(feature = "metrics")]
                crate::metrics::batch_sync_request();

                if subscribe {
                    self.add_subscription(from, id).await;
                    tracing::debug!(peer = %from, tree = ?id, "added subscription");
                }

                self.recv_batch_sync_request(id, &fingerprint_summary, req_id, conn)
                    .await?;
                None
            }
            SyncMessage::BatchSyncResponse(BatchSyncResponse { id, result, .. }) => {
                #[cfg(feature = "metrics")]
                crate::metrics::batch_sync_response();

                match result {
                    SyncResult::Ok(diff) => self.recv_batch_sync_response(&from, id, diff).await?,
                    SyncResult::NotFound => {
                        tracing::debug!(peer = %from, tree = ?id, "peer reports sedimentree not found");
                        None
                    }
                    SyncResult::Unauthorized => {
                        tracing::debug!(peer = %from, tree = ?id, "peer reports we are unauthorized for sedimentree");
                        None
                    }
                }
            }
            SyncMessage::RemoveSubscriptions(crate::connection::message::RemoveSubscriptions {
                ids,
            }) => {
                self.remove_subscriptions(from, &ids).await;
                tracing::debug!(peer = %from, trees = ?ids, "removed subscriptions");
                None
            }
            SyncMessage::DataRequestRejected(crate::connection::message::DataRequestRejected {
                id,
            }) => {
                tracing::debug!(peer = %from, tree = ?id, "peer rejected our data request");
                None
            }
            SyncMessage::HeadsUpdate { id, heads } => {
                tracing::debug!(peer = %from, tree = ?id, heads = heads.heads.len(), "peer reports heads");
                self.heads_notifier.notify(id, from, heads).await;
                None
            }
        };

        Ok(fanout)
    }

    // -----------------------------------------------------------------------
    // recv_* methods
    // -----------------------------------------------------------------------

    async fn recv_commit(
        &self,
        from: &PeerId,
        id: SedimentreeId,
        signed_commit: &Signed<LooseCommit>,
        blob: Blob,
        sender_heads: RemoteHeads,
        conn: &Authenticated<Conn, Async>,
    ) -> Result<Option<FanOut<Conn, Async>>, IoError<Async, E::Storage, Conn, SyncMessage>> {
        let verified = match signed_commit.try_verify() {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(peer = %from, error = %e, "commit signature verification failed");
                #[cfg(feature = "metrics")]
                crate::metrics::sync_verify_failure("commit");
                return Ok(None);
            }
        };

        let author = verified.verified_author();
        tracing::debug!(
            digest = ?Digest::hash(verified.payload()),
            tree = ?id,
            peer = %from,
            author = ?author,
            "receiving commit"
        );

        let putter = match self.storage.get_putter(*from, author, id).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(
                    peer = %from,
                    author = ?author,
                    tree = ?id,
                    error = %e,
                    "policy rejected commit"
                );
                return Ok(None);
            }
        };

        let signed_for_wire = verified.signed().clone();

        // Reject like the signature and policy paths above: a mismatched
        // blob is a defective message, not a broken transport. `Err` would
        // tear down the connection and put the client in a
        // reconnect-and-resend loop.
        let verified_meta = match VerifiedMeta::new(verified, blob.clone()) {
            Ok(vm) => vm,
            Err(e) => {
                tracing::warn!(
                    peer = %from,
                    author = ?author,
                    tree = ?id,
                    error = %e,
                    "blob mismatch"
                );
                #[cfg(feature = "metrics")]
                crate::metrics::sync_verify_failure("commit_blob");
                return Ok(None);
            }
        };

        let was_new = self
            .insert_commit_locally(&putter, verified_meta)
            .await
            .map_err(IoError::from)?;

        // Report heads only after the commit is verified, authorized, and
        // stored. Other paths are weaker: `HeadsUpdate` reports without an
        // authorization check, and `responder_heads` before ingest.
        self.heads_notifier.notify(id, *from, sender_heads).await;

        let fanout = if was_new {
            let heads = self.heads_for(id).await;

            // Ack the originating peer; stamp per-subscriber counters in order
            // now (before the spawn), then defer the wire sends to `FanOut`.
            let ack_msg = SyncMessage::HeadsUpdate {
                id,
                heads: RemoteHeads {
                    counter: self.send_counter.next(*from).await,
                    heads: heads.clone(),
                },
            };

            let conns = self.get_authorized_subscriber_conns(id, from).await;
            let pushes = self
                .build_loose_commit_pushes(id, &signed_for_wire, &blob, &heads, conns)
                .await;

            Some(FanOut {
                ack: Some((conn.clone(), ack_msg)),
                pushes,
            })
        } else {
            None
        };

        Ok(fanout)
    }

    /// Build the per-subscriber `LooseCommit` pushes, stamping each peer's send
    /// counter in order (per-peer counter order must be preserved). The wire
    /// sends happen later, off the dispatch permit, in [`FanOut::run`].
    async fn build_loose_commit_pushes(
        &self,
        id: SedimentreeId,
        commit: &Signed<LooseCommit>,
        blob: &Blob,
        heads: &[CommitId],
        conns: Vec<Authenticated<Conn, Async>>,
    ) -> Vec<(Authenticated<Conn, Async>, SyncMessage)> {
        let mut pushes = Vec::with_capacity(conns.len());
        for conn in conns {
            let peer_id = conn.peer_id();
            let msg = SyncMessage::LooseCommit {
                id,
                commit: commit.clone(),
                blob: blob.clone(),
                sender_heads: RemoteHeads {
                    counter: self.send_counter.next(peer_id).await,
                    heads: heads.to_vec(),
                },
            };
            pushes.push((conn, msg));
        }
        pushes
    }

    /// Build the per-subscriber `Fragment` pushes. See
    /// [`build_loose_commit_pushes`](Self::build_loose_commit_pushes).
    async fn build_fragment_pushes(
        &self,
        id: SedimentreeId,
        fragment: &Signed<Fragment>,
        blob: &Blob,
        heads: &[CommitId],
        conns: Vec<Authenticated<Conn, Async>>,
    ) -> Vec<(Authenticated<Conn, Async>, SyncMessage)> {
        let mut pushes = Vec::with_capacity(conns.len());
        for conn in conns {
            let peer_id = conn.peer_id();
            let msg = SyncMessage::Fragment {
                id,
                fragment: fragment.clone(),
                blob: blob.clone(),
                sender_heads: RemoteHeads {
                    counter: self.send_counter.next(peer_id).await,
                    heads: heads.to_vec(),
                },
            };
            pushes.push((conn, msg));
        }
        pushes
    }

    async fn recv_fragment(
        &self,
        from: &PeerId,
        id: SedimentreeId,
        signed_fragment: &Signed<Fragment>,
        blob: Blob,
        sender_heads: RemoteHeads,
        conn: &Authenticated<Conn, Async>,
    ) -> Result<Option<FanOut<Conn, Async>>, IoError<Async, E::Storage, Conn, SyncMessage>> {
        let verified = match signed_fragment.try_verify() {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(peer = %from, error = %e, "fragment signature verification failed");
                #[cfg(feature = "metrics")]
                crate::metrics::sync_verify_failure("fragment");
                return Ok(None);
            }
        };

        let author = verified.verified_author();
        tracing::debug!(
            digest = ?Digest::hash(verified.payload()),
            tree = ?id,
            peer = %from,
            author = ?author,
            "receiving fragment"
        );

        let putter = match self.storage.get_putter(*from, author, id).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(
                    peer = %from,
                    author = ?author,
                    tree = ?id,
                    error = %e,
                    "policy rejected fragment"
                );
                return Ok(None);
            }
        };

        let signed_for_wire = verified.signed().clone();

        // Reject without disconnecting; see `recv_commit`.
        let verified_meta = match VerifiedMeta::new(verified, blob.clone()) {
            Ok(vm) => vm,
            Err(e) => {
                tracing::warn!(
                    peer = %from,
                    author = ?author,
                    tree = ?id,
                    error = %e,
                    "blob mismatch"
                );
                #[cfg(feature = "metrics")]
                crate::metrics::sync_verify_failure("fragment_blob");
                return Ok(None);
            }
        };

        let was_new = self
            .insert_fragment_locally(&putter, verified_meta)
            .await
            .map_err(IoError::from)?;

        // Heads reported after verification and storage; see `recv_commit`.
        self.heads_notifier.notify(id, *from, sender_heads).await;

        let fanout = if was_new {
            let heads = self.heads_for(id).await;

            let ack_msg = SyncMessage::HeadsUpdate {
                id,
                heads: RemoteHeads {
                    counter: self.send_counter.next(*from).await,
                    heads: heads.clone(),
                },
            };

            let conns = self.get_authorized_subscriber_conns(id, from).await;
            let pushes = self
                .build_fragment_pushes(id, &signed_for_wire, &blob, &heads, conns)
                .await;

            Some(FanOut {
                ack: Some((conn.clone(), ack_msg)),
                pushes,
            })
        } else {
            None
        };

        Ok(fanout)
    }

    #[allow(clippy::too_many_lines)]
    async fn recv_batch_sync_request(
        &self,
        id: SedimentreeId,
        their_fingerprints: &FingerprintSummary,
        req_id: RequestId,
        conn: &Authenticated<Conn, Async>,
    ) -> Result<(), ListenError<Async, E::Storage, Conn, SyncMessage>> {
        let peer_id = conn.peer_id();
        tracing::info!(peer = %peer_id, tree = ?id, "recv_batch_sync_request");
        #[cfg(feature = "metrics")]
        self.requestor_tally.record(peer_id).await;

        let fetcher = match self.storage.get_fetcher(peer_id, id).await {
            Ok(f) => f,
            Err(e) => {
                tracing::debug!(
                    %peer_id,
                    ?id,
                    error = %e,
                    "policy rejected fetch request"
                );
                let msg: SyncMessage = BatchSyncResponse {
                    id,
                    req_id,
                    result: SyncResult::Unauthorized,
                    responder_heads: RemoteHeads::default(),
                }
                .into();
                if let Err(e) = conn.send(&msg).await {
                    tracing::info!(
                        peer = %conn.peer_id(),
                        error = %e,
                        "peer disconnected while sending unauthorized response"
                    );
                }
                return Ok(());
            }
        };

        tracing::debug!(
            tree = ?id,
            req = ?req_id,
            commit_fps = their_fingerprints.commit_fingerprints().len(),
            fragment_fps = their_fingerprints.fragment_fingerprints().len(),
            "received batch sync request"
        );

        // Fast path: diff against the resident minimized tree (recording an
        // LRU touch), then fetch only the items the peer is actually missing
        // as targeted point reads. For a cache-resident tree this avoids a
        // full commit+fragment storage scan. The cached tree holds payload
        // metadata only, so the wire data (signed bytes + blobs) still comes
        // from storage — but only for the (typically small) local-only set.
        //
        // Coherence note: writes persist to storage *before* updating the
        // resident tree, so a commit that is durable but not yet cached is
        // omitted from this response. That brief lag is benign — the next
        // sync round picks it up, and the protocol tolerates stale views.
        // Every attempt looks the tree up first, so a tree another reader
        // populated while this one was scanning storage is used, not rescanned.
        let mut counted_miss = false;
        let source = loop {
            let seen = match fetcher
                .coordination()
                .lookup(&self.minimized_tree_store)
                .await
            {
                Resident::Hit(mut tree) => {
                    tree.ensure_minimized(&self.depth_metric);
                    let diff = ResponderDiff::new(&tree, their_fingerprints, &self.depth_metric);
                    // Release the store entry before any storage await.
                    drop(tree);
                    break Source::Resident(diff);
                }
                Resident::Miss(seen) => seen,
            };

            if !counted_miss {
                counted_miss = true;
                #[cfg(feature = "metrics")]
                crate::metrics::sedimentree_cache_miss();
            }
            let read = fetcher
                .coordination()
                .prepare_cache_read(&self.minimized_tree_store, seen)
                .await;
            // Slow path (cache miss): full storage scan, which also warms
            // the cache so subsequent requests for this tree take the
            // fast path.
            // Cache miss warms the whole tree, so load both tables at once.
            // redb allows concurrent readers (MVCC), so the two scans overlap
            // on the blocking pool instead of running back-to-back.
            let (verified_commits, verified_fragments) =
                futures::future::try_join(fetcher.load_loose_commits(), fetcher.load_fragments())
                    .await
                    .map_err(IoError::Storage)?;

            // Byzantine duplicates (multiple payloads per id) resolve
            // first-loaded-wins — the same policy for commits and
            // fragments, in both the crossover and slow paths.
            let mut commit_by_id: Map<CommitId, VerifiedMeta<LooseCommit>> = Map::new();
            for vm in verified_commits {
                commit_by_id.entry(vm.payload().head()).or_insert(vm);
            }
            let mut fragment_by_id: Map<CommitId, VerifiedMeta<Fragment>> = Map::new();
            for vm in verified_fragments {
                fragment_by_id.entry(vm.payload().head()).or_insert(vm);
            }

            // Build the resident tree from the data we just loaded
            // (reusing the fetcher reads above — no second storage
            // round-trip).
            let loose_commits: Vec<_> = commit_by_id
                .values()
                .map(|vm| vm.payload().clone())
                .collect();
            let fragments: Vec<_> = fragment_by_id
                .values()
                .map(|vm| vm.payload().clone())
                .collect();

            // Only populate the store when there is actual stored
            // data.
            //
            // Caching an empty tree for a never-stored id would make a
            // later `get_or_hydrate(id)` return `Some(empty)` instead of
            // `None`, corrupting the exists-vs-nonexistent contract
            // eviction relies on — and would let any authorized peer
            // pollute the cache by requesting arbitrary ids
            // (`get_fetcher` gates on policy, not existence). When there
            // is no data we diff against an ephemeral empty tree and
            // cache nothing; the response correctly advertises no local
            // items.
            //
            // The built tree is already minimal, so it is wrapped clean.
            let loaded = if loose_commits.is_empty() && fragments.is_empty() {
                None
            } else {
                // Minimize inside the wrapper, so it records which commits
                // the stored fragments subsume.
                let mut built =
                    MinimizedSedimentree::loaded(Sedimentree::new(fragments, loose_commits));
                built.ensure_minimized(&self.depth_metric);
                Some(built)
            };
            let Some(adopted) = read
                .populate(loaded, &mut |tree: &mut MinimizedSedimentree| tree.clone())
                .await
            else {
                // A write overlapped the scan. Look the tree up again: if
                // another reader populated it meanwhile, use that instead
                // of scanning storage once more.
                crate::spawn::yield_once().await;
                continue;
            };
            let mut sedimentree = adopted.unwrap_or_default();

            // The wire diff requires the minimal form. The built tree is
            // already minimal, so this is a dirty-flag check.
            sedimentree.ensure_minimized(&self.depth_metric);
            let diff = ResponderDiff::new(&sedimentree, their_fingerprints, &self.depth_metric);

            let commits = diff
                .local_commit_ids
                .iter()
                .filter_map(|commit_id| commit_by_id.get(commit_id))
                .map(|vm| (vm.signed().clone(), vm.blob().clone()))
                .collect();
            let fragments = diff
                .local_fragment_ids
                .iter()
                .filter_map(|fragment_id| fragment_by_id.get(fragment_id))
                .map(|vm| (vm.signed().clone(), vm.blob().clone()))
                .collect();

            break Source::Scanned(diff, commits, fragments);
        };

        let (diff, their_missing_commits, their_missing_fragments) = match source {
            Source::Scanned(diff, commits, fragments) => (diff, commits, fragments),
            Source::Resident(diff) => {
                #[cfg(feature = "metrics")]
                crate::metrics::sedimentree_cache_hit();

                let missing = diff.local_commit_ids.len() + diff.local_fragment_ids.len();
                let crossover =
                    (diff.total_items / SCAN_FRACTION_DENOMINATOR).max(SCAN_CROSSOVER_FLOOR);
                if missing > crossover {
                    // Cold-clone-sized diff (e.g. a fresh peer with an empty
                    // fingerprint summary): one bulk scan beats N point-read
                    // round-trips. The cache stays authoritative for the diff
                    // itself; the scan only supplies the wire payloads.
                    let wanted_commits: Set<CommitId> =
                        diff.local_commit_ids.iter().copied().collect();
                    let wanted_fragments: Set<CommitId> =
                        diff.local_fragment_ids.iter().copied().collect();

                    // Each table is scanned only when the diff actually wants
                    // something from it — a commit-only tree shouldn't pay a
                    // fragments scan (a directory walk on the fs backend).
                    let mut commit_by_id: Map<CommitId, VerifiedMeta<LooseCommit>> = Map::new();
                    if !wanted_commits.is_empty() {
                        for vm in fetcher
                            .load_loose_commits()
                            .await
                            .map_err(IoError::Storage)?
                        {
                            let head = vm.payload().head();
                            if wanted_commits.contains(&head) {
                                commit_by_id.entry(head).or_insert(vm);
                            }
                        }
                    }

                    let mut fragment_by_id: Map<CommitId, VerifiedMeta<Fragment>> = Map::new();
                    if !wanted_fragments.is_empty() {
                        for vm in fetcher.load_fragments().await.map_err(IoError::Storage)? {
                            let head = vm.payload().head();
                            if wanted_fragments.contains(&head) {
                                fragment_by_id.entry(head).or_insert(vm);
                            }
                        }
                    }

                    let commits = commit_by_id
                        .into_values()
                        .map(|vm| {
                            let (signed, _, blob) = vm.into_full_parts();
                            (signed, blob)
                        })
                        .collect();
                    let fragments = fragment_by_id
                        .into_values()
                        .map(|vm| {
                            let (signed, _, blob) = vm.into_full_parts();
                            (signed, blob)
                        })
                        .collect();

                    (diff, commits, fragments)
                } else {
                    // Incremental sync: targeted point reads, run concurrently
                    // in bounded chunks so a single request can't monopolize
                    // the blocking pool.
                    let mut commits = Vec::with_capacity(diff.local_commit_ids.len());
                    for chunk in diff.local_commit_ids.chunks(POINT_READ_CHUNK) {
                        let results = futures::future::join_all(
                            chunk
                                .iter()
                                .map(|commit_id| fetcher.load_loose_commit(*commit_id)),
                        )
                        .await;

                        for (commit_id, result) in chunk.iter().zip(results) {
                            if let Some(verified) = result.map_err(IoError::Storage)? {
                                let (signed, _, blob) = verified.into_full_parts();
                                commits.push((signed, blob));
                            } else {
                                // Cache-ahead-of-storage window: the resident
                                // tree claims an item storage no longer holds
                                // (e.g. a racing delete). The item is silently
                                // omitted — the next sync round self-corrects —
                                // but the condition should be observable.
                                tracing::debug!(
                                    tree = ?id,
                                    ?commit_id,
                                    "cached commit missing from storage; omitting from sync response"
                                );
                            }
                        }
                    }

                    let mut fragments = Vec::with_capacity(diff.local_fragment_ids.len());
                    for chunk in diff.local_fragment_ids.chunks(POINT_READ_CHUNK) {
                        let results = futures::future::join_all(
                            chunk
                                .iter()
                                .map(|fragment_id| fetcher.load_fragment(*fragment_id)),
                        )
                        .await;

                        for (fragment_id, result) in chunk.iter().zip(results) {
                            if let Some(verified) = result.map_err(IoError::Storage)? {
                                let (signed, _, blob) = verified.into_full_parts();
                                fragments.push((signed, blob));
                            } else {
                                // Same cache-ahead-of-storage window as the
                                // commit loop above.
                                tracing::debug!(
                                    tree = ?id,
                                    ?fragment_id,
                                    "cached fragment missing from storage; omitting from sync response"
                                );
                            }
                        }
                    }

                    (diff, commits, fragments)
                }
            }
        };

        // The requestor offered commits we dropped under a fragment. It
        // could not tell they were covered, because it lacks the loose
        // commit for the head of that range. Send it, so the requestor can
        // tie those commits to the fragment and prune them.
        let mut their_missing_commits: Vec<(Signed<LooseCommit>, Blob)> = their_missing_commits;
        for head in &diff.missing_range_heads {
            if diff.local_commit_ids.contains(head) {
                continue;
            }
            if let Some(verified) = fetcher
                .load_loose_commit(*head)
                .await
                .map_err(IoError::Storage)?
            {
                let (signed, _, blob) = verified.into_full_parts();
                their_missing_commits.push((signed, blob));
            }
        }

        let ResponderDiff {
            heads,
            requesting_commit_fingerprints,
            requesting_fragment_fingerprints,
            ..
        } = diff;

        let responder_heads = RemoteHeads {
            counter: self.send_counter.next(conn.peer_id()).await,
            heads,
        };

        tracing::info!(
            peer = %peer_id,
            tree = ?id,
            req = ?req_id,
            missing_commits = their_missing_commits.len(),
            missing_fragments = their_missing_fragments.len(),
            requesting_commits = requesting_commit_fingerprints.len(),
            requesting_fragments = requesting_fragment_fingerprints.len(),
            "sending batch sync response"
        );

        let sync_diff = SyncDiff {
            missing_commits: their_missing_commits,
            missing_fragments: their_missing_fragments,
            requesting: RequestedData {
                commit_fingerprints: requesting_commit_fingerprints,
                fragment_fingerprints: requesting_fragment_fingerprints,
            },
        };

        let msg: SyncMessage = BatchSyncResponse {
            id,
            req_id,
            result: SyncResult::Ok(sync_diff),
            responder_heads,
        }
        .into();
        if let Err(e) = conn.send(&msg).await {
            tracing::warn!(peer = %conn.peer_id(), error = %e, "peer disconnected");
        }

        Ok(())
    }

    /// Ingest a response to one of our own requests, then push whatever was
    /// new to our subscribers (excluding the responder). No ack is owed.
    async fn recv_batch_sync_response(
        &self,
        from: &PeerId,
        id: SedimentreeId,
        diff: SyncDiff,
    ) -> Result<Option<FanOut<Conn, Async>>, IoError<Async, E::Storage, Conn, SyncMessage>> {
        let ingested = ingest::recv_batch_sync_response(
            &self.minimized_tree_store,
            &self.storage,
            &self.depth_metric,
            from,
            id,
            diff,
        )
        .await?;
        self.minimize_tree(id).await;
        if ingested.is_empty() {
            return Ok(None);
        }
        let conns = self.get_authorized_subscriber_conns(id, from).await;
        if conns.is_empty() {
            return Ok(None);
        }

        let heads = self.heads_for(id).await;
        let pushes = peers::build_pushes(id, &heads, &self.send_counter, &conns, &ingested).await;
        Ok(Some(FanOut { ack: None, pushes }))
    }

    // -----------------------------------------------------------------------
    // Delegating helpers — logic lives in `ingest` and `peers` modules
    // -----------------------------------------------------------------------

    async fn insert_commit_locally(
        &self,
        putter: &Putter<Async, E::Storage>,
        verified_meta: VerifiedMeta<LooseCommit>,
    ) -> Result<bool, MutationError<E::StorageError>> {
        ingest::insert_commit_locally(&self.minimized_tree_store, putter, verified_meta).await
    }

    async fn insert_fragment_locally(
        &self,
        putter: &Putter<Async, E::Storage>,
        verified_meta: VerifiedMeta<Fragment>,
    ) -> Result<bool, MutationError<E::StorageError>> {
        ingest::insert_fragment_locally(
            &self.minimized_tree_store,
            &self.depth_metric,
            putter,
            verified_meta,
        )
        .await
    }

    async fn minimize_tree(&self, id: SedimentreeId) {
        ingest::minimize_tree(&self.minimized_tree_store, &self.depth_metric, id).await;
    }

    /// Compute the current heads for a sedimentree (without a counter).
    ///
    /// Routes through [`ingest::heads_or_hydrate`] so an evicted (or
    /// never-resident) tree reports its real heads from storage rather than
    /// empty, while a resident hit computes heads in place — no tree clone and
    /// a single dirty-gated minimize. A nonexistent tree (or a storage error)
    /// yields empty heads (best-effort; the heads field is advisory).
    async fn heads_for(&self, id: SedimentreeId) -> Vec<CommitId> {
        match ingest::heads_or_hydrate(
            &self.minimized_tree_store,
            &self.storage,
            &self.depth_metric,
            id,
        )
        .await
        {
            Ok(heads) => heads.unwrap_or_default(),
            Err(e) => {
                tracing::warn!(tree = ?id, error = %e, "heads_for: hydration failed");
                Vec::new()
            }
        }
    }

    async fn add_subscription(&self, peer_id: PeerId, sedimentree_id: SedimentreeId) {
        peers::add_subscription(&self.subscriptions, peer_id, sedimentree_id).await;
        #[cfg(feature = "metrics")]
        crate::metrics::set_subscribed_sedimentrees(self.subscriptions.lock().await.len());
    }

    async fn remove_subscriptions(&self, peer_id: PeerId, ids: &[SedimentreeId]) {
        let mut subscriptions = self.subscriptions.lock().await;
        for id in ids {
            if let Some(peer_set) = subscriptions.get_mut(id) {
                peer_set.remove(&peer_id);
                if peer_set.is_empty() {
                    subscriptions.remove(id);
                }
            }
        }
        #[cfg(feature = "metrics")]
        crate::metrics::set_subscribed_sedimentrees(subscriptions.len());
    }

    async fn get_authorized_subscriber_conns(
        &self,
        sedimentree_id: SedimentreeId,
        exclude_peer: &PeerId,
    ) -> Vec<Authenticated<Conn, Async>> {
        peers::get_authorized_subscriber_conns(
            &self.subscriptions,
            &self.storage,
            &self.connections,
            sedimentree_id,
            exclude_peer,
        )
        .await
    }
}

/// Number of responder fast-path point reads issued concurrently per
/// batch. Bounds blocking-pool pressure from a single request while still
/// overlapping storage round-trips for peers missing many items.
const POINT_READ_CHUNK: usize = 32;

/// Scan-fallback fraction denominator: the responder fast path switches
/// from point reads to one bulk scan when the requestor is missing more
/// than `total_items / 4` of the tree.
///
/// A cold clone (fresh peer, empty fingerprint summary) of a *popular* —
/// therefore cache-resident — tree would otherwise hit the point-read path
/// with the entire tree as its missing set: thousands of storage
/// round-trips where one bulk scan does the same work.
///
/// The crossover is a *fraction* of tree size, not a constant, because the
/// two costs scale differently: a bulk scan grows with the whole tree, a
/// point-read pass with the missing set. Benchmarking put the break-even
/// between roughly a quarter and a third of tree size; `1/4` sits at the
/// conservative edge, favouring point reads.
const SCAN_FRACTION_DENOMINATOR: usize = 4;

/// Absolute floor for the scan fallback: below this many missing items,
/// point reads are always used regardless of the fraction rule (a scan of
/// a tiny tree and a handful of point reads are both trivial; the floor
/// keeps micro-diffs on the zero-scan path).
const SCAN_CROSSOVER_FLOOR: usize = 32;

/// Where a batch sync response's diff came from: the resident tree, whose
/// payloads still need reading from storage, or a full storage scan that
/// already holds them.
enum Source {
    Resident(ResponderDiff),
    Scanned(
        ResponderDiff,
        Vec<(Signed<LooseCommit>, Blob)>,
        Vec<(Signed<Fragment>, Blob)>,
    ),
}

/// The responder-side wire diff, copied out to owned values.
///
/// [`Sedimentree::diff_remote_fingerprints`] returns a
/// [`FingerprintDiff`](sedimentree_core::sedimentree::FingerprintDiff) that
/// *borrows* from the tree, which cannot outlive the store entry checked out
/// by `lookup` (dropped before any storage await). This type
/// extracts everything `recv_batch_sync_request` needs as owned data: the
/// ids to fetch from storage, the fingerprints to echo back, and the heads.
struct ResponderDiff {
    /// Total items (loose commits + fragments) in the minimal tree, used
    /// by the point-read/bulk-scan crossover.
    total_items: usize,

    /// The responder's heads, read off the minimal tree.
    heads: Vec<CommitId>,

    /// Ids of commits we hold that the requestor is missing.
    local_commit_ids: Vec<CommitId>,

    /// Ids of fragments we hold that the requestor is missing.
    local_fragment_ids: Vec<CommitId>,

    /// Requestor commit fingerprints we don't recognize (echoed back so the
    /// requestor can reverse-lookup and send the data).
    requesting_commit_fingerprints: Vec<Fingerprint<CommitId>>,

    /// Requestor fragment fingerprints we don't recognize (echoed back).
    requesting_fragment_fingerprints: Vec<Fingerprint<CommitId>>,

    /// Heads of the ranges holding commits the requestor offered and we
    /// had dropped under a fragment: loose commits the requestor lacks.
    missing_range_heads: Vec<CommitId>,
}

impl ResponderDiff {
    /// Diff `minimal` against the requestor's fingerprint summary.
    ///
    /// `minimal` must already be in minimal form (the wire diff and
    /// `heads_assuming_minimal` both rely on it).
    fn new<M: DepthMetric>(
        tree: &MinimizedSedimentree,
        their_fingerprints: &FingerprintSummary,
        depth_metric: &M,
    ) -> Self {
        let minimal = tree.tree();
        let mut diff =
            minimal.diff_remote_fingerprints_with_depth(their_fingerprints, depth_metric);

        // Offered commits we dropped under a fragment are not missing here:
        // do not ask for them. What the requestor is missing is the loose
        // commit for the head of their range, unless it lists that head
        // as a commit without also holding the fragment held here under
        // that head (a fragment head is listed among the commits either
        // way). A peer holding some other fragment under the head is taken
        // to hold the loose commit; it is sent the fragment held here, and
        // its next sync settles it.
        let seed = their_fingerprints.seed();
        let (dropped, mut missing_range_heads) =
            tree.match_subsumed(seed, &diff.remote_only_commit_fingerprints);
        diff.remote_only_commit_fingerprints
            .retain(|fingerprint| !dropped.contains(fingerprint));
        missing_range_heads.retain(|head| {
            !their_fingerprints
                .commit_fingerprints()
                .contains(&Fingerprint::new(seed, head))
                || minimal.fragment(*head).is_some_and(|fragment| {
                    their_fingerprints
                        .fragment_fingerprints()
                        .contains(&fragment.fingerprint(seed, depth_metric))
                })
        });

        Self {
            total_items: minimal.loose_commits().count() + minimal.fragments().count(),
            heads: minimal.heads_assuming_minimal(),
            local_commit_ids: diff.local_only_commits.iter().map(|(id, _)| **id).collect(),
            local_fragment_ids: diff
                .local_only_fragments
                .iter()
                .map(|(id, _)| **id)
                .collect(),
            requesting_commit_fingerprints: diff.remote_only_commit_fingerprints,
            requesting_fragment_fingerprints: diff.remote_only_fragment_fingerprints,
            missing_range_heads,
        }
    }
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use sedimentree_core::id::SedimentreeId;

    use super::FanOut;
    use crate::{
        connection::{message::DataRequestRejected, test_utils::FailingSendMockConnection},
        metrics::names,
        peer::id::PeerId,
    };

    /// Pins which `FanOut::run` arm feeds which `outcome` of
    /// `subscription_pushes_total` — a swapped classification would corrupt
    /// the dead-connection push signal while every render-level test still
    /// passes.
    #[test]
    fn fan_out_counts_push_outcomes_by_arm() {
        // Asymmetric counts (2 ok, 1 failed) so a swapped classification
        // cannot pass by symmetry.
        let ok_a = FailingSendMockConnection::with_peer_id_failing(PeerId::new([1u8; 32]), false)
            .authenticated();
        let ok_b = FailingSendMockConnection::with_peer_id_failing(PeerId::new([2u8; 32]), false)
            .authenticated();
        let failing_conn =
            FailingSendMockConnection::with_peer_id_failing(PeerId::new([3u8; 32]), true)
                .authenticated();
        let ack_conn =
            FailingSendMockConnection::with_peer_id_failing(PeerId::new([4u8; 32]), false)
                .authenticated();

        let msg =
            crate::connection::message::SyncMessage::DataRequestRejected(DataRequestRejected {
                id: SedimentreeId::new([0u8; 32]),
            });
        let fan_out = FanOut {
            ack: Some((ack_conn, msg.clone())),
            pushes: vec![
                (ok_a, msg.clone()),
                (ok_b, msg.clone()),
                (failing_conn, msg),
            ],
        };

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            futures::executor::block_on(fan_out.run());
        });

        let mut ok_count = None;
        let mut failed_count = None;
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            let (_, key) = key.into_parts();
            if key.name() != names::SUBSCRIPTION_PUSHES_TOTAL {
                continue;
            }
            let outcome = key
                .labels()
                .find(|label| label.key() == "outcome")
                .map(|label| label.value().to_owned());
            match (outcome.as_deref(), value) {
                (Some("ok"), DebugValue::Counter(n)) => ok_count = Some(n),
                (Some("failed"), DebugValue::Counter(n)) => failed_count = Some(n),
                _ => {}
            }
        }

        assert_eq!(ok_count, Some(2), "two successful pushes must count as ok");
        assert_eq!(
            failed_count,
            Some(1),
            "one dead-connection push must count as failed"
        );
    }
}
