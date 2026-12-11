//! The main synchronization logic and bookkeeping for [`Sedimentree`].
//!
//! # API Guide
//!
//! ## Connection Management
//!
//! | Method | Description |
//! |--------|-------------|
//! | [`add_connection`] | Add a connection (active loaders sync their documents) |
//! | [`disconnect`] | Graceful connection shutdown |
//! | [`disconnect_all`] | Disconnect all connections |
//! | [`disconnect_from_peer`] | Disconnect all connections from a peer |
//!
//! ## Naming Conventions
//!
//! ### Getters: `get_*` vs `fetch_*`
//!
//! | Prefix | Behavior | Example |
//! |--------|----------|---------|
//! | `get_*` | Local only — returns data from storage/memory | [`get_blob`], [`get_blobs`], [`get_commits`] |
//! | `fetch_*` | Local first, network fallback if not found | [`fetch_blobs`] |
//!
//! ### Sync Methods
//!
//! |                        | 1 sedimentree      | all sedimentrees        |
//! |------------------------|--------------------|-------------------------|
//! | **1 peer**             | [`sync_with_peer`]      | [`full_sync_with_peer`]      |
//! | **all peers**          | [`sync_with_all_peers`] | [`full_sync_with_all_peers`] |
//!
//! ### Data Operations
//!
//! | Method | Description |
//! |--------|-------------|
//! | [`add_sedimentree`] | Add a sedimentree locally and broadcast to subscribers |
//! | [`add_commit`] | Add a commit locally and broadcast to subscribers |
//! | [`add_fragment`] | Add a fragment locally and broadcast to subscribers |
//! | [`remove_sedimentree`] | Remove a sedimentree and associated data |
//!
//! [`disconnect`]: Subduction::disconnect
//! [`disconnect_all`]: Subduction::disconnect_all
//! [`disconnect_from_peer`]: Subduction::disconnect_from_peer
//! [`add_connection`]: Subduction::add_connection
//! [`get_blob`]: Subduction::get_blob
//! [`get_blobs`]: Subduction::get_blobs
//! [`get_commits`]: Subduction::get_commits
//! [`fetch_blobs`]: Subduction::fetch_blobs
//! [`sync_with_peer`]: Subduction::sync_with_peer
//! [`sync_with_all_peers`]: Subduction::sync_with_all_peers
//! [`full_sync_with_peer`]: Subduction::full_sync_with_peer
//! [`full_sync_with_all_peers`]: Subduction::full_sync_with_all_peers
//! [`add_sedimentree`]: Subduction::add_sedimentree
//! [`add_commit`]: Subduction::add_commit
//! [`add_fragment`]: Subduction::add_fragment
//! [`remove_sedimentree`]: Subduction::remove_sedimentree

pub mod builder;
pub mod error;
pub mod fragment_batch_item;
pub mod listener_future;
mod multiplexer_map;
pub mod per_peer_sync;
pub mod request;

pub mod dispatch_completion;
pub(crate) mod ingest;
#[cfg(test)]
mod mutation;
pub(crate) mod peers;
mod snapshot;
mod watch_driver;
pub use peers::{SendPushes, upstream_peers};
use watch_driver::RoundOutcome;
pub(crate) mod spawn_guard;
pub mod upstream_fetch;

use crate::{
    authenticated::Authenticated,
    connection::{
        Connection,
        backoff::Backoff,
        id::ConnectionId,
        managed::{CallError, ManagedCall, ManagedConnection},
        manager::{Command, ConnectionManager, ManagerFuture, QueuedDispatch, RunManager},
        message::{
            BatchSyncRequest, DataRequestRejected, RequestedData, SyncDiff, SyncMessage,
            SyncResult, TryAsBatchSyncResponse, TryAsSubscribeRequest,
        },
        stats::{SendCount, SyncStats},
    },
    effects::{
        Effects, LocalEffects, SendableEffects, config::Config, policy::ConnectionDisallowed,
    },
    handler::Handler,
    handshake::audience::DiscoveryId,
    minimized_tree_store::MinimizedTreeStore,
    multiplexer::Multiplexer,
    nonce_cache::NonceCache,
    peer::{counter::PeerCounter, id::PeerId},
    policy::{connection::ConnectionPolicy, storage::StoragePolicy},
    remote_heads::{RemoteHeads, RemoteHeadsNotifier},
    spawn::Spawn,
    storage::{
        fetcher::Fetcher,
        mutation::{MutationError, Request, SpawnWorker, Submission},
        powerbox::StoragePowerbox,
        putter::Putter,
        state::{StorageState, cache::Resident},
        traits::Storage,
    },
    timeout::{Timeout, call::CallTimeout},
    watch::WatchStream,
};
use alloc::{collections::BTreeSet, string::ToString, sync::Arc, vec::Vec};
use async_channel::{Sender, bounded};
use async_lock::{Mutex, SemaphoreGuardArc};
use core::{fmt::Debug, marker::PhantomData, time::Duration};
use dispatch_completion::{DispatchCompletion, DispatchOutcome};
use error::{
    AddConnectionError, IoError, ListenError, SendRequestedDataError, Unauthorized, WriteError,
};
use fragment_batch_item::FragmentBatchItem;
use future_form::{FutureForm, Local, Sendable, future_form};
use futures::{
    FutureExt, StreamExt,
    future::{Either, select, try_join_all},
    stream::{AbortHandle, AbortRegistration, Abortable, FuturesUnordered},
};
use listener_future::ListenerFuture;
use multiplexer_map::MultiplexerMap;
use nonempty::NonEmpty;
use per_peer_sync::PerPeerSync;
use request::FragmentRequested;
use sedimentree_core::{
    blob::{Blob, verified::VerifiedBlobMeta},
    codec::{decode::Decode, encode::Encode},
    collections::{
        Map, Set,
        nonempty_ext::{NonEmptyExt, RemoveResult},
    },
    crypto::{digest::Digest, fingerprint::FingerprintSeed},
    depth::{CountLeadingZeroBytes, Depth, DepthMetric},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::{FingerprintResolver, Sedimentree},
};
use spawn_guard::AbortOnDrop;
use subduction_crypto::{
    signed::Signed, signer::Signer, verified_author::VerifiedAuthor, verified_meta::VerifiedMeta,
};

/// Capacity of the `connection_closed` channel (closure notifications,
/// drained by the listen loop). Public so tests can couple to the real
/// capacity instead of a copied literal.
pub const CONNECTION_CLOSED_CHANNEL_CAPACITY: usize = 32;

/// The main synchronization manager for sedimentrees.
#[derive(Debug, Clone)]
#[allow(clippy::type_complexity)]
pub struct Subduction<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message>,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + Clone + 'static,
    Hdl: Handler<Async, Conn>,
    Metric: DepthMetric = CountLeadingZeroBytes,
> {
    handler: Arc<Hdl>,
    signer: E::Signer,
    discovery_id: Option<DiscoveryId>,

    timer: E::Timer,
    depth_metric: Metric,
    minimized_tree_store: E::MinimizedTreeStore,
    storage: StoragePowerbox<E::Storage, E::Policy, Async>,

    /// Active connections, keyed by peer ID.
    ///
    /// Lock ordering: outer lock relative to
    /// [`multiplexers`](Self::multiplexers) and
    /// [`outgoing_subscriptions`](Self::outgoing_subscriptions) — always
    /// take `connections` first. [`register_connection`] and the teardown
    /// paths mutate connections + multiplexers (and clear stale claims)
    /// under one `connections` critical section so those invariants are
    /// never observed half-applied.
    ///
    /// [`register_connection`]: Self::register_connection
    connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>>,

    /// Broadcast wakeups for active loaders to reconcile connection generations.
    connections_changed: Arc<event_listener::Event>,

    /// Per-connection multiplexers for request-response correlation.
    ///
    /// Keyed by peer ID, with one [`Multiplexer`] per connection. Used by
    /// [`sync_with_peer`](Self::sync_with_peer) to make roundtrip calls
    /// and by the listen loop to route [`BatchSyncResponse`] messages.
    ///
    /// Lock ordering: inner lock relative to
    /// [`connections`](Self::connections). Read paths that need only this
    /// lock (response routing, mux lookup) may take it alone; paths that
    /// also need `connections` must take `connections` first.
    multiplexers: Arc<Mutex<MultiplexerMap<Conn, Async>>>,

    /// Default per-call deadline for roundtrip calls (`BatchSyncRequest` →
    /// `BatchSyncResponse`) when a caller passes `timeout: None`. This is
    /// caller-side policy applied over a cancel-safe wait; the multiplexer
    /// holds no clock. See [`DEFAULT_ROUNDTRIP_TIMEOUT`](crate::multiplexer::DEFAULT_ROUNDTRIP_TIMEOUT).
    default_roundtrip_timeout: Duration,

    subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>>,
    nonce_tracker: Arc<NonceCache>,

    /// Backoff state per connection, keyed by [`ConnectionId`].
    reconnect_backoff: Arc<Mutex<Map<ConnectionId, Backoff>>>,

    /// Outgoing-subscription claims: the sedimentrees this node has (or is
    /// establishing) an upstream subscription to via each peer. Doubles as
    /// the dedup/claim map for concurrent propagation.
    ///
    /// See [`propagate_subscription`](Self::propagate_subscription) for the
    /// claim lifecycle.
    outgoing_subscriptions: Arc<Mutex<Map<PeerId, Set<SedimentreeId>>>>,

    /// Upstream fetches in flight for locally missing documents, shared by
    /// concurrent inbound subscribes. See
    /// [`hold_for_upstream_fetch`](Self::hold_for_upstream_fetch).
    in_flight_fetches: Arc<upstream_fetch::InFlightFetches>,

    /// Shared monotonic counter for outgoing messages, per peer.
    ///
    /// Shared with all handlers so that every message to a given peer
    /// draws from the same monotonic sequence regardless of which handler
    /// produced it.
    send_counter: PeerCounter,

    manager_channel: Sender<Command<Authenticated<Conn, Async>>>,
    msg_queue: async_channel::Receiver<QueuedDispatch<Authenticated<Conn, Async>, Hdl::Message>>,
    response_queue: async_channel::Receiver<(Authenticated<Conn, Async>, Hdl::Message)>,
    connection_closed: async_channel::Receiver<(ConnectionId, Authenticated<Conn, Async>)>,

    abort_manager_handle: AbortHandle,
    abort_listener_handle: AbortHandle,

    /// Runtime spawner, retained so post-construction operations (the
    /// per-document cold-start fan-out) can spawn onto the worker pool.
    /// On `Sendable` this is `tokio::spawn`; on `Local`, `spawn_local`.
    spawner: E::Spawner,

    _phantom: core::marker::PhantomData<&'a Async>,
}

impl<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message>
        + NodeTasks<
            'a,
            Config<Store, Policy, Sign, Timer, Sp, Trees>,
            Conn,
            Hdl::Message,
            Hdl,
            Metric,
        > + 'static,
    Store: Storage<Async>,
    Policy: ConnectionPolicy<Async> + StoragePolicy<Async>,
    Sign: Signer<Async>,
    Timer: Timeout<Async> + Clone + 'static,
    Sp: Spawn<Async> + Clone + Send + Sync + 'static,
    Trees: MinimizedTreeStore<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + 'a,
    Hdl: Handler<Async, Conn> + RemoteHeadsNotifier<Async>,
    Metric: DepthMetric,
> Subduction<'a, Async, Config<Store, Policy, Sign, Timer, Sp, Trees>, Conn, Hdl, Metric>
where
    'a: 'static,
    Hdl::Message: From<SyncMessage>,
    Hdl::HandlerError: Into<ListenError<Async, Store, Conn, Hdl::Message>>,
    ManagedConnection<Conn, Async, Timer>: ManagedCall<
            Async,
            Hdl::Message,
            SendError = <Conn as Connection<Async, Hdl::Message>>::SendError,
        >,
{
    /// Initialize a new `Subduction` instance.
    ///
    /// The caller constructs all shared state (the minimized tree store, `connections`,
    /// `subscriptions`, `storage`) and the `handler`
    /// externally, then passes them in. This lets the handler hold its own
    /// `Arc` clones of whatever shared state it needs.
    ///
    /// For the standard sync protocol, pass a [`SyncHandler`] constructed
    /// from the same `Arc`s. Create the powerbox with
    /// [`StorageTasks::storage_powerbox`], using this node's tree store and spawner.
    /// Use a fresh powerbox for each node; clones are for sharing with its handlers.
    /// Backends and errors need `'static` for node-owned mutation tasks.
    ///
    /// # Example
    ///
    /// ```ignore
    /// type Cfg = Config<MemoryStorage, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn>;
    ///
    /// let minimized_tree_store = MemoryMinimizedTreeStore::new();
    /// let connections = Arc::new(Mutex::new(Map::new()));
    /// let subscriptions = Arc::new(Mutex::new(Map::new()));
    /// let storage = <Sendable as StorageTasks<MemoryStorage, OpenPolicy, MemoryMinimizedTreeStore>>::storage_powerbox(
    ///     MemoryStorage::new(), Arc::new(OpenPolicy), minimized_tree_store.clone(), spawner.clone(),
    /// );
    ///
    /// // A handler only fixes some of the effects slots, so name its type.
    /// type Hdl = SyncHandler<Sendable, Cfg, MyConnection, CountLeadingZeroBytes>;
    ///
    /// let handler: Arc<Hdl> = Arc::new(SyncHandler::new(
    ///     minimized_tree_store.clone(),
    ///     connections.clone(),
    ///     subscriptions.clone(),
    ///     storage.clone(),
    ///     depth_metric.clone(),
    ///     spawner.clone(),
    /// ));
    ///
    /// let (sd, listener, manager) = Subduction::new(
    ///     handler,
    ///     discovery_id,
    ///     signer,
    ///     minimized_tree_store,
    ///     connections,
    ///     subscriptions,
    ///     storage,
    ///     PeerCounter::default(),
    ///     NonceCache::default(),
    ///     timer,
    ///     DEFAULT_ROUNDTRIP_TIMEOUT,
    ///     depth_metric,
    ///     spawner,
    /// );
    /// ```
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    pub fn new(
        handler: Arc<Hdl>,
        discovery_id: Option<DiscoveryId>,
        signer: Sign,
        minimized_tree_store: Trees,
        connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>>,
        subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>>,
        storage: StoragePowerbox<Store, Policy, Async>,
        send_counter: PeerCounter,
        nonce_cache: NonceCache,
        timer: Timer,
        default_roundtrip_timeout: Duration,
        depth_metric: Metric,
        spawner: Sp,
    ) -> (Arc<Self>, ListenerFuture<'a, Async>, ManagerFuture<Async>) {
        Self::with_effects(
            handler,
            discovery_id,
            signer,
            minimized_tree_store,
            connections,
            subscriptions,
            storage,
            send_counter,
            nonce_cache,
            timer,
            default_roundtrip_timeout,
            depth_metric,
            spawner,
        )
    }
}

impl<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message> + 'static,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + 'a,
    Hdl: Handler<Async, Conn> + RemoteHeadsNotifier<Async>,
    Metric: DepthMetric,
> Subduction<'a, Async, E, Conn, Hdl, Metric>
where
    Hdl::Message: From<SyncMessage>,
    Hdl::HandlerError: Into<ListenError<Async, E::Storage, Conn, Hdl::Message>>,
    ManagedConnection<Conn, Async, E::Timer>: ManagedCall<
            Async,
            Hdl::Message,
            SendError = <Conn as Connection<Async, Hdl::Message>>::SendError,
        >,
{
    /// Initialize a node whose [`Effects`] type is named explicitly.
    ///
    /// [`new`](Self::new) covers the stock [`Config`]. Use this for an
    /// [`Effects`] implementation of your own. The effects type can't be
    /// inferred from the components, so name the node type:
    ///
    /// ```ignore
    /// type Node = Subduction<'static, Sendable, ServerEffects, MyConnection, MyHandler>;
    ///
    /// let (sd, listener, manager) = Node::with_effects(handler, discovery_id, signer, /* ... */);
    /// ```
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    pub fn with_effects(
        handler: Arc<Hdl>,
        discovery_id: Option<DiscoveryId>,
        signer: E::Signer,
        minimized_tree_store: E::MinimizedTreeStore,
        connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>>,
        subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>>,
        storage: StoragePowerbox<E::Storage, E::Policy, Async>,
        send_counter: PeerCounter,
        nonce_cache: NonceCache,
        timer: E::Timer,
        default_roundtrip_timeout: Duration,
        depth_metric: Metric,
        spawner: E::Spawner,
    ) -> (Arc<Self>, ListenerFuture<'a, Async>, ManagerFuture<Async>)
    where
        Async: NodeTasks<'a, E, Conn, Hdl::Message, Hdl, Metric>,
        'a: 'static,
    {
        tracing::info!("initializing Subduction instance");

        let (manager_sender, manager_receiver) = bounded(256);
        let (queue_sender, queue_receiver) = async_channel::bounded(4096);
        let (response_sender, response_receiver) = async_channel::bounded(8192);
        let (closed_sender, closed_receiver) =
            async_channel::bounded(CONNECTION_CLOSED_CHANNEL_CAPACITY);
        let stored_spawner = spawner.clone();
        let manager =
            ConnectionManager::<Async, Authenticated<Conn, Async>, Hdl::Message, E::Spawner>::new(
                spawner,
                manager_receiver,
                queue_sender,
                response_sender,
                |msg: &Hdl::Message| msg.try_as_batch_sync_response().is_some(),
                closed_sender,
            );

        let (abort_manager_handle, abort_manager_reg) = AbortHandle::new_pair();
        let (abort_listener_handle, abort_listener_reg) = AbortHandle::new_pair();

        let sd = Arc::new(Self {
            handler,
            discovery_id,
            signer,
            timer,
            default_roundtrip_timeout,
            depth_metric,
            minimized_tree_store,
            connections,
            connections_changed: Arc::new(event_listener::Event::new()),
            multiplexers: Arc::new(Mutex::new(MultiplexerMap::new())),
            subscriptions,
            storage,
            nonce_tracker: Arc::new(nonce_cache),
            reconnect_backoff: Arc::new(Mutex::new(Map::new())),
            outgoing_subscriptions: Arc::new(Mutex::new(Map::new())),
            in_flight_fetches: Arc::default(),
            send_counter,
            manager_channel: manager_sender,
            msg_queue: queue_receiver,
            response_queue: response_receiver,
            connection_closed: closed_receiver,
            abort_manager_handle,
            abort_listener_handle,
            spawner: stored_spawner,
            _phantom: PhantomData,
        });

        let manager_fut = manager.run();
        let abortable_manager = Abortable::new(manager_fut, abort_manager_reg);

        (
            sd.clone(),
            ListenerFuture::<'a, Async>::new(Async::start_listener(sd, abort_listener_reg)),
            ManagerFuture::new(abortable_manager),
        )
    }

    /// Get the configured discovery ID for this instance.
    ///
    /// Returns the discovery ID this server advertises, or `None` if not set.
    #[must_use]
    pub const fn discovery_id(&self) -> Option<DiscoveryId> {
        self.discovery_id
    }

    /// Get a reference to the signer.
    ///
    /// Use this for signing handshake challenges/responses.
    #[must_use]
    pub const fn signer(&self) -> &E::Signer {
        &self.signer
    }

    /// Get this instance's peer ID (derived from the signer's verifying key).
    #[must_use]
    pub fn peer_id(&self) -> PeerId {
        PeerId::from(self.signer.verifying_key())
    }

    /// Returns a reference to the nonce cache for replay protection.
    #[must_use]
    pub fn nonce_cache(&self) -> &NonceCache {
        &self.nonce_tracker
    }

    /// Compute the [`Depth`] of a commit identifier under this node's
    /// [`DepthMetric`].
    ///
    /// Useful when callers (e.g., language bindings) need the per-commit
    /// boundary check — `commit_depth(id).is_boundary()` — without
    /// reimplementing the metric outside of Rust.
    #[must_use]
    pub fn commit_depth(&self, commit_id: CommitId) -> Depth {
        self.depth_metric.to_depth(commit_id)
    }

    /// Get a connection to a peer, if one exists.
    ///
    /// Returns the first available connection to the peer. Use this to get a
    /// connection once and reuse it for multiple operations, avoiding repeated
    /// lock acquisition on the connections map.
    pub async fn get_connection(&self, peer_id: &PeerId) -> Option<Authenticated<Conn, Async>> {
        self.connections
            .lock()
            .await
            .get(peer_id)
            .map(|ne| ne.head.clone())
    }

    /***********************
     * RECONNECTION SUPPORT *
     ***********************/

    /// Get the backoff state for a connection, creating default state if needed.
    ///
    /// Returns the delay for the next reconnect attempt.
    pub async fn get_reconnect_delay(&self, conn_id: ConnectionId) -> Duration {
        let mut backoffs = self.reconnect_backoff.lock().await;
        let backoff = backoffs.entry(conn_id).or_default();
        backoff.next_delay()
    }

    /// Get the outgoing-subscription claims held toward a peer: the
    /// sedimentrees this node has (or is establishing) an upstream
    /// subscription to via that peer.
    ///
    /// Observability accessor (used by integration tests). See
    /// [`propagate_subscription`] for the claim lifecycle.
    ///
    /// [`propagate_subscription`]: Self::propagate_subscription
    pub async fn get_peer_subscriptions(&self, peer_id: PeerId) -> Set<SedimentreeId> {
        self.outgoing_subscriptions
            .lock()
            .await
            .get(&peer_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Get the peers subscribed to a sedimentree on this node: the inbound
    /// side of [`get_peer_subscriptions`](Self::get_peer_subscriptions).
    ///
    /// This is the raw subscription set; the push path additionally filters
    /// it through [`StoragePolicy::filter_authorized_fetch`]. Observability
    /// accessor (used by integration tests).
    ///
    /// [`StoragePolicy::filter_authorized_fetch`]: crate::policy::storage::StoragePolicy::filter_authorized_fetch
    pub async fn get_subscribers(&self, sedimentree_id: SedimentreeId) -> Set<PeerId> {
        self.subscriptions
            .lock()
            .await
            .get(&sedimentree_id)
            .cloned()
            .unwrap_or_default()
    }

    /// Called after a successful reconnection to re-add the connection.
    ///
    /// This re-registers the connection with the manager using the same [`ConnectionId`].
    ///
    /// # Warning: ordering against the old reader's closure event
    ///
    /// Callers must ensure the old connection's closure event has been
    /// drained (or that the reconnected `conn` compares unequal to the
    /// stale entry) before calling. Otherwise registration dedupes against
    /// the stale entry while `ReAdd` spawns a fresh reader, and the pending
    /// closure event later removes the map entry out from under it.
    /// Closing this race needs closure events that carry reader identity
    /// (upstream follow-up).
    ///
    /// # Errors
    ///
    /// Returns an error if the manager channel is closed. On failure, any
    /// registration performed by this call is rolled back.
    pub async fn on_reconnect_success(
        &self,
        conn_id: ConnectionId,
        conn: Authenticated<Conn, Async>,
    ) -> Result<(), ()> {
        tracing::info!(
            %conn_id,
            peer_id = %conn.peer_id(),
            "reconnection successful"
        );

        // Register before the manager handoff, rolling back on failure —
        // same discipline as `add_connection`; see `register_connection`.
        let peer_id = conn.peer_id();
        let inserted = self.register_connection(&conn).await;

        // Even when `register_connection` deduplicated this against a stale
        // equal entry: a successful redial is a new session, and the remote
        // may have restarted (see `add_connection`).
        self.handler.on_peer_connect(peer_id).await;

        #[cfg(feature = "metrics")]
        if inserted {
            crate::metrics::connection_opened();
        }
        self.refresh_connection_gauge().await;

        if self
            .manager_channel
            .send(Command::ReAdd(conn_id, conn.clone(), peer_id))
            .await
            .is_err()
        {
            if inserted {
                self.remove_connection(&conn).await;
            }
            return Err(());
        }

        Ok(())
    }

    /// Reset backoff state after a connection has been healthy for a period.
    ///
    /// Should be called after the connection has been stable (e.g., 10 seconds).
    pub async fn reset_backoff(&self, conn_id: ConnectionId) {
        if let Some(backoff) = self.reconnect_backoff.lock().await.get_mut(&conn_id) {
            backoff.reset();
            tracing::debug!(%conn_id, "backoff reset after healthy period");
        }
    }

    /// Called after a fatal reconnection failure to clean up state.
    ///
    /// Removes the backoff state for this connection.
    pub async fn on_reconnect_failed(&self, conn_id: ConnectionId) {
        tracing::warn!(%conn_id, "reconnection failed (fatal), cleaning up state");
        self.reconnect_backoff.lock().await.remove(&conn_id);
    }

    /// Record an established outgoing-subscription claim toward a peer.
    ///
    /// Called internally when `sync_with_peer` establishes a subscription
    /// (`subscribe: true`). See
    /// [`propagate_subscription`](Self::propagate_subscription) for the
    /// claim lifecycle.
    async fn track_outgoing_subscription(&self, peer_id: PeerId, sedimentree_id: SedimentreeId) {
        self.outgoing_subscriptions
            .lock()
            .await
            .entry(peer_id)
            .or_default()
            .insert(sedimentree_id);
    }

    /***************
     * CONNECTIONS *
     ***************/

    /// Gracefully shut down the manager and listener loops by closing
    /// the channels they read from. Unlike [`Drop`] (which aborts mid-
    /// await), the listener drains its outstanding spawned `Handler::handle`
    /// dispatch tasks before exiting. Idempotent.
    pub fn shutdown(&self) {
        self.storage.state.close();
        self.manager_channel.close();
        self.msg_queue.close();
    }

    /// Gracefully shut down a specific connection.
    ///
    /// # Errors
    ///
    /// * Returns `Conn::DisconnectionError` if disconnect fails or it occurs ungracefully.
    pub async fn disconnect(
        &self,
        conn: &Authenticated<Conn, Async>,
    ) -> Result<bool, Conn::DisconnectionError> {
        if self.unregister_connection(conn, None).await.is_none() {
            return Ok(false);
        }
        conn.disconnect().await.map(|()| true)
    }

    /// Gracefully disconnect from all connections.
    ///
    /// # Errors
    ///
    /// * Returns [`Conn::DisconnectionError`] if disconnect fails or it occurs ungracefully.
    pub async fn disconnect_all(&self) -> Result<(), Conn::DisconnectionError> {
        // Drain connections and muxes in one `connections` critical
        // section (outer before inner), then clean up off the lock as
        // `teardown_peer` does, in bulk.
        let (all_conns, removed_muxes): (Vec<Authenticated<Conn, Async>>, Vec<Arc<Multiplexer>>) = {
            let mut guard = self.connections.lock().await;
            let (conns, muxes) = {
                let mut multiplexers = self.multiplexers.lock().await;
                let conns = core::mem::take(&mut *guard)
                    .into_values()
                    .flat_map(NonEmpty::into_iter)
                    .collect();
                (conns, multiplexers.detach_all())
            };
            // Clear here so that we don't erase new connections established
            // whilst we're draining old connections.
            self.subscriptions.lock().await.clear();
            self.outgoing_subscriptions.lock().await.clear();
            self.connections_changed.notify(usize::MAX);
            (conns, muxes)
        };

        let peers_torn_down: Set<PeerId> = all_conns.iter().map(Authenticated::peer_id).collect();

        Self::cancel_detached_muxes(removed_muxes).await;
        // Send counters survive on purpose; see `PeerCounter`.

        // Proactive teardown is still a disconnect; see `teardown_peer`. Skip
        // a peer that reconnected while we were draining.
        for peer_id in peers_torn_down {
            let reconnected = self.connections.lock().await.contains_key(&peer_id);
            if !reconnected {
                self.handler.on_peer_disconnect(peer_id).await;
            }
        }

        #[cfg(feature = "metrics")]
        for _ in &all_conns {
            crate::metrics::connection_closed();
        }
        self.refresh_connection_gauge().await;

        try_join_all(
            all_conns
                .into_iter()
                .map(|conn| async move { conn.disconnect().await }),
        )
        .await?;

        Ok(())
    }

    /// Gracefully disconnect from all connections to a given peer ID.
    ///
    /// # Returns
    ///
    /// * `Ok(true)` if at least one connection was found and disconnected.
    /// * `Ok(false)` if no connections to the given peer ID were found.
    ///
    /// # Errors
    ///
    /// * Returns `Conn::DisconnectionError` if disconnect fails or it occurs ungracefully.
    pub async fn disconnect_from_peer(
        &self,
        peer_id: &PeerId,
    ) -> Result<bool, Conn::DisconnectionError> {
        // Remove the peer's connections and detach its muxes in one
        // `connections` critical section (outer before inner) so a
        // concurrent reconnect can't be clobbered.
        let removed = {
            let mut connections = self.connections.lock().await;
            let mut multiplexers = self.multiplexers.lock().await;
            connections.remove(peer_id).map(|conns| {
                let muxes = multiplexers.detach_peer(peer_id);
                self.connections_changed.notify(usize::MAX);
                (conns, muxes)
            })
        };

        if let Some((conns, muxes)) = removed {
            // Removing every connection is by definition removing the last.
            self.teardown_peer(peer_id, muxes, conns.len()).await;
            self.refresh_connection_gauge().await;

            for conn in conns {
                if let Err(e) = conn.disconnect().await {
                    tracing::error!(peer = %peer_id, error = %e, "failed to disconnect connection");
                    return Err(e);
                }
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Add a connection to tracking.
    ///
    /// Active [`load_and_watch`](Self::load_and_watch) streams sync their documents
    /// on new connections. To sync other documents after adding, call
    /// [`full_sync_with_peer`](Self::full_sync_with_peer).
    ///
    /// # Returns
    ///
    /// * `Ok(true)` if the connection is fresh (first for this peer or new connection).
    /// * `Ok(false)` if the exact connection was already added.
    ///
    /// # Errors
    ///
    /// * Returns `ConnectionDisallowed` if the connection is not allowed by the policy.
    pub async fn add_connection(
        &self,
        conn: Authenticated<Conn, Async>,
    ) -> Result<bool, AddConnectionError<ConnectionDisallowed<Async, E>>> {
        let peer_id = conn.peer_id();
        tracing::info!(peer = %peer_id, "adding connection from peer");

        self.storage
            .policy()
            .authorize_connect(peer_id)
            .await
            .map_err(AddConnectionError::ConnectionDisallowed)?;

        if !self.register_connection(&conn).await {
            return Ok(false);
        }

        // Before the manager handoff, so no message on `conn` is dispatched
        // against state from the peer's previous session.
        self.handler.on_peer_connect(peer_id).await;

        #[cfg(feature = "metrics")]
        crate::metrics::connection_opened();
        self.refresh_connection_gauge().await;

        if self
            .manager_channel
            .send(Command::Add(conn.clone(), peer_id))
            .await
            .is_err()
        {
            // Without rollback the connection is tracked forever: closure
            // events come from the reader it will never get.
            self.remove_connection(&conn).await;
            return Err(AddConnectionError::SendToClosedChannel);
        }

        Ok(true)
    }

    /// Insert a connection and a fresh multiplexer for it, under one
    /// `connections` critical section (outer before inner) so the
    /// connection/mux invariant is never observed half-applied.
    ///
    /// Must complete *before* the manager handoff: closure events are
    /// emitted by the reader the manager spawns, and one arriving before
    /// the insert is consumed as a no-op, leaving the connection tracked
    /// forever with no reader. Callers roll back if the handoff fails.
    ///
    /// Returns `false` (without inserting) if this exact connection is
    /// already tracked.
    async fn register_connection(&self, conn: &Authenticated<Conn, Async>) -> bool {
        let peer_id = conn.peer_id();
        let mut connections = self.connections.lock().await;

        if connections
            .get(&peer_id)
            .is_some_and(|peer_conns| peer_conns.iter().any(|c| c == conn))
        {
            return false;
        }

        let newly_present = if let Some(peer_conns) = connections.get_mut(&peer_id) {
            peer_conns.push(conn.clone());
            false
        } else {
            connections.insert(peer_id, NonEmpty::new(conn.clone()));
            true
        };

        // While `connections` is held: the peer only becomes visible to
        // `propagate_subscription` when the guard drops, so a stale claim
        // cannot suppress a propagation for this arrival.
        if newly_present {
            self.clear_stale_outgoing_claims(&peer_id).await;
            peers::remove_peer_from_subscriptions(&self.subscriptions, peer_id).await;
        }

        let mux = Arc::new(Multiplexer::new(peer_id, self.default_roundtrip_timeout));
        self.multiplexers.lock().await.insert(conn.clone(), mux);
        self.connections_changed.notify(usize::MAX);

        true
    }

    /// Remove a failed connection and schedule its async disconnection.
    ///
    /// Returns `Some(true)` if this was the last connection for the peer,
    /// `Some(false)` if the peer still has connections,
    /// `None` if the connection wasn't found.
    ///
    /// Crate-internal: driven by the listen loop and broadcast-failure
    /// paths. Tests reach it via
    /// [`remove_connection_for_test`](Self::remove_connection_for_test).
    pub(crate) async fn remove_connection(
        &self,
        conn: &Authenticated<Conn, Async>,
    ) -> Option<bool> {
        self.unregister_connection(conn, Some(Async::disconnect_task(conn.clone())))
            .await
    }

    /// Remove the connection from tracking and schedule its async disconnection
    ///
    /// The important point here is that if the `cleanup` argument is `Some`
    /// then it will be spawned immediately after the connection and
    /// multiplexer are removed. This ensures that even if the
    /// `unregister_connection` task is cancelled, the cleanup
    /// (i.e. disconnection) will be scheduled.
    async fn unregister_connection(
        &self,
        conn: &Authenticated<Conn, Async>,
        cleanup: Option<Async::Future<'static, ()>>,
    ) -> Option<bool> {
        let peer_id = conn.peer_id();

        let (last, detached) = {
            let mut connections = self.connections.lock().await;
            // Acquire both locks before mutating either map. After removal,
            // there must be no suspension before the cleanup handoff.
            let mut multiplexers = self.multiplexers.lock().await;
            let last = match connections.remove(&peer_id)?.remove_item(conn) {
                RemoveResult::Removed(remaining) => {
                    connections.insert(peer_id, remaining);
                    false
                }
                RemoveResult::WasLast(_) => true,
                RemoveResult::NotFound(original) => {
                    connections.insert(peer_id, original);
                    return None;
                }
            };
            let detached = if last {
                multiplexers.detach_peer(&peer_id)
            } else {
                multiplexers.detach_connection(conn)
            };
            self.connections_changed.notify(usize::MAX);
            (last, detached)
        };

        // No map locks are held while spawning or polling transport cleanup.
        if let Some(cleanup) = cleanup {
            self.spawner.spawn(cleanup);
        }
        if last {
            self.teardown_peer(&peer_id, detached, 1).await;
        } else {
            Self::cancel_detached_muxes(detached).await;
            #[cfg(feature = "metrics")]
            crate::metrics::connection_closed();
        }
        self.refresh_connection_gauge().await;
        Some(last)
    }

    /// Test-only public access to the crate-internal
    /// [`remove_connection`](Self::remove_connection) teardown path, so
    /// integration tests can exercise it directly.
    #[cfg(any(feature = "test_utils", test))]
    pub async fn remove_connection_for_test(
        &self,
        conn: &Authenticated<Conn, Async>,
    ) -> Option<bool> {
        self.remove_connection(conn).await
    }

    /// Find the mux belonging to this physical connection, not another
    /// connection or replacement with the same peer identity.
    async fn mux_for_connection(
        &self,
        conn: &Authenticated<Conn, Async>,
    ) -> Option<Arc<Multiplexer>> {
        self.multiplexers.lock().await.get(conn)
    }

    /// Cancel the pending calls on a set of detached multiplexers.
    ///
    /// Resolves any awaiting `sync_with_*` callers with
    /// [`CallError::ResponseDropped`]
    /// immediately rather than letting them wait out the per-call timeout.
    /// Call this *after* the connections and mux-map locks have been released.
    /// The map's synchronous detach helpers only transfer ownership; closing
    /// the detached muxes is separate because it awaits their pending-call locks.
    async fn cancel_detached_muxes(muxes: Vec<Arc<Multiplexer>>) {
        for mux in muxes {
            mux.close().await;
        }
    }

    /// Invalidate outgoing-subscription claims from a previous connection
    /// era, on the peer's absent → present transition. The remote forgot
    /// our subscriptions when the old connection died; a surviving claim
    /// would suppress re-propagation, silently unsubscribing this node
    /// upstream. Clearing on arrival (not only teardown) survives skipped
    /// or interrupted teardowns.
    ///
    /// Callers must hold the `connections` guard that inserts the peer.
    /// The `connections → outgoing_subscriptions` nesting edge is acyclic.
    ///
    /// Two windows remain open (candidates for per-peer era tagging): a
    /// crash + reconnect before the old closure event drains never goes
    /// absent, and an in-flight `propagate_subscription` can re-insert a
    /// claim after the era was cleared.
    async fn clear_stale_outgoing_claims(&self, peer_id: &PeerId) {
        self.outgoing_subscriptions.lock().await.remove(peer_id);
    }

    /// Finish per-peer teardown after the peer's last connection is gone
    /// and its muxes have been detached under the connections and mux-map locks.
    ///
    /// Shared post-lock cleanup for [`disconnect`](Self::disconnect),
    /// [`disconnect_from_peer`](Self::disconnect_from_peer), and
    /// [`remove_connection`](Self::remove_connection); fires
    /// [`Handler::on_peer_disconnect`](crate::handler::Handler::on_peer_disconnect)
    /// and emits `conn_count` `connection_closed` metrics.
    /// [`disconnect_all`](Self::disconnect_all) does the same in bulk.
    async fn teardown_peer(
        &self,
        peer_id: &PeerId,
        muxes: Vec<Arc<Multiplexer>>,
        conn_count: usize,
    ) {
        Self::cancel_detached_muxes(muxes).await;
        let gone = {
            // It's possible that a new connection to the same peer was added
            // just before the caller called us, in that case we do nothing
            let connections = self.connections.lock().await;
            let gone = !connections.contains_key(peer_id);
            if gone {
                peers::remove_peer_from_subscriptions(&self.subscriptions, *peer_id).await;
                self.outgoing_subscriptions.lock().await.remove(peer_id);
            }
            gone
        };

        // The send counter is deliberately not cleared; see `PeerCounter`.

        // Every disconnect path ends here, so this is where handlers hear of
        // it. Skip a peer that reconnected meanwhile, and call after the lock,
        // since a handler may call back in.
        if gone {
            self.handler.on_peer_disconnect(*peer_id).await;
        }

        #[cfg(feature = "metrics")]
        for _ in 0..conn_count {
            crate::metrics::connection_closed();
        }

        #[cfg(not(feature = "metrics"))]
        let _ = conn_count;
    }

    /// Add a subscription for a peer to a sedimentree.
    pub(crate) async fn add_subscription(&self, peer_id: PeerId, sedimentree_id: SedimentreeId) {
        peers::add_subscription(&self.subscriptions, peer_id, sedimentree_id).await;
    }

    /// Get connections for subscribers authorized to receive updates for a sedimentree.
    ///
    /// This is used when forwarding updates: we only send to subscribers who have Pull access.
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

    /*********
     * BLOBS *
     *********/

    /// Get a blob from local storage by its digest.
    ///
    /// If the tree is in the cache and has a record with this blob digest,
    /// only that record is loaded. Otherwise, or if storage returns a
    /// different payload for that record's head, the stored loose commits
    /// are loaded with their blobs and searched, and then the fragments if no
    /// commit matches. That search also finds records that minimization
    /// removed. It does not load the tree into the cache.
    ///
    /// To look up many blobs of one tree, first load the tree into the
    /// cache, e.g., with [`get_commits`](Self::get_commits), so that each
    /// lookup loads one record.
    ///
    /// # Returns
    ///
    /// * `Ok(Some(blob))` if the blob was found locally.
    /// * `Ok(None)` if the blob was not found locally.
    ///
    /// # Errors
    ///
    /// * Returns `E::StorageError` if the storage backend encounters an error.
    pub async fn get_blob(
        &self,
        id: SedimentreeId,
        digest: Digest<Blob>,
    ) -> Result<Option<Blob>, E::StorageError> {
        tracing::debug!(?id, ?digest, "Looking for blob");
        let fetcher = self.storage.local_fetcher(id);
        if let Some(record) =
            ingest::lookup_resident_record(&self.minimized_tree_store, &fetcher, digest).await
            && let Some(blob) = ingest::load_record_blob(&fetcher, record, digest).await?
        {
            return Ok(Some(blob));
        }
        // Otherwise search every stored record.
        ingest::get_blob(&fetcher, digest).await
    }

    /// Read locally first, then sync and subscribe on every current and future
    /// connection authorized to fetch this document, including reconnects, for
    /// the lifetime of the stream. Authorization is checked before each outgoing
    /// sync request so denied peers receive neither the ID nor its inventory.
    /// Local replay and updates work without peers or a running network listener;
    /// network synchronization requires the listener. Missing data or peers do
    /// not end observation. `StorageChecked` marks a checked local view, not global
    /// synchronization. Cached contents may be partial or stale, so they do not
    /// skip peer work. Empty successful rounds also mark their peer as `Synced`.
    ///
    /// Opening schedules the local scan. Once it succeeds, peer rounds run even
    /// if the caller never polls the stream. Slow readers can miss intermediate
    /// peer states but not the ordering of accepted data before sync progress.
    /// The stream keeps the node alive. There is no concurrency cap or loading/
    /// peer deadline. Closing or dropping it cancels observation and scoped sync
    /// attempts, not admitted writes or established node-owned subscriptions.
    /// Shutdown or loss of mutation ownership terminates the stream.
    #[must_use]
    pub fn load_and_watch(self: &Arc<Self>, id: SedimentreeId) -> WatchStream
    where
        Async: NodeTasks<'a, E, Conn, Hdl::Message, Hdl, Metric>,
        'a: 'static,
    {
        Async::start_watch(self.clone(), id)
    }

    /// Get all blobs associated with a given sedimentree ID from local storage.
    ///
    /// # Returns
    ///
    /// * `Ok(Some(blobs))` if the relevant Sedimentree was found.
    /// * `Ok(None)` if the Sedimentree with the given ID does not exist.
    ///
    /// # Errors
    ///
    /// * Returns `E::StorageError` if the storage backend encounters an error.
    pub async fn get_blobs(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<NonEmpty<Blob>>, E::StorageError> {
        tracing::debug!(tree = ?id, "getting local blobs for sedimentree");

        // Read blobs straight from durable storage. Storage is the source of
        // truth, so we do not gate on minimized tree store residency (an evicted tree
        // must still return its blobs). `None` ⇔ storage holds nothing.
        let local_access = self.storage.local_fetcher(id);
        let mut results = Vec::new();

        // With compound storage, blobs are stored with their commits/fragments
        for verified in local_access.load_loose_commits().await? {
            results.push(verified.blob().clone());
        }

        for verified in local_access.load_fragments().await? {
            results.push(verified.blob().clone());
        }

        Ok(NonEmpty::from_vec(results))
    }

    /// Get blobs for a [`Sedimentree`].
    ///
    /// If none are found locally, it will attempt to fetch them from connected peers.
    ///
    /// # Returns
    ///
    /// * `Ok(Some(blobs))` if blobs were found locally or fetched from peers.
    /// * `Ok(None)` if no current candidate supplied usable data after a local miss.
    ///
    /// # Errors
    ///
    /// Returns a load error on deadline, node closure, or local processing failure.
    ///
    /// Query current peers concurrently only after a stable local miss. A peer
    /// must supply accepted data to trigger a reread. No subscriptions are made.
    pub async fn fetch_blobs(
        self: &Arc<Self>,
        id: SedimentreeId,
        timeout: CallTimeout,
    ) -> Result<Option<NonEmpty<Blob>>, IoError<Async, E::Storage, Conn, Hdl::Message>>
    where
        Async: NodeTasks<'a, E, Conn, Hdl::Message, Hdl, Metric>,
        'a: 'static,
    {
        use crate::watch::LoadError;
        let work = Async::finite_fetch(self, id);
        let fetch = async {
            if let Some(duration) = timeout.resolve(self.default_roundtrip_timeout) {
                self.timer
                    .timeout(duration, work)
                    .await
                    .map_err(|_| LoadError::TimedOut)?
            } else {
                work.await
            }
        };
        let closed = self.storage.state.wait_closed();
        futures::pin_mut!(closed, fetch);
        match select(closed, fetch).await {
            Either::Left(_) => Err(IoError::Load(LoadError::Closed)),
            Either::Right((result, _)) => result.map_err(IoError::Load),
        }
    }

    /// Remove a sedimentree locally and delete all associated data from storage.
    ///
    /// # Errors
    ///
    /// * [`IoError`] if a storage or network error occurs.
    pub async fn remove_sedimentree(
        &self,
        id: SedimentreeId,
    ) -> Result<(), IoError<Async, E::Storage, Conn, Hdl::Message>> {
        // Delete independently of residency. Invalidation and registration
        // removal belong to the owned mutation, not its cancellable waiter.
        self.storage
            .local_destroyer(id)
            .delete_tree()
            .await
            .map_err(IoError::from)?;

        Ok(())
    }

    /***********************
     * INCREMENTAL CHANGES *
     ***********************/

    /// Persist a new (incremental) commit locally — **no network**.
    ///
    /// The persistence half of [`add_commit`](Self::add_commit): constructs
    /// and signs the commit, inserts it into local storage and the
    /// in-memory tree, and re-minimizes. It never contacts peers, so it
    /// returns as soon as the write is durable. Propagate later via
    /// [`add_commit`](Self::add_commit) (which pushes the delta) or a sync.
    ///
    /// # Returns
    ///
    /// * `Ok(None)` if the commit is not on a fragment boundary.
    /// * `Ok(Some(FragmentRequested))` if the commit is on a [`Fragment`]
    ///   boundary — create the requested fragment and call
    ///   [`store_fragment`](Self::store_fragment) / [`add_fragment`](Self::add_fragment).
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a storage error occurs.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes.
    ///
    /// See [metadata validity](crate#metadata-validity) for validation errors.
    pub async fn store_commit(
        &self,
        id: SedimentreeId,
        head: CommitId,
        parents: BTreeSet<CommitId>,
        blob: Blob,
    ) -> Result<
        Option<FragmentRequested>,
        WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>,
    > {
        let putter = self.storage.local_putter(id);

        let verified_blob = VerifiedBlobMeta::new(blob);
        let verified_meta: VerifiedMeta<LooseCommit> =
            VerifiedMeta::seal::<Async, _>(&self.signer, (id, head, parents), verified_blob)
                .await?;
        let commit_head = verified_meta.payload().head();

        self.insert_commit_locally(&putter, verified_meta)
            .await
            .map_err(|e| WriteError::Io(IoError::from(e)))?;

        self.minimize_tree(id).await;

        let depth = self.depth_metric.to_depth(commit_head);
        Ok(depth
            .is_boundary()
            .then(|| FragmentRequested::new(commit_head, depth)))
    }

    /// Add a new (incremental) commit locally and push it to authorized
    /// subscribers.
    ///
    /// The commit is constructed internally from the provided parts, ensuring
    /// that the blob metadata is computed correctly from the blob.
    ///
    /// This is the store+propagate combinator for a single commit. The push
    /// is a best-effort `Connection::send` to peers subscribed to `id` that
    /// pass [`filter_authorized_fetch`]; it does not block on peer acks.
    /// Unsubscribed peers receive nothing, so for a new tree follow up with
    /// [`sync_with_all_peers`](Self::sync_with_all_peers)`(id, true, ..)`, as
    /// [`add_commits_batch`](Self::add_commits_batch) does. For a durable
    /// write with no propagation, use [`store_commit`](Self::store_commit).
    ///
    /// [`filter_authorized_fetch`]: crate::policy::storage::StoragePolicy::filter_authorized_fetch
    ///
    /// # Returns
    ///
    /// * `Ok(None)` if the commit is not on a fragment boundary.
    /// * `Ok(Some(FragmentRequested))` if the commit is on a [`Fragment`] boundary.
    ///   In this case, please call `add_fragment` after creating the requested fragment.
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] if a storage or network error occurs.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    ///
    /// See [metadata validity](crate#metadata-validity) for validation errors.
    pub async fn add_commit(
        &self,
        id: SedimentreeId,
        head: CommitId,
        parents: BTreeSet<CommitId>,
        blob: Blob,
    ) -> Result<
        Option<FragmentRequested>,
        WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>,
    > {
        let self_id = self.peer_id();
        let putter = self.storage.local_putter(id);

        let verified_blob = VerifiedBlobMeta::new(blob);
        let verified_meta: VerifiedMeta<LooseCommit> =
            VerifiedMeta::seal::<Async, _>(&self.signer, (id, head, parents), verified_blob)
                .await?;

        let commit_head = verified_meta.payload().head();
        tracing::debug!(commit = ?commit_head, tree = ?id, "adding commit to sedimentree");

        let signed_for_wire = verified_meta.signed().clone();
        let blob = verified_meta.blob().clone();

        self.insert_commit_locally(&putter, verified_meta)
            .await
            .map_err(|e| WriteError::Io(IoError::from(e)))?;

        self.minimize_tree(id).await;

        self.push_to_subscribers(
            id,
            &self_id,
            &ingest::Ingested::commit(signed_for_wire, blob),
        )
        .await;

        let mut maybe_requested_fragment = None;
        let depth = self.depth_metric.to_depth(commit_head);
        if depth.is_boundary() {
            maybe_requested_fragment = Some(FragmentRequested::new(commit_head, depth));
        }

        Ok(maybe_requested_fragment)
    }

    /// Persist a new (incremental) fragment locally — **no network**.
    ///
    /// The persistence half of [`add_fragment`](Self::add_fragment):
    /// constructs and signs the fragment, inserts it into local storage and
    /// the in-memory tree, and re-minimizes. It never contacts peers, so it
    /// returns as soon as the write is durable. Propagate later via
    /// [`add_fragment`](Self::add_fragment) or a sync.
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a storage error occurs.
    /// * [Metadata validation errors](crate#metadata-validity).
    pub async fn store_fragment(
        &self,
        id: SedimentreeId,
        head: CommitId,
        boundary: BTreeSet<CommitId>,
        checkpoints: &[CommitId],
        blob: Blob,
    ) -> Result<(), WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>> {
        let verified_blob = VerifiedBlobMeta::new(blob);
        let putter = self.storage.local_putter(id);

        let verified_meta: VerifiedMeta<Fragment> = VerifiedMeta::seal::<Async, _>(
            &self.signer,
            (id, head, boundary, checkpoints.to_vec()),
            verified_blob,
        )
        .await?;

        self.insert_fragment_locally(&putter, verified_meta)
            .await
            .map_err(|e| WriteError::Io(IoError::from(e)))?;

        self.minimize_tree(id).await;

        Ok(())
    }

    /// Add a new (incremental) fragment locally and push it to authorized
    /// subscribers.
    ///
    /// The fragment is constructed internally from the provided parts, ensuring
    /// that the blob metadata is computed correctly from the blob.
    ///
    /// This is the store+propagate combinator for a single fragment;
    /// propagation is a best-effort push (`Connection::send`) to peers that
    /// are subscribed to `id` *and* pass
    /// [`filter_authorized_fetch`](crate::policy::storage::StoragePolicy::filter_authorized_fetch),
    /// so it does not block on peer acks. Unsubscribed peers receive nothing;
    /// see [`add_commit`](Self::add_commit) for how a new tree first reaches
    /// peers. For a durable write with no propagation, use
    /// [`store_fragment`](Self::store_fragment).
    ///
    /// # Errors
    ///
    /// * [`IoError`] if a storage or network error occurs.
    /// * [Metadata validation errors](crate#metadata-validity).
    pub async fn add_fragment(
        &self,
        id: SedimentreeId,
        head: CommitId,
        boundary: BTreeSet<CommitId>,
        checkpoints: &[CommitId],
        blob: Blob,
    ) -> Result<(), WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>> {
        let verified_blob = VerifiedBlobMeta::new(blob);

        let self_id = self.peer_id();
        let putter = self.storage.local_putter(id);

        let verified_meta: VerifiedMeta<Fragment> = VerifiedMeta::seal::<Async, _>(
            &self.signer,
            (id, head, boundary, checkpoints.to_vec()),
            verified_blob,
        )
        .await?;
        let fragment_digest = Digest::hash(verified_meta.payload());

        tracing::debug!(digest = ?fragment_digest, tree = ?id, "adding fragment to sedimentree");
        let signed_for_wire = verified_meta.signed().clone();
        let blob = verified_meta.blob().clone();

        self.insert_fragment_locally(&putter, verified_meta)
            .await
            .map_err(|e| WriteError::Io(IoError::from(e)))?;

        self.minimize_tree(id).await;

        self.push_to_subscribers(
            id,
            &self_id,
            &ingest::Ingested::fragment(signed_for_wire, blob),
        )
        .await;

        Ok(())
    }

    /// Push `ingested` items for `id` to every subscriber that is authorized
    /// to fetch it, excluding `origin` (the peer the data came from, or this
    /// node for local writes). `SyncHandler` has the inbound equivalent; see
    /// `design/sync/subscriptions.md` § Push Invariant.
    ///
    /// Frames are built here (so per-peer send counters are stamped in
    /// order) and sent on a spawned task so a slow subscriber cannot stall
    /// the caller. Best effort: a failed send is logged and the connection is
    /// left in place; the read loop tears it down when the transport closes.
    pub(crate) async fn push_to_subscribers(
        &self,
        id: SedimentreeId,
        origin: &PeerId,
        ingested: &ingest::Ingested,
    ) {
        if ingested.is_empty() {
            return;
        }
        let conns = self.get_authorized_subscriber_conns(id, origin).await;
        if conns.is_empty() {
            return;
        }

        // On a heads read failure push with empty heads rather than drop the
        // data, matching `SyncHandler::heads_for`.
        let heads = match self.get_heads(id).await {
            Ok(heads) => heads.unwrap_or_default(),
            Err(e) => {
                tracing::warn!(tree = ?id, error = %e, "could not read heads; pushing with none");
                Vec::new()
            }
        };

        let pushes: Vec<(Authenticated<Conn, Async>, Hdl::Message)> =
            peers::build_pushes(id, &heads, &self.send_counter, &conns, ingested)
                .await
                .into_iter()
                .map(|(conn, msg)| (conn, msg.into()))
                .collect();
        self.spawner.spawn(Async::send_pushes(pushes));
    }

    // ── Batch / Bulk Ingestion ──────────────────────────────────────────

    /// Bulk-insert commits without per-commit minimization or broadcasting.
    ///
    /// Unlike [`add_commit`](Self::add_commit), which calls `minimize_tree`
    /// and broadcasts to peers after _every_ commit (O(n^2) for n commits),
    /// this method inserts all commits first and runs `minimize_tree` once
    /// at the end.
    ///
    /// No messages are broadcast to peers — use
    /// [`sync_with_peer`](Self::sync_with_peer) afterward to propagate.
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a storage error occurs.
    ///   On non-transactional [`Storage`](crate::storage::traits::Storage)
    ///   backends `save_batch` may have persisted some commits before
    ///   surfacing an error. The cached tree is invalidated so its next read
    ///   rehydrates the actual stored contents; the error does not imply rollback.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    ///
    /// See [metadata validity](crate#metadata-validity) for validation errors and
    /// batch validation semantics.
    pub async fn store_commits_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<(CommitId, BTreeSet<CommitId>, Blob)>,
    ) -> Result<(), WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>> {
        // Validate the entire batch before signing or touching storage.
        let commits = commits
            .into_iter()
            .map(|(head, parents, blob)| {
                LooseCommit::new(id, head, parents, blob.meta()).map(|commit| (commit, blob))
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.store_built_batch(id, commits, Vec::new()).await
    }

    /// Bulk-insert fragments without per-fragment minimization or broadcasting.
    ///
    /// Unlike [`add_fragment`](Self::add_fragment), which calls `minimize_tree`
    /// and broadcasts to peers after _every_ fragment, this method inserts all
    /// fragments first and runs `minimize_tree` once at the end.
    ///
    /// No messages are broadcast to peers — use
    /// [`sync_with_peer`](Self::sync_with_peer) afterward to propagate.
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a storage error occurs.
    ///   On non-transactional [`Storage`](crate::storage::traits::Storage)
    ///   backends `save_batch` may have persisted some fragments before
    ///   surfacing an error. The cached tree is invalidated so its next read
    ///   rehydrates the actual stored contents; the error does not imply rollback.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    ///
    /// See [metadata validity](crate#metadata-validity) for validation errors and
    /// batch validation semantics.
    pub async fn store_fragments_batch(
        &self,
        id: SedimentreeId,
        fragments: Vec<FragmentBatchItem>,
    ) -> Result<(), WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>> {
        // Normalize and validate every fragment before signing or touching storage.
        let fragments = fragments
            .into_iter()
            .map(|item| {
                Fragment::new(
                    id,
                    item.head,
                    item.boundary,
                    &item.checkpoints,
                    item.blob.meta(),
                )
                .map(|fragment| (fragment, item.blob))
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.store_built_batch(id, Vec::new(), fragments).await
    }

    /// Persist already-built [`LooseCommit`] and [`Fragment`] payloads
    /// alongside their blobs to local storage and the in-memory tree —
    /// **no network**.
    ///
    /// The persistence half of [`add_built_batch`](Self::add_built_batch):
    /// it signs each payload, flushes to storage in a single `save_batch`
    /// call, merges the updates into the minimized tree store, and
    /// minimizes once. It never contacts peers, so it returns the instant
    /// the write is durable — a wedged peer cannot stall it. Pair with
    /// [`sync_with_all_peers`](Self::sync_with_all_peers) (or let the host
    /// drive it in the background) to propagate.
    ///
    /// Commits are inserted before fragments. Passing two empty vectors is a
    /// no-op (no minimize).
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a storage error occurs.
    ///   On non-transactional [`Storage`](crate::storage::traits::Storage)
    ///   backends `save_batch` may have persisted some items before
    ///   surfacing an error. The cached tree is invalidated so its next read
    ///   rehydrates the actual stored contents; the error does not imply rollback.
    /// * [`WriteError::Io`] (`IoError::BlobMismatch`) if any provided blob's
    ///   digest does not match its payload's claimed
    ///   [`BlobMeta`](sedimentree_core::blob::BlobMeta).
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    pub async fn store_built_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<(LooseCommit, Blob)>,
        fragments: Vec<(Fragment, Blob)>,
    ) -> Result<(), WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>> {
        if commits.is_empty() && fragments.is_empty() {
            return Ok(());
        }

        let putter = self.storage.local_putter(id);
        let commit_count = commits.len();
        let fragment_count = fragments.len();
        tracing::info!(
            commit_count,
            fragment_count,
            tree = ?id,
            "bulk-inserting commits and fragments into sedimentree (no broadcast)"
        );

        // Sign every commit and fragment first; defer all storage I/O so we
        // can hit the adapter exactly once via `save_batch`.
        let mut verified_commits: Vec<VerifiedMeta<LooseCommit>> = Vec::with_capacity(commit_count);
        for (commit, blob) in commits {
            let verified_sig = Signed::seal::<Async, _>(&self.signer, commit).await;
            let verified_meta = VerifiedMeta::new(verified_sig, blob)
                .map_err(|e| WriteError::Io(IoError::BlobMismatch(e)))?;
            verified_commits.push(verified_meta);
        }

        let mut verified_fragments: Vec<VerifiedMeta<Fragment>> =
            Vec::with_capacity(fragment_count);
        for (fragment, blob) in fragments {
            let verified_sig = Signed::seal::<Async, _>(&self.signer, fragment).await;
            let verified_meta = VerifiedMeta::new(verified_sig, blob)
                .map_err(|e| WriteError::Io(IoError::BlobMismatch(e)))?;
            verified_fragments.push(verified_meta);
        }

        self.insert_sedimentree_locally(&putter, verified_commits, verified_fragments)
            .await
            .map_err(|error| WriteError::Io(IoError::from(error)))?;
        self.minimize_tree(id).await;

        tracing::info!(
            commit_count,
            fragment_count,
            "bulk-insert of commits and fragments complete, tree minimized"
        );
        Ok(())
    }

    /// Handle receiving a batch sync response from a peer.
    ///
    /// Ingests all commits and fragments from the diff, re-minimizes the
    /// in-memory sedimentree, then pushes whatever was new to this node's
    /// own subscribers (excluding `from`). Data this node learns as a
    /// requester is forwarded exactly like data pushed to it.
    ///
    /// # Errors
    ///
    /// * [`IoError`] if a storage or network error occurs while inserting commits or fragments.
    pub async fn recv_batch_sync_response(
        &self,
        from: &PeerId,
        id: SedimentreeId,
        diff: SyncDiff,
    ) -> Result<(), IoError<Async, E::Storage, Conn, Hdl::Message>> {
        let ingested = ingest::recv_batch_sync_response(
            &self.minimized_tree_store,
            &self.storage,
            from,
            id,
            diff,
        )
        .await?;
        self.minimize_tree(id).await;
        self.push_to_subscribers(id, from, &ingested).await;
        Ok(())
    }

    /// Persist a whole sedimentree (its commits and fragments, paired with
    /// `blobs`) to local storage and the in-memory tree — **no network**.
    ///
    /// The persistence half of [`add_sedimentree`](Self::add_sedimentree):
    /// it signs each item, pairs it with its blob, and flushes locally. It
    /// never contacts peers, so it returns as soon as the write is durable.
    /// Pair with [`sync_with_all_peers`](Self::sync_with_all_peers) to
    /// propagate.
    ///
    /// # Errors
    ///
    /// * [`WriteError::MissingBlob`] if a commit/fragment references a blob
    ///   not present in `blobs`.
    /// * [`WriteError::Io`] if a storage error occurs.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    pub async fn store_sedimentree(
        &self,
        id: SedimentreeId,
        sedimentree: Sedimentree,
        blobs: Vec<Blob>,
    ) -> Result<(), WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>> {
        use sedimentree_core::collections::Map;

        let putter = self.storage.local_putter(id);

        // Index blobs by digest for matching with commits/fragments
        let blobs_by_digest: Map<Digest<Blob>, Blob> =
            blobs.into_iter().map(|b| (Digest::hash(&b), b)).collect();

        // Sign commits and pair with their blobs
        let mut verified_commits = Vec::with_capacity(sedimentree.loose_commits().count());
        for commit in sedimentree.loose_commits() {
            let blob_digest = commit.blob_meta().digest();
            let blob = blobs_by_digest
                .get(&blob_digest)
                .cloned()
                .ok_or_else(|| WriteError::MissingBlob(blob_digest))?;
            let verified_sig = Signed::seal::<Async, _>(&self.signer, commit.clone()).await;
            let verified_meta = VerifiedMeta::new(verified_sig, blob)
                .map_err(|e| WriteError::Io(IoError::BlobMismatch(e)))?;
            verified_commits.push(verified_meta);
        }

        // Sign fragments and pair with their blobs
        let mut verified_fragments = Vec::with_capacity(sedimentree.fragments().count());
        for fragment in sedimentree.fragments() {
            let blob_digest = fragment.summary().blob_meta().digest();
            let blob = blobs_by_digest
                .get(&blob_digest)
                .cloned()
                .ok_or_else(|| WriteError::MissingBlob(blob_digest))?;
            let verified_sig = Signed::seal::<Async, _>(&self.signer, fragment.clone()).await;
            let verified_meta = VerifiedMeta::new(verified_sig, blob)
                .map_err(|e| WriteError::Io(IoError::BlobMismatch(e)))?;
            verified_fragments.push(verified_meta);
        }

        self.insert_sedimentree_locally(&putter, verified_commits, verified_fragments)
            .await
            .map_err(|e| WriteError::Io(IoError::from(e)))?;

        Ok(())
    }

    /// Persist a whole sedimentree **and** propagate it to peers — the
    /// convenience combinator of
    /// [`store_sedimentree`](Self::store_sedimentree) +
    /// [`sync_with_all_peers`](Self::sync_with_all_peers).
    ///
    /// Awaits the broadcast and returns its per-peer outcome
    /// ([`PerPeerSync`]); a wedged peer can stall this for up to `timeout`
    /// ([`CallTimeout::Default`] = configured `roundtrip_timeout`). For a
    /// durable write that does not wait on peers, use
    /// [`store_sedimentree`](Self::store_sedimentree) and drive sync
    /// separately.
    ///
    /// # Errors
    ///
    /// * [`WriteError::MissingBlob`] / [`WriteError::Io`] as for
    ///   [`store_sedimentree`](Self::store_sedimentree). Per-peer transport
    ///   failures are reported in the returned map, not as `Err`.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes.
    pub async fn add_sedimentree(
        &self,
        id: SedimentreeId,
        sedimentree: Sedimentree,
        blobs: Vec<Blob>,
        timeout: CallTimeout,
    ) -> Result<
        PerPeerSync<Conn, Async, <Conn as Connection<Async, Hdl::Message>>::SendError>,
        WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>,
    > {
        self.store_sedimentree(id, sedimentree, blobs).await?;
        let per_peer = self
            .sync_with_all_peers(id, true, timeout)
            .await
            .map_err(WriteError::Io)?;
        Ok(per_peer)
    }

    /// Persist already-built [`LooseCommit`] and [`Fragment`] payloads
    /// **and** propagate them to peers — the convenience combinator of
    /// [`store_built_batch`](Self::store_built_batch) +
    /// [`sync_with_all_peers`](Self::sync_with_all_peers).
    ///
    /// Used by callers that already have payloads in their canonical,
    /// post-truncation form (notably the Wasm bindings, which carry
    /// [`Fragment`] values whose checkpoints are already truncated) and
    /// want both phases in one call.
    ///
    /// This **awaits the broadcast** and returns its per-peer outcome
    /// ([`PerPeerSync`]). A byte-connected but protocol-unresponsive peer
    /// can therefore stall this call for up to `timeout` (or the
    /// configured `roundtrip_timeout` for [`CallTimeout::Default`]). Callers that need
    /// the durable write to return *without* waiting on peers should call
    /// [`store_built_batch`](Self::store_built_batch) and drive
    /// [`sync_with_all_peers`](Self::sync_with_all_peers) separately (or let
    /// the host run it in the background).
    ///
    /// Commits are inserted before fragments. Passing two empty vectors is a
    /// no-op (no minimize, no broadcast) and yields an empty map.
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a local storage error
    ///   occurs while persisting the batch, or if ingestion of inbound data
    ///   during the trailing [`sync_with_all_peers`](Self::sync_with_all_peers)
    ///   call hits a storage error. On non-transactional
    ///   [`Storage`](crate::storage::traits::Storage) backends `save_batch`
    ///   may have persisted some items before surfacing an error; in that
    ///   case the cached tree is invalidated so its next read rehydrates actual
    ///   storage contents. The error does not imply rollback.
    /// * [`WriteError::Io`] (`IoError::BlobMismatch`) if any provided blob's
    ///   digest does not match its payload's claimed
    ///   [`BlobMeta`](sedimentree_core::blob::BlobMeta).
    ///
    /// Per-peer transport failures during the broadcast are *not* surfaced as
    /// `Err`; they appear in the returned [`PerPeerSync`] map (per-peer
    /// success flag + per-connection
    /// [`CallError`]s).
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    pub async fn add_built_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<(LooseCommit, Blob)>,
        fragments: Vec<(Fragment, Blob)>,
        timeout: CallTimeout,
    ) -> Result<
        PerPeerSync<Conn, Async, <Conn as Connection<Async, Hdl::Message>>::SendError>,
        WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>,
    > {
        if commits.is_empty() && fragments.is_empty() {
            return Ok(PerPeerSync::default());
        }

        // Storage write first (cancel-safety: storage is the source of truth;
        // a cancel between this and the broadcast self-heals on rehydrate).
        self.store_built_batch(id, commits, fragments).await?;
        let per_peer = self
            .sync_with_all_peers(id, true, timeout)
            .await
            .map_err(WriteError::Io)?;
        Ok(per_peer)
    }

    /// Bulk-insert commits **and** propagate them to peers — the convenience
    /// combinator of [`store_commits_batch`](Self::store_commits_batch) +
    /// [`sync_with_all_peers`](Self::sync_with_all_peers).
    ///
    /// Prefer this over looping [`add_commit`](Self::add_commit): the batch
    /// path runs a single `save_batch` and one `minimize`, then a single
    /// broadcast, instead of re-minimizing and pushing per commit.
    ///
    /// This **awaits the broadcast** and returns its per-peer outcome
    /// ([`PerPeerSync`]); a byte-connected but protocol-unresponsive peer can
    /// stall the call for up to `timeout` (or the configured
    /// `roundtrip_timeout` for [`CallTimeout::Default`]). Callers that want the
    /// durable write to return *without* waiting on peers should call
    /// [`store_commits_batch`](Self::store_commits_batch) and drive
    /// [`sync_with_all_peers`](Self::sync_with_all_peers) separately. An empty
    /// list is a no-op (no minimize, no broadcast) and yields an empty map.
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a local storage error
    ///   occurs while persisting the batch, or if ingestion during the
    ///   trailing broadcast hits a storage error.
    ///
    /// Per-peer transport failures during the broadcast are *not* surfaced as
    /// `Err`; they appear in the returned [`PerPeerSync`] map.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    pub async fn add_commits_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<(CommitId, BTreeSet<CommitId>, Blob)>,
        timeout: CallTimeout,
    ) -> Result<
        PerPeerSync<Conn, Async, <Conn as Connection<Async, Hdl::Message>>::SendError>,
        WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>,
    > {
        if commits.is_empty() {
            return Ok(PerPeerSync::default());
        }

        self.store_commits_batch(id, commits).await?;
        let per_peer = self
            .sync_with_all_peers(id, true, timeout)
            .await
            .map_err(WriteError::Io)?;
        Ok(per_peer)
    }

    /// Bulk-insert fragments **and** propagate them to peers — the convenience
    /// combinator of [`store_fragments_batch`](Self::store_fragments_batch) +
    /// [`sync_with_all_peers`](Self::sync_with_all_peers).
    ///
    /// Prefer this over looping [`add_fragment`](Self::add_fragment): the
    /// batch path runs a single `save_batch` and one `minimize`, then a single
    /// broadcast, instead of re-minimizing and pushing per fragment.
    ///
    /// This **awaits the broadcast** and returns its per-peer outcome
    /// ([`PerPeerSync`]); a byte-connected but protocol-unresponsive peer can
    /// stall the call for up to `timeout` (or the configured
    /// `roundtrip_timeout` for [`CallTimeout::Default`]). Callers that want the
    /// durable write to return *without* waiting on peers should call
    /// [`store_fragments_batch`](Self::store_fragments_batch) and drive
    /// [`sync_with_all_peers`](Self::sync_with_all_peers) separately. An empty
    /// list is a no-op (no minimize, no broadcast) and yields an empty map.
    ///
    /// # Errors
    ///
    /// * [`WriteError::Io`] (`IoError::Storage`) if a local storage error
    ///   occurs while persisting the batch, or if ingestion during the
    ///   trailing broadcast hits a storage error.
    ///
    /// Per-peer transport failures during the broadcast are *not* surfaced as
    /// `Err`; they appear in the returned [`PerPeerSync`] map.
    ///
    /// Note: `WriteError::PutDisallowed` is unreachable for local writes
    /// (the node trusts itself via [`local_putter`](crate::storage::powerbox::StoragePowerbox::local_putter)).
    pub async fn add_fragments_batch(
        &self,
        id: SedimentreeId,
        fragments: Vec<FragmentBatchItem>,
        timeout: CallTimeout,
    ) -> Result<
        PerPeerSync<Conn, Async, <Conn as Connection<Async, Hdl::Message>>::SendError>,
        WriteError<Async, E::Storage, Conn, Hdl::Message, E::PutDisallowed>,
    > {
        if fragments.is_empty() {
            return Ok(PerPeerSync::default());
        }

        self.store_fragments_batch(id, fragments).await?;
        let per_peer = self
            .sync_with_all_peers(id, true, timeout)
            .await
            .map_err(WriteError::Io)?;
        Ok(per_peer)
    }

    /// Forward an inbound subscription for `id` to every peer this node
    /// dialed ([`Direction::Dialed`](crate::authenticated::Direction::Dialed))
    /// other than `originator`, via [`sync_with_peer`](Self::sync_with_peer)
    /// with `subscribe = true`. Upstream is a property of the peer, not the
    /// socket: a peer we dialed on any connection counts. Peers that only
    /// dialed us are never subscribed on a third party's behalf. Best-effort; per-peer errors are logged. See
    /// `design/sync/subscriptions.md#upstream-propagation-relay-topologies`.
    ///
    /// # Concurrency
    ///
    /// Handler futures run concurrently, so two subscribes for the same
    /// `id` can race here. The claim step pre-inserts `(peer, id)` into
    /// [`outgoing_subscriptions`] under one short-held lock before any
    /// await, so a concurrent caller skips a pair already claimed.
    ///
    /// The claim is kept only if `sync_with_peer` actually establishes
    /// the subscription (`Ok((true, ..))`, which also calls
    /// [`track_outgoing_subscription`](Self::track_outgoing_subscription)).
    /// Any other outcome — `Err`, timeout, or `NotFound`/`Unauthorized`
    /// (both `Ok((false, ..))`) — rolls the claim back so a later
    /// subscribe retries, keeping [`outgoing_subscriptions`] limited to
    /// established subscriptions.
    ///
    /// # Lifecycle
    ///
    /// Claims live for the target peer's connection era: invalidated on
    /// its next absent → present transition
    /// ([`clear_stale_outgoing_claims`]), dropped at teardown as GC, and
    /// re-established by a later inbound subscribe. There is no
    /// replay-on-reconnect.
    ///
    /// [`clear_stale_outgoing_claims`]: Self::clear_stale_outgoing_claims
    ///
    /// [`outgoing_subscriptions`]: Self::outgoing_subscriptions
    pub(crate) async fn propagate_subscription(&self, id: SedimentreeId, originator: PeerId) {
        let peers: Vec<PeerId> = {
            let conns = self.connections.lock().await;
            peers::upstream_peers(
                conns
                    .iter()
                    .map(|(peer, conns)| (*peer, conns.iter().map(Authenticated::direction))),
                originator,
            )
        };

        if peers.is_empty() {
            return;
        }

        // Claim each pair under one lock (see `# Concurrency`); the lock
        // is never held across the `sync_with_peer` awaits below.
        let to_propagate: Vec<PeerId> = {
            let mut subs = self.outgoing_subscriptions.lock().await;
            peers
                .into_iter()
                .filter(|peer| subs.entry(*peer).or_default().insert(id))
                .collect()
        };

        let mut propagations: FuturesUnordered<_> = to_propagate
            .into_iter()
            .map(|peer| async move {
                tracing::debug!(tree = ?id, peer = %peer, "propagating subscription upstream to peer");

                let established = match self
                    .sync_with_peer(&peer, id, true, CallTimeout::Default)
                    .await
                {
                    Ok((had_success, _, _)) => {
                        #[cfg(feature = "metrics")]
                        crate::metrics::subscription_propagation(if had_success {
                            "established"
                        } else {
                            "rejected"
                        });
                        had_success
                    }
                    Err(e) => {
                        tracing::debug!(peer = %peer, tree = ?id, error = %e, "subscribe propagation failed");
                        #[cfg(feature = "metrics")]
                        crate::metrics::subscription_propagation("failed");
                        false
                    }
                };
                (peer, established)
            })
            .collect();

        while let Some((peer, established)) = propagations.next().await {
            if !established {
                let mut subs = self.outgoing_subscriptions.lock().await;
                if let Some(set) = subs.get_mut(&peer) {
                    set.remove(&id);
                    if set.is_empty() {
                        subs.remove(&peer);
                    }
                }
            }
        }
    }

    /// Request a batch sync from a given peer for a given sedimentree ID.
    ///
    /// # Returns
    ///
    /// A tuple `(succeeded, stats, per-connection call errors)`: `succeeded`
    /// is `true` if at least one connection to the peer synced successfully;
    /// `stats` aggregates the sync; and the [`Vec`] carries per-connection
    /// [`CallError`]s for connections
    /// that failed. `succeeded = false` with an empty error list means no
    /// connections to the peer were available, local policy denied disclosure,
    /// or the peer returned `NotFound`/`Unauthorized`. Local policy is checked
    /// before sending the document ID or inventory.
    ///
    /// # Errors
    ///
    /// * [`IoError`] if a storage or network error occurs during the sync process.
    ///
    /// # Panics
    ///
    /// Panics if a connected peer has no corresponding multiplexer
    /// (internal invariant: `add_connection` always creates one).
    #[allow(clippy::too_many_lines, clippy::type_complexity)]
    #[tracing::instrument(
        name = "sync_with_peer",
        level = "debug",
        skip_all,
        fields(peer = %to_ask, tree = ?id, subscribe)
    )]
    pub async fn sync_with_peer(
        &self,
        to_ask: &PeerId,
        id: SedimentreeId,
        subscribe: bool,
        timeout: CallTimeout,
    ) -> Result<
        (
            bool,
            SyncStats,
            Vec<(
                Authenticated<Conn, Async>,
                CallError<<Conn as Connection<Async, Hdl::Message>>::SendError>,
            )>,
        ),
        IoError<Async, E::Storage, Conn, Hdl::Message>,
    > {
        Ok(self.sync_peer(to_ask, id, subscribe, timeout).await?.0)
    }

    /// The shared round also carries private initial-loader readiness. It must
    /// not infer supplied data from advertised heads or offered-item statistics.
    #[allow(clippy::type_complexity)]
    async fn sync_peer(
        &self,
        to_ask: &PeerId,
        id: SedimentreeId,
        subscribe: bool,
        timeout: CallTimeout,
    ) -> Result<
        (
            per_peer_sync::PeerSyncEntry<Conn, Async, Conn::SendError>,
            bool,
        ),
        IoError<Async, E::Storage, Conn, Hdl::Message>,
    > {
        let timeout = timeout.resolve(self.default_roundtrip_timeout);

        tracing::info!(tree = ?id, peer = %to_ask, "requesting batch sync for sedimentree");

        #[cfg(feature = "metrics")]
        let sync_start = std::time::Instant::now();

        let mut stats = SyncStats::new();
        let mut had_success = false;
        let mut supplied = false;

        let peer_conns: Vec<Authenticated<Conn, Async>> = {
            self.connections
                .lock()
                .await
                .get(to_ask)
                .map(|ne| ne.iter().cloned().collect())
                .unwrap_or_default()
        };

        let mut conn_errs = Vec::new();

        for conn in peer_conns {
            // Refresh per attempt, unlike all-peer sync's shared snapshot.
            // An unknown tree advertises an empty inventory.
            let tree = self.get_or_hydrate(id).await?.unwrap_or_default();
            match self
                .sync_connection(&conn, id, &tree, subscribe, timeout, &mut stats)
                .await?
            {
                Err(error) => conn_errs.push((conn, error)),
                Ok(RoundOutcome::NotFound | RoundOutcome::Unavailable | RoundOutcome::Excluded) => {
                }
                Ok(RoundOutcome::Synced(stored_content)) => {
                    supplied = stored_content;
                    had_success = true;
                    break;
                }
            }
        }

        #[cfg(feature = "metrics")]
        {
            // Duration is for successful round-trips only; all-failed syncs are
            // counted via `sync_call_failure` below. Recording them here would
            // skew the histogram toward the timeout instead of real latency.
            if had_success {
                crate::metrics::sync_duration(sync_start.elapsed().as_secs_f64());
            }
            crate::metrics::sync_data_exchanged(
                stats.commits_received,
                stats.fragments_received,
                stats.commits_sent,
                stats.fragments_sent,
            );
            for (_, err) in &conn_errs {
                crate::metrics::sync_call_failure(err.error_name());
            }
        }

        Ok(((had_success, stats, conn_errs), supplied))
    }

    /// Request a batch sync from all connected peers authorized to fetch the
    /// given sedimentree. Denied peers receive no request and report
    /// `succeeded = false` without a connection error.
    ///
    /// # Returns
    ///
    /// A [`PerPeerSync`] map keyed by [`PeerId`]; each entry is
    /// `(succeeded, stats, per-connection call errors)`, so callers can see
    /// which peers acked and which failed. Peers that could not be reached
    /// appear with `succeeded = false` and/or per-connection
    /// [`CallError`]s. An empty map
    /// means no peers were connected.
    ///
    /// # Errors
    ///
    /// * [`IoError`] if a storage or network error occurs during the sync process.
    ///
    /// # Panics
    ///
    /// Panics if a connected peer has no corresponding multiplexer
    /// (internal invariant: `add_connection` always creates one).
    #[allow(clippy::too_many_lines, clippy::type_complexity)]
    #[tracing::instrument(
        name = "sync_with_all_peers",
        level = "debug",
        skip_all,
        fields(tree = ?id, subscribe)
    )]
    pub async fn sync_with_all_peers(
        &self,
        id: SedimentreeId,
        subscribe: bool,
        timeout: CallTimeout,
    ) -> Result<
        PerPeerSync<Conn, Async, <Conn as Connection<Async, Hdl::Message>>::SendError>,
        IoError<Async, E::Storage, Conn, Hdl::Message>,
    > {
        // Resolve caller policy to the low-level deadline (`None` = uncapped).
        let timeout = timeout.resolve(self.default_roundtrip_timeout);

        tracing::info!(tree = ?id, "requesting batch sync for sedimentree from all peers");
        let peers: Map<PeerId, Vec<Authenticated<Conn, Async>>> = {
            self.connections
                .lock()
                .await
                .iter()
                .map(|(peer_id, conns)| (*peer_id, conns.iter().cloned().collect()))
                .collect()
        };
        tracing::debug!(count = peers.len(), "found peer(s)");

        // Hydrate the tree once (from the tree store or storage) and share it
        // across all per-peer tasks, rather than re-reading it per peer. A
        // nonexistent tree syncs as empty.
        let shared_tree = self.get_or_hydrate(id).await?.unwrap_or_default();

        let mut set: FuturesUnordered<_> = peers
            .iter()
            .map(|(peer_id, peer_conns)| {
                let shared_tree = shared_tree.clone();
                async move {
                    tracing::debug!(
                        tree = ?id,
                        connections = peer_conns.len(),
                        "requesting batch sync for sedimentree"
                    );

                    let mut had_success = false;
                    let mut conn_errs = Vec::new();
                    let mut stats = SyncStats::new();

                    for conn in peer_conns {
                        match self
                            .sync_connection(conn, id, &shared_tree, subscribe, timeout, &mut stats)
                            .await?
                        {
                            Err(error) => conn_errs.push((conn.clone(), error)),
                            Ok(
                                RoundOutcome::NotFound
                                | RoundOutcome::Unavailable
                                | RoundOutcome::Excluded,
                            ) => {}
                            Ok(RoundOutcome::Synced(_)) => {
                                had_success = true;
                                break;
                            }
                        }
                    }

                    Ok::<
                        (
                            PeerId,
                            bool,
                            SyncStats,
                            Vec<(Authenticated<Conn, Async>, _)>,
                        ),
                        IoError<Async, E::Storage, Conn, Hdl::Message>,
                    >((*peer_id, had_success, stats, conn_errs))
                }
            })
            .collect();

        let mut out = Map::new();
        while let Some(result) = set.next().await {
            match result {
                Err(e) => {
                    tracing::error!(error = %e, "per-peer sync task failed");
                }
                Ok((peer_id, success, stats, errs)) => {
                    out.insert(peer_id, (success, stats, errs));
                }
            }
        }
        Ok(PerPeerSync::new(out))
    }

    /// Sync the exact connection generation observed by a live loader, rather
    /// than retrying an older (possibly stalled) connection to the same peer.
    async fn sync_stored_connection(
        &self,
        conn: Authenticated<Conn, Async>,
        mux: Arc<Multiplexer>,
        id: SedimentreeId,
    ) -> Result<RoundOutcome, crate::watch::LoadError> {
        #[cfg(feature = "metrics")]
        let started = std::time::Instant::now();
        let mut stats = SyncStats::new();
        let result = async {
            let tree = self.get_or_hydrate(id).await?.unwrap_or_default();
            self.sync_connection_on_mux(&conn, mux, id, &tree, true, None, &mut stats)
                .await
        }
        .await;
        #[cfg(feature = "metrics")]
        if let Ok(round) = &result {
            if matches!(round, Ok(RoundOutcome::Synced(_))) {
                crate::metrics::sync_duration(started.elapsed().as_secs_f64());
            }
            crate::metrics::sync_data_exchanged(
                stats.commits_received,
                stats.fragments_received,
                stats.commits_sent,
                stats.fragments_sent,
            );
            if let Err(error) = round {
                crate::metrics::sync_call_failure(error.error_name());
            }
        }
        match result {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(_))
            | Err(IoError::ConnCall(_) | IoError::ConnSend(_) | IoError::ConnRecv(_)) => {
                Ok(RoundOutcome::Unavailable)
            }
            Err(IoError::StorageInterrupted) => Err(crate::watch::LoadError::Closed),
            Err(error @ (IoError::Storage(_) | IoError::BlobMismatch(_) | IoError::Load(_))) => {
                Err(crate::watch::LoadError::Operation(error.to_string()))
            }
        }
    }

    /// Process one connection's round. The outer result covers local I/O;
    /// the inner result preserves per-connection call errors and refusals.
    /// Callers retain their own inventory lifetime and aggregation policy.
    #[allow(clippy::type_complexity)]
    async fn sync_connection(
        &self,
        conn: &Authenticated<Conn, Async>,
        id: SedimentreeId,
        tree: &Sedimentree,
        subscribe: bool,
        timeout: Option<Duration>,
        stats: &mut SyncStats,
    ) -> Result<
        Result<RoundOutcome, CallError<Conn::SendError>>,
        IoError<Async, E::Storage, Conn, Hdl::Message>,
    > {
        let Some(mux) = self.mux_for_connection(conn).await else {
            tracing::debug!(peer = %conn.peer_id(), "multiplexer gone during sync; skipping connection");
            return Ok(Err(CallError::ResponseDropped));
        };
        self.sync_connection_on_mux(conn, mux, id, tree, subscribe, timeout, stats)
            .await
    }

    /// A captured mux identifies one registration even if the same connection
    /// object is later re-registered. Never route an old attempt via a new mux.
    #[allow(
        clippy::type_complexity,
        clippy::too_many_lines,
        clippy::too_many_arguments
    )]
    async fn sync_connection_on_mux(
        &self,
        conn: &Authenticated<Conn, Async>,
        mux: Arc<Multiplexer>,
        id: SedimentreeId,
        tree: &Sedimentree,
        subscribe: bool,
        timeout: Option<Duration>,
        stats: &mut SyncStats,
    ) -> Result<
        Result<RoundOutcome, CallError<Conn::SendError>>,
        IoError<Async, E::Storage, Conn, Hdl::Message>,
    > {
        let peer = conn.peer_id();
        // A sync request discloses the document ID and local inventory even
        // when no content is sent. Gate every outgoing round, including loader
        // connections and forwarded subscriptions, before constructing it.
        if let Err(error) = self.storage.policy().authorize_fetch(peer, id).await {
            tracing::debug!(%peer, tree = ?id, %error, "policy rejected outgoing sync");
            return Ok(Ok(RoundOutcome::Excluded));
        }
        let seed = FingerprintSeed::random();
        let resolver = tree.fingerprint_resolver(&seed);
        let managed = ManagedConnection::new(conn.clone(), mux, self.timer.clone());
        let response = ManagedCall::<Async, Hdl::Message>::call(
            &managed,
            BatchSyncRequest {
                id,
                req_id: managed.next_request_id(),
                fingerprint_summary: resolver.summary().clone(),
                subscribe,
            },
            timeout,
        )
        .await;
        let response = match response {
            Ok(response) => response,
            Err(error) => return Ok(Err(error)),
        };
        self.handler
            .notify_remote_heads(id, peer, response.responder_heads.clone())
            .await;
        stats.remote_heads = response.responder_heads;
        let SyncDiff {
            missing_commits,
            missing_fragments,
            requesting,
        } = match response.result {
            SyncResult::Ok(diff) => diff,
            SyncResult::NotFound => {
                tracing::debug!(peer = %peer, tree = ?id, "peer reports sedimentree not found");
                return Ok(Ok(RoundOutcome::NotFound));
            }
            SyncResult::Unauthorized => {
                tracing::debug!(peer = %peer, tree = ?id, "peer reports we are unauthorized for sedimentree");
                return Ok(Ok(RoundOutcome::Unavailable));
            }
        };
        let commits_to_receive = missing_commits.len();
        let fragments_to_receive = missing_fragments.len();
        // The shared ingester verifies and groups accepted items by author;
        // return-direction requests belong to this captured resolver instead.
        let ingested = ingest::recv_batch_sync_response(
            &self.minimized_tree_store,
            &self.storage,
            &peer,
            id,
            SyncDiff {
                missing_commits,
                missing_fragments,
                requesting: RequestedData::default(),
            },
        )
        .await?;
        self.minimize_tree(id).await;
        self.push_to_subscribers(id, &peer, &ingested).await;
        // Existing statistics count offered items, not acceptance.
        stats.commits_received += commits_to_receive;
        stats.fragments_received += fragments_to_receive;

        if !requesting.is_empty() {
            match self
                .send_requested_data(conn, id, &resolver, &requesting)
                .await
            {
                Ok(sent) => {
                    stats.commits_sent += sent.commits;
                    stats.fragments_sent += sent.fragments;
                }
                Err(error @ SendRequestedDataError::Unauthorized(_)) => {
                    let message: Hdl::Message =
                        SyncMessage::from(DataRequestRejected { id }).into();
                    if let Err(send_error) = conn.send(&message).await {
                        tracing::warn!(peer = %peer, error = %send_error, "peer disconnected while sending DataRequestRejected");
                    }
                    tracing::warn!(peer = %peer, %error, "policy rejected requested data");
                }
                Err(error) => {
                    tracing::warn!(peer = %peer, %error, "failed to send requested data to peer");
                    #[cfg(feature = "metrics")]
                    crate::metrics::requested_data_send_failure();
                }
            }
        }
        if subscribe {
            self.track_outgoing_subscription(peer, id).await;
            self.add_subscription(peer, id).await;
        }
        Ok(Ok(RoundOutcome::Synced(ingested.stored_content)))
    }

    /// Sync all known [`Sedimentree`]s with all connected peers.
    pub async fn full_sync_with_all_peers(
        &self,
        timeout: CallTimeout,
    ) -> (
        bool,
        SyncStats,
        Vec<(
            Authenticated<Conn, Async>,
            CallError<<Conn as Connection<Async, Hdl::Message>>::SendError>,
        )>,
        Vec<(
            SedimentreeId,
            IoError<Async, E::Storage, Conn, Hdl::Message>,
        )>,
    ) {
        tracing::info!("Requesting batch sync for all sedimentrees from all peers");
        // Enumerate from storage (complete across evictions); per-tree sync
        // hydrates through the minimized tree store.
        let tree_ids = self.sedimentree_ids().await;

        let mut sync_futures: FuturesUnordered<_> = tree_ids
            .into_iter()
            .map(|id| async move {
                tracing::debug!(tree = ?id, "requesting batch sync for sedimentree");
                let result = self.sync_with_all_peers(id, true, timeout).await;
                (id, result)
            })
            .collect();

        let mut had_success = false;
        let mut stats = SyncStats::new();
        let mut call_errs = Vec::new();
        let mut io_errs = Vec::new();

        while let Some((id, result)) = sync_futures.next().await {
            match result {
                Ok(all_results) => {
                    if all_results
                        .values()
                        .any(|(success, _stats, _errs)| *success)
                    {
                        had_success = true;
                    }

                    for (_, (_, step_stats, step_errs)) in all_results {
                        stats.commits_received += step_stats.commits_received;
                        stats.fragments_received += step_stats.fragments_received;
                        stats.commits_sent += step_stats.commits_sent;
                        stats.fragments_sent += step_stats.fragments_sent;
                        call_errs.extend(step_errs);
                    }
                }
                Err(e) => {
                    tracing::error!(tree = ?id, error = %e, "failed to sync sedimentree");
                    io_errs.push((id, e));
                }
            }
        }

        (had_success, stats, call_errs, io_errs)
    }

    /********************
     * PUBLIC UTILITIES *
     ********************/

    /// Get all known sedimentree IDs.
    ///
    /// Enumerates from durable storage, the source of truth, so the list is
    /// complete whatever the minimized tree store holds. On a storage error,
    /// logs and returns an empty list.
    pub async fn sedimentree_ids(&self) -> Vec<SedimentreeId> {
        match self
            .storage
            .local_access()
            .load_all_sedimentree_ids::<Async>()
            .await
        {
            Ok(ids) => ids.into_iter().collect(),
            Err(e) => {
                tracing::warn!(error = %e, "sedimentree_ids: storage enumeration failed");
                Vec::new()
            }
        }
    }

    /// Get all commits for a given sedimentree ID.
    ///
    /// Hydrates from storage on a minimized tree store miss, so an evicted tree
    /// returns its real commits. Returns `None` when the tree does not exist
    /// in storage. On a storage error, logs and returns `None`.
    pub async fn get_commits(&self, id: SedimentreeId) -> Option<Vec<LooseCommit>> {
        let tree = self.hydrated_or_log(id).await?;
        Some(tree.loose_commits().cloned().collect())
    }

    /// Get all fragments for a given sedimentree ID.
    ///
    /// Hydrates from storage on a minimized tree store miss. Returns `None` when the
    /// tree does not exist in storage (see [`get_commits`]).
    ///
    /// [`get_commits`]: Self::get_commits
    pub async fn get_fragments(&self, id: SedimentreeId) -> Option<Vec<Fragment>> {
        let tree = self.hydrated_or_log(id).await?;
        Some(tree.fragments().cloned().collect())
    }

    /// Hydrate a tree, logging and returning `None` on storage error or when
    /// the tree does not exist. Helper for the best-effort getters.
    async fn hydrated_or_log(&self, id: SedimentreeId) -> Option<Sedimentree> {
        match self.get_or_hydrate(id).await {
            Ok(maybe_tree) => maybe_tree,
            Err(e) => {
                tracing::warn!(tree = ?id, error = %e, "hydration failed for sedimentree");
                None
            }
        }
    }

    /// Get the current heads of a single sedimentree.
    ///
    /// Returns `Ok(None)` when the tree does not exist, and `Ok(Some(vec![]))`
    /// for a tree that exists but has no heads yet.
    ///
    /// To query several trees, call this once per id and choose your own
    /// concurrency (e.g. `buffer_unordered`).
    ///
    /// # Errors
    ///
    /// Returns `E::StorageError` if the tree is not resident and loading it from
    /// storage fails.
    pub async fn get_heads(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Vec<CommitId>>, E::StorageError> {
        ingest::heads_or_hydrate(
            &self.minimized_tree_store,
            &self.storage,
            &self.depth_metric,
            id,
        )
        .await
    }

    /// Get the current heads for every known sedimentree.
    ///
    /// Enumerates from durable storage so the result is complete even after
    /// cold trees have been evicted from the minimized tree store. Each tree
    /// is hydrated on demand through the store, so a bounded store stays
    /// bounded across the sweep (an uncommon, potentially slow operation at
    /// large document counts).
    ///
    /// An inner empty `Vec<CommitId>` means the sedimentree exists but has
    /// no heads — this is also returned for an id whose hydration *fails*
    /// transiently (logged), so a storage error is not silently reported as
    /// "tree does not exist". An id that no longer exists (e.g. deleted
    /// between enumeration and hydration) is omitted.
    pub async fn get_all_heads(&self) -> Vec<(SedimentreeId, Vec<CommitId>)> {
        let ids = self.sedimentree_ids().await;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            match self.get_heads(id).await {
                Ok(Some(heads)) => out.push((id, heads)),
                // Tree genuinely gone (raced with a delete): omit it.
                Ok(None) => {}
                // Transient hydration failure: keep the id (it was just
                // enumerated from storage) with empty, advisory heads.
                Err(e) => {
                    tracing::warn!(tree = ?id, error = %e, "get_all_heads: hydration failed");
                    out.push((id, Vec::new()));
                }
            }
        }
        out
    }

    /// Get the set of all connected peer IDs.
    pub async fn connected_peer_ids(&self) -> Set<PeerId> {
        self.connections.lock().await.keys().copied().collect()
    }

    /// The total number of active connections across all peers.
    pub async fn total_connection_count(&self) -> usize {
        self.connections
            .lock()
            .await
            .values()
            .map(NonEmpty::len)
            .sum()
    }

    /// Publish the `connections_active` gauge from the map itself. Called
    /// after every connection-map mutation; each call sets observed truth.
    /// Counting and publishing happen under the `connections` guard so
    /// racing refreshes cannot publish out of order.
    #[cfg_attr(not(feature = "metrics"), allow(clippy::unused_async))]
    async fn refresh_connection_gauge(&self) {
        #[cfg(feature = "metrics")]
        {
            let connections = self.connections.lock().await;
            let count = connections.values().map(NonEmpty::len).sum();
            crate::metrics::set_connections_active(count);
        }
    }

    /*******************
     * PRIVATE METHODS *
     *******************/

    async fn insert_sedimentree_locally(
        &self,
        putter: &Putter<Async, E::Storage>,
        verified_commits: Vec<VerifiedMeta<LooseCommit>>,
        verified_fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Result<(), MutationError<E::StorageError>> {
        let id = putter.sedimentree_id();
        tracing::debug!(tree = ?id, "adding sedimentree");

        // ID registration happens inside `save_batch` per the
        // `Storage::save_batch` contract — no explicit
        // `save_sedimentree_id` call needed here.

        putter
            .save_batch(verified_commits, verified_fragments)
            .await?;

        Ok(())
    }

    /// Send requested data back to a peer (fire-and-forget for bidirectional sync).
    ///
    /// Uses the pre-captured `FingerprintResolver` to reverse-lookup echoed
    /// fingerprints to content-addressed digests. The resolver must have been
    /// created from the same tree state that generated the original
    /// `FingerprintSummary` — this is enforced at the type level since
    /// `FingerprintResolver` can only be constructed via
    /// `Sedimentree::fingerprint_resolver`.
    ///
    /// # Errors
    ///
    /// * [`SendRequestedDataError::Unauthorized`] if the peer is not authorized to fetch.
    /// * [`SendRequestedDataError::Io`] if storage operations fail.
    #[allow(clippy::too_many_lines)]
    pub async fn send_requested_data(
        &self,
        conn: &Authenticated<Conn, Async>,
        id: SedimentreeId,
        resolver: &FingerprintResolver,
        requesting: &RequestedData,
    ) -> Result<SendCount, SendRequestedDataError<Async, E::Storage, Conn, Hdl::Message>> {
        if requesting.is_empty() {
            return Ok(SendCount::default());
        }

        let peer_id = conn.peer_id();
        tracing::debug!(
            commits = requesting.commit_fingerprints.len(),
            fragments = requesting.fragment_fingerprints.len(),
            peer = %peer_id,
            "sending requested commits and fragments to peer"
        );

        let fetcher = match self.storage.get_fetcher(peer_id, id).await {
            Ok(f) => f,
            Err(e) => {
                tracing::debug!(
                    %peer_id,
                    ?id,
                    error = %e,
                    "policy rejected data request"
                );
                return Err(SendRequestedDataError::Unauthorized(Unauthorized {
                    peer: peer_id,
                    sedimentree_id: id,
                }));
            }
        };

        // Resolve requested fingerprints → digests via the pre-captured resolver.
        // The resolver was built from the tree state at fingerprint time,
        // so minimize cannot invalidate these lookups. Hydrate from storage
        // on a cache miss so an evicted tree reports its real heads; a
        // nonexistent tree has no heads.
        let heads = self
            .get_or_hydrate(id)
            .await?
            .map(|tree| tree.heads(&self.depth_metric))
            .unwrap_or_default();

        let requested_commit_ids: Vec<CommitId> = requesting
            .commit_fingerprints
            .iter()
            .filter_map(|fp| {
                let id = resolver.resolve_commit(fp);
                if id.is_none() {
                    // Coverage-only fingerprints (fragment heads) are in
                    // the summary but intentionally not in the resolver. The remote
                    // echoing them back is expected when it doesn't have that CommitId.
                    tracing::debug!(fingerprint = %fp, "requested commit fingerprint not found in resolver");
                }
                id
            })
            .collect();

        // Honor the request as-is: the remote explicitly listed these
        // FPs in `requesting`, meaning it knows it doesn't have them.
        // The diff layer (`Sedimentree::diff_remote_fingerprints`) has
        // already trimmed the candidate set via its fragment-aware
        // pruning, so the bandwidth cost is bounded by what the remote
        // asked for.
        //
        // Do NOT second-guess `requesting` with a transitive-ancestor
        // check: a peer holding a loose commit gives no guarantee about
        // its ancestors (partial sync, restored snapshots, etc.), so
        // dropping a requested FP because the local thinks the remote
        // already has its ancestors can silently strand the remote in
        // a "missing-ancestor" state from which it cannot recover.

        let requested_fragment_ids: Vec<CommitId> = requesting
            .fragment_fingerprints
            .iter()
            .filter_map(|fp| {
                let id = resolver.resolve_fragment(fp);
                if id.is_none() {
                    tracing::warn!(fingerprint = %fp, "requested fragment fingerprint not found in resolver");
                }
                id
            })
            .collect();

        // Load commits and fragments from storage (compound with blobs), build wire messages
        let (commit_messages, fragment_messages) = {
            // With compound storage, load_loose_commits returns VerifiedMeta which contains both signed data and blob
            let commit_by_id: Map<CommitId, VerifiedMeta<LooseCommit>> =
                if requested_commit_ids.is_empty() {
                    Map::default()
                } else {
                    let mut map = Map::new();
                    for vm in fetcher
                        .load_loose_commits()
                        .await
                        .map_err(IoError::Storage)?
                    {
                        map.entry(vm.payload().head()).or_insert(vm);
                    }
                    map
                };

            let fragment_by_id: Map<CommitId, VerifiedMeta<Fragment>> =
                if requested_fragment_ids.is_empty() {
                    Map::default()
                } else {
                    fetcher
                        .load_fragments()
                        .await
                        .map_err(IoError::Storage)?
                        .into_iter()
                        .map(|vm| (vm.payload().head(), vm))
                        .collect()
                };

            let mut commit_msgs = Vec::new();
            for commit_id in &requested_commit_ids {
                if let Some(verified) = commit_by_id.get(commit_id) {
                    let msg: Hdl::Message = SyncMessage::LooseCommit {
                        id,
                        commit: verified.signed().clone(),
                        blob: verified.blob().clone(),
                        sender_heads: RemoteHeads {
                            counter: self.send_counter.next(conn.peer_id()).await,
                            heads: heads.clone(),
                        },
                    }
                    .into();
                    commit_msgs.push((true, msg));
                }
            }

            let mut fragment_msgs = Vec::new();
            for frag_id in &requested_fragment_ids {
                if let Some(verified) = fragment_by_id.get(frag_id) {
                    let msg: Hdl::Message = SyncMessage::Fragment {
                        id,
                        fragment: verified.signed().clone(),
                        blob: verified.blob().clone(),
                        sender_heads: RemoteHeads {
                            counter: self.send_counter.next(conn.peer_id()).await,
                            heads: heads.clone(),
                        },
                    }
                    .into();
                    fragment_msgs.push((false, msg));
                }
            }

            (commit_msgs, fragment_msgs)
        };

        // Send all messages concurrently using FuturesUnordered
        let mut send_futures: FuturesUnordered<_> = commit_messages
            .into_iter()
            .chain(fragment_messages)
            .map(|(is_commit, msg)| async move {
                let result = conn.send(&msg).await;
                (is_commit, result)
            })
            .collect();

        let mut commits_sent = 0;
        let mut fragments_sent = 0;

        while let Some((is_commit, result)) = send_futures.next().await {
            match result {
                Ok(()) => {
                    if is_commit {
                        commits_sent += 1;
                    } else {
                        fragments_sent += 1;
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "failed to send requested data");
                    #[cfg(feature = "metrics")]
                    crate::metrics::requested_data_send_failure();
                }
            }
        }

        Ok(SendCount {
            commits: commits_sent,
            fragments: fragments_sent,
        })
    }

    /// Insert a commit locally, persisting to storage before updating in-memory state.
    ///
    /// Storage writes happen first for cancel safety: if the future is
    /// dropped between the storage write and the in-memory update,
    /// [`hydrate`](Self::hydrate) will rebuild correctly from storage.
    /// Content-addressed storage makes the writes idempotent, so
    /// duplicates are harmless (just a redundant I/O round-trip).
    ///
    /// # Errors
    ///
    /// Returns a storage error if persistence fails.
    async fn insert_commit_locally(
        &self,
        putter: &Putter<Async, E::Storage>,
        verified_meta: VerifiedMeta<LooseCommit>,
    ) -> Result<bool, MutationError<E::StorageError>> {
        ingest::insert_commit_locally(&self.minimized_tree_store, putter, verified_meta).await
    }

    /// Insert a fragment locally, persisting to storage before updating in-memory state.
    ///
    /// See [`insert_commit_locally`](Self::insert_commit_locally) for cancel safety rationale.
    ///
    /// # Errors
    ///
    /// Returns a storage error if persistence fails.
    async fn insert_fragment_locally(
        &self,
        putter: &Putter<Async, E::Storage>,
        verified_meta: VerifiedMeta<Fragment>,
    ) -> Result<bool, MutationError<E::StorageError>> {
        ingest::insert_fragment_locally(&self.minimized_tree_store, putter, verified_meta).await
    }

    /// Re-minimize a sedimentree in the minimized tree store.
    ///
    /// Prunes dominated fragments and loose commits covered by fragments,
    /// keeping only the minimal covering. Storage retains the full history.
    async fn minimize_tree(&self, id: SedimentreeId) {
        ingest::minimize_tree(&self.minimized_tree_store, &self.depth_metric, id).await;
    }

    /// Get a sedimentree from the minimized tree store, hydrating it from
    /// durable storage on a miss. The returned tree is already minimized for
    /// wire use (fingerprint summaries / resolvers). Returns `None` if the
    /// tree does not exist. See [`ingest::get_or_hydrate`].
    async fn get_or_hydrate(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Sedimentree>, IoError<Async, E::Storage, Conn, Hdl::Message>> {
        ingest::get_or_hydrate(
            &self.minimized_tree_store,
            &self.storage,
            &self.depth_metric,
            id,
        )
        .await
        .map_err(IoError::Storage)
    }
}

// The spawning methods (`listen` + `full_sync_with_peer`) share their own
// `impl` block because both `Spawn` `'static` futures (`Async::dispatch_task`
// for inbound handlers, `Async::doc_sync_task` for per-document cold-start
// fan-out) and so require bounds the rest of the sync surface does not:
// `'a: 'static` and `NodeTasks`. Every real deployment uses a `'static`
// `Subduction`, so this is not a practical restriction.
impl<
    Async: SubductionFutureForm<'static, Conn, Hdl::Message>
        + NodeTasks<'static, E, Conn, Hdl::Message, Hdl, Metric>
        + 'static,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + 'static,
    Hdl: Handler<Async, Conn> + RemoteHeadsNotifier<Async>,
    Metric: DepthMetric,
> Subduction<'static, Async, E, Conn, Hdl, Metric>
where
    Hdl::Message: From<SyncMessage>,
    Hdl::HandlerError: Into<ListenError<Async, E::Storage, Conn, Hdl::Message>>,
    ManagedConnection<Conn, Async, E::Timer>: ManagedCall<
            Async,
            Hdl::Message,
            SendError = <Conn as Connection<Async, Hdl::Message>>::SendError,
        >,
{
    /// Check whether to await ongoing requests completion before subscribing
    ///
    /// When we receive a request for a document that we don't hold we need to forward those
    /// requests on to other connected peers and wait for those peers to respond before we respond
    /// to the originating peer. If we have multiple concurrent requests for the same document then
    /// we want to forward that request once and have all the concurrent originators wait on the
    /// same outgoing requests. This method provides the answer to "should I wait for an ongoing
    /// request before responding".
    ///
    /// More specifically this method checks if there is an ongoing request for the document using
    /// [`upstream_fetch::InFlightFetches`] and, if there is no such request but the document is
    /// not available locally, creates one and waits for it.
    ///
    /// Returns
    ///
    /// - `false` if:
    ///     - the `originator` isn't authorized to fetch
    ///     - the document is present _and there is no ongoing request_ (note
    ///       that the document could be present because we are in the process
    ///       of resolving an ongoing upstream request)
    /// - `true` if the originator is authorized and
    ///     - there is an ongoing request for the document
    ///     - the document was not present locally (i.e. we have begun an
    ///       ongoing fetch)
    ///
    /// Really though, if this returns `false` then you can just immediately
    /// return
    pub(crate) async fn hold_for_upstream_fetch(
        self: &Arc<Self>,
        id: SedimentreeId,
        originator: PeerId,
    ) -> bool {
        use upstream_fetch::FetchSlot;

        // If the requestor is not authorized then there's no need to hold
        let Ok(fetcher) = self.storage.get_fetcher(originator, id).await else {
            return false;
        };

        // A fetch already in flight is joined even if it has ingested a
        // partial result from one of several upstreams.
        let done = if let Some(done) = self.in_flight_fetches.join(id).await {
            done
        } else {
            let missing = !self.holds_locally(&fetcher).await;
            // A request could have begun whilst we were calling `holds_locally`
            // so we need to re-check for in flight fetches
            match self.in_flight_fetches.join_or_claim(id, missing).await {
                // We're still waiting for an ongoing request
                FetchSlot::Joined(done) => done,
                // We started a fresh request, need to actually spawn it
                FetchSlot::Claimed(done, token) => {
                    self.spawner.spawn(Async::forward_subscription_task(
                        Arc::clone(self),
                        id,
                        originator,
                        Some(token),
                    ));
                    done
                }
                // Held locally and nobody is fetching: answer right away.
                FetchSlot::NothingInFlight => return false,
            }
        };

        let _ = self
            .timer
            .timeout(self.default_roundtrip_timeout / 2, Async::fetch_done(done))
            .await;
        true
    }

    /// Post-handler hook for an inbound subscribe to `id` from `originator`
    /// that was answered from local data: forward it upstream, detached from
    /// the dispatch so a slow upstream never holds the per-peer permit.
    ///
    /// Re-checks authorization first — the handler returns `Ok` even after
    /// sending `Unauthorized`, so handler success alone is too permissive a
    /// gate (see `design/sync/subscriptions.md#authorization-gate`).
    pub(crate) async fn forward_subscription_in_background(
        self: &Arc<Self>,
        id: SedimentreeId,
        originator: PeerId,
    ) {
        if self
            .storage
            .policy()
            .authorize_fetch(originator, id)
            .await
            .is_ok()
        {
            self.spawner.spawn(Async::forward_subscription_task(
                Arc::clone(self),
                id,
                originator,
                None,
            ));
        }
    }

    /// Whether anything is held for `fetcher`'s sedimentree, resident or
    /// durable. An explicitly registered empty tree counts as held.
    ///
    /// Deliberately cheap: neither clones nor minimizes a resident tree, nor
    /// hydrates a cold one. A storage error is treated as "held" so that a
    /// failing store degrades to the immediate-response path rather than
    /// stalling every request.
    async fn holds_locally(&self, fetcher: &Fetcher<Async, E::Storage>) -> bool {
        // Bind first: a store entry must not outlive this statement, or it
        // would be held across the storage await below.
        let resident = matches!(
            fetcher
                .coordination()
                .lookup(&self.minimized_tree_store)
                .await,
            Resident::Hit(_)
        );
        resident || !matches!(fetcher.contains_sedimentree_id().await, Ok(false))
    }

    /// Listen for incoming messages and dispatch them through the handler.
    ///
    /// This method runs indefinitely, processing messages as they arrive.
    /// If no peers are connected, it will wait until a peer connects.
    ///
    /// Each inbound message is dispatched as its own task via the configured
    /// [`Spawn`](crate::spawn::Spawn), so independent handlers
    /// (e.g. batch-sync requests for different sedimentrees) run in parallel
    /// across worker threads on `Sendable` and concurrently on `Local`. A
    /// completion channel reports each task's outcome back so a broken
    /// connection is still torn down on a handler error.
    ///
    /// The handler stored on this instance receives each decoded message
    /// and decides what to do with it. For the standard sync protocol,
    /// this is a [`SyncHandler`].
    ///
    /// # Errors
    ///
    /// * Returns `ListenError` if a handler error signals a broken connection.
    #[allow(clippy::too_many_lines)]
    #[tracing::instrument(name = "listen", level = "info", skip_all)]
    pub async fn listen(
        self: Arc<Self>,
    ) -> Result<(), ListenError<Async, E::Storage, Conn, Hdl::Message>> {
        tracing::info!("starting Subduction listener with spawned dispatch");

        let handler = &self.handler;

        #[allow(clippy::type_complexity)]
        let (done_tx, done_rx): (
            async_channel::Sender<DispatchOutcome<Conn, Async, Hdl::HandlerError>>,
            async_channel::Receiver<DispatchOutcome<Conn, Async, Hdl::HandlerError>>,
        ) = async_channel::unbounded();

        // Dispatch admission is per-peer, enforced upstream in the connection
        // manager (a reader acquires its peer's permit before forwarding); the
        // listener just drains the queue and spawns.
        loop {
            futures::select_biased! {
                done = done_rx.recv().fuse() => {
                    if let Ok(outcome) = done {
                        // Every received outcome means one dispatch task ended.
                        #[cfg(feature = "metrics")]
                        crate::metrics::dispatch_inflight_dec();

                        match outcome {
                            DispatchOutcome::Completed { conn, result: Err(e) } => {
                                #[cfg(feature = "metrics")]
                                crate::metrics::dispatch_completed("err");

                                let peer_id = conn.peer_id();
                                tracing::error!(
                                    peer = %peer_id,
                                    error = %e,
                                    "error dispatching message"
                                );

                                self.remove_connection(&conn).await;
                                tracing::debug!(peer = %peer_id, "removed failed connection");
                            }
                            DispatchOutcome::Completed { result: Ok(()), .. } => {
                                #[cfg(feature = "metrics")]
                                crate::metrics::dispatch_completed("ok");
                            }
                            DispatchOutcome::Aborted => {
                                #[cfg(feature = "metrics")]
                                crate::metrics::dispatch_completed("aborted");
                            }
                        }
                    }
                }

                resp_result = self.response_queue.recv().fuse() => {
                    if let Ok((conn, msg)) = resp_result {
                        let peer_id = conn.peer_id();
                        if let Some(resp) = msg.try_as_batch_sync_response() {
                            let consumed = match self.mux_for_connection(&conn).await {
                                Some(mux) => mux.resolve_pending(resp).await,
                                None => false,
                            };
                            if consumed {
                                tracing::debug!(peer = %peer_id, "routed BatchSyncResponse to pending caller");
                            } else {
                                tracing::warn!(
                                    peer = %peer_id,
                                    "BatchSyncResponse had no pending caller"
                                );
                                #[cfg(feature = "metrics")]
                                crate::metrics::late_response();
                            }
                        } else {
                            tracing::warn!(
                                peer = %peer_id,
                                "non-BatchSyncResponse message arrived on response_queue — dropping"
                            );
                        }
                    } else {
                        tracing::info!("response queue closed");
                        break;
                    }
                }

                // Teardown outranks new work: a last-place
                // `connection_closed` starves under load, its bounded
                // channel fills, and the cleanup tasks feeding it park.
                // Completions and responses stay first — they release
                // permits and resolve waiting callers.
                closed_result = self.connection_closed.recv().fuse() => {
                    if let Ok((conn_id, conn)) = closed_result {
                        let peer_id = conn.peer_id();
                        tracing::warn!(conn = %conn_id, peer = %peer_id, "connection closed, removing");
                        self.remove_connection(&conn).await;
                    } else {
                        // Must break: a permanently-ready arm above
                        // `msg_queue` would starve dispatch forever.
                        tracing::info!("connection-closed channel closed");
                        break;
                    }
                }

                received = self.msg_queue.recv().fuse() => {
                    // The per-peer permit was acquired upstream in the
                    // connection reader and rides the queue here; it's moved
                    // into the dispatch task and released on completion.
                    if let Ok(queued) = received {
                        #[cfg(feature = "metrics")]
                        crate::metrics::msg_queue_dwell(queued.enqueued_at.elapsed().as_secs_f64());
                        let QueuedDispatch { conn, msg, permit, .. } = queued;
                        let peer_id = conn.peer_id();
                        // Don't Debug-format `msg` — it can embed commit/blob bytes.
                        tracing::trace!(peer = %peer_id, "listener received message");

                        if let Some(resp) = msg.try_as_batch_sync_response() {
                            tracing::debug!(
                                peer = %peer_id,
                                "BatchSyncResponse arrived via msg_queue (expected response_queue) — routing to multiplexer"
                            );
                            let consumed = match self.mux_for_connection(&conn).await {
                                Some(mux) => mux.resolve_pending(resp).await,
                                None => false,
                            };
                            if !consumed {
                                tracing::warn!(
                                    peer = %peer_id,
                                    "BatchSyncResponse via safety net had no pending caller"
                                );
                                #[cfg(feature = "metrics")]
                                crate::metrics::late_response();
                            }
                            // Not a dispatch — `permit` drops here, releasing the slot.
                            continue;
                        }

                        let propagate = msg
                            .try_as_subscribe_request()
                            .map(|sed_id| (sed_id, peer_id));

                        // Increment before spawning; the matching decrement
                        // happens in the `done_rx` arm when the task reports
                        // its outcome (guaranteed exactly once per task).
                        #[cfg(feature = "metrics")]
                        crate::metrics::dispatch_inflight_inc();

                        self.spawner.spawn(Async::dispatch_task(
                            Arc::clone(&self),
                            handler.clone(),
                            conn.clone(),
                            msg,
                            propagate,
                            done_tx.clone(),
                            permit,
                        ));
                    } else {
                        tracing::info!("SyncMessage queue closed");
                        break;
                    }
                }
            }
        }

        drop(done_tx);

        while let Ok(outcome) = done_rx.recv().await {
            if let DispatchOutcome::Completed {
                conn,
                result: Err(e),
            } = outcome
            {
                tracing::error!(
                    peer = %conn.peer_id(),
                    error = %e,
                    "error dispatching message during shutdown"
                );
            }
        }

        Ok(())
    }

    /// Sync all known [`Sedimentree`]s with a single peer.
    ///
    /// This is the single-peer counterpart of [`full_sync_with_all_peers`](Self::full_sync_with_all_peers).
    /// Each document's sync is **spawned onto the runtime** (via the configured
    /// [`Spawn`](crate::spawn::Spawn)) so that — on a `Sendable`
    /// multi-threaded runtime — independent documents verify, ingest, and
    /// minimize in parallel across worker threads rather than all draining
    /// through one caller task. On `Local` (Wasm) the spawner runs tasks on the
    /// same thread, preserving today's concurrency-without-parallelism.
    ///
    /// All documents are spawned at once (no in-flight cap), matching the
    /// concurrency level of the pre-spawn single-task fan-out. A shared results
    /// channel collects each task's outcome and doubles as the join mechanism,
    /// since [`Spawn`](crate::spawn::Spawn) discards task output.
    ///
    /// Errors are collected rather than short-circuiting, so a failure on one
    /// sedimentree does not prevent the rest from syncing.
    #[allow(clippy::type_complexity)]
    #[tracing::instrument(
        name = "full_sync_with_peer",
        level = "debug",
        skip_all,
        fields(peer = %peer_id, subscribe)
    )]
    pub async fn full_sync_with_peer(
        self: &Arc<Self>,
        peer_id: &PeerId,
        subscribe: bool,
        timeout: CallTimeout,
    ) -> (
        bool,
        SyncStats,
        Vec<(
            Authenticated<Conn, Async>,
            CallError<<Conn as Connection<Async, Hdl::Message>>::SendError>,
        )>,
        Vec<(
            SedimentreeId,
            IoError<Async, E::Storage, Conn, Hdl::Message>,
        )>,
    ) {
        tracing::info!(peer = %peer_id, "requesting batch sync for all sedimentrees with peer");
        // Enumerate from storage (complete across evictions), mirroring
        // `full_sync_with_all_peers`. Using the resident set here would
        // silently skip cold/evicted documents, contradicting "all known".
        // Each per-document `sync_with_peer` hydrates through the tree store,
        // so a bounded store stays bounded even across a full sweep.
        let tree_ids = self.sedimentree_ids().await;

        // Shared results channel. Each spawned per-document task reports its
        // outcome here; the channel is the join mechanism (`Spawn` discards task
        // output). Unbounded so the fan-out concurrency level is unbounded: one
        // in-flight task per document.
        let (tx, rx) =
            async_channel::unbounded::<DocSyncResult<Async, E::Storage, Conn, Hdl::Message>>();

        let mut had_success = false;
        let mut stats = SyncStats::new();
        let mut call_errs = Vec::new();
        let mut io_errs = Vec::new();

        // Abort any still-running per-document task if this future is dropped
        // before the drain below completes (e.g. a cancelled caller). Without
        // this, `spawn`'d tasks would detach and run to self-termination,
        // holding an `Arc` clone of the node, breaking structured concurrency.
        let mut guard = AbortOnDrop::new();
        let mut outstanding = 0usize;
        for id in tree_ids {
            guard.push(self.spawner.spawn(Async::doc_sync_task(
                Arc::clone(self),
                *peer_id,
                id,
                subscribe,
                timeout,
                tx.clone(),
            )));
            outstanding += 1;
        }

        // Drop our sender so the channel closes once every spawned task's
        // sender clone is gone, then drain results until close. We drain to
        // channel-closed (not to `outstanding == 0`) so that a task which exits
        // without sending — e.g. a panic before `tx.send` — cannot wedge the
        // loop or make it return early silently; instead the channel closes and
        // we surface the discrepancy below.
        drop(tx);
        while let Ok((done_id, result)) = rx.recv().await {
            outstanding -= 1;
            match result {
                Ok((success, step_stats, step_errs)) => {
                    had_success |= success;
                    stats.commits_received += step_stats.commits_received;
                    stats.fragments_received += step_stats.fragments_received;
                    stats.commits_sent += step_stats.commits_sent;
                    stats.fragments_sent += step_stats.fragments_sent;
                    call_errs.extend(step_errs);
                }
                Err(e) => {
                    tracing::error!(tree = ?done_id, peer = %peer_id, error = %e, "failed to sync sedimentree with peer");
                    io_errs.push((done_id, e));
                }
            }
        }

        if outstanding != 0 {
            tracing::warn!(
                outstanding,
                "full_sync_with_peer: per-document sync task(s) finished without reporting a result (likely panicked)"
            );
        }

        // `guard` drops here with every tracked task already finished, so it
        // aborts nothing; it only fires if this future is dropped mid-drain.
        (had_success, stats, call_errs, io_errs)
    }
}

impl<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message>,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + Clone + 'static,
    Hdl: Handler<Async, Conn>,
    Metric: DepthMetric,
> Subduction<'a, Async, E, Conn, Hdl, Metric>
{
    /// The node's minimized tree store.
    ///
    /// Read it for observability, such as a resident-count gauge. Writing to
    /// it directly bypasses the node's coordination; see
    /// [`MinimizedTreeStore`] for the contract.
    #[must_use]
    pub const fn minimized_tree_store(&self) -> &E::MinimizedTreeStore {
        &self.minimized_tree_store
    }
}

// ---------------------------------------------------------------------------
// Test-only observability surface.
//
// Gated as one block so the test-introspection API stays in one place and
// out of the production `impl`s. Reads internal state to assert invariants.
// ---------------------------------------------------------------------------

#[cfg(any(feature = "test_utils", test))]
impl<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message>,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + Clone + 'static,
    Hdl: Handler<Async, Conn>,
    Metric: DepthMetric,
> Subduction<'a, Async, E, Conn, Hdl, Metric>
{
    /// Number of multiplexers currently registered for `peer_id`.
    ///
    /// One multiplexer is created per connection, so at a quiescent point
    /// this equals [`connection_count`](Self::connection_count).
    pub async fn mux_count(&self, peer_id: &PeerId) -> usize {
        self.multiplexers.lock().await.count(peer_id)
    }

    /// Number of connections currently registered for `peer_id`.
    pub async fn connection_count(&self, peer_id: &PeerId) -> usize {
        self.connections
            .lock()
            .await
            .get(peer_id)
            .map_or(0, NonEmpty::len)
    }

    /// Whether the connection/multiplexer invariant holds for `peer_id`:
    /// a connected peer has at least one multiplexer, and a disconnected
    /// peer has none.
    ///
    /// This is the presence/absence form the `expect("multiplexer
    /// exists...")` sites depend on, not strict per-connection equality:
    /// the non-last [`remove_connection`](Self::remove_connection) path
    /// drops a connection without dropping its mux, so `mux_count` can
    /// exceed `connection_count` while the peer is still connected.
    pub async fn conn_mux_invariant_holds(&self, peer_id: &PeerId) -> bool {
        let conns = self.connection_count(peer_id).await;
        let muxes = self.mux_count(peer_id).await;
        if conns > 0 { muxes > 0 } else { muxes == 0 }
    }

    /// Current per-peer send-counter value without incrementing it, or
    /// `None` if the peer has no counter (never stamped).
    ///
    /// Test-only observability for asserting that counters survive
    /// disconnects.
    pub async fn send_counter_value(&self, peer_id: &PeerId) -> Option<u64> {
        self.send_counter.peek(peer_id).await
    }

    /// Advance the per-peer send counter once, returning the new value.
    ///
    /// Test-only: lets a test put a peer's counter into a known non-zero
    /// state so later behavior is observable.
    pub async fn stamp_send_counter(&self, peer_id: PeerId) -> u64 {
        self.send_counter.next(peer_id).await
    }

    /// Outgoing-subscription claims held for a peer, or `None` if it has
    /// none. Test-only observability.
    pub async fn outgoing_claims(&self, peer_id: &PeerId) -> Option<Set<SedimentreeId>> {
        self.outgoing_subscriptions
            .lock()
            .await
            .get(peer_id)
            .cloned()
    }

    /// Insert an outgoing-subscription claim directly.
    ///
    /// Test-only: stands in for a claim left behind by an interrupted
    /// teardown.
    pub async fn insert_outgoing_claim_for_test(&self, peer_id: PeerId, id: SedimentreeId) {
        self.outgoing_subscriptions
            .lock()
            .await
            .entry(peer_id)
            .or_default()
            .insert(id);
    }
}

impl<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message>,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + 'a,
    Hdl: Handler<Async, Conn>,
    Metric: DepthMetric,
> Drop for Subduction<'a, Async, E, Conn, Hdl, Metric>
{
    fn drop(&mut self) {
        self.storage.state.close();
        self.abort_manager_handle.abort();
        self.abort_listener_handle.abort();
    }
}

impl<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message>,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + 'a,
    Hdl: Handler<Async, Conn>,
    Metric: DepthMetric,
> ConnectionPolicy<Async> for Subduction<'a, Async, E, Conn, Hdl, Metric>
{
    type ConnectionDisallowed = ConnectionDisallowed<Async, E>;

    fn authorize_connect(
        &self,
        peer_id: PeerId,
    ) -> Async::Future<'_, Result<(), Self::ConnectionDisallowed>> {
        self.storage.policy().authorize_connect(peer_id)
    }
}

impl<
    'a,
    Async: SubductionFutureForm<'a, Conn, Hdl::Message>,
    E: Effects<Async>,
    Conn: Connection<Async, Hdl::Message> + PartialEq + 'a,
    Hdl: Handler<Async, Conn>,
    Metric: DepthMetric,
> StoragePolicy<Async> for Subduction<'a, Async, E, Conn, Hdl, Metric>
{
    type FetchDisallowed = E::FetchDisallowed;
    type PutDisallowed = E::PutDisallowed;

    fn authorize_fetch(
        &self,
        peer: PeerId,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::FetchDisallowed>> {
        self.storage.policy().authorize_fetch(peer, sedimentree_id)
    }

    fn authorize_put(
        &self,
        requestor: PeerId,
        author: VerifiedAuthor,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::PutDisallowed>> {
        self.storage
            .policy()
            .authorize_put(requestor, author, sedimentree_id)
    }

    fn filter_authorized_fetch(
        &self,
        peer: PeerId,
        ids: Vec<SedimentreeId>,
    ) -> Async::Future<'_, Vec<SedimentreeId>> {
        self.storage.policy().filter_authorized_fetch(peer, ids)
    }
}

/// A trait alias for the kinds of futures that can be used with Subduction.
///
/// This helps us switch between `Send` and `!Send` futures via type parameter
/// rather than creating `Send` and `!Send` versions of the entire Subduction implementation.
///
/// Similarly, the trait alias helps us avoid repeating the same complex trait bounds everywhere,
/// and needing to update them in many places if the constraints change.
///
/// Note: [`NodeTasks`] is _not_ a supertrait here — it is only required
/// on the constructor methods that build the listener future, keeping the
/// handler type `Hdl` out of the main `Subduction` struct definition.
pub trait SubductionFutureForm<
    'a,
    Conn: Connection<Self, WireMsg> + PartialEq + 'a,
    WireMsg: Encode + Decode + Clone + Send + Debug + 'static,
>:
    FutureForm
    + RunManager<Authenticated<Conn, Self>, WireMsg>
    + Sized
    + peers::SendPushes<Conn, WireMsg>
    + upstream_fetch::AwaitFetch
{
}

impl<
    'a,
    Conn: Connection<Async, WireMsg> + PartialEq + 'a,
    WireMsg: Encode + Decode + Clone + Send + Debug + 'static,
    Async: FutureForm
        + RunManager<Authenticated<Conn, Async>, WireMsg>
        + peers::SendPushes<Conn, WireMsg>
        + upstream_fetch::AwaitFetch
        + Sized,
> SubductionFutureForm<'a, Conn, WireMsg> for Async
{
}

/// Result of a single document's sync, as sent back through the fan-out
/// channel by a spawned [`NodeTasks`] task.
#[allow(clippy::type_complexity)]
pub type DocSyncResult<Async, Store, Conn, WireMsg> = (
    SedimentreeId,
    Result<
        (
            bool,
            SyncStats,
            Vec<(
                Authenticated<Conn, Async>,
                CallError<<Conn as Connection<Async, WireMsg>>::SendError>,
            )>,
        ),
        IoError<Async, Store, Conn, WireMsg>,
    >,
);

/// The completion outcome a spawned dispatch task reports to the listener,
/// specialized for a handler `Hdl`. A module-local alias (like [`DocSyncResult`])
/// so the `#[future_form]` macro can name it in the generated signatures.
pub type DispatchOutcomeFor<Conn, Async, Hdl> =
    DispatchOutcome<Conn, Async, <Hdl as Handler<Async, Conn>>::HandlerError>;

/// Construct a node's [`StoragePowerbox`] with the appropriate Local or
/// Sendable future bounds.
///
/// Separate from [`NodeTasks`] so that building a powerbox asks only for
/// the storage backend and policy, not a whole node's effects.
pub trait StorageTasks<Store: Storage<Self>, Policy, Trees: MinimizedTreeStore<Self>>:
    FutureForm + Sized
{
    /// Construct a fully initialized powerbox for a node and its handlers.
    /// Every mutation uses this tree store and spawner from its first submission.
    fn storage_powerbox<Sp: Spawn<Self> + Clone + Send + Sync + 'static>(
        storage: Store,
        policy: Arc<Policy>,
        minimized_tree_store: Trees,
        spawner: Sp,
    ) -> StoragePowerbox<Store, Policy, Self>;
}

#[future_form(
    Sendable where
        Store: Storage<Sendable> + Send + Sync + 'static,
        Store::Error: Send + 'static,
        Trees: MinimizedTreeStore<Sendable> + Send + Sync + 'static,
        Trees::Error: Send,
        Trees::Generation: Send + Sync,
    Local where
        Store: Storage<Local> + 'static,
        Store::Error: 'static,
        Trees: MinimizedTreeStore<Local> + 'static
)]
impl<Async: FutureForm, Store, Policy, Trees> StorageTasks<Store, Policy, Trees> for Async {
    fn storage_powerbox<Sp: Spawn<Self> + Clone + Send + Sync + 'static>(
        storage: Store,
        policy: Arc<Policy>,
        minimized_tree_store: Trees,
        spawner: Sp,
    ) -> StoragePowerbox<Store, Policy, Self> {
        let (requests, inbox) = async_channel::unbounded::<Request<Self, Store>>();
        let state = Arc::<StorageState>::default();
        let shutdown = state.clone();
        let task_spawner = spawner.clone();
        // The worker owns the store, so a `Local` store need not be `Send`. It
        // ends when the node shuts down, after starting every request already
        // admitted, so it never keeps a runtime or a task set alive.
        let worker = Async::from_future(async move {
            let start = |request: Request<Async, Store>| {
                let Request {
                    fetcher,
                    operation,
                    tracked,
                    reply,
                } = request;
                let minimized_tree_store = minimized_tree_store.clone();
                let _task = task_spawner.spawn(Async::from_future(async move {
                    let update = operation.update();
                    // Avoid notification clones when nobody observes this tree.
                    // A watcher joining mid-write waits for settlement, then scans.
                    let items = if tracked.observed() {
                        operation.items()
                    } else {
                        None
                    };
                    let result = tracked
                        .persist(
                            &minimized_tree_store,
                            operation.persist::<Async, Store>(
                                fetcher.storage(),
                                fetcher.sedimentree_id(),
                            ),
                            update,
                            items,
                        )
                        .await
                        .map_err(MutationError::Storage);
                    drop(reply.try_send(result));
                }));
            };
            loop {
                let received = core::pin::pin!(inbox.recv());
                let closed = core::pin::pin!(shutdown.wait_closed());
                match select(received, closed).await {
                    Either::Left((Ok(request), _)) => start(request),
                    Either::Left((Err(_), _)) | Either::Right(_) => break,
                }
            }
            while let Ok(request) = inbox.try_recv() {
                start(request);
            }
        });
        let spawn: Arc<SpawnWorker<Self>> = Arc::new(move |worker| {
            drop(spawner.spawn(worker));
        });
        StoragePowerbox::new(
            storage,
            policy,
            state,
            Submission::new(requests, worker, spawn),
        )
    }
}

/// Construct node tasks with the appropriate Local or Sendable future bounds.
///
/// Listener, dispatch, and document-sync work share this one implementation of
/// the runtime-form boundary. Their driving loops remain ordinary core methods;
/// the caller's [`Spawn`] implementation owns and supervises submitted tasks.
/// This trait does not provide another executor or require storage operations to
/// run through the network listener.
pub trait NodeTasks<
    'a,
    E: Effects<Self>,
    Conn: Connection<Self, WireMsg> + PartialEq + 'a,
    WireMsg: Encode + Decode + Clone + Send + Debug + 'static,
    Hdl: Handler<Self, Conn, Message = WireMsg> + RemoteHeadsNotifier<Self>,
    Metric: DepthMetric,
>:
    FutureForm
    + RunManager<Authenticated<Conn, Self>, WireMsg>
    + StorageTasks<E::Storage, E::Policy, E::MinimizedTreeStore>
    + peers::SendPushes<Conn, WireMsg>
    + upstream_fetch::AwaitFetch
    + Sized where
    Hdl::HandlerError: Into<ListenError<Self, E::Storage, Conn, WireMsg>>,
{
    /// Register the watch before scheduling its coordinator.
    #[allow(clippy::type_complexity)]
    fn start_watch(
        node: Arc<Subduction<'a, Self, E, Conn, Hdl, Metric>>,
        id: SedimentreeId,
    ) -> WatchStream
    where
        'a: 'static,
        ManagedConnection<Conn, Self, E::Timer>:
            ManagedCall<Self, WireMsg, SendError = <Conn as Connection<Self, WireMsg>>::SendError>;

    /// Construct the caller-owned finite fetch; dropping it cancels pending rounds.
    #[allow(clippy::type_complexity)]
    fn finite_fetch<'n>(
        node: &'n Subduction<'a, Self, E, Conn, Hdl, Metric>,
        id: SedimentreeId,
    ) -> Self::Future<'n, Result<Option<NonEmpty<Blob>>, crate::watch::LoadError>>
    where
        'a: 'static,
        ManagedConnection<Conn, Self, E::Timer>:
            ManagedCall<Self, WireMsg, SendError = <Conn as Connection<Self, WireMsg>>::SendError>;

    /// Construct the listener future; construction does not submit it to an executor.
    #[allow(clippy::type_complexity)]
    fn start_listener(
        subduction: Arc<Subduction<'a, Self, E, Conn, Hdl, Metric>>,
        abort_reg: AbortRegistration,
    ) -> Abortable<Self::Future<'a, ()>>
    where
        'a: 'static;

    /// Construct the spawnable future for syncing a single document.
    #[allow(clippy::type_complexity)]
    fn doc_sync_task(
        subduction: Arc<Subduction<'a, Self, E, Conn, Hdl, Metric>>,
        peer_id: PeerId,
        id: SedimentreeId,
        subscribe: bool,
        timeout: CallTimeout,
        sender: async_channel::Sender<DocSyncResult<Self, E::Storage, Conn, WireMsg>>,
    ) -> Self::Future<'static, ()>
    where
        'a: 'static,
        ManagedConnection<Conn, Self, E::Timer>:
            ManagedCall<Self, WireMsg, SendError = <Conn as Connection<Self, WireMsg>>::SendError>;

    /// Construct the spawnable future for handling one inbound message in the
    /// listen loop. Runs `handler.handle` bracketed by the subscription
    /// forwarding hooks (`Subduction::hold_for_upstream_fetch` before,
    /// `Subduction::forward_subscription_in_background` after), then reports
    /// `(conn, result)` back through `sender` so the listener's cleanup arm
    /// can tear down a broken connection on error.
    #[allow(clippy::type_complexity)]
    fn dispatch_task(
        subduction: Arc<Subduction<'static, Self, E, Conn, Hdl, Metric>>,
        handler: Arc<Hdl>,
        conn: Authenticated<Conn, Self>,
        msg: WireMsg,
        propagate: Option<(SedimentreeId, PeerId)>,
        sender: async_channel::Sender<DispatchOutcomeFor<Conn, Self, Hdl>>,
        permit: SemaphoreGuardArc,
    ) -> Self::Future<'static, ()>;

    /// Construct the detached task that forwards an inbound subscribe to
    /// `id` from `originator` upstream. If the caller claimed the shared
    /// fetch slot for `id` (`claim` is `Some`), the claim is released once
    /// forwarding completes so every waiter on it wakes.
    ///
    /// Detached from the requesting dispatch so a slow upstream never holds
    /// the per-peer permit, and so a waiter timing out cannot cancel
    /// ingestion or strand outgoing-subscription claims. Authorization is
    /// the caller's responsibility; both hooks check it before spawning.
    #[allow(clippy::type_complexity)]
    fn forward_subscription_task(
        subduction: Arc<Subduction<'static, Self, E, Conn, Hdl, Metric>>,
        id: SedimentreeId,
        originator: PeerId,
        claim: Option<upstream_fetch::FetchToken>,
    ) -> Self::Future<'static, ()>;
}

#[future_form(
    Sendable where
        Conn: Connection<Sendable, WireMsg> + PartialEq + Clone + Send + Sync + 'static,
        WireMsg: Encode + Decode + Clone + Send + Sync + Debug + From<SyncMessage> + 'static,
        E: SendableEffects,
        Metric: DepthMetric + Send + Sync + 'static,
        Hdl: Handler<Sendable, Conn, Message = WireMsg> + RemoteHeadsNotifier<Sendable> + Send + Sync + 'static,
        Hdl::HandlerError: Into<ListenError<Sendable, E::Storage, Conn, WireMsg>> + Send + 'static,
        Conn::DisconnectionError: Send + 'static,
        Conn::RecvError: Send + 'static,
        Conn::SendError: Send + 'static,
    Local where
        Conn: Connection<Local, WireMsg> + PartialEq + Clone + 'static,
        WireMsg: Encode + Decode + Clone + Send + Debug + From<SyncMessage> + 'static,
        E: LocalEffects,
        Metric: DepthMetric + 'static,
        Hdl: Handler<Local, Conn, Message = WireMsg> + RemoteHeadsNotifier<Local> + 'static,
        Hdl::HandlerError: Into<ListenError<Local, E::Storage, Conn, WireMsg>>
)]
impl<'a, Async: FutureForm, E: Effects<Async>, Conn, WireMsg, Hdl, Metric>
    NodeTasks<'a, E, Conn, WireMsg, Hdl, Metric> for Async
where
    Hdl: Handler<Async, Conn, Message = WireMsg> + RemoteHeadsNotifier<Async>,
    Hdl::HandlerError: Into<ListenError<Async, E::Storage, Conn, WireMsg>>,
    WireMsg: Encode + Decode + Clone + Send + Debug + From<SyncMessage> + 'static,
{
    #[allow(clippy::type_complexity)]
    fn start_watch(
        node: Arc<Subduction<'a, Self, E, Conn, Hdl, Metric>>,
        id: SedimentreeId,
    ) -> WatchStream
    where
        'a: 'static,
        ManagedConnection<Conn, Self, E::Timer>:
            ManagedCall<Self, WireMsg, SendError = <Conn as Connection<Self, WireMsg>>::SendError>,
    {
        let watch = node.storage.state.watch(id);
        let fetcher = node.storage.local_fetcher(id);
        let (sender, receiver) = async_channel::bounded(1);
        let spawner = node.spawner.clone();
        let terminal = Arc::new(spin::Mutex::new(None));
        let driver_terminal = terminal.clone();
        let abort = spawner.spawn(Async::from_future(async move {
            let result = {
                let node = &node;
                let rounds = watch_driver::connection_rounds(
                    node.connections_changed.clone(),
                    || async {
                        node.multiplexers
                            .lock()
                            .await
                            .snapshot()
                            .into_iter()
                            .map(|(conn, mux)| (conn.peer_id(), conn, mux))
                            .collect()
                    },
                    |conn, mux| async move { node.sync_stored_connection(conn, mux, id).await },
                );

                let work = watch_driver::follow(&fetcher, &watch, &sender, rounds);
                let closed = fetcher.coordination().wait_closed();
                futures::pin_mut!(closed, work);
                match select(closed, work).await {
                    Either::Left(_) => Err(crate::watch::LoadError::Closed),
                    Either::Right((result, _)) => result,
                }
            };
            drop(watch);
            // Close delivery without waiting for a stalled reader to make room.
            if let Err(error) = result {
                *driver_terminal.lock() = Some(error);
            }
        }));
        WatchStream::new(receiver, abort, terminal)
    }

    #[allow(clippy::type_complexity)]
    fn finite_fetch<'n>(
        node: &'n Subduction<'a, Self, E, Conn, Hdl, Metric>,
        id: SedimentreeId,
    ) -> Self::Future<'n, Result<Option<NonEmpty<Blob>>, crate::watch::LoadError>>
    where
        'a: 'static,
        ManagedConnection<Conn, Self, E::Timer>:
            ManagedCall<Self, WireMsg, SendError = <Conn as Connection<Self, WireMsg>>::SendError>,
    {
        Async::from_future(async move {
            let fetcher = node.storage.local_fetcher(id);
            if let Some(local) = snapshot::blobs(&fetcher).await? {
                return Ok(Some(local));
            }
            let peers = node.connected_peer_ids().await;
            // Uncapped rounds must not keep later candidates from starting.
            let rounds = peers.into_iter().map(|peer| async move {
                match node
                    .sync_peer(&peer, id, false, CallTimeout::Uncapped)
                    .await
                {
                    Ok(((success, _, _), supplied)) => Ok(success && supplied),
                    Err(IoError::ConnCall(_) | IoError::ConnSend(_) | IoError::ConnRecv(_)) => {
                        Ok(false)
                    }
                    Err(IoError::StorageInterrupted) => Err(crate::watch::LoadError::Closed),
                    Err(
                        error @ (IoError::Storage(_) | IoError::BlobMismatch(_) | IoError::Load(_)),
                    ) => Err(crate::watch::LoadError::Operation(error.to_string())),
                }
            });
            let mut rounds = rounds.collect::<FuturesUnordered<_>>();

            while let Some(result) = rounds.next().await {
                if result? && let Some(blobs) = snapshot::blobs(&fetcher).await? {
                    return Ok(Some(blobs));
                }
            }
            Ok(None)
        })
    }

    fn start_listener(
        subduction: Arc<Subduction<'a, Self, E, Conn, Hdl, Metric>>,
        abort_reg: AbortRegistration,
    ) -> Abortable<Self::Future<'a, ()>>
    where
        'a: 'static,
    {
        Abortable::new(
            Async::from_future(async move {
                if let Err(error) = subduction.listen().await {
                    tracing::info!(%error, "subduction listener disconnected");
                }
            }),
            abort_reg,
        )
    }

    fn doc_sync_task(
        subduction: Arc<Subduction<'a, Self, E, Conn, Hdl, Metric>>,
        peer_id: PeerId,
        id: SedimentreeId,
        subscribe: bool,
        timeout: CallTimeout,
        sender: async_channel::Sender<DocSyncResult<Self, E::Storage, Conn, WireMsg>>,
    ) -> Self::Future<'static, ()>
    where
        'a: 'static,
        ManagedConnection<Conn, Self, E::Timer>:
            ManagedCall<Self, WireMsg, SendError = <Conn as Connection<Self, WireMsg>>::SendError>,
    {
        Async::from_future(async move {
            let result = subduction
                .sync_with_peer(&peer_id, id, subscribe, timeout)
                .await;
            // Always send a result (even an error) so the driver's drain count
            // stays exact and a per-document failure can't wedge the loop. If
            // the receiver is already gone (driver dropped), there's nothing to
            // report to — discard.
            sender.send((id, result)).await.ok();
        })
    }

    fn dispatch_task(
        subduction: Arc<Subduction<'static, Self, E, Conn, Hdl, Metric>>,
        handler: Arc<Hdl>,
        conn: Authenticated<Conn, Self>,
        msg: WireMsg,
        propagate: Option<(SedimentreeId, PeerId)>,
        sender: async_channel::Sender<DispatchOutcomeFor<Conn, Self, Hdl>>,
        permit: SemaphoreGuardArc,
    ) -> Self::Future<'static, ()> {
        Async::from_future(async move {
            let _permit = permit;

            let mut completion = DispatchCompletion::new(sender);

            // We need to hold the inbound subscription here, before we've run
            // the fetch, then forward the subscription after the fetch
            // completes
            let held = match propagate {
                Some((id, originator)) => subduction.hold_for_upstream_fetch(id, originator).await,
                None => false,
            };

            let result = handler.handle(&conn, msg).await;

            if result.is_ok()
                && !held
                && let Some((id, originator)) = propagate
            {
                subduction
                    .forward_subscription_in_background(id, originator)
                    .await;
            }

            completion.complete(conn, result);
        })
    }

    fn forward_subscription_task(
        subduction: Arc<Subduction<'static, Self, E, Conn, Hdl, Metric>>,
        id: SedimentreeId,
        originator: PeerId,
        claim: Option<upstream_fetch::FetchToken>,
    ) -> Self::Future<'static, ()> {
        Async::from_future(async move {
            subduction.propagate_subscription(id, originator).await;
            if let Some(token) = claim {
                subduction.in_flight_fetches.finish(id, token).await;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        collections::bounded_sharded_map::BoundedShardedMap,
        connection::test_utils::{
            FailingSendMockConnection, InstantTimeout, TokioSpawn, test_signer,
        },
        handler::sync::SyncHandler,
        minimized_tree_store::memory::MemoryMinimizedTreeStore,
        nonce_cache::NonceCache,
        policy::open::OpenPolicy,
        storage::memory::MemoryStorage,
    };
    use alloc::collections::BTreeSet;
    use async_lock::Mutex;
    use future_form::Sendable;
    use sedimentree_core::{
        blob::Blob,
        collections::Map,
        depth::CountLeadingZeroBytes,
        fragment::Fragment,
        id::SedimentreeId,
        loose_commit::{LooseCommit, id::CommitId},
    };
    use subduction_crypto::signer::memory::MemorySigner;
    use testresult::TestResult;

    type ReconstructionHandler = SyncHandler<
        Sendable,
        Config<MemoryStorage, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn>,
        FailingSendMockConnection,
        CountLeadingZeroBytes,
    >;

    /// Keep submitted work unpolled to distinguish handing off cleanup from
    /// executing it. No scheduler progress is needed for cancellation safety.
    #[derive(Clone, Default)]
    struct RecordingSpawn(Arc<std::sync::Mutex<Vec<futures::future::BoxFuture<'static, ()>>>>);
    impl Spawn<Sendable> for RecordingSpawn {
        fn spawn(&self, future: futures::future::BoxFuture<'static, ()>) -> AbortHandle {
            let (handle, registration) = AbortHandle::new_pair();
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(Box::pin(async move {
                    let _result = Abortable::new(future, registration).await;
                }));
            handle
        }
    }

    #[tokio::test]
    async fn connection_changes_notify_on_registration_and_every_removal_path() -> TestResult {
        use crate::connection::test_utils::{MockConnection, new_test_subduction};
        use futures::FutureExt;

        let (node, _listener, _manager) = new_test_subduction();
        for removal in 0..4 {
            let conn = MockConnection::new().authenticated();
            let registered = node.connections_changed.listen();
            assert!(node.add_connection(conn.clone()).await?);
            assert!(registered.now_or_never().is_some());

            let removed = node.connections_changed.listen();
            match removal {
                0 => assert!(node.disconnect(&conn).await?),
                1 => assert!(node.disconnect_from_peer(&conn.peer_id()).await?),
                2 => node.disconnect_all().await?,
                _ => assert_eq!(node.remove_connection(&conn).await, Some(true)),
            }
            assert!(
                removed.now_or_never().is_some(),
                "removal path {removal} must wake connection observers"
            );
            assert!(node.multiplexers.lock().await.snapshot().is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn failure_cleanup_handoff_survives_cancellation() -> TestResult {
        use crate::connection::test_utils::MockConnection;
        let spawner = RecordingSpawn::default();
        let (node, _handler, _listener, _manager) = builder::SubductionBuilder::new()
            .signer(test_signer())
            .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
            .spawner(spawner.clone())
            .timer(InstantTimeout)
            .build::<Sendable, MockConnection>();
        let conn = MockConnection::new().authenticated();
        node.add_connection(conn.clone()).await?;

        // Cancellation while acquiring the second map lock cannot detach the
        // connection before cleanup has somewhere to go.
        let muxes = node.multiplexers.lock().await;
        let mut removal = Box::pin(node.remove_connection(&conn));
        assert!(futures::poll!(&mut removal).is_pending());
        drop(removal);
        drop(muxes);
        assert_eq!(node.connection_count(&conn.peer_id()).await, 1);
        assert!(
            spawner
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        );

        // Force suspension in post-removal subscription bookkeeping. Cleanup
        // must already be owned by the spawner, outside the cancelled caller.
        let subscriptions = node.subscriptions.lock().await;
        let mut removal = Box::pin(node.remove_connection(&conn));
        assert!(futures::poll!(&mut removal).is_pending());
        drop(removal);
        drop(subscriptions);
        assert_eq!(node.connection_count(&conn.peer_id()).await, 0);
        assert_eq!(node.remove_connection(&conn).await, None);
        let work = core::mem::take(
            &mut *spawner
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        assert_eq!(work.len(), 1, "one handoff, despite repeated removal");
        for task in work {
            task.await;
        }
        Ok(())
    }

    fn make_commit_parts() -> (CommitId, BTreeSet<CommitId>, Blob) {
        let contents = vec![0u8; 32];
        let blob = Blob::new(contents);
        (CommitId::new([0xCC; 32]), BTreeSet::new(), blob)
    }

    #[allow(clippy::type_complexity)]
    fn make_fragment_parts() -> (CommitId, BTreeSet<CommitId>, Vec<CommitId>, Blob) {
        let contents = vec![0u8; 32];
        let blob = Blob::new(contents);
        let head = CommitId::new([1u8; 32]);
        let boundary = BTreeSet::from([CommitId::new([2u8; 32])]);
        let checkpoints = vec![CommitId::new([3u8; 32])];
        (head, boundary, checkpoints, blob)
    }

    /// Keystone invariant for the minimized tree store: a tree must be fully
    /// reconstructable from durable storage alone, with no help from the
    /// store.
    ///
    /// Storage is the source of truth; the store holds derived data. Every
    /// write persists to storage *before* (or independent of) its store
    /// update, so dropping a tree from the store and reloading it from
    /// storage is lossless. This test pins that invariant — if a future
    /// change ever leaves data only in the store, eviction would silently
    /// lose it and this test fails.
    ///
    /// Procedure: write commits + fragments via the public store API,
    /// snapshot the resident (minimized) tree, evict it from the store
    /// *only* (`MemoryMinimizedTreeStore::evict` does not touch storage), rebuild
    /// from storage exactly as hydration does, and assert equality.
    #[tokio::test]
    async fn tree_is_reconstructable_from_storage_alone() -> TestResult {
        let minimized_tree_store =
            MemoryMinimizedTreeStore::from_map(BoundedShardedMap::with_key(0, 0));
        let connections = Arc::new(Mutex::new(Map::new()));
        let subscriptions = Arc::new(Mutex::new(Map::new()));
        let storage = <Sendable as StorageTasks<
            MemoryStorage,
            OpenPolicy,
            MemoryMinimizedTreeStore,
        >>::storage_powerbox(
            MemoryStorage::new(),
            Arc::new(OpenPolicy),
            minimized_tree_store.clone(),
            TokioSpawn,
        );
        let handler: Arc<ReconstructionHandler> = Arc::new(SyncHandler::new(
            minimized_tree_store.clone(),
            connections.clone(),
            subscriptions.clone(),
            storage.clone(),
            CountLeadingZeroBytes,
            TokioSpawn,
        ));

        let (subduction, _listener_fut, _actor_fut) = Subduction::new(
            handler,
            None,
            test_signer(),
            minimized_tree_store.clone(),
            connections,
            subscriptions,
            storage.clone(),
            PeerCounter::default(),
            NonceCache::default(),
            InstantTimeout,
            Duration::from_secs(30),
            CountLeadingZeroBytes,
            TokioSpawn,
        );

        let id = SedimentreeId::new([0x5A; 32]);

        // Write a commit and a fragment via the public (persist-only) API.
        let (_chead, cparents, cblob) = make_commit_parts();
        subduction
            .store_commit(id, CommitId::new([0xC0; 32]), cparents, cblob)
            .await?;

        let (fhead, fboundary, fcheckpoints, fblob) = make_fragment_parts();
        subduction
            .store_fragment(id, fhead, fboundary, &fcheckpoints, fblob)
            .await?;

        // Snapshot the resident tree, then evict it from the store
        // ONLY (this does not delete anything from storage). The writes ran
        // `minimize_tree`, so the resident wrapper is clean; take its inner
        // (minimal) tree for comparison with the rehydrated minimal form.
        let resident = minimized_tree_store
            .get_cloned(id)
            .await
            .ok_or("tree should be resident after writes")?
            .into_tree();
        let evicted = minimized_tree_store.evict(id).await;
        assert!(evicted.is_some(), "tree should have been in the map");
        assert!(
            minimized_tree_store.get_cloned(id).await.is_none(),
            "tree must be gone from the store after eviction"
        );

        // Reconstruct purely from storage, exactly as hydration does.
        let access = storage.local_fetcher(id);
        let loaded_commits: Vec<LooseCommit> = access
            .load_loose_commits()
            .await?
            .into_iter()
            .map(|vm| vm.payload().clone())
            .collect();
        let loaded_fragments: Vec<Fragment> = access
            .load_fragments()
            .await?
            .into_iter()
            .map(|vm| vm.payload().clone())
            .collect();

        assert!(
            !loaded_commits.is_empty() || !loaded_fragments.is_empty(),
            "storage must hold the persisted data after store eviction"
        );

        let rehydrated =
            Sedimentree::new(loaded_fragments, loaded_commits).minimize(&CountLeadingZeroBytes);

        assert_eq!(
            rehydrated, resident,
            "tree rebuilt from storage must equal the evicted resident tree \
             (storage is the source of truth; eviction must be lossless)"
        );

        Ok(())
    }

    /// A `Subduction` over in-memory storage, with handles on its resident tree map and storage.
    macro_rules! subduction_over_memory_storage {
        () => {{
            let sedimentrees: Arc<BoundedShardedMap<SedimentreeId, MinimizedSedimentree>> =
                Arc::new(BoundedShardedMap::with_key(0, 0));
            let connections = Arc::new(Mutex::new(Map::new()));
            let subscriptions = Arc::new(Mutex::new(Map::new()));
            let storage = StoragePowerbox::new(MemoryStorage::new(), Arc::new(OpenPolicy));
            let handler = Arc::new(SyncHandler::new(
                sedimentrees.clone(),
                connections.clone(),
                subscriptions.clone(),
                storage.clone(),
                CountLeadingZeroBytes,
                TestSpawn,
            ));
            let (subduction, _listener_fut, _actor_fut) = Subduction::<
                '_,
                Sendable,
                _,
                FailingSendMockConnection,
                _,
                _,
                _,
                InstantTimeout,
                _,
            >::new(
                handler,
                None,
                test_signer(),
                sedimentrees.clone(),
                connections,
                subscriptions,
                storage.clone(),
                PeerCounter::default(),
                NonceCache::default(),
                InstantTimeout,
                Duration::from_secs(30),
                CountLeadingZeroBytes,
                TestSpawn,
            );
            (subduction, sedimentrees, storage)
        }};
    }

    /// One record of a test history, stored through the public persist-only API.
    #[derive(Clone)]
    enum Record {
        Commit(CommitId, BTreeSet<CommitId>),
        Fragment(CommitId, BTreeSet<CommitId>, Vec<CommitId>),
    }

    /// Commit id with exactly `depth` leading zero bytes, unique by `n`.
    fn id_at_depth(n: u8, depth: usize) -> CommitId {
        let mut bytes = [0u8; 32];
        if let Some(slot) = bytes.get_mut(depth) {
            *slot = n;
        }
        if let Some(slot) = bytes.last_mut() {
            *slot = n;
        }
        CommitId::new(bytes)
    }

    fn set(ids: &[CommitId]) -> BTreeSet<CommitId> {
        ids.iter().copied().collect()
    }

    /// Fragment-covered histories: a root fragment with loose commits on top and a
    /// concurrent branch below its head; stacked fragments with a deeper one
    /// dominating them; and a chain fully absorbed by one fragment.
    #[allow(clippy::many_single_char_names)]
    fn histories() -> Vec<Vec<Record>> {
        let (r, a, h, x, y, b) = (
            id_at_depth(1, 0),
            id_at_depth(2, 0),
            id_at_depth(3, 1),
            id_at_depth(4, 0),
            id_at_depth(5, 0),
            id_at_depth(6, 0),
        );
        let root_fragment_with_tail = vec![
            Record::Commit(r, set(&[])),
            Record::Commit(a, set(&[r])),
            Record::Commit(h, set(&[a])),
            Record::Commit(x, set(&[h])),
            Record::Commit(y, set(&[x])),
            Record::Commit(b, set(&[a])),
            Record::Fragment(h, set(&[]), vec![r, a]),
        ];

        let (r2, a2, h1, c2, d2, h2, e2) = (
            id_at_depth(11, 0),
            id_at_depth(12, 0),
            id_at_depth(13, 1),
            id_at_depth(14, 0),
            id_at_depth(15, 0),
            id_at_depth(16, 2),
            id_at_depth(17, 0),
        );
        let stacked_fragments = vec![
            Record::Commit(r2, set(&[])),
            Record::Commit(a2, set(&[r2])),
            Record::Commit(h1, set(&[a2])),
            Record::Commit(c2, set(&[h1])),
            Record::Commit(d2, set(&[c2])),
            Record::Commit(h2, set(&[d2])),
            Record::Commit(e2, set(&[h2])),
            Record::Fragment(h1, set(&[]), vec![r2, a2]),
            Record::Fragment(h2, set(&[h1]), vec![c2, d2]),
        ];

        let (p, q, s, t, u) = (
            id_at_depth(21, 2),
            id_at_depth(22, 0),
            id_at_depth(23, 0),
            id_at_depth(24, 0),
            id_at_depth(25, 2),
        );
        let absorbed_chain = vec![
            Record::Commit(p, set(&[])),
            Record::Commit(q, set(&[p])),
            Record::Commit(s, set(&[q])),
            Record::Commit(t, set(&[s])),
            Record::Commit(u, set(&[t])),
            Record::Fragment(u, set(&[p]), vec![]),
        ];

        vec![root_fragment_with_tail, stacked_fragments, absorbed_chain]
    }

    /// Deterministic Fisher–Yates shuffle (no RNG dependency).
    fn shuffled(records: &[Record], seed: u64) -> Vec<Record> {
        let mut out = records.to_vec();
        let mut state = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        for i in (1..out.len()).rev() {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            #[allow(clippy::cast_possible_truncation)]
            let j = ((state >> 33) as usize) % (i + 1);
            out.swap(i, j);
        }
        out
    }

    /// Minimal case of the test below, found by searching its failing order:
    /// a fragment whose boundary is `h1`, then the commit `h1`, then `h1`'s
    /// parent `a`. Reloaded from storage the tree reports one set of heads; the
    /// resident tree that received the same three records one at a time reports
    /// another.
    #[tokio::test]
    #[allow(clippy::many_single_char_names)]
    async fn resident_heads_after_late_parent_match_reload() -> TestResult {
        let (subduction, sedimentrees, _storage) = subduction_over_memory_storage!();
        let id = SedimentreeId::new([0x5C; 32]);
        let (r, a, h1, c, d, h2) = (
            id_at_depth(11, 0),
            id_at_depth(12, 0),
            id_at_depth(13, 1),
            id_at_depth(14, 0),
            id_at_depth(15, 0),
            id_at_depth(16, 2),
        );

        subduction
            .store_fragment(id, h2, set(&[h1]), &[c, d], Blob::new(vec![1]))
            .await?;
        subduction
            .store_commit(id, h1, set(&[a]), Blob::new(vec![2]))
            .await?;
        subduction
            .store_commit(id, a, set(&[r]), Blob::new(vec![3]))
            .await?;
        let resident: BTreeSet<CommitId> = subduction
            .get_heads(id)
            .await?
            .unwrap_or_default()
            .into_iter()
            .collect();

        sedimentrees.remove(&id).await;
        let reloaded: BTreeSet<CommitId> = subduction
            .get_heads(id)
            .await?
            .unwrap_or_default()
            .into_iter()
            .collect();

        assert_eq!(
            resident, reloaded,
            "resident heads differ from heads reloaded from storage"
        );
        Ok(())
    }

    /// `get_heads` answers from the resident tree, which is fed one record at a
    /// time and re-minimized after each write; after an eviction or a restart it
    /// answers from the same records reloaded from storage and minimized at once.
    /// Storage holds every record, so the two answers must agree after every
    /// write, whatever order the records arrived in. A disagreement is a heads
    /// change that exists only in memory: a consumer indexing `get_heads` after
    /// each write (as a server-side heads index does) records heads that no
    /// reload will ever report again.
    #[tokio::test]
    async fn resident_heads_match_heads_reloaded_from_storage() -> TestResult {
        let (subduction, sedimentrees, storage) = subduction_over_memory_storage!();
        let access = storage.hydration_access();

        let mut tree_seed: u32 = 0;
        for (history_index, history) in histories().iter().enumerate() {
            for order_seed in 0..200u64 {
                tree_seed += 1;
                let mut id_bytes = [0x5B; 32];
                id_bytes[..4].copy_from_slice(&tree_seed.to_be_bytes());
                let id = SedimentreeId::new(id_bytes);

                let order = shuffled(history, order_seed);
                for (step, record) in order.iter().enumerate() {
                    let mut blob_bytes = tree_seed.to_be_bytes().to_vec();
                    blob_bytes.extend(step.to_be_bytes());
                    blob_bytes.extend(history_index.to_be_bytes());
                    let blob = Blob::new(blob_bytes);
                    match record.clone() {
                        Record::Commit(head, parents) => {
                            subduction.store_commit(id, head, parents, blob).await?;
                        }
                        Record::Fragment(head, boundary, checkpoints) => {
                            subduction
                                .store_fragment(id, head, boundary, &checkpoints, blob)
                                .await?;
                        }
                    }

                    let resident: BTreeSet<CommitId> = subduction
                        .get_heads(id)
                        .await?
                        .unwrap_or_default()
                        .into_iter()
                        .collect();

                    let stored_commits: Vec<LooseCommit> = access
                        .load_loose_commits::<Sendable>(id)
                        .await?
                        .into_iter()
                        .map(|vm| vm.payload().clone())
                        .collect();
                    let stored_fragments: Vec<Fragment> = access
                        .load_fragments::<Sendable>(id)
                        .await?
                        .into_iter()
                        .map(|vm| vm.payload().clone())
                        .collect();
                    let reloaded: BTreeSet<CommitId> =
                        Sedimentree::new(stored_fragments, stored_commits)
                            .heads(&CountLeadingZeroBytes)
                            .into_iter()
                            .collect();

                    assert_eq!(
                        resident, reloaded,
                        "history {history_index}, order seed {order_seed}, after step {step}: \
                         resident heads differ from heads reloaded from storage"
                    );
                }

                let resident: BTreeSet<CommitId> = subduction
                    .get_heads(id)
                    .await?
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                sedimentrees.remove(&id).await;
                let after_eviction: BTreeSet<CommitId> = subduction
                    .get_heads(id)
                    .await?
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                assert_eq!(
                    resident, after_eviction,
                    "history {history_index}, order seed {order_seed}: get_heads changed across an eviction"
                );
            }
        }

        Ok(())
    }
}
