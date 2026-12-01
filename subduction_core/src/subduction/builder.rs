//! Type-safe builder for [`Subduction`] instances.
//!
//! Eliminates the boilerplate of constructing shared state, wiring up
//! a [`SyncHandler`], and passing 13 arguments to [`Subduction::new`].
//!
//! # Required Fields
//!
//! Four fields must be set before calling [`build`] or
//! [`build_with_handler`]. These are tracked at the type level —
//! calling `build` on a builder with missing fields is a compile error.
//!
//! | Field | Setter | Purpose |
//! |-------|--------|---------|
//! | `signer` | [`.signer()`] | Peer identity and handshake signing |
//! | `spawner` | [`.spawner()`] | Platform-specific task spawning |
//! | `storage` | [`.storage()`] | Storage backend + authorization policy |
//! | `timer` | [`.timer()`] | Timeout strategy for roundtrip calls |
//!
//! # Optional Fields
//!
//! | Field | Setter | Default |
//! |-------|--------|---------|
//! | `discovery_id` | [`.discovery_id()`] | `None` |
//! | `depth_metric` | [`.depth_metric()`] | [`CountLeadingZeroBytes`] |
//! | `nonce_cache` | [`.nonce_cache()`] | [`NonceCache::default()`] |
//! | `minimized_tree_store` | [`.minimized_tree_store()`] | Unbounded [`MemoryMinimizedTreeStore`] |
//!
//! # Example
//!
//! ```ignore
//! use subduction_core::subduction::builder::{Built, SubductionBuilder};
//!
//! let Built { subduction, listener, manager, .. } = SubductionBuilder::new()
//!     .signer(signer)
//!     .storage(my_storage, Arc::new(policy))
//!     .spawner(TokioSpawn)
//!     .timer(InstantTimeout)
//!     .discovery_id(discovery_id)
//!     .build::<Sendable, MyConnection>();
//! ```
//!
//! `TokioSpawn`, `InstantTimeout`, and the mock connections live in
//! `subduction_core::connection::test_utils`, behind the `test_utils`
//! feature. Production nodes supply their own.
//!
//! The builder always produces a [`Config`] node. For an effects type of
//! your own, use [`Subduction::with_effects`].
//!
//! [`Subduction`]: super::Subduction
//! [`Config`]: crate::effects::config::Config
//! [`Subduction::new`]: super::Subduction::new
//! [`Subduction::with_effects`]: super::Subduction::with_effects
//! [`SyncHandler`]: crate::handler::sync::SyncHandler
//! [`build`]: SubductionBuilder::build
//! [`build_with_handler`]: SubductionBuilder::build_with_handler
//! [`.signer()`]: SubductionBuilder::signer
//! [`.spawner()`]: SubductionBuilder::spawner
//! [`.storage()`]: SubductionBuilder::storage
//! [`.timer()`]: SubductionBuilder::timer
//! [`.discovery_id()`]: SubductionBuilder::discovery_id
//! [`.depth_metric()`]: SubductionBuilder::depth_metric
//! [`.nonce_cache()`]: SubductionBuilder::nonce_cache
//! [`.minimized_tree_store()`]: SubductionBuilder::minimized_tree_store
//! [`CountLeadingZeroBytes`]: sedimentree_core::depth::CountLeadingZeroBytes
//! [`NonceCache::default()`]: crate::nonce_cache::NonceCache
//! [`MemoryMinimizedTreeStore`]: crate::minimized_tree_store::memory::MemoryMinimizedTreeStore

use alloc::sync::Arc;
use async_lock::Mutex;
use core::time::Duration;
use future_form::FutureForm;
use sedimentree_core::{
    collections::{Map, Set},
    depth::{CountLeadingZeroBytes, DepthMetric},
    id::SedimentreeId,
};

use crate::{
    authenticated::Authenticated,
    connection::{
        Connection,
        managed::{ManagedCall, ManagedConnection},
        manager::ManagerFuture,
        message::SyncMessage,
    },
    effects::config::Config,
    handler::{Handler, sync::SyncHandler},
    handshake::audience::DiscoveryId,
    minimized_tree_store::{MinimizedTreeStore, memory::MemoryMinimizedTreeStore},
    multiplexer::DEFAULT_ROUNDTRIP_TIMEOUT,
    nonce_cache::NonceCache,
    peer::{counter::PeerCounter, id::PeerId},
    policy::{connection::ConnectionPolicy, storage::StoragePolicy},
    remote_heads::RemoteHeadsNotifier,
    spawn::Spawn,
    storage::traits::Storage,
    timeout::Timeout,
};
use nonempty::NonEmpty;
use subduction_crypto::signer::Signer;

use super::{
    NodeTasks, Subduction, SubductionFutureForm, error::ListenError,
    listener_future::ListenerFuture,
};

/// Marker for a required builder field that hasn't been set yet.
///
/// Used as a type-level sentinel: [`SubductionBuilder`] methods that
/// require a field to be present are only available when the
/// corresponding generic parameter is _not_ `Unset`.
#[derive(Debug, Clone, Copy)]
pub struct Unset;

/// Type-safe builder for [`Subduction`] instances.
///
/// Required fields are tracked at the type level via [`Unset`]: the
/// [`build`](Self::build) method is only available once `Sign`, `Sp`,
/// `Store`, and `Timer` have all been replaced with concrete types.
///
/// Optional fields can be set in any order and have sensible defaults.
///
/// See the [module documentation](self) for a full example.
#[derive(Debug)]
pub struct SubductionBuilder<
    Sign = Unset,
    Sp = Unset,
    Store = Unset,
    Timer = Unset,
    Metric = CountLeadingZeroBytes,
    Trees = MemoryMinimizedTreeStore,
> {
    signer: Sign,
    spawner: Sp,
    storage: Store,
    timer: Timer,

    discovery_id: Option<DiscoveryId>,
    default_roundtrip_timeout: Option<Duration>,
    depth_metric: Metric,
    nonce_cache: Option<NonceCache>,
    send_counter: Option<PeerCounter>,
    minimized_tree_store: Trees,
}

// -----------------------------------------------------------------------
// Constructor
// -----------------------------------------------------------------------

impl
    SubductionBuilder<Unset, Unset, Unset, Unset, CountLeadingZeroBytes, MemoryMinimizedTreeStore>
{
    /// Create a new builder with all defaults.
    ///
    /// The four required fields — `signer`, `spawner`, `storage`, and
    /// `timer` — must be set via their respective methods before
    /// calling [`build`](SubductionBuilder::build).
    ///
    /// Trees are kept in an unbounded [`MemoryMinimizedTreeStore`] unless
    /// [`minimized_tree_store`](SubductionBuilder::minimized_tree_store)
    /// supplies another store.
    #[must_use]
    pub fn new() -> Self {
        SubductionBuilder {
            signer: Unset,
            spawner: Unset,
            storage: Unset,
            timer: Unset,
            discovery_id: None,
            default_roundtrip_timeout: None,
            depth_metric: CountLeadingZeroBytes,
            nonce_cache: None,
            send_counter: None,
            minimized_tree_store: MemoryMinimizedTreeStore::new(),
        }
    }
}

impl Default
    for SubductionBuilder<
        Unset,
        Unset,
        Unset,
        Unset,
        CountLeadingZeroBytes,
        MemoryMinimizedTreeStore,
    >
{
    fn default() -> Self {
        Self::new()
    }
}

impl<Sp, Store, Timer, Metric, Trees> SubductionBuilder<Unset, Sp, Store, Timer, Metric, Trees> {
    /// Set the signer for peer identity and handshake authentication.
    ///
    /// This is a required field.
    pub fn signer<Sign>(
        self,
        signer: Sign,
    ) -> SubductionBuilder<Sign, Sp, Store, Timer, Metric, Trees> {
        let Self {
            signer: Unset,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        } = self;

        SubductionBuilder {
            signer,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        }
    }
}

impl<Sign, Store, Timer, Metric, Trees>
    SubductionBuilder<Sign, Unset, Store, Timer, Metric, Trees>
{
    /// Set the task spawner for background work.
    ///
    /// This is a required field. Common implementations:
    /// - `subduction_websocket::tokio::TokioSpawn` for native async (`Sendable`)
    /// - `WasmSpawn` for browser environments (`Local` only)
    pub fn spawner<Sp>(
        self,
        spawner: Sp,
    ) -> SubductionBuilder<Sign, Sp, Store, Timer, Metric, Trees> {
        let Self {
            signer,
            spawner: Unset,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        } = self;

        SubductionBuilder {
            signer,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        }
    }
}

impl<Sign, Sp, Timer, Metric, Trees> SubductionBuilder<Sign, Sp, Unset, Timer, Metric, Trees> {
    /// Set the storage backend and authorization policy.
    ///
    /// This is a required field. The `storage` backend provides
    /// persistence, and the `policy` controls per-peer access.
    pub fn storage<Store, Policy>(
        self,
        storage: Store,
        policy: Arc<Policy>,
    ) -> SubductionBuilder<Sign, Sp, (Store, Arc<Policy>), Timer, Metric, Trees> {
        let Self {
            signer,
            spawner,
            storage: Unset,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        } = self;

        SubductionBuilder {
            signer,
            spawner,
            storage: (storage, policy),
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        }
    }
}

impl<Sign, Sp, Store, Metric, Trees> SubductionBuilder<Sign, Sp, Store, Unset, Metric, Trees> {
    /// Set the timeout strategy for roundtrip calls.
    ///
    /// This is a required field. Common implementations:
    /// - `TokioTimeout` for native async
    /// - `JsTimeout` for browser environments
    pub fn timer<O>(self, timer: O) -> SubductionBuilder<Sign, Sp, Store, O, Metric, Trees> {
        let Self {
            signer,
            spawner,
            storage,
            timer: Unset,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        } = self;

        SubductionBuilder {
            signer,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        }
    }
}

impl<Sign, Sp, Store, Timer, Met, Trees> SubductionBuilder<Sign, Sp, Store, Timer, Met, Trees> {
    /// Set the discovery ID for discovery-mode connections.
    ///
    /// Defaults to `None` (peer-to-peer mode only).
    #[must_use]
    pub const fn discovery_id(mut self, id: DiscoveryId) -> Self {
        self.discovery_id = Some(id);
        self
    }

    /// Set the default per-call **total deadline** for sync roundtrips
    /// (`BatchSyncRequest` → `BatchSyncResponse`), resolved when a caller
    /// passes [`CallTimeout::Default`](crate::timeout::call::CallTimeout::Default).
    ///
    /// This is **caller-side policy** applied over a cancel-safe wait, not a
    /// transport-layer fuse and **not** an idle/progress timeout: the
    /// multiplexer holds no clock. A blocking `sync_with_peer` is bounded by
    /// this deadline unless it supplies its own. Bounding by default matches
    /// the Erlang/OTP `GenServer.call` convention and keeps calls finite even
    /// on transports (e.g. HTTP long-poll) that don't guarantee an eventual
    /// disconnect on a byte-alive but protocol-silent peer.
    ///
    /// Responding to a subscribing request for a locally missing document
    /// also waits for upstream fetching, for at most half this duration.
    /// This bounded responder-side wait breaks relay cycles and leaves time
    /// to send the response; the fetch can continue in the background.
    /// A caller's per-request override is not transmitted to the responder.
    ///
    /// Defaults to [`DEFAULT_ROUNDTRIP_TIMEOUT`] (30 s) if not set. Individual calls can override this per-request via
    /// [`CallTimeout`](crate::timeout::call::CallTimeout).
    #[must_use]
    pub const fn roundtrip_timeout(mut self, timeout: Duration) -> Self {
        self.default_roundtrip_timeout = Some(timeout);
        self
    }

    /// Override the depth metric used to assign commit depths.
    ///
    /// Defaults to [`CountLeadingZeroBytes`].
    pub fn depth_metric<Metric: DepthMetric>(
        self,
        metric: Metric,
    ) -> SubductionBuilder<Sign, Sp, Store, Timer, Metric, Trees> {
        let Self {
            signer,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric: _replaced,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        } = self;

        SubductionBuilder {
            signer,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric: metric,
            nonce_cache,
            send_counter,
            minimized_tree_store,
        }
    }

    /// Override the nonce cache for handshake replay protection.
    ///
    /// Defaults to [`NonceCache::default()`] (3-minute buckets).
    #[must_use]
    pub fn nonce_cache(mut self, cache: NonceCache) -> Self {
        self.nonce_cache = Some(cache);
        self
    }

    /// Override the shared per-peer send counter. Defaults to an unseeded
    /// counter. Embedders with a clock should pass a seeded one
    /// ([`PeerCounter::with_seed`]): receivers reset their per-peer state on
    /// each new connection, but only a seeded counter keeps a report in
    /// flight from a previous process from overriding newer ones (see the
    /// `peer::counter` module docs).
    #[must_use]
    pub fn send_counter(mut self, counter: PeerCounter) -> Self {
        self.send_counter = Some(counter);
        self
    }

    /// Keep minimized trees in `store` instead of the default unbounded
    /// [`MemoryMinimizedTreeStore`].
    ///
    /// To bound memory, pass [`MemoryMinimizedTreeStore::with_capacity`]: the
    /// least-recently-used trees are evicted and rebuilt from storage on next
    /// access. To keep trees outside this process, pass your own
    /// [`MinimizedTreeStore`],
    /// after reading its contract on sharing a store between nodes.
    #[must_use]
    pub fn minimized_tree_store<NewTrees>(
        self,
        store: NewTrees,
    ) -> SubductionBuilder<Sign, Sp, Store, Timer, Met, NewTrees> {
        let Self {
            signer,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store: _replaced,
        } = self;

        SubductionBuilder {
            signer,
            spawner,
            storage,
            timer,
            discovery_id,
            default_roundtrip_timeout,
            depth_metric,
            nonce_cache,
            send_counter,
            minimized_tree_store: store,
        }
    }
}

// -----------------------------------------------------------------------
// Build methods (only available when all required fields are set)
// -----------------------------------------------------------------------

impl<Sign, Sp, Store, Policy, Timer, Metric: DepthMetric, Trees>
    SubductionBuilder<Sign, Sp, (Store, Arc<Policy>), Timer, Metric, Trees>
{
    /// Build a [`Subduction`] instance with the default [`SyncHandler`].
    ///
    /// The handler is auto-constructed from the shared state; reach it with
    /// [`Subduction::handler`]. Returns the node and the futures that run it;
    /// see [`Built`].
    ///
    /// To follow remote peers' heads, read [`Subduction::remote_heads`], or
    /// drive an async observer from it on its own task:
    ///
    /// ```ignore
    /// tokio::spawn(Sendable::run_remote_heads_observer(sd.remote_heads(), my_observer));
    /// ```
    ///
    /// # Type Parameters
    ///
    /// - `Async` — Future form (`Sendable` or `Local`). Not inferred;
    ///   name it in the turbofish.
    /// - `Conn` — Connection type. Name it in the turbofish too.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let Built { subduction, listener, manager, .. } = SubductionBuilder::new()
    ///     .signer(signer)
    ///     .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
    ///     .spawner(TokioSpawn)
    ///     .timer(TokioTimeout)
    ///     .build::<Sendable, MyConnection>();
    /// ```
    #[allow(clippy::type_complexity)]
    pub fn build<'a, Async, Conn>(
        self,
    ) -> Built<
        'a,
        Async,
        Subduction<
            'a,
            Async,
            Config<Store, Policy, Sign, Timer, Sp, Trees>,
            Conn,
            SyncHandler<Async, Config<Store, Policy, Sign, Timer, Sp, Trees>, Conn, Metric>,
            Metric,
        >,
    >
    where
        Async: SubductionFutureForm<'a, Conn, SyncMessage> + 'static,
        Async: NodeTasks<
                'a,
                Config<Store, Policy, Sign, Timer, Sp, Trees>,
                Conn,
                SyncMessage,
                SyncHandler<
                    Async,
                    Config<Store, Policy, Sign, Timer, Sp, Trees>,
                    Conn,
                    Metric,
                >,
                Metric,
            >,
        Store: Storage<Async>,
        Conn: Connection<Async, SyncMessage> + PartialEq + Clone + 'a,
        Policy: ConnectionPolicy<Async> + StoragePolicy<Async>,
        Sign: Signer<Async>,
        Timer: Timeout<Async> + Clone + 'a,
        Sp: Spawn<Async> + Clone + Send + Sync + 'static,
        Trees: MinimizedTreeStore<Async>,
        'a: 'static,
        Metric: Clone,
        SyncHandler<
            Async,
            Config<Store, Policy, Sign, Timer, Sp, Trees>,
            Conn,
            Metric,
        >: Handler<Async, Conn, Message = SyncMessage> + RemoteHeadsNotifier<Async>,
        <SyncHandler<
            Async,
            Config<Store, Policy, Sign, Timer, Sp, Trees>,
            Conn,
            Metric,
        > as Handler<Async, Conn>>::HandlerError:
            Into<ListenError<Async, Store, Conn, SyncMessage>>,
        ManagedConnection<Conn, Async, Timer>: ManagedCall<
                Async,
                SyncMessage,
                SendError = <Conn as Connection<Async, SyncMessage>>::SendError,
            >,
{
        let minimized_tree_store = self.minimized_tree_store;

        let connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>> =
            Arc::new(Mutex::new(Map::new()));
        let subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>> =
            Arc::new(Mutex::new(Map::new()));
        let nonce_cache = self.nonce_cache.unwrap_or_default();

        let storage = Async::storage_powerbox(
            self.storage.0,
            self.storage.1,
            minimized_tree_store.clone(),
            self.spawner.clone(),
        );
        let mut handler = SyncHandler::new(
            minimized_tree_store.clone(),
            connections.clone(),
            subscriptions.clone(),
            storage.clone(),
            self.depth_metric.clone(),
            self.spawner.clone(),
        );
        if let Some(counter) = self.send_counter {
            handler = handler.with_send_counter(counter);
        }
        let handler = Arc::new(handler);

        let send_counter = handler.send_counter().clone();

        let (subduction, listener, manager) = Subduction::new(
            handler,
            self.discovery_id,
            self.signer,
            minimized_tree_store,
            connections,
            subscriptions,
            storage,
            send_counter,
            nonce_cache,
            self.timer,
            self.default_roundtrip_timeout
                .unwrap_or(DEFAULT_ROUNDTRIP_TIMEOUT),
            self.depth_metric,
            self.spawner,
        );

        Built {
            subduction,
            listener,
            manager,
        }
    }
}

impl<Sign, Sp, Store, Policy, Timer, Metric: DepthMetric, Trees>
    SubductionBuilder<Sign, Sp, (Store, Arc<Policy>), Timer, Metric, Trees>
{
    /// Build a [`Subduction`] instance with a custom [`Handler`].
    ///
    /// Use this when replacing the default [`SyncHandler`] with a
    /// custom handler implementation.
    ///
    /// The [`PeerCounter`] passed via [`send_counter`](Self::send_counter)
    /// (or a fresh default) is used for `Subduction`. If your custom
    /// handler also stamps outgoing messages with counters (e.g., wraps a
    /// [`SyncHandler`]), you must share the same `PeerCounter` between
    /// the handler and `Subduction` — use [`build`](Self::build) or [`build_composed`](Self::build_composed)
    /// instead, which handle this automatically.
    ///
    /// [`PeerCounter`]: crate::peer::counter::PeerCounter
    /// [`SyncHandler`]: crate::handler::sync::SyncHandler
    ///
    /// # Example
    ///
    /// ```ignore
    /// let handler = Arc::new(MyCustomHandler::new(/* ... */));
    ///
    /// let Built { subduction, listener, manager, .. } = SubductionBuilder::new()
    ///     .signer(signer)
    ///     .storage(my_storage, Arc::new(policy))
    ///     .spawner(TokioSpawn)
    ///     .timer(TokioTimeout)
    ///     .build_with_handler::<Sendable, MyConnection, _>(handler);
    /// ```
    #[allow(clippy::type_complexity)]
    pub fn build_with_handler<'a, Async, Conn, Hdl>(
        self,
        handler: Arc<Hdl>,
    ) -> Built<
        'a,
        Async,
        Subduction<'a, Async, Config<Store, Policy, Sign, Timer, Sp, Trees>, Conn, Hdl, Metric>,
    >
    where
        Async: SubductionFutureForm<'a, Conn, Hdl::Message> + 'static,
        Async: NodeTasks<
                'a,
                Config<Store, Policy, Sign, Timer, Sp, Trees>,
                Conn,
                Hdl::Message,
                Hdl,
                Metric,
            >,
        Store: Storage<Async>,
        Conn: Connection<Async, Hdl::Message> + PartialEq + Clone + 'a,
        Policy: ConnectionPolicy<Async> + StoragePolicy<Async>,
        Sign: Signer<Async>,
        Timer: Timeout<Async> + Clone + 'a,
        Sp: Spawn<Async> + Clone + Send + Sync + 'static,
        Trees: MinimizedTreeStore<Async>,
        'a: 'static,
        Hdl: Handler<Async, Conn> + RemoteHeadsNotifier<Async>,
        Hdl::Message: From<SyncMessage>,
        Hdl::HandlerError: Into<ListenError<Async, Store, Conn, Hdl::Message>>,
        ManagedConnection<Conn, Async, Timer>: ManagedCall<
                Async,
                Hdl::Message,
                SendError = <Conn as Connection<Async, Hdl::Message>>::SendError,
            >,
    {
        let minimized_tree_store = self.minimized_tree_store;

        let connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>> =
            Arc::new(Mutex::new(Map::new()));
        let subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>> =
            Arc::new(Mutex::new(Map::new()));
        let nonce_cache = self.nonce_cache.unwrap_or_default();

        let storage = Async::storage_powerbox(
            self.storage.0,
            self.storage.1,
            minimized_tree_store.clone(),
            self.spawner.clone(),
        );
        let (subduction, listener, manager) = Subduction::new(
            handler,
            self.discovery_id,
            self.signer,
            minimized_tree_store,
            connections,
            subscriptions,
            storage,
            self.send_counter.unwrap_or_default(),
            nonce_cache,
            self.timer,
            self.default_roundtrip_timeout
                .unwrap_or(DEFAULT_ROUNDTRIP_TIMEOUT),
            self.depth_metric,
            self.spawner,
        );

        Built {
            subduction,
            listener,
            manager,
        }
    }
}

impl<Sign, Sp, Store, Policy, Timer, Metric: DepthMetric, Trees>
    SubductionBuilder<Sign, Sp, (Store, Arc<Policy>), Timer, Metric, Trees>
{
    /// Build a [`Subduction`] instance with a composed [`Handler`].
    ///
    /// Like [`build_with_handler`](Self::build_with_handler), but
    /// creates the default [`SyncHandler`] internally and passes it to
    /// the `compose` closure. This lets you wrap the `SyncHandler` in a
    /// composed handler that also handles other message types.
    ///
    /// The closure returns `(Arc<Hdl>, X)` where `X` is any other value
    /// the caller wants to extract from the composition step (e.g.,
    /// an [`EphemeralHandler`] that shares the same `connections` map);
    /// it comes back as [`Composed::custom`].
    ///
    /// # Example
    ///
    /// ```ignore
    /// let Composed { built, custom: ephemeral, .. } = SubductionBuilder::new()
    ///     .signer(signer)
    ///     .storage(my_storage, Arc::new(policy))
    ///     .spawner(TokioSpawn)
    ///     .build_composed::<Sendable, MyConn, _, _>(|sync_handler| {
    ///         let eph = EphemeralHandler::new(sync_handler.connections(), ...);
    ///         (Arc::new(MyComposedHandler { sync: sync_handler, ... }), eph)
    ///     });
    /// let Built { subduction, listener, manager, .. } = built;
    /// ```
    #[allow(clippy::type_complexity)]
    pub fn build_composed<'a, Async, Conn, Hdl, X>(
        self,
        compose: impl FnOnce(
            Arc<
                SyncHandler<
                    Async,
                    Config<Store, Policy, Sign, Timer, Sp, Trees>,
                    Conn,
                    Metric,
                >,
            >,
        ) -> (Arc<Hdl>, X),
    ) -> Composed<
        'a,
        Async,
        Subduction<'a, Async, Config<Store, Policy, Sign, Timer, Sp, Trees>, Conn, Hdl, Metric>,
        X,
    >
    where
        Async: SubductionFutureForm<'a, Conn, Hdl::Message> + 'static,
        Async: NodeTasks<
                'a,
                Config<Store, Policy, Sign, Timer, Sp, Trees>,
                Conn,
                Hdl::Message,
                Hdl,
                Metric,
            >,
        Store: Storage<Async>,
        Conn: Connection<Async, Hdl::Message>
            + Connection<Async, SyncMessage>
            + PartialEq
            + Clone
            + 'a,
        Policy: ConnectionPolicy<Async> + StoragePolicy<Async>,
        Sign: Signer<Async>,
        Timer: Timeout<Async> + Clone + 'a,
        Sp: Spawn<Async> + Clone + Send + Sync + 'static,
        Trees: MinimizedTreeStore<Async>,
        'a: 'static,
        Hdl: Handler<Async, Conn> + RemoteHeadsNotifier<Async>,
        Hdl::Message: From<SyncMessage>,
        Hdl::HandlerError: Into<ListenError<Async, Store, Conn, Hdl::Message>>,
        Metric: Clone,
        SyncHandler<
            Async,
            Config<Store, Policy, Sign, Timer, Sp, Trees>,
            Conn,
            Metric,
        >: Handler<Async, Conn, Message = SyncMessage> + RemoteHeadsNotifier<Async>,
        <SyncHandler<
            Async,
            Config<Store, Policy, Sign, Timer, Sp, Trees>,
            Conn,
            Metric,
        > as Handler<Async, Conn>>::HandlerError:
            Into<ListenError<Async, Store, Conn, SyncMessage>>,
        ManagedConnection<Conn, Async, Timer>: ManagedCall<
                Async,
                Hdl::Message,
                SendError = <Conn as Connection<Async, Hdl::Message>>::SendError,
            >,
{
        let minimized_tree_store = self.minimized_tree_store;

        let connections: Arc<Mutex<Map<PeerId, NonEmpty<Authenticated<Conn, Async>>>>> =
            Arc::new(Mutex::new(Map::new()));
        let subscriptions: Arc<Mutex<Map<SedimentreeId, Set<PeerId>>>> =
            Arc::new(Mutex::new(Map::new()));
        let nonce_cache = self.nonce_cache.unwrap_or_default();

        let storage = Async::storage_powerbox(
            self.storage.0,
            self.storage.1,
            minimized_tree_store.clone(),
            self.spawner.clone(),
        );
        let mut sync_handler = SyncHandler::new(
            minimized_tree_store.clone(),
            connections.clone(),
            subscriptions.clone(),
            storage.clone(),
            self.depth_metric.clone(),
            self.spawner.clone(),
        );
        if let Some(counter) = self.send_counter {
            sync_handler = sync_handler.with_send_counter(counter);
        }
        let sync_handler = Arc::new(sync_handler);

        let send_counter = sync_handler.send_counter().clone();
        let (handler, custom) = compose(sync_handler);

        let (subduction, listener, manager) = Subduction::new(
            handler,
            self.discovery_id,
            self.signer,
            minimized_tree_store,
            connections,
            subscriptions,
            storage,
            send_counter,
            nonce_cache,
            self.timer,
            self.default_roundtrip_timeout
                .unwrap_or(DEFAULT_ROUNDTRIP_TIMEOUT),
            self.depth_metric,
            self.spawner,
        );

        Composed {
            built: Built {
                subduction,
                listener,
                manager,
            },
            custom,
        }
    }
}

/// What [`SubductionBuilder`] builds: the node, plus the two futures that run
/// it.
///
/// Nothing happens until `listener` and `manager` are both spawned (or
/// otherwise polled); the node's methods can be called before that. The
/// node's handler is available from [`Subduction::handler`].
///
/// Destructure with `..`, so fields added later do not break callers:
///
/// ```ignore
/// let Built { subduction, listener, manager, .. } = builder.build::<Sendable, Conn>();
/// tokio::spawn(listener);
/// tokio::spawn(manager);
/// ```
#[must_use = "spawn `listener` and `manager`; the node does nothing until both run"]
#[non_exhaustive]
pub struct Built<'a, Async: FutureForm, Node> {
    /// The node.
    pub subduction: Arc<Node>,

    /// Dispatches inbound messages. Spawn it; abort it (or call
    /// `Subduction::shutdown`) to stop.
    pub listener: ListenerFuture<'a, Async>,

    /// Runs the connection manager. Spawn it alongside `listener`.
    pub manager: ManagerFuture<Async>,
}

impl<Async: FutureForm, Node> core::fmt::Debug for Built<'_, Async, Node> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Built")
            .field("listener", &self.listener)
            .finish_non_exhaustive()
    }
}

/// What [`build_composed`](SubductionBuilder::build_composed) builds: a
/// [`Built`], plus whatever the composing closure returned alongside its
/// handler.
///
/// ```ignore
/// let Composed { built, custom: ephemeral, .. } = builder.build_composed::<Sendable, Conn, _, _>(compose);
/// let Built { subduction, listener, manager, .. } = built;
/// ```
#[must_use = "spawn `built.listener` and `built.manager`; the node does nothing until both run"]
#[non_exhaustive]
pub struct Composed<'a, Async: FutureForm, Node, X> {
    /// The node and the futures that run it.
    pub built: Built<'a, Async, Node>,

    /// The second value returned by the composing closure.
    pub custom: X,
}

impl<Async: FutureForm, Node, X> core::fmt::Debug for Composed<'_, Async, Node, X> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Composed")
            .field("built", &self.built)
            .finish_non_exhaustive()
    }
}
