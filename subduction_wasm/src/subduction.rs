//! Rust node implementation. Only `api::SubductionApi` is exported to JavaScript.
//!
//! Identifiers, metadata, blobs and sync results stay in their core Rust types
//! here. The public API owns input admission and output conversion; this module
//! owns the runtime, authenticated connections, and background task lifetimes.
#![allow(clippy::missing_errors_doc)] // Methods propagate core/storage/lifecycle errors.

use crate::{
    clock::JsClock,
    error::{
        WasmAddConnectionError, WasmConnectError, WasmDisconnectionError, WasmHandshakeError,
        WasmInitError, WasmIoError, WasmLongPollConnectError,
    },
    handler::{JsFrameHandler, WasmComposedHandler, WasmKeyhiveHandler},
    keyhive::{KeyhiveSync, access::JsKeyhiveAccess},
    policy::{
        JsPolicy,
        ephemeral::{JsEphemeralPolicy, make_open_ephemeral_policy},
        make_open_policy,
        signals::{JsPolicySignals, PolicyWatch, make_policy_signals},
    },
    remote_heads::JsRemoteHeadsObserver,
    runtime::{CLOSE_TIMEOUT, ManagedTransport, Runtime, TransportLease},
    signer::JsSigner,
    transport::{
        DEFAULT_LOCAL_SERVICE_NAME, JsTransport, JsTransportError,
        authenticated::{self, AuthenticatedTransport},
        longpoll::{self, JsTimeout, WasmHttpLongPoll},
        websocket::WasmWebSocket,
    },
    wire::WireMessage,
};
use alloc::{
    boxed::Box,
    rc::Rc,
    string::{String, ToString},
    sync::Arc,
    vec::Vec,
};
use async_lock::Mutex;
use core::time::Duration;
use future_form::Local;
use futures::{FutureExt, future::AbortHandle};
use sedimentree_core::{
    blob::Blob,
    collections::Map,
    crypto::digest::Digest,
    depth::{CountLeadingZeroBytes, Depth, DepthMetric},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use sedimentree_wasm::storage::{JsStorage, JsStorageError};
use subduction_core::{
    effects::config::Config,
    handler::sync::SyncHandler,
    handshake::audience::DiscoveryId,
    minimized_tree_store::memory::MemoryMinimizedTreeStore,
    multiplexer::DEFAULT_ROUNDTRIP_TIMEOUT,
    nonce_cache::NonceCache,
    peer::{counter::PeerCounter, id::PeerId},
    spawn::Spawn,
    subduction::{
        AddOptions, Batch, StorageTasks, Subduction,
        per_peer_sync::{PeerSyncEntry, PerPeerSync},
    },
    timeout::call::CallTimeout,
    timestamp::TimestampSeconds,
    transport::message::MessageTransport,
};
use subduction_crypto::signed::Signed;
use subduction_ephemeral::{
    config::EphemeralConfig,
    handler::EphemeralHandler,
    message::{EphemeralMessage, EphemeralPayload},
    topic::Topic,
};
use subduction_keyhive::{KeyhiveMessage, SyncMode};
use wasm_bindgen::prelude::*;

#[path = "api.rs"]
mod api;
pub use crate::runtime::WasmSpawn;
pub use api::SubductionApi;

pub(crate) const WASM_SHARD_COUNT: usize = 4;
pub(crate) const WASM_DEFAULT_MAX_RESIDENT_TREES: usize = 1_024;

/// Connection type owned by the node runtime.
pub type NodeConnection = MessageTransport<ManagedTransport>;
/// Core per-peer result, without a JS value wrapper.
pub type PeerSyncResult = PeerSyncEntry<NodeConnection, Local, JsTransportError>;
/// Core broadcast result, without a JS map wrapper.
pub type PeerSyncResults = PerPeerSync<NodeConnection, Local, JsTransportError>;
/// The effects every Wasm node is built from.
pub(crate) type WasmEffects =
    Config<JsStorage, JsPolicy, JsSigner, JsTimeout, WasmSpawn, WasmTreeStore>;
/// Where a Wasm node keeps its minimized trees.
pub(crate) type WasmTreeStore = MemoryMinimizedTreeStore<WASM_SHARD_COUNT>;
type NodeCore =
    Subduction<'static, Local, WasmEffects, NodeConnection, WasmComposedHandler, JsDepthMetric>;
pub(crate) type NodeEphemeral =
    EphemeralHandler<Local, NodeConnection, JsEphemeralPolicy, JsClock, WasmSpawn>;

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn date_now_micros_seed() -> u64 {
    (js_sys::Date::now() * 1_000.0) as u64
}

/// Node state and lifecycle, never a wasm-bindgen class.
///
/// Async methods run under the same close/cancellation guard as the public API.
/// Already-started JS storage promises are not rolled back by cancellation.
pub struct Node {
    policy_signals: Option<JsPolicySignals>,
    core: Arc<NodeCore>,
    js_storage: JsValue,
    ephemeral_handler: NodeEphemeral,
    keyhive_handler: Arc<Mutex<Option<JsFrameHandler>>>,
    keyhive: Option<Rc<KeyhiveSync>>,
    runtime: Runtime,
    ephemeral_task: AbortHandle,
    watch_events: crate::stored::events::Events,
}
impl core::fmt::Debug for Node {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Node")
            .field("js_storage", &self.js_storage)
            .finish_non_exhaustive()
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.start_close();
    }
}

impl Node {
    /// Construct the runtime from admitted service references and options.
    ///
    /// # Panics
    /// Custom depth metrics must satisfy the existing infallible metric contract.
    #[allow(clippy::too_many_lines, clippy::arc_with_non_send_sync)]
    pub fn new(opts: &JsSubductionOptions) -> Result<Self, WasmInitError> {
        let signer = opts.signer().ok_or(WasmInitError::MissingSigner)?;
        let opts_storage = opts.storage().ok_or(WasmInitError::MissingStorage)?;
        let default_roundtrip_timeout = opts
            .default_timeout_milliseconds()
            .map_or(DEFAULT_ROUNDTRIP_TIMEOUT, |ms| {
                Duration::from_millis(u64::from(ms))
            });
        let js_storage = <JsStorage as AsRef<JsValue>>::as_ref(&opts_storage).clone();
        let depth_metric = JsDepthMetric(opts.hash_metric_override());
        let discovery_id = opts
            .service_name()
            .map(|name| DiscoveryId::new(name.as_bytes()));
        let max_resident = match opts.max_resident_trees() {
            Some(n) if n > 0 => n as usize,
            _ => WASM_DEFAULT_MAX_RESIDENT_TREES,
        };
        let policy_signals = opts.sync_policy().map(make_policy_signals);
        let policy = if let Some(signals) = &policy_signals {
            signals.storage(opts.policy().map_or(JsValue::UNDEFINED, JsValue::from))
        } else {
            opts.policy().unwrap_or_else(make_open_policy)
        };

        let runtime = Runtime::default();
        let spawner = runtime.spawner();
        let connections = Arc::new(Mutex::new(Map::new()));
        let subscriptions = Arc::new(Mutex::new(Map::new()));
        let minimized_tree_store = WasmTreeStore::with_capacity(max_resident);
        let powerbox =
            <Local as StorageTasks<JsStorage, JsPolicy, WasmTreeStore>>::storage_powerbox(
                opts_storage,
                Arc::new(policy),
                minimized_tree_store.clone(),
                spawner.clone(),
            );

        let watch_events = crate::stored::events::Events::default();
        let observer =
            JsRemoteHeadsObserver::for_watches(opts.on_remote_heads(), watch_events.clone());
        let sync_handler = SyncHandler::with_remote_heads_observer(
            minimized_tree_store.clone(),
            connections.clone(),
            subscriptions.clone(),
            powerbox.clone(),
            depth_metric.clone(),
            observer,
            spawner.clone(),
        )
        // Not required: receivers reset their marks on each new connection.
        // Kept until the seeding is removed across the workspace.
        .with_send_counter(PeerCounter::with_seed(date_now_micros_seed));
        let eph_policy = if let Some(signals) = &policy_signals {
            signals.ephemeral(
                opts.ephemeral_policy()
                    .map_or(JsValue::UNDEFINED, JsValue::from),
            )
        } else {
            opts.ephemeral_policy()
                .unwrap_or_else(make_open_ephemeral_policy)
        };
        let (ephemeral_handler, ephemeral_rx) = EphemeralHandler::new(
            connections.clone(),
            eph_policy,
            EphemeralConfig::default(),
            JsClock,
            spawner.clone(),
        );
        let ephemeral_for_node = ephemeral_handler.clone();
        let send_counter = sync_handler.send_counter().clone();
        let keyhive_handler = Arc::new(Mutex::new(None));
        let keyhive = opts.keyhive().map(|access| {
            Rc::new(KeyhiveSync::new(
                access,
                opts.on_keyhive_outcome(),
                connections.clone(),
            ))
        });
        let handler = Arc::new(WasmComposedHandler::new(
            sync_handler,
            ephemeral_handler,
            WasmKeyhiveHandler::new(keyhive_handler.clone(), keyhive.clone()),
        ));
        let (core, listener_fut, manager_fut) = Subduction::new(
            handler,
            discovery_id,
            signer,
            minimized_tree_store,
            connections,
            subscriptions,
            powerbox,
            send_counter,
            NonceCache::default(),
            JsTimeout,
            default_roundtrip_timeout,
            depth_metric,
            spawner.clone(),
        );
        // Independently tracked: completing one must not drop the other's work.
        spawner.spawn(
            async move {
                let _ = manager_fut.await;
            }
            .boxed_local(),
        );
        spawner.spawn(
            async move {
                let _ = listener_fut.await;
            }
            .boxed_local(),
        );
        let observer = opts
            .on_ephemeral()
            .map(crate::ephemeral::JsEphemeralObserver::new);
        let interests = watch_events.clone();
        let ephemeral_task = spawner.spawn(
            async move {
                // Always drain, including when no observer is installed.
                while let Ok(event) = ephemeral_rx.recv().await {
                    if let Some(ref obs) = observer {
                        obs.on_event(event.id, event.sender, &event.payload);
                    }
                    interests.emit(event.id.into(), || {
                        crate::stored::events::Event::Ephemeral(event.sender, event.payload)
                    });
                }
            }
            .boxed_local(),
        );
        Ok(Self {
            policy_signals,
            core,
            js_storage,
            ephemeral_handler: ephemeral_for_node,
            keyhive_handler,
            keyhive,
            runtime,
            ephemeral_task,
            watch_events,
        })
    }

    async fn register_transport(
        &self,
        authenticated: AuthenticatedTransport,
        lease: &TransportLease,
    ) -> Result<bool, WasmAddConnectionError> {
        let peer = authenticated.peer_id();
        let managed = authenticated.map(|_| MessageTransport::new(lease.transport()));
        let fresh = self.core.add_connection(managed).await?;
        if fresh {
            let ephemeral = self.ephemeral_handler.clone();
            self.runtime.spawner().spawn(
                async move {
                    ephemeral.subscribe_peer(peer).await;
                }
                .boxed_local(),
            );
            if let Some(keyhive) = &self.keyhive
                && let Err(e) = keyhive.add_peer(peer).await
            {
                tracing::warn!(%peer, "keyhive could not register the peer: {e}");
            }
        }
        Ok(fresh)
    }
    fn start_close(&self) {
        self.watch_events.close();
        self.ephemeral_task.abort();
        let core = self.core.clone();
        let shutdown_core = core.clone();
        self.runtime.close(
            move || shutdown_core.shutdown(),
            async move {
                drop(core.disconnect_all().await);
            }
            .boxed_local(),
            CLOSE_TIMEOUT,
        );
        if let Some(signals) = &self.policy_signals {
            signals.dispose();
        }
    }
    /// Start bounded shutdown immediately, sharing its completion across callers.
    pub fn close(&self) -> js_sys::Promise {
        self.start_close();
        let runtime = self.runtime.clone();
        wasm_bindgen_futures::future_to_promise(async move {
            runtime.closed().await?;
            Ok(JsValue::UNDEFINED)
        })
    }
    /// Caller-owned storage service.
    #[must_use]
    pub fn storage(&self) -> JsValue {
        self.js_storage.clone()
    }

    /// Authenticate a known WebSocket peer before registering it.
    pub async fn connect(&self, address: &web_sys::Url, peer: &PeerId) -> Result<PeerId, JsValue> {
        self.runtime
            .run::<_, WasmConnectError>(async {
                let socket = WasmWebSocket::open(address).await?;
                let transport: JsTransport = JsValue::from(socket).unchecked_into();
                let lease = self.runtime.own(transport.clone());
                let auth = authenticated::setup(transport, self.core.signer(), peer).await?;
                let peer = auth.peer_id();
                self.register_transport(auth, &lease).await?;
                lease.disarm_cleanup();
                Ok(peer)
            })
            .await
    }
    /// Discover and authenticate a WebSocket peer.
    pub async fn connect_discover(
        &self,
        address: &web_sys::Url,
        service: Option<String>,
    ) -> Result<PeerId, JsValue> {
        self.runtime
            .run::<_, WasmConnectError>(async {
                let socket = WasmWebSocket::open(address).await?;
                let transport: JsTransport = JsValue::from(socket).unchecked_into();
                let lease = self.runtime.own(transport.clone());
                let auth = authenticated::setup_discover(
                    transport,
                    self.core.signer(),
                    Some(service.unwrap_or_else(|| address.host())),
                )
                .await?;
                let peer = auth.peer_id();
                self.register_transport(auth, &lease).await?;
                lease.disarm_cleanup();
                Ok(peer)
            })
            .await
    }
    /// Authenticate a known long-poll peer using runtime-owned polling tasks.
    pub async fn connect_long_poll(&self, url: &str, peer: &PeerId) -> Result<PeerId, JsValue> {
        self.runtime
            .run::<_, WasmLongPollConnectError>(async {
                let (auth, _) = longpoll::connect_authenticated(
                    url,
                    self.core.signer(),
                    peer,
                    &self.runtime.spawner(),
                )
                .await?;
                self.register_long_poll(auth).await
            })
            .await
    }
    /// Discover and authenticate a long-poll peer.
    pub async fn connect_discover_long_poll(
        &self,
        url: &str,
        service: Option<String>,
    ) -> Result<PeerId, JsValue> {
        self.runtime
            .run::<_, WasmLongPollConnectError>(async {
                let (auth, _) = longpoll::connect_discover_authenticated(
                    url,
                    self.core.signer(),
                    service,
                    &self.runtime.spawner(),
                )
                .await?;
                self.register_long_poll(auth).await
            })
            .await
    }
    async fn register_long_poll(
        &self,
        auth: subduction_core::authenticated::Authenticated<
            subduction_http_longpoll::transport::HttpLongPollTransport,
            Local,
        >,
    ) -> Result<PeerId, WasmLongPollConnectError> {
        let peer = auth.peer_id();
        let auth = auth.map(|lp| {
            MessageTransport::<JsTransport>::new(
                JsValue::from(WasmHttpLongPoll::new(lp)).unchecked_into(),
            )
        });
        let lease = self.runtime.own(auth.inner().inner().clone());
        self.register_transport(auth, &lease).await?;
        lease.disarm_cleanup();
        Ok(peer)
    }
    /// Register a core authentication witness. Never accepts a JS identity claim.
    pub async fn add_connection(
        &self,
        transport: &AuthenticatedTransport,
    ) -> Result<bool, JsValue> {
        self.runtime
            .run::<_, WasmAddConnectionError>(async {
                let lease = self.runtime.own(transport.inner().inner().clone());
                let fresh = self.register_transport(transport.clone(), &lease).await?;
                lease.disarm_cleanup();
                Ok(fresh)
            })
            .await
    }
    /// Initiate discovery on a custom transport (Rust integration entrypoint).
    pub async fn connect_transport(
        &self,
        transport: JsTransport,
        service: String,
    ) -> Result<PeerId, JsValue> {
        self.runtime
            .run::<_, WasmConnectError>(async {
                let lease = self.runtime.own(transport.clone());
                let auth =
                    authenticated::setup_discover(transport, self.core.signer(), Some(service))
                        .await?;
                let peer = auth.peer_id();
                self.register_transport(auth, &lease).await?;
                lease.disarm_cleanup();
                Ok(peer)
            })
            .await
    }
    /// Accept discovery on a custom transport (Rust integration entrypoint).
    pub async fn accept_transport(
        &self,
        transport: JsTransport,
        service: String,
    ) -> Result<PeerId, JsValue> {
        self.runtime
            .run::<_, WasmConnectError>(async {
                let lease = self.runtime.own(transport.clone());
                let auth =
                    authenticated::accept_discover(transport, self.core.signer(), service).await?;
                let peer = auth.peer_id();
                self.register_transport(auth, &lease).await?;
                lease.disarm_cleanup();
                Ok(peer)
            })
            .await
    }
    /// Link local nodes, retaining both rollback guards until both registrations succeed.
    pub async fn link(a: &Self, b: &Self) -> Result<(), JsValue> {
        a.runtime
            .run::<_, JsValue>(b.runtime.run::<_, WasmConnectError>(async {
                let channel = web_sys::MessageChannel::new()
                    .map_err(|e| WasmHandshakeError::Transport(e.into()))?;
                let port1 = channel.port1();
                let port2 = channel.port2();
                port1.start();
                port2.start();
                let ta = crate::factories::message_port(port1.into());
                let tb = crate::factories::message_port(port2.into());
                let lease_a = a.runtime.own(ta.clone());
                let lease_b = b.runtime.own(tb.clone());
                let (auth_a, auth_b) = futures::future::try_join(
                    authenticated::setup_discover(
                        ta,
                        a.core.signer(),
                        Some(DEFAULT_LOCAL_SERVICE_NAME.into()),
                    ),
                    authenticated::accept_discover(
                        tb,
                        b.core.signer(),
                        DEFAULT_LOCAL_SERVICE_NAME.into(),
                    ),
                )
                .await?;
                futures::future::try_join(
                    a.register_transport(auth_a, &lease_a),
                    b.register_transport(auth_b, &lease_b),
                )
                .await?;
                lease_a.disarm_cleanup();
                lease_b.disarm_cleanup();
                Ok(())
            }))
            .await
    }
    /// Disconnect every peer without closing the node.
    pub async fn disconnect_all(&self) -> Result<(), JsValue> {
        self.runtime
            .run::<_, WasmDisconnectionError>(async { Ok(self.core.disconnect_all().await?) })
            .await
    }
    /// Disconnect all connections to a peer.
    pub async fn disconnect_from_peer(&self, peer: &PeerId) -> Result<bool, JsValue> {
        self.runtime
            .run::<_, WasmDisconnectionError>(async {
                Ok(self.core.disconnect_from_peer(peer).await?)
            })
            .await
    }
    /// Remove a tree and its local data.
    pub async fn remove_sedimentree(&self, id: &SedimentreeId) -> Result<(), JsValue> {
        self.runtime
            .run::<_, WasmIoError>(async {
                self.core.remove_sedimentree(*id).await?;
                Ok(())
            })
            .await
    }
    /// Read one owned blob.
    pub async fn get_blob(
        &self,
        id: &SedimentreeId,
        digest: &Digest<Blob>,
    ) -> Result<Option<Blob>, JsValue> {
        self.runtime
            .run::<_, JsStorageError>(self.core.get_blob(*id, *digest))
            .await
    }
    /// Read owned blobs; an unknown tree has no local blobs.
    pub async fn get_blobs(&self, id: &SedimentreeId) -> Result<Vec<Blob>, JsValue> {
        self.runtime
            .run::<_, JsStorageError>(async {
                Ok(self
                    .core
                    .get_blobs(*id)
                    .await?
                    .map(Vec::from)
                    .unwrap_or_default())
            })
            .await
    }
    /// Local-first collection without subscriptions.
    pub async fn fetch_blobs(
        &self,
        id: &SedimentreeId,
        timeout: Option<u32>,
    ) -> Result<Option<Vec<Blob>>, JsValue> {
        self.runtime
            .run::<_, WasmIoError>(async {
                self.core
                    .fetch_blobs(*id, call_timeout(timeout))
                    .await
                    .map(|blobs| blobs.map(Vec::from))
                    .map_err(Into::into)
            })
            .await
    }
    /// Local-first observation and writes work offline; current and future
    /// connections are synchronized and subscribed while the stream stays open.
    pub fn load_and_watch(
        &self,
        id: &SedimentreeId,
        options: Option<crate::stored::JsLoadAndWatchOptions>,
    ) -> Result<crate::stored::JsStoredUpdates, JsValue> {
        self.runtime.ensure_open()?;
        let options = crate::stored::options(options)?;
        self.runtime.ensure_open()?;
        let signal = options.get(0);
        let lookup = options.get(1).as_bool() == Some(true);
        let policy = self.policy_signals.as_ref().map(|signals| {
            let core = Arc::downgrade(&self.core);
            let tree = *id;
            PolicyWatch::new(
                signals,
                sedimentree_wasm::pojo::hex(id.as_bytes()),
                move || {
                    if let Some(core) = core.upgrade() {
                        core.notify_policy_changed(tree);
                    }
                },
            )
        });
        let stream = if lookup {
            self.core.load_and_watch_lookup(*id)
        } else {
            self.core.load_and_watch(*id)
        };
        let events = if options.get(2).as_bool() == Some(true) {
            stream.producer_stopped().map(|stopped| {
                self.watch_events.watch(
                    *id,
                    stopped,
                    self.ephemeral_handler.clone(),
                    &self.runtime.spawner(),
                )
            })
        } else {
            None
        };
        crate::stored::wrap(stream, self.runtime.clone(), signal, policy, events)
    }
    /// Admit and observe a local write without waiting for peers.
    pub fn add<B: Into<Batch>>(
        &self,
        id: SedimentreeId,
        batch: B,
        options: AddOptions,
    ) -> impl core::future::Future<Output = Result<(), JsValue>> + use<B> {
        let result = self
            .runtime
            .ensure_open()
            .map(|()| self.core.add(id, batch, options));
        async move { result?.await.map_err(|error| api::add_error(&error)) }
    }
    /// Sync one tree with a peer, preserving the core result and error identities.
    pub async fn sync_with_peer(
        &self,
        peer: &PeerId,
        id: &SedimentreeId,
        subscribe: bool,
        timeout: Option<u32>,
    ) -> Result<PeerSyncResult, JsValue> {
        self.runtime
            .run::<_, WasmIoError>(async {
                Ok(self
                    .core
                    .sync_with_peer(peer, *id, subscribe, call_timeout(timeout))
                    .await?)
            })
            .await
    }
    /// Sync one tree with all peers.
    pub async fn sync_with_all_peers(
        &self,
        id: &SedimentreeId,
        subscribe: bool,
        timeout: Option<u32>,
    ) -> Result<PeerSyncResults, JsValue> {
        self.runtime
            .run::<_, WasmIoError>(async {
                Ok(self
                    .core
                    .sync_with_all_peers(*id, subscribe, call_timeout(timeout))
                    .await?)
            })
            .await
    }
    /// Sync all known trees with one peer. Preserve existing I/O-error logging.
    pub async fn full_sync_with_peer(
        &self,
        peer: &PeerId,
        subscribe: Option<bool>,
        timeout: Option<u32>,
    ) -> Result<PeerSyncResult, JsValue> {
        self.runtime
            .run_value(async {
                let (success, stats, errors, io_errors) = self
                    .core
                    .full_sync_with_peer(peer, subscribe.unwrap_or(true), call_timeout(timeout))
                    .await;
                for (id, err) in &io_errors {
                    tracing::error!(
                        "full_sync_with_peer I/O error for sedimentree {:?}: {}",
                        id,
                        err
                    );
                }
                (success, stats, errors)
            })
            .await
    }
    /// Sync all known trees with all peers. Preserve existing I/O-error logging.
    pub async fn full_sync_with_all_peers(
        &self,
        timeout: Option<u32>,
    ) -> Result<PeerSyncResult, JsValue> {
        self.runtime
            .run_value(async {
                let (success, stats, errors, io_errors) = self
                    .core
                    .full_sync_with_all_peers(call_timeout(timeout))
                    .await;
                for (id, err) in &io_errors {
                    tracing::error!(
                        "full_sync_with_all_peers I/O error for sedimentree {:?}: {}",
                        id,
                        err
                    );
                }
                (success, stats, errors)
            })
            .await
    }
    /// Publish an opaque ephemeral payload.
    ///
    /// # Panics
    /// Panics if the platform random number generator fails.
    #[allow(
        clippy::expect_used,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    pub async fn publish_ephemeral(&self, topic: &Topic, payload: &[u8]) -> Result<(), JsValue> {
        self.runtime
            .run_value(async {
                let mut buf = [0u8; 8];
                getrandom::getrandom(&mut buf).expect("getrandom failed");
                let ep = EphemeralPayload {
                    id: *topic,
                    nonce: u64::from_le_bytes(buf),
                    timestamp: TimestampSeconds::new((js_sys::Date::now() / 1000.0) as u64),
                    payload: payload.to_vec(),
                };
                let verified = Signed::seal::<Local, _>(self.core.signer(), ep).await;
                self.ephemeral_handler
                    .publish(EphemeralMessage::Ephemeral(Box::new(
                        verified.into_signed(),
                    )))
                    .await;
            })
            .await
    }
    /// Replace or unregister the keyhive handler.
    pub async fn register_frame_handler(
        &self,
        handler: Option<JsFrameHandler>,
    ) -> Result<(), JsValue> {
        self.runtime
            .run_value(async {
                *self.keyhive_handler.lock().await = handler;
            })
            .await
    }
    /// Send an opaque keyhive frame to a connected peer.
    pub async fn send_keyhive_message(&self, payload: &[u8], peer: &PeerId) -> Result<(), JsValue> {
        self.runtime
            .run::<_, JsValue>(async {
                use subduction_core::connection::Connection;
                let conn = self
                    .core
                    .get_connection(peer)
                    .await
                    .ok_or_else(|| JsValue::from_str("no connection for peer"))?;
                conn.send(&WireMessage::Keyhive(KeyhiveMessage::new(payload.to_vec())))
                    .await
                    .map_err(|e| JsValue::from_str(&e.to_string()))
            })
            .await
    }
    /// Start a keyhive sync round with a connected peer, as `mode` says.
    pub async fn sync_keyhive_with_peer(
        &self,
        peer: &PeerId,
        mode: SyncMode,
    ) -> Result<(), JsValue> {
        self.runtime
            .run::<_, JsValue>(async {
                self.builtin_keyhive()?
                    .sync_with_peer(*peer, mode)
                    .await
                    .map_err(|e| JsValue::from_str(&e.to_string()))
            })
            .await
    }
    /// Rebuild the keyhive event cache if keyhive's op count has changed.
    pub async fn refresh_keyhive_cache(&self) -> Result<(), JsValue> {
        self.runtime
            .run::<_, JsValue>(async {
                self.builtin_keyhive()?
                    .refresh_cache()
                    .await
                    .map_err(|e| JsValue::from_str(&e.to_string()))
            })
            .await
    }
    fn builtin_keyhive(&self) -> Result<&KeyhiveSync, JsValue> {
        self.keyhive
            .as_deref()
            .ok_or_else(|| JsValue::from_str("Subduction was constructed without a keyhive"))
    }
    /// List known trees.
    pub async fn sedimentree_ids(&self) -> Result<Vec<SedimentreeId>, JsValue> {
        self.runtime.run_value(self.core.sedimentree_ids()).await
    }
    /// Read core commit metadata.
    pub async fn get_commits(
        &self,
        id: &SedimentreeId,
    ) -> Result<Option<Vec<LooseCommit>>, JsValue> {
        self.runtime.run_value(self.core.get_commits(*id)).await
    }
    /// Read core fragment metadata.
    pub async fn get_fragments(
        &self,
        id: &SedimentreeId,
    ) -> Result<Option<Vec<Fragment>>, JsValue> {
        self.runtime.run_value(self.core.get_fragments(*id)).await
    }
    /// Read a tree's heads, preserving storage errors and their JS causes.
    pub async fn get_heads(&self, id: &SedimentreeId) -> Result<Option<Vec<CommitId>>, JsValue> {
        self.runtime
            .run::<_, JsStorageError>(self.core.get_heads(*id))
            .await
    }
    /// Read heads for all locally known trees.
    pub async fn get_all_heads(&self) -> Result<Vec<(SedimentreeId, Vec<CommitId>)>, JsValue> {
        self.runtime.run_value(self.core.get_all_heads()).await
    }
    /// List authenticated peers.
    pub async fn connected_peer_ids(&self) -> Result<Vec<PeerId>, JsValue> {
        self.runtime
            .run_value(async { self.core.connected_peer_ids().await.into_iter().collect() })
            .await
    }
}
fn call_timeout(ms: Option<u32>) -> CallTimeout {
    CallTimeout::from(ms.map(u64::from))
}

/// Behavioral adapter for an optional JS metric, not a value wrapper or JS class.
#[derive(Debug, Clone)]
pub(crate) struct JsDepthMetric(Option<js_sys::Function>);
impl DepthMetric for JsDepthMetric {
    #[allow(clippy::expect_used)] // The core metric trait is infallible.
    fn to_depth(&self, id: CommitId) -> Depth {
        if let Some(func) = &self.0 {
            let id = sedimentree_wasm::pojo::hex(id.as_bytes());
            let value = func
                .call1(&JsValue::NULL, &id.into())
                .expect("depth metric callback failed");
            Depth(
                sedimentree_wasm::pojo::u32_value(&value, "hashMetricOverride return value")
                    .expect("invalid depth metric result"),
            )
        } else {
            CountLeadingZeroBytes.to_depth(id)
        }
    }
}

#[wasm_bindgen]
extern "C" {
    /// Admitted constructor options; only service references remain live.
    #[wasm_bindgen(js_name = SubductionOptions, typescript_type = "SubductionOptions")]
    pub type JsSubductionOptions;
    #[wasm_bindgen(method, getter)]
    fn signer(this: &JsSubductionOptions) -> Option<JsSigner>;
    #[wasm_bindgen(method, getter)]
    fn storage(this: &JsSubductionOptions) -> Option<JsStorage>;
    #[wasm_bindgen(method, getter, js_name = serviceName)]
    fn service_name(this: &JsSubductionOptions) -> Option<String>;
    #[wasm_bindgen(method, getter, js_name = hashMetricOverride)]
    fn hash_metric_override(this: &JsSubductionOptions) -> Option<js_sys::Function>;
    #[wasm_bindgen(method, getter, js_name = maxResidentTrees)]
    fn max_resident_trees(this: &JsSubductionOptions) -> Option<u32>;
    #[wasm_bindgen(method, getter)]
    fn policy(this: &JsSubductionOptions) -> Option<JsPolicy>;
    #[wasm_bindgen(method, getter, js_name = syncPolicy)]
    fn sync_policy(this: &JsSubductionOptions) -> Option<js_sys::Function>;
    #[wasm_bindgen(method, getter, js_name = ephemeralPolicy)]
    fn ephemeral_policy(this: &JsSubductionOptions) -> Option<JsEphemeralPolicy>;
    #[wasm_bindgen(method, getter, js_name = onRemoteHeads)]
    fn on_remote_heads(this: &JsSubductionOptions) -> Option<js_sys::Function>;
    #[wasm_bindgen(method, getter, js_name = onEphemeral)]
    fn on_ephemeral(this: &JsSubductionOptions) -> Option<js_sys::Function>;
    #[wasm_bindgen(method, getter)]
    fn keyhive(this: &JsSubductionOptions) -> Option<JsKeyhiveAccess>;
    #[wasm_bindgen(method, getter, js_name = onKeyhiveOutcome)]
    fn on_keyhive_outcome(this: &JsSubductionOptions) -> Option<js_sys::Function>;
    #[wasm_bindgen(method, getter, js_name = defaultTimeoutMilliseconds)]
    fn default_timeout_milliseconds(this: &JsSubductionOptions) -> Option<u32>;
}
