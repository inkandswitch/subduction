//! Subduction server supporting WebSocket, HTTP long-poll, and Iroh (QUIC) transports.

mod request_detection;

use std::{
    net::{Ipv6Addr, SocketAddr},
    num::NonZeroU32,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use eyre::Result;
use future_form::Sendable;
use http_body_util::Full;
use hyper::{
    Method, Response, StatusCode,
    body::Bytes,
    header::{
        ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
        ACCESS_CONTROL_MAX_AGE, CONTENT_TYPE, HeaderValue,
    },
};
use hyper_util::rt::TokioIo;
use iroh::{EndpointAddr, endpoint::presets};
use sedimentree_core::depth::CountLeadingZeroBytes;
use subduction_core::{
    handshake::{
        self,
        audience::{Audience, DiscoveryId},
    },
    metrics::requestor_tally::RequestorTally,
    minimized_tree_store::memory::MemoryMinimizedTreeStore,
    nonce_cache::NonceCache,
    peer::{
        counter::{PeerCounter, wall_clock_seed},
        id::PeerId,
    },
    storage::metrics::{MetricsStorage, RefreshMetrics},
    subduction::{Subduction, builder::SubductionBuilder},
    timeout::call::CallTimeout,
    timestamp::TimestampSeconds,
    transport::message::MessageTransport,
};
use subduction_crypto::{entropy::FromEntropy, nonce::Nonce, signer::memory::MemorySigner};
use subduction_http_longpoll::server::{LongPollHandler, track_response};
use subduction_redb_storage::RedbStorage;
use subduction_websocket::{
    DEFAULT_MAX_MESSAGE_SIZE,
    counted::{Counted, HANDSHAKE_READ_BUDGET},
    handshake::WebSocketHandshake,
    sleep::TokioSleeper,
    timeout::FuturesTimerTimeout,
    tokio::{TokioSpawn, stream::dial, unified::UnifiedWebSocket},
    websocket::{KeepAlive, WebSocket},
};
use tokio::{net::TcpListener, task::JoinSet, time};
use tokio_util::sync::CancellationToken;
use tungstenite::{http::Uri, protocol::WebSocketConfig};

use subduction_ephemeral::{
    clock::std_clock::StdClock,
    config::{EphemeralConfig, EphemeralEvent},
    handler::EphemeralHandler,
    policy::OpenEphemeralPolicy,
};

use subduction_keyhive::{
    refresh::{RefreshOnIngest, RefreshSchedule, refresh_loop},
    runtime::init_sendable_keyhive,
};

use crate::{
    handler::{
        CliConn, CliEffects, CliEphemeralHandler, CliHandler, CliHandlerOpenPolicy,
        CliKeyhiveHandler, CliKeyhiveProtocol, CliSyncHandler, CliWireHandler,
    },
    key,
    keyhive::{FsKeyhiveStorage, KEYHIVE_DIR},
    metrics,
    policy::CliKeyhivePolicyHandle,
    transport::UnifiedTransport,
};

use request_detection::{CONTACT_CARD_PATH, RequestKind};

/// Type alias for the unified Subduction instance.
///
/// Generic over the handler `H` so the same connection plumbing serves both
/// the keyhive-enabled ([`CliHandler`]) and keyhive-disabled
/// ([`CliHandlerOpenPolicy`]) servers.
type CliSubduction<H> =
    Arc<Subduction<'static, Sendable, CliEffects, CliConn, H, CountLeadingZeroBytes>>;

/// Arguments for the server command.
#[derive(Debug, clap::Parser)]
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct ServerArgs {
    /// Socket address to bind to.
    ///
    /// `[::]` listens on IPv6 and IPv4 alike, or on IPv4 only (`0.0.0.0`)
    /// when the host has no IPv6.
    #[arg(short, long, default_value = "[::]:8080")]
    pub(crate) socket: String,

    /// Data directory for filesystem storage
    #[arg(short, long)]
    pub(crate) data_dir: Option<PathBuf>,

    #[command(flatten)]
    pub(crate) key: key::KeyArgs,

    /// Maximum clock drift allowed during handshake (in seconds)
    #[arg(long, default_value = "600")]
    pub(crate) handshake_max_drift: u64,

    /// Service name for discovery mode (e.g., `sync.example.com`).
    /// Clients can connect without knowing the server's peer ID.
    /// The name is hashed to a 32-byte identifier for the handshake.
    /// Defaults to the socket address if not specified.
    /// Omit the protocol so the same name works across `wss://`, `https://`, etc.
    #[arg(long)]
    pub(crate) service_name: Option<String>,

    /// Roundtrip timeout in seconds for sync calls to peers.
    ///
    /// Applied wherever a call resolves [`CallTimeout::Default`].
    #[arg(short, long, default_value = "5")]
    pub(crate) timeout: u64,

    /// Maximum message size in bytes for every transport (default: 50 MiB,
    /// minimum: 64 KiB).
    ///
    /// This caps the WebSocket messages, HTTP long-poll request bodies, and
    /// iroh frames this server receives. Peers don't negotiate it, so every
    /// peer on a path needs a limit at least this large: a peer rejects a
    /// message over its own limit. WebSocket and iroh close the connection
    /// (code 1009); long-poll answers `413 Payload Too Large`.
    ///
    /// For WebSocket, this sets the aggregate-message limit. If
    /// `--max-frame-size` is not set, individual frames are capped at the
    /// same value (browsers commonly send unfragmented frames, so having the
    /// two limits equal avoids a silent 16 MiB rejection at the tungstenite
    /// default).
    #[arg(long, default_value_t = DEFAULT_MAX_MESSAGE_SIZE, value_parser = message_size)]
    pub(crate) max_message_size: usize,

    /// Override for the maximum WebSocket frame size in bytes. When
    /// unset (the common case), the effective frame size equals
    /// `max_message_size`.
    ///
    /// Most deployments should leave this unset. Only useful if you need
    /// WebSocket frame fragmentation with a smaller per-frame cap than
    /// the aggregate message size.
    #[arg(
        long = "max-frame-size",
        value_name = "MAX_FRAME_SIZE",
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..)
    )]
    pub(crate) max_frame_size_override: Option<usize>,

    /// Seconds between WebSocket keepalive pings (default: 30).
    ///
    /// A connection is closed after `--ws-missed-pongs` cycles of
    /// `ping interval + pong timeout` in which nothing moved: no pong, no
    /// bytes from the peer, and no data written to it. The defaults close a
    /// dead connection after about 80 s. A peer that keeps taking our data
    /// but never pongs or sends anything is closed after 8 cycles.
    #[arg(
        long,
        value_name = "SECS",
        default_value_t = KeepAlive::balanced().ping_interval.as_secs(),
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub(crate) ws_ping_interval: u64,

    /// Seconds to wait for a WebSocket pong before counting a miss
    /// (default: 10).
    #[arg(
        long,
        value_name = "SECS",
        default_value_t = KeepAlive::balanced().pong_timeout.as_secs(),
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub(crate) ws_pong_timeout: u64,

    /// Consecutive missed WebSocket pongs before the connection is closed
    /// (default: 2).
    #[arg(long, value_name = "N", default_value_t = KeepAlive::balanced().missed_pong_threshold)]
    pub(crate) ws_missed_pongs: NonZeroU32,

    /// Metrics server port (Prometheus endpoint), on all interfaces (`[::]`)
    #[arg(long, default_value = "9090")]
    pub(crate) metrics_port: u16,

    /// Metrics server address, e.g. `127.0.0.1:9090` to keep it local.
    /// Overrides --metrics-port.
    #[arg(long, value_name = "ADDR", conflicts_with = "metrics_port")]
    pub(crate) metrics_addr: Option<SocketAddr>,

    /// Enable the Prometheus metrics server
    #[arg(long, default_value_t = false)]
    pub(crate) metrics: bool,

    /// Bind a localhost admin HTTP server for live store inspection
    /// (`GET /inspect`). Off unless set. Use a loopback address such as
    /// `127.0.0.1:9091`: it exposes storage internals (tree ids, heads,
    /// digests) and has no authentication.
    #[arg(long, value_name = "ADDR")]
    pub(crate) admin_addr: Option<SocketAddr>,

    /// Interval in seconds for refreshing storage metrics from disk
    #[arg(long, default_value_t = DEFAULT_METRICS_REFRESH_SECS)]
    pub(crate) metrics_refresh_interval: u64,

    /// Approximate maximum number of sedimentrees kept resident in memory.
    ///
    /// The in-memory minimized tree store is an LRU cache over disk storage:
    /// when the resident set exceeds this many trees, the least-recently-
    /// used ones are evicted and re-hydrated from disk on next access. This
    /// bounds memory by the active working set rather than the total number
    /// of documents ever synced. When unset, the store is unbounded.
    ///
    /// This is approximate, not a strict cap: the limit is enforced per
    /// shard, so the effective ceiling is rounded up to a multiple of the
    /// shard count and is at least the shard count itself (256). Setting a
    /// value below 256 still permits up to ~256 resident trees.
    #[arg(long, value_name = "MAX_RESIDENT_TREES")]
    pub(crate) max_resident_trees: Option<usize>,

    /// Enable the WebSocket transport (`--websocket=false` to disable)
    #[arg(
        long,
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub(crate) websocket: bool,

    /// Enable the HTTP long-poll transport (`--longpoll=false` to disable)
    #[arg(
        long,
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub(crate) longpoll: bool,

    /// WebSocket peer URLs to connect to on startup
    #[arg(long = "ws-peer", value_name = "URL")]
    pub(crate) ws_peers: Vec<String>,

    /// Enable the Iroh (QUIC) transport for NAT-traversing P2P connections
    #[arg(long, default_value_t = false)]
    pub(crate) iroh: bool,

    /// Iroh peer node IDs to connect to on startup (z32-encoded public key)
    #[arg(long = "iroh-peer", value_name = "NODE_ID")]
    pub(crate) iroh_peers: Vec<String>,

    /// Direct socket addresses for iroh peers (e.g., `127.0.0.1:12345`).
    /// Added to each `--iroh-peer` as a direct transport address hint.
    #[arg(long = "iroh-peer-addr", value_name = "IP:PORT")]
    pub(crate) iroh_peer_addrs: Vec<SocketAddr>,

    /// Skip iroh relay servers and only use direct connections
    #[arg(long = "iroh-direct-only")]
    pub(crate) iroh_direct_only: bool,

    /// URL of an iroh relay server to route through instead of the public default
    /// (e.g. a self-hosted `iroh-relay` instance)
    #[arg(long = "iroh-relay-url", value_name = "URL")]
    pub(crate) iroh_relay_url: Option<String>,

    /// Write a JSON file on startup with the assigned port, peer ID, and iroh node ID.
    /// Useful for integration tests that need to discover the server's address.
    #[arg(long = "ready-file", value_name = "PATH")]
    pub(crate) ready_file: Option<PathBuf>,

    /// Authorization mode for the server.
    ///
    /// - `keyhive` (default): keyhive-based access control and sync. The full
    ///   keyhive stack is initialized (storage, identity, protocol, on-disk
    ///   ingest), inbound keyhive (SUK) wire messages are delegated, peers are
    ///   registered with keyhive, and the keyhive cache refresh runs (subject
    ///   to `--keyhive-cache-refresh`).
    /// - `open`: allow-all storage policy with keyhive entirely absent. No
    ///   keyhive storage, identity, protocol, ingest, refresh, or peer
    ///   registration is created; inbound keyhive messages are dropped.
    ///   Intended for testing sync without keyhive delegation.
    #[arg(long, value_enum, default_value_t = AuthMode::Keyhive)]
    pub(crate) auth: AuthMode,

    /// Run the keyhive cache refresh task.
    ///
    /// It rebuilds the keyhive event cache when a peer's frame changes
    /// keyhive (and every 5 min as a safety net), and then starts a sync round
    /// with each connected peer that speaks Keyhive and whose shared events
    /// changed, so clients get grants and
    /// revocations without waiting for their own timers. With it off, each
    /// round is answered from keyhive directly, which costs more per round,
    /// and clients only hear of changes when their own rounds ask.
    ///
    /// Only takes effect under `--auth keyhive`; in `open` mode keyhive is
    /// absent so no refresh task exists regardless of this flag.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true)]
    pub(crate) keyhive_cache_refresh: bool,
}

/// Server authorization mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum AuthMode {
    /// Keyhive-based access control and sync (the default).
    Keyhive,

    /// Allow-all storage policy with keyhive disabled.
    Open,
}

impl AuthMode {
    /// Whether `--auth` selected keyhive: the full keyhive stack is
    /// initialized and inbound SUK messages are delegated. (The periodic
    /// cache refresh additionally depends on `--keyhive-cache-refresh`.)
    pub(crate) const fn keyhive_enabled(self) -> bool {
        matches!(self, AuthMode::Keyhive)
    }
}

impl ServerArgs {
    /// Resolve the effective max frame size.
    ///
    /// Returns `max_frame_size_override` if the `--max-frame-size`
    /// CLI flag was passed, otherwise falls back to `max_message_size`.
    /// Keeping the two equal by default avoids the 16 MiB silent-rejection
    /// footgun in tungstenite (see PR #123).
    pub(crate) fn max_frame_size(&self) -> usize {
        self.max_frame_size_override
            .unwrap_or(self.max_message_size)
    }

    /// The WebSocket keepalive from the `--ws-*` flags.
    pub(crate) const fn keepalive(&self) -> KeepAlive {
        KeepAlive {
            ping_interval: Duration::from_secs(self.ws_ping_interval),
            pong_timeout: Duration::from_secs(self.ws_pong_timeout),
            missed_pong_threshold: self.ws_missed_pongs,
        }
    }
}

/// The smallest `--max-message-size` the server accepts (64 KiB).
///
/// Nothing useful syncs under this, so a smaller value is almost certainly a
/// mistake, such as a missing unit.
const MIN_MESSAGE_SIZE: usize = 64 * 1024;

/// Parse `--max-message-size`, refusing values below [`MIN_MESSAGE_SIZE`].
fn message_size(arg: &str) -> Result<usize, MessageSizeError> {
    let size = arg.parse()?;
    if size < MIN_MESSAGE_SIZE {
        return Err(MessageSizeError::TooSmall { size });
    }

    Ok(size)
}

/// Default interval for refreshing storage metrics (1 minute).
const DEFAULT_METRICS_REFRESH_SECS: u64 = 60;

/// Keyhive event cache refreshes: on ingest, pausing after each at least
/// 50 ms or as long as it took, so a stream of ingests can't keep a core
/// rebuilding. The 5 min period is only a safety net that retries peers whose
/// round did not land; ingests drive propagation.
const KEYHIVE_REFRESH: RefreshSchedule =
    RefreshSchedule::new(Duration::from_secs(5 * 60), Duration::from_millis(50))
        .expect("the period is non-zero");

/// Run the server with both WebSocket and HTTP long-poll transports.
///
/// Dispatches on `--auth`: [`run_with_keyhive`] initializes and runs the full
/// keyhive stack, while [`run_open`] builds nothing keyhive-related at all.
pub(crate) async fn run(args: ServerArgs, token: CancellationToken) -> Result<()> {
    if args.auth.keyhive_enabled() {
        run_with_keyhive(args, token).await
    } else {
        run_open(args, token).await
    }
}

/// Run the server with keyhive-based access control and sync enabled.
async fn run_with_keyhive(args: ServerArgs, token: CancellationToken) -> Result<()> {
    tracing::warn!(version = env!("CARGO_PKG_VERSION"), "Subduction server");

    let common = SetupCommon::init(&args, &token).await?;

    // Initialize the full keyhive stack: storage, identity, protocol, ingest.
    let keyhive_signer = key::keyhive_signer_from_seed(&common.seed);
    let keyhive_root = common.data_dir.join(KEYHIVE_DIR);
    tracing::info!(root = ?keyhive_root, "Initializing keyhive storage");
    let fs_keyhive_storage = FsKeyhiveStorage::new(keyhive_root)?;

    let (keyhive_instance, kh_peer_id, contact_card) = init_sendable_keyhive(keyhive_signer)
        .await
        .map_err(|e| eyre::eyre!(e))?;

    let shared_keyhive = Arc::new(async_lock::Mutex::new(keyhive_instance));

    let keyhive_protocol: Arc<CliKeyhiveProtocol> =
        Arc::new(subduction_keyhive::KeyhiveProtocol::new(
            Arc::clone(&shared_keyhive),
            fs_keyhive_storage,
            kh_peer_id,
            contact_card.to_bytes(),
        ));

    if let Err(e) = keyhive_protocol.ingest_from_storage().await {
        tracing::warn!(error = %e, "keyhive ingest_from_storage failed");
    }

    // Keyhive-backed authorization.
    let storage_policy = Arc::new(CliKeyhivePolicyHandle::new(Arc::clone(&shared_keyhive)));

    // Keyhive cache refresh: whenever a frame changes keyhive, and every 5 min.
    // After each rebuild it starts a round with each peer the rebuild changed
    // something for, so clients hear of grants without waiting for their own
    // timers.
    let refresh_on_ingest = RefreshOnIngest::new();
    if args.keyhive_cache_refresh {
        let refresh = refresh_loop(
            Arc::clone(&keyhive_protocol),
            KEYHIVE_REFRESH,
            refresh_on_ingest.clone(),
        );

        let refresh_cancel = token.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = refresh_cancel.cancelled() => {}
                () = refresh => {}
            }
            tracing::debug!("keyhive cache refresh task shutting down");
        });
    }

    serve(
        args,
        token,
        common,
        storage_policy,
        move |sync, ephemeral| {
            let keyhive =
                CliKeyhiveHandler::new(keyhive_protocol, sync.connections(), refresh_on_ingest);
            (
                Arc::new(CliHandler::new(sync, ephemeral, keyhive.clone())),
                Some(keyhive),
            )
        },
    )
    .await
}

/// Run the server with keyhive disabled: an allow-all storage policy and no
/// keyhive storage, identity, protocol, ingest, refresh, or peer registration.
async fn run_open(args: ServerArgs, token: CancellationToken) -> Result<()> {
    tracing::warn!(version = env!("CARGO_PKG_VERSION"), "Subduction server");
    tracing::info!("Keyhive disabled (--auth=open); using open (allow-all) storage policy");

    let common = SetupCommon::init(&args, &token).await?;
    let storage_policy = Arc::new(CliKeyhivePolicyHandle::open());

    serve(args, token, common, storage_policy, |sync, ephemeral| {
        (Arc::new(CliHandlerOpenPolicy::new(sync, ephemeral)), None)
    })
    .await
}

/// Start the Prometheus endpoint and publish build info.
fn start_metrics(args: &ServerArgs) -> Result<()> {
    let addr = args
        .metrics_addr
        .unwrap_or_else(|| (Ipv6Addr::UNSPECIFIED, args.metrics_port).into());
    metrics::start_metrics_server(addr, metrics::init_metrics())?;
    subduction_core::metrics::set_build_info(env!("CARGO_PKG_VERSION"), env!("SUBDUCTION_GIT_SHA"));
    Ok(())
}

/// Common setup shared by [`run_with_keyhive`] and [`run_open`]: parses
/// addresses, starts the metrics endpoint and refresh task, opens redb
/// storage, and derives the signing identity.
struct SetupCommon {
    addr: SocketAddr,
    data_dir: PathBuf,
    storage: MetricsStorage<RedbStorage>,
    seed: [u8; 32],
    signer: MemorySigner,
    peer_id: PeerId,
    handshake_max_drift: Duration,
    service_name: String,
    discovery_id: Option<DiscoveryId>,
    discovery_audience: Option<Audience>,
}

impl SetupCommon {
    async fn init(args: &ServerArgs, token: &CancellationToken) -> Result<Self> {
        let addr: SocketAddr = args.socket.parse()?;
        let data_dir = args
            .data_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from("./data"));

        if args.metrics {
            start_metrics(args)?;
        }

        tracing::info!(dir = ?data_dir, "Initializing redb storage");
        let redb_storage = RedbStorage::new(data_dir.clone())?;

        // Optional localhost admin server for live inspection. Shares the redb
        // handle (Arc-cheap clone); queries run as MVCC read txns concurrent
        // with the live writer.
        if let Some(admin_addr) = args.admin_addr {
            crate::admin::start_admin_server(admin_addr, redb_storage.clone(), token.clone())?;
        }

        let storage = MetricsStorage::new(redb_storage);

        // Background metrics refresh
        if args.metrics {
            // Seed the storage gauge (one `trees` B+tree scan on redb) and log
            // the startup tree count explicitly (the gauge alone only surfaces
            // it to scrapers; this makes the boot-time count visible in logs).
            let startup_tree_count = storage.refresh_metrics().await?;
            tracing::info!(
                sedimentrees = startup_tree_count,
                "Loaded sedimentrees from durable storage at startup"
            );

            let metrics_storage = storage.clone();
            let metrics_token = token.clone();
            #[cfg(feature = "os-metrics")]
            let metrics_data_dir = data_dir.clone();
            let refresh_interval = Duration::from_secs(args.metrics_refresh_interval);
            tokio::spawn(async move {
                // Process gauges (memory/CPU/FDs) are read from /proc each tick.
                #[cfg(feature = "os-metrics")]
                let process_collector = {
                    let collector = metrics_process::Collector::default();
                    collector.describe();
                    collector
                };

                let mut interval = time::interval(refresh_interval);
                interval.tick().await;

                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            if let Err(e) = metrics_storage.refresh_metrics().await {
                                tracing::warn!(error = %e, "Failed to refresh storage metrics");
                            }
                            #[cfg(feature = "os-metrics")]
                            {
                                process_collector.collect();
                                publish_disk_usage(&metrics_data_dir);
                            }
                            // Runtime saturation: blocking-pool occupancy and
                            // queue depths (the unstable counters need
                            // `--cfg tokio_unstable`, set in .cargo/config.toml).
                            #[cfg(tokio_unstable)]
                            {
                                let rt = tokio::runtime::Handle::current().metrics();
                                subduction_core::metrics::set_tokio_runtime(
                                    subduction_core::metrics::TokioRuntimeSample {
                                        workers: rt.num_workers(),
                                        alive_tasks: rt.num_alive_tasks(),
                                        blocking_threads: rt.num_blocking_threads(),
                                        idle_blocking_threads: rt.num_idle_blocking_threads(),
                                        blocking_queue_depth: rt.blocking_queue_depth(),
                                        global_queue_depth: rt.global_queue_depth(),
                                    },
                                );
                            }
                        }
                        () = metrics_token.cancelled() => {
                            tracing::debug!("Stopping metrics refresh task");
                            break;
                        }
                    }
                }
            });
        }

        let seed = key::resolve_key_seed(&args.key)?;
        let signer = key::signer_from_seed(&seed);
        let peer_id = PeerId::from(signer.verifying_key());
        let handshake_max_drift = Duration::from_secs(args.handshake_max_drift);

        let service_name = args
            .service_name
            .clone()
            .unwrap_or_else(|| args.socket.clone());

        let discovery_id = Some(DiscoveryId::new(service_name.as_bytes()));
        let discovery_audience: Option<Audience> = discovery_id.map(Audience::discover_id);

        Ok(Self {
            addr,
            data_dir,
            storage,
            seed,
            signer,
            peer_id,
            handshake_max_drift,
            service_name,
            discovery_id,
            discovery_audience,
        })
    }
}

/// Build the Subduction instance and run the transport accept loops.
///
/// Generic over the composed handler `H`. `create_handler` also returns the
/// keyhive handler, which is `None` in open mode, in which case the
/// connection plumbing skips all keyhive peer registration.
#[allow(clippy::too_many_lines)]
async fn serve<H, F>(
    args: ServerArgs,
    token: CancellationToken,
    common: SetupCommon,
    storage_policy: Arc<CliKeyhivePolicyHandle>,
    create_handler: F,
) -> Result<()>
where
    H: CliWireHandler,
    F: FnOnce(CliSyncHandler, CliEphemeralHandler) -> (Arc<H>, Option<CliKeyhiveHandler>),
{
    let SetupCommon {
        addr,
        storage,
        signer,
        peer_id,
        handshake_max_drift,
        service_name,
        discovery_id,
        discovery_audience,
        ..
    } = common;

    let builder = SubductionBuilder::new()
        .signer(signer.clone())
        .storage(storage, storage_policy)
        .spawner(TokioSpawn)
        .timer(FuturesTimerTimeout)
        // Seeded so sequences resume above previous values across restarts;
        // see `peer::counter`.
        .send_counter(PeerCounter::with_seed(wall_clock_seed))
        .roundtrip_timeout(Duration::from_secs(args.timeout));

    let minimized_tree_store = if let Some(max) = args.max_resident_trees {
        tracing::info!(
            max_resident_trees = max,
            "bounding in-memory minimized tree store"
        );
        MemoryMinimizedTreeStore::with_capacity(max)
    } else {
        MemoryMinimizedTreeStore::new()
    };
    let builder = builder.minimized_tree_store(minimized_tree_store);

    let builder = if let Some(id) = discovery_id {
        builder.discovery_id(id)
    } else {
        builder
    };

    let mut requestor_tally = None;
    let (subduction, listener_fut, manager_fut, (ephemeral, keyhive)): (CliSubduction<H>, _, _, _) =
        builder.build_composed(|sync_handler| {
            requestor_tally = Some(sync_handler.requestor_tally());
            let connections = sync_handler.connections();

            let (ephemeral_handler, ephemeral_rx) = EphemeralHandler::new(
                connections,
                OpenEphemeralPolicy,
                EphemeralConfig::default(),
                StdClock,
                TokioSpawn,
            );

            tokio::spawn(drain_ephemeral_events(ephemeral_rx));

            let (handler, keyhive) = create_handler(sync_handler, ephemeral_handler.clone());

            (handler, (ephemeral_handler, keyhive))
        });

    let server_peer_id = subduction.peer_id();

    // Periodically publish the in-memory cache occupancy and the top-requestor
    // window. Lives here (not in the storage refresh task) because both come
    // from `Subduction`/handler state, not the storage backend. The resident
    // count, compared against `subduction_storage_sedimentrees`, shows
    // eviction pressure.
    //
    // Runs even without `--metrics` (gauge sets are no-ops with no recorder):
    // the tally must be drained regardless — an undrained map sits at its cap
    // doing eviction scans forever — and the "top requestors" log line is
    // useful on its own.
    tokio::spawn(refresh_node_gauges(
        subduction.clone(),
        requestor_tally,
        Duration::from_secs(args.metrics_refresh_interval),
        token.clone(),
    ));

    // Set up the HTTP long-poll handler (uses its own NonceCache)
    let lp_handler = LongPollHandler::new(
        signer.clone(),
        Arc::new(NonceCache::default()),
        server_peer_id,
        discovery_audience,
        handshake_max_drift,
        FuturesTimerTimeout,
    )
    .with_max_body_size(args.max_message_size);

    // Bind the TCP listener
    let tcp_listener = crate::listen::bind(addr)?;
    let assigned_address = tcp_listener.local_addr()?;

    let ws_enabled = args.websocket;
    let lp_enabled = args.longpoll;
    let iroh_enabled = args.iroh;

    if !ws_enabled && !lp_enabled && !iroh_enabled {
        eyre::bail!("At least one transport must be enabled (--websocket, --longpoll, or --iroh)");
    }

    // Build the transport list inside the macro so it is only computed when
    // the `info` level is enabled.
    tracing::info!(
        addr = %assigned_address,
        transports = %[
            ws_enabled.then_some("WebSocket"),
            lp_enabled.then_some("HTTP long-poll"),
            iroh_enabled.then_some("Iroh (QUIC)"),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<&str>>()
        .join(" + "),
        "Server started"
    );
    tracing::info!(peer = %peer_id, "Peer ID");

    // The manager and listener are supervised: a node that outlives either
    // accepts handshakes it can never service. An exit outside an orderly
    // shutdown cancels the root token so the process exits and the service
    // manager restarts it; `supervised_failure` makes that exit nonzero
    // (`Restart=on-failure` ignores clean exits).
    //
    // The flag store must precede `cancel()`: the final check is only
    // reached by waking from `token.cancelled().await`, whose internal
    // synchronization makes the store visible.
    let supervised_failure = Arc::new(AtomicBool::new(false));
    tokio::spawn(supervise(
        manager_fut,
        "connection manager",
        token.clone(),
        Arc::clone(&supervised_failure),
    ));
    tokio::spawn(supervise(
        listener_fut,
        "dispatch listener",
        token.clone(),
        Arc::clone(&supervised_failure),
    ));

    // A sweep may visit many sessions. Keep it off the TCP accept path.
    if lp_enabled {
        tokio::spawn(
            token
                .clone()
                .run_until_cancelled_owned(expire_idle_sessions(lp_handler.clone())),
        );
    }

    // Spawn the accept loop
    let accept_cancel = token.child_token();
    let accept_subduction = subduction.clone();
    let accept_ephemeral = ephemeral.clone();
    let accept_handler = lp_handler;
    let max_message_size = args.max_message_size;
    let max_frame_size = args.max_frame_size();
    let ws_keepalive = args.keepalive();

    let accept_keyhive = keyhive.clone();
    let accept_task = tokio::spawn(async move {
        accept_loop(
            tcp_listener,
            accept_subduction,
            accept_ephemeral,
            accept_handler,
            accept_keyhive,
            accept_cancel,
            handshake_max_drift,
            max_message_size,
            max_frame_size,
            ws_keepalive,
            server_peer_id,
            discovery_audience,
            ws_enabled,
            lp_enabled,
        )
        .await;
    });

    // ── Iroh (QUIC) transport ────────────────────────────────────────────────
    let iroh = if iroh_enabled {
        Some(
            start_iroh(
                &args,
                &subduction,
                &ephemeral,
                &signer,
                &service_name,
                server_peer_id,
                discovery_audience,
                handshake_max_drift,
                &token,
            )
            .await?,
        )
    } else {
        None
    };

    // Connect to configured WebSocket peers for bidirectional sync
    for peer_url in &args.ws_peers {
        let uri: Uri = match peer_url.parse() {
            Ok(uri) => uri,
            Err(e) => {
                tracing::error!(url = %peer_url, error = %e, "Invalid peer URL");
                continue;
            }
        };

        tokio::spawn(dial_ws_peer(
            uri,
            subduction.clone(),
            ephemeral.clone(),
            signer.clone(),
            service_name.clone(),
            token.clone(),
            args.max_message_size,
            args.max_frame_size(),
            args.keepalive(),
        ));
    }

    // Write ready file if requested (for integration tests)
    if let Some(ref ready_path) = args.ready_file {
        let iroh_line = iroh
            .as_ref()
            .map_or(String::new(), |i| format!("iroh_node_id={}\n", i.node_id));
        let iroh_addrs = iroh.as_ref().map_or(&[][..], |i| &i.addrs[..]);
        let iroh_addrs_line = if iroh_addrs.is_empty() {
            String::new()
        } else {
            let addrs: Vec<String> = iroh_addrs.iter().map(ToString::to_string).collect();
            format!("iroh_addrs={}\n", addrs.join(","))
        };
        let content = format!(
            "port={}\npeer_id={}\n{iroh_line}{iroh_addrs_line}",
            assigned_address.port(),
            peer_id,
        );
        // Write then rename, so a reader polling for the file never sees it
        // half-written.
        let partial = ready_path.with_extension("partial");
        std::fs::write(&partial, content)
            .and_then(|()| std::fs::rename(&partial, ready_path))
            .map_err(|e| eyre::eyre!("failed to write ready file: {e}"))?;
        tracing::info!(path = %ready_path.display(), "Ready file written");
    }

    // Wait for cancellation signal
    token.cancelled().await;
    tracing::info!("Shutting down server...");
    accept_task.abort();
    if let Some(iroh) = iroh {
        iroh.accept_task.abort();
    }

    // A supervision-initiated shutdown must exit nonzero so
    // `Restart=on-failure` restarts the process.
    if supervised_failure.load(Ordering::Acquire) {
        return Err(eyre::eyre!(
            "critical background task (connection manager or listener) exited unexpectedly"
        ));
    }

    Ok(())
}

// `serve`'s background tasks live in the named functions below rather than in
// inline `async` blocks: rust-analyzer infers a function together with every
// closure and `async` block nested in it, and that cost grows superlinearly
// with the combined body. Inlined, `serve` took ~20s to analyze.

async fn expire_idle_sessions(handler: LongPollHandler<MemorySigner, FuturesTimerTimeout>) {
    loop {
        time::sleep(Duration::from_secs(15)).await;
        let expired = handler.expire_idle_sessions().await;
        if expired != 0 {
            tracing::info!(expired, "closed idle HTTP long-poll sessions");
        }
    }
}

/// Drain ephemeral events; the server is a relay, not a consumer.
async fn drain_ephemeral_events(events: async_channel::Receiver<EphemeralEvent>) {
    while let Ok(event) = events.recv().await {
        tracing::debug!(
            sender = %event.sender,
            topic = %event.id,
            nonce = event.nonce,
            payload_size = event.payload.len(),
            "ephemeral event relayed"
        );
    }
}

/// Periodically publish the in-memory cache occupancy and the top-requestor
/// window until `token` is cancelled.
///
/// Lives here (not in the storage refresh task) because both come from
/// `Subduction`/handler state, not the storage backend. The resident count,
/// compared against `subduction_storage_sedimentrees`, shows eviction pressure.
///
/// Runs even without `--metrics` (gauge sets are no-ops with no recorder): the
/// tally must be drained regardless — an undrained map sits at its cap doing
/// eviction scans forever — and the "top requestors" log line is useful on its
/// own.
async fn refresh_node_gauges<H: CliWireHandler>(
    subduction: CliSubduction<H>,
    requestor_tally: Option<Arc<RequestorTally>>,
    refresh_interval: Duration,
    token: CancellationToken,
) {
    let mut interval = time::interval(refresh_interval);
    // Skip the immediate first tick: nothing to report at t=0.
    interval.tick().await;
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let resident = subduction.minimized_tree_store().len().await;
                subduction_core::metrics::set_sedimentree_cache_resident(resident);

                // Heals the connections gauge if an event-driven refresh was
                // missed.
                subduction_core::metrics::set_connections_active(
                    subduction.total_connection_count().await,
                );

                // Rank-shaped gauges carry the skew; the log line carries the
                // peer ids (see `requestor_tally` docs).
                if let Some(tally) = &requestor_tally {
                    publish_top_requestors(tally, refresh_interval).await;
                }
            }
            () = token.cancelled() => break,
        }
    }
}

async fn publish_top_requestors(tally: &RequestorTally, window: Duration) {
    let ranked = tally.take_window().await;
    let counts: Vec<u64> = ranked.iter().map(|(_, count)| *count).collect();
    let total: u64 = counts.iter().sum();
    subduction_core::metrics::set_top_requestors(&counts, total);
    if !ranked.is_empty() {
        let top: Vec<String> = ranked
            .iter()
            .take(10)
            .map(|(peer, count)| format!("{peer}={count}"))
            .collect();
        tracing::info!(
            window_secs = window.as_secs(),
            total_requestors = ranked.len(),
            top = ?top,
            "top requestors by batch-sync requests"
        );
    }
}

/// Run a critical background future; if it exits outside an orderly shutdown,
/// record the failure and cancel `token` so the process exits nonzero and the
/// service manager restarts it.
///
/// The flag store must precede `cancel()`: `serve`'s final check is only
/// reached by waking from `token.cancelled().await`, whose internal
/// synchronization makes the store visible.
async fn supervise<F: Future>(
    fut: F,
    what: &'static str,
    token: CancellationToken,
    failed: Arc<AtomicBool>,
) {
    tokio::select! {
        _ = fut => {
            if !token.is_cancelled() {
                tracing::error!("{what} exited unexpectedly; shutting down for supervised restart");
                failed.store(true, Ordering::Release);
                token.cancel();
            }
        },
        () = token.cancelled() => {}
    }
}

/// The running iroh transport: its accept loop and the addresses to advertise.
struct IrohTransport {
    accept_task: tokio::task::JoinHandle<()>,
    node_id: String,
    addrs: Vec<SocketAddr>,
}

/// Bind the iroh endpoint, spawn its accept loop, and dial the configured
/// iroh peers.
#[allow(clippy::too_many_arguments)]
async fn start_iroh<H: CliWireHandler>(
    args: &ServerArgs,
    subduction: &CliSubduction<H>,
    ephemeral: &CliEphemeralHandler,
    signer: &MemorySigner,
    service_name: &str,
    server_peer_id: PeerId,
    discovery_audience: Option<Audience>,
    handshake_max_drift: Duration,
    token: &CancellationToken,
) -> Result<IrohTransport> {
    let relay_mode = if args.iroh_direct_only {
        iroh::endpoint::RelayMode::Disabled
    } else if let Some(url) = &args.iroh_relay_url {
        let relay_map =
            iroh::RelayMap::try_from_iter([url.as_str()]).map_err(|e| eyre::eyre!(e))?;
        iroh::endpoint::RelayMode::Custom(relay_map)
    } else {
        iroh::endpoint::RelayMode::Default
    };

    let endpoint = iroh::Endpoint::builder(presets::N0)
        .alpns(vec![subduction_iroh::ALPN.to_vec()])
        .relay_mode(relay_mode)
        .bind()
        .await?;

    let iroh_addr = endpoint.addr();
    tracing::info!(node_id = %iroh_addr.id, "Iroh endpoint bound");
    for addr in &iroh_addr.addrs {
        tracing::info!(addr = ?addr, "transport address");
    }

    let accept_task = tokio::spawn(iroh_accept_loop(
        endpoint.clone(),
        subduction.clone(),
        ephemeral.clone(),
        signer.clone(),
        server_peer_id,
        discovery_audience,
        handshake_max_drift,
        args.max_message_size,
        token.child_token(),
    ));

    for iroh_peer_str in &args.iroh_peers {
        let node_id: iroh::PublicKey = match iroh_peer_str.parse() {
            Ok(id) => id,
            Err(e) => {
                tracing::error!(node_id = %iroh_peer_str, error = %e, "invalid iroh peer node ID");
                continue;
            }
        };

        let peer_addr = args
            .iroh_peer_addrs
            .iter()
            .fold(EndpointAddr::new(node_id), |addr, ip| {
                addr.with_ip_addr(*ip)
            });

        tokio::spawn(dial_iroh_peer(
            endpoint.clone(),
            node_id,
            peer_addr,
            subduction.clone(),
            ephemeral.clone(),
            signer.clone(),
            service_name.to_owned(),
            args.max_message_size,
            token.clone(),
        ));
    }

    Ok(IrohTransport {
        accept_task,
        node_id: iroh_addr.id.to_string(),
        addrs: iroh_addr.ip_addrs().copied().collect(),
    })
}

/// Accept iroh connections until `cancel` fires, registering each with the
/// node and starting a full sync.
#[allow(clippy::too_many_arguments)]
async fn iroh_accept_loop<H: CliWireHandler>(
    endpoint: iroh::Endpoint,
    subduction: CliSubduction<H>,
    ephemeral: CliEphemeralHandler,
    signer: MemorySigner,
    server_peer_id: PeerId,
    discovery_audience: Option<Audience>,
    handshake_max_drift: Duration,
    max_frame_size: usize,
    cancel: CancellationToken,
) {
    let nonce_cache = NonceCache::default();
    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                tracing::info!("iroh accept loop canceled");
                break;
            }
            result = subduction_iroh::server::accept_one(
                &endpoint,
                &signer,
                &nonce_cache,
                server_peer_id,
                discovery_audience,
                handshake_max_drift,
                max_frame_size,
            ) => {
                match result {
                    Ok(accepted) => {
                        register_iroh_peer(accepted, &subduction, &ephemeral).await;
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "iroh accept error");
                    }
                }
            }
        }
    }
}

async fn register_iroh_peer<H: CliWireHandler>(
    accepted: subduction_iroh::server::AcceptResult,
    subduction: &CliSubduction<H>,
    ephemeral: &CliEphemeralHandler,
) {
    let remote = accepted.authenticated.peer_id();
    tokio::spawn(accepted.listener_task);
    tokio::spawn(accepted.sender_task);

    let auth = accepted
        .authenticated
        .map(|c| MessageTransport::new(UnifiedTransport::Iroh(c)));
    match subduction.add_connection(auth).await {
        Ok(_) => {
            ephemeral.subscribe_peer(remote).await;
            subduction
                .full_sync_with_peer(&remote, true, CallTimeout::Default)
                .await;
            tracing::info!(peer = %remote, "iroh: added peer");
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to add iroh connection");
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dial_iroh_peer<H: CliWireHandler>(
    endpoint: iroh::Endpoint,
    node_id: iroh::PublicKey,
    addr: EndpointAddr,
    subduction: CliSubduction<H>,
    ephemeral: CliEphemeralHandler,
    signer: MemorySigner,
    service_name: String,
    max_frame_size: usize,
    cancel: CancellationToken,
) {
    match try_connect_iroh(
        &endpoint,
        addr,
        &subduction,
        &ephemeral,
        &signer,
        &service_name,
        max_frame_size,
        cancel,
    )
    .await
    {
        Ok(remote_id) => {
            tracing::info!(node_id = %node_id, peer = %remote_id, "iroh: connected to peer");
        }
        Err(e) => {
            tracing::error!(node_id = %node_id, error = %e, "iroh: failed to connect to peer");
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dial_ws_peer<H: CliWireHandler>(
    uri: Uri,
    subduction: CliSubduction<H>,
    ephemeral: CliEphemeralHandler,
    signer: MemorySigner,
    service_name: String,
    cancel: CancellationToken,
    max_message_size: usize,
    max_frame_size: usize,
    keepalive: KeepAlive,
) {
    match try_connect_ws(
        uri.clone(),
        &subduction,
        &ephemeral,
        &signer,
        &service_name,
        cancel,
        max_message_size,
        max_frame_size,
        keepalive,
    )
    .await
    {
        Ok(remote_id) => {
            tracing::info!(uri = %uri, peer = %remote_id, "Connected to peer");
        }
        Err(e) => {
            tracing::error!(uri = %uri, error = %e, "Failed to connect to peer");
        }
    }
}

/// Publish on-disk footprint gauges: the redb database file size (one `stat`,
/// every platform) and, on unix, filesystem free/total for the data dir (one
/// `statvfs`). Cheap enough to call on every metrics refresh tick.
#[cfg(feature = "os-metrics")]
fn publish_disk_usage(data_dir: &std::path::Path) {
    let redb_bytes = std::fs::metadata(data_dir.join(subduction_redb_storage::DB_FILE_NAME))
        .map_or(0, |m| m.len());

    #[cfg(unix)]
    {
        match nix::sys::statvfs::statvfs(data_dir) {
            Ok(stat) => {
                let frsize = stat.fragment_size();
                // `nix`'s statvfs block counts are `u64` on Linux but `u32` on
                // macOS; widen before multiplying by the (`u64`) fragment size.
                #[allow(clippy::useless_conversion)]
                let (free, total) = (
                    u64::from(stat.blocks_available()) * frsize,
                    u64::from(stat.blocks()) * frsize,
                );
                subduction_core::metrics::set_disk_usage(free, total, redb_bytes);
            }
            Err(e) => {
                tracing::warn!(error = %e, "statvfs on data dir failed");
                subduction_core::metrics::set_redb_file_bytes(redb_bytes);
            }
        }
    }

    // No portable `statvfs`; publish only the redb file size.
    #[cfg(not(unix))]
    subduction_core::metrics::set_redb_file_bytes(redb_bytes);
}

/// Accept loop: routes incoming TCP connections to WebSocket or HTTP long-poll.
#[allow(clippy::too_many_arguments)]
async fn accept_loop<H: CliWireHandler>(
    tcp_listener: TcpListener,
    subduction: CliSubduction<H>,
    ephemeral: CliEphemeralHandler,
    lp_handler: LongPollHandler<MemorySigner, FuturesTimerTimeout>,
    keyhive_handler: Option<CliKeyhiveHandler>,
    cancel: CancellationToken,
    handshake_max_drift: Duration,
    max_message_size: usize,
    max_frame_size: usize,
    ws_keepalive: KeepAlive,
    server_peer_id: PeerId,
    discovery_audience: Option<Audience>,
    ws_enabled: bool,
    lp_enabled: bool,
) {
    let mut conns = JoinSet::new();

    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                tracing::info!("accept loop canceled");
                break;
            }
            Some(result) = conns.join_next(), if !conns.is_empty() => {
                if let Err(e) = result {
                    tracing::warn!(error = %e, "TCP handler task failed");
                }
            }
            res = tcp_listener.accept() => {
                match res {
                    Ok((tcp, addr)) => {
                        tracing::info!(addr = %addr, "new TCP connection");

                        let task_subduction = subduction.clone();
                        let task_ephemeral = ephemeral.clone();
                        let task_handler = lp_handler.clone();
                        let task_keyhive = keyhive_handler.clone();
                        let task_discovery = discovery_audience;

                        conns.spawn(async move {
                            match RequestKind::detect(&tcp).await {
                                Ok(RequestKind::ContactCard) => {
                                    handle_contact_card(tcp, addr, task_keyhive.as_ref()).await;
                                }
                                Ok(RequestKind::WebSocket) if ws_enabled => {
                                    handle_websocket(
                                        tcp,
                                        addr,
                                        task_subduction,
                                        task_ephemeral.clone(),
                                        handshake_max_drift,
                                        max_message_size,
                                        max_frame_size,
                                        ws_keepalive,
                                        server_peer_id,
                                        task_discovery,
                                    )
                                    .await;
                                }
                                Ok(RequestKind::LongPoll) if lp_enabled => {
                                    handle_http_longpoll(
                                        tcp,
                                        addr,
                                        task_subduction,
                                        task_ephemeral,
                                        task_handler,
                                    )
                                    .await;
                                }
                                Ok(RequestKind::WebSocket) => {
                                    tracing::warn!(addr = %addr, "WebSocket connection rejected (transport disabled)");
                                }
                                Ok(RequestKind::LongPoll) => {
                                    tracing::warn!(addr = %addr, "HTTP long-poll connection rejected (transport disabled)");
                                }
                                Err(unrecognized) if unrecognized.seen().is_empty() => {
                                    tracing::warn!(addr = %addr, "connection sent no request before closing or timing out");
                                }
                                Err(unrecognized) => {
                                    tracing::warn!(
                                        addr = %addr,
                                        peek = ?unrecognized.seen(),
                                        "unknown protocol"
                                    );
                                }
                            }
                        });
                    }
                    Err(e) => tracing::error!(error = %e, "Accept error"),
                }
            }
        }
    }

    while (conns.join_next().await).is_some() {}
}

/// Serve [`CONTACT_CARD_PATH`] on `tcp`. Responds with the bytes of this
/// server's keyhive contact card, readable from any origin. Responds
/// 404 when keyhive is disabled and to any other path.
async fn handle_contact_card(
    tcp: tokio::net::TcpStream,
    addr: SocketAddr,
    keyhive_handler: Option<&CliKeyhiveHandler>,
) {
    let card =
        keyhive_handler.map(|keyhive| Bytes::copy_from_slice(keyhive.protocol().contact_card()));
    let service = hyper::service::service_fn(move |req| {
        let card = card
            .clone()
            .filter(|_| req.method() == Method::GET && req.uri().path() == CONTACT_CARD_PATH);
        async move {
            let mut resp = if let Some(card) = card {
                let mut resp = Response::new(Full::new(card));
                resp.headers_mut().insert(
                    CONTENT_TYPE,
                    HeaderValue::from_static("application/octet-stream"),
                );
                resp
            } else {
                let mut resp = Response::new(Full::new(Bytes::new()));
                *resp.status_mut() = StatusCode::NOT_FOUND;
                resp
            };
            resp.headers_mut()
                .insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
            Ok::<_, std::convert::Infallible>(resp)
        }
    });

    if let Err(e) = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(tcp), service)
        .await
    {
        tracing::debug!(addr = %addr, error = %e, "contact card connection ended");
    }
}

/// Handle a WebSocket connection: upgrade, handshake, add connection.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn handle_websocket<H: CliWireHandler>(
    tcp: tokio::net::TcpStream,
    addr: SocketAddr,
    subduction: CliSubduction<H>,
    ephemeral: CliEphemeralHandler,
    handshake_max_drift: Duration,
    max_message_size: usize,
    max_frame_size: usize,
    keepalive: KeepAlive,
    server_peer_id: PeerId,
    discovery_audience: Option<Audience>,
) {
    let mut ws_config = WebSocketConfig::default();
    ws_config.max_message_size = Some(max_message_size);
    ws_config.max_frame_size = Some(max_frame_size);

    // Behind a reverse proxy `addr` is the proxy's loopback socket;
    // `X-Forwarded-For` is the only in-band client address.
    let mut forwarded_for: Option<String> = None;
    // Count inbound reads under tungstenite, so the keepalive sees a large
    // upload while it is still arriving, and cap what an unauthenticated
    // peer can send at the handshake budget rather than `max_message_size`.
    let tcp = Counted::with_handshake_budget(tcp, HANDSHAKE_READ_BUDGET);
    let inbound = tcp.progress();
    let ws_stream = match async_tungstenite::tokio::accept_hdr_async_with_config(
        tcp,
        |req: &tungstenite::handshake::server::Request,
         resp: tungstenite::handshake::server::Response| {
            forwarded_for = req
                .headers()
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            Ok(resp)
        },
        Some(ws_config),
    )
    .await
    {
        Ok(ws) => ws,
        Err(e) => {
            tracing::error!(addr = %addr, error = %e, "WebSocket upgrade error");
            return;
        }
    };

    tracing::debug!(addr = %addr, "WebSocket upgrade complete");

    let now = TimestampSeconds::now();
    let handshake_started = Instant::now();
    let result = handshake::respond::<future_form::Sendable, _, _, _, _>(
        WebSocketHandshake::new(ws_stream),
        |ws_handshake, peer_id| {
            let (ws, sender_fut, keepalive_task) = WebSocket::new_with_keepalive(
                ws_handshake.into_inner(),
                inbound,
                peer_id,
                keepalive,
                TokioSleeper,
            );

            let listen_ws = ws.clone();
            tokio::spawn(async move {
                if let Err(e) = listen_ws.listen().await {
                    tracing::info!(error = %e, "WebSocket listener disconnected");
                }
            });

            tokio::spawn(async move {
                if let Err(e) = sender_fut.await {
                    tracing::info!(error = %e, "WebSocket sender disconnected");
                }
            });

            tokio::spawn(async move {
                let outcome = keepalive_task.await;
                tracing::debug!(?outcome, "WebSocket keepalive task exited");
            });

            let unified_ws = UnifiedWebSocket::Accepted(ws);
            (
                MessageTransport::new(UnifiedTransport::WebSocket(unified_ws)),
                (),
            )
        },
        subduction.signer(),
        subduction.nonce_cache(),
        server_peer_id,
        discovery_audience,
        now,
        handshake_max_drift,
    )
    .await;

    let authenticated = match result {
        Ok((auth, ())) => {
            subduction_core::metrics::handshake_outcome("ok");
            subduction_core::metrics::handshake_duration(
                "ok",
                handshake_started.elapsed().as_secs_f64(),
            );
            tracing::info!(
                peer = %auth.peer_id(),
                addr = %addr,
                forwarded_for = forwarded_for.as_deref().unwrap_or("-"),
                "WebSocket handshake complete"
            );
            auth
        }
        Err(e) => {
            use handshake::{
                AuthenticateError as AE, HandshakeError, challenge::ChallengeValidationError,
            };
            // Any other variant (signature/audience/replay failure, explicit
            // rejection, reflection, peer-id mismatch) is a rejection.
            #[allow(clippy::wildcard_enum_match_arm)]
            let outcome = match &e {
                AE::Decode(_) => "decode",
                AE::Transport(_) => "io",
                AE::ConnectionClosed => "closed",
                AE::Handshake(HandshakeError::ChallengeValidation(
                    ChallengeValidationError::ClockDrift { .. },
                )) => "drift",
                _ => "rejected",
            };
            subduction_core::metrics::handshake_outcome(outcome);
            subduction_core::metrics::handshake_duration(
                "err",
                handshake_started.elapsed().as_secs_f64(),
            );
            tracing::warn!(addr = %addr, error = %e, "WebSocket handshake failed");
            return;
        }
    };

    let peer_id = authenticated.peer_id();
    if let Err(e) = subduction.add_connection(authenticated).await {
        tracing::error!(error = %e, "Failed to add WebSocket connection");
    } else {
        ephemeral.subscribe_peer(peer_id).await;
    }
}

/// Handle an HTTP long-poll connection via hyper.
async fn handle_http_longpoll<H: CliWireHandler>(
    tcp: tokio::net::TcpStream,
    addr: SocketAddr,
    subduction: CliSubduction<H>,
    ephemeral: CliEphemeralHandler,
    handler: LongPollHandler<MemorySigner, FuturesTimerTimeout>,
) {
    let io = TokioIo::new(tcp);
    let (abort, registration) = futures::future::AbortHandle::new_pair();

    let service = hyper::service::service_fn(move |req| {
        let handler = handler.clone();
        let abort = abort.clone();
        let subduction = subduction.clone();
        let ephemeral = ephemeral.clone();
        async move {
            // Handle CORS preflight
            if req.method() == hyper::Method::OPTIONS {
                let mut resp = hyper::Response::new(Full::new(Bytes::new()));
                *resp.status_mut() = hyper::StatusCode::NO_CONTENT;
                resp.headers_mut()
                    .insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
                resp.headers_mut().insert(
                    ACCESS_CONTROL_ALLOW_METHODS,
                    HeaderValue::from_static("POST, OPTIONS"),
                );
                resp.headers_mut().insert(
                    ACCESS_CONTROL_ALLOW_HEADERS,
                    HeaderValue::from_static("Content-Type, X-Session-Id"),
                );
                resp.headers_mut().insert(
                    hyper::header::ACCESS_CONTROL_EXPOSE_HEADERS,
                    HeaderValue::from_static("X-Session-Id"),
                );
                resp.headers_mut()
                    .insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("86400"));
                return Ok::<_, hyper::Error>(track_response(resp, abort));
            }

            let resp = match handler.handle(req).await {
                Ok(resp) => resp,
                Err(e) => {
                    tracing::error!(error = %e, "fatal handler error");
                    hyper::Response::new(Full::new(Bytes::from(e.to_string())))
                }
            };

            // After a successful handshake, add connection to Subduction
            if resp.status() == hyper::StatusCode::OK
                && let Some(session_hdr) = resp
                    .headers()
                    .get(subduction_http_longpoll::SESSION_ID_HEADER)
                && let Ok(sid_str) = session_hdr.to_str()
                && let Some(sid) = subduction_http_longpoll::session::SessionId::from_hex(sid_str)
                && let Some(auth) = handler.take_authenticated(&sid).await
            {
                let peer_id = auth.peer_id();
                let unified_auth =
                    auth.map(|lp| MessageTransport::new(UnifiedTransport::HttpLongPoll(lp)));
                if let Err(e) = subduction.add_connection(unified_auth).await {
                    tracing::error!(error = %e, "Failed to add HTTP long-poll connection");
                } else {
                    ephemeral.subscribe_peer(peer_id).await;
                }
            }

            // Add CORS headers to every response
            let (mut parts, body) = resp.into_parts();
            parts
                .headers
                .insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
            parts.headers.insert(
                ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static("POST, OPTIONS"),
            );
            parts.headers.insert(
                ACCESS_CONTROL_ALLOW_HEADERS,
                HeaderValue::from_static("Content-Type, X-Session-Id"),
            );
            // Expose custom headers so the browser can read them
            parts.headers.insert(
                hyper::header::ACCESS_CONTROL_EXPOSE_HEADERS,
                HeaderValue::from_static("X-Session-Id"),
            );

            Ok::<_, hyper::Error>(track_response(
                hyper::Response::from_parts(parts, body),
                abort,
            ))
        }
    });

    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    builder.http1().writev(true); // Advance tracked buffers on socket writes.
    let conn = builder.serve_connection(io, service);

    if let Ok(Err(e)) = futures::future::Abortable::new(conn, registration).await {
        tracing::debug!(addr = %addr, error = %e, "HTTP connection ended");
    }
}

/// Connect to a peer via WebSocket (outbound).
#[allow(clippy::too_many_arguments)]
async fn try_connect_ws<H: CliWireHandler>(
    uri: Uri,
    subduction: &CliSubduction<H>,
    ephemeral: &CliEphemeralHandler,
    signer: &MemorySigner,
    service_name: &str,
    cancel: CancellationToken,
    max_message_size: usize,
    max_frame_size: usize,
    keepalive: KeepAlive,
) -> Result<PeerId, eyre::Error> {
    let uri_str = uri.to_string();
    tracing::info!(uri = %uri_str, service_name = %service_name, "Connecting to peer via discovery");

    let mut ws_config = WebSocketConfig::default();
    ws_config.max_message_size = Some(max_message_size);
    ws_config.max_frame_size = Some(max_frame_size);
    let (ws_stream, inbound) = dial(uri.clone(), Some(ws_config)).await?;

    let audience = Audience::discover(service_name.as_bytes());
    let now = TimestampSeconds::now();
    let nonce = Nonce::from_entropy(subduction.entropy_source());

    let listen_uri = uri_str.clone();
    let sender_uri = uri_str.clone();
    let keepalive_uri = uri_str.clone();
    let listen_cancel = cancel.clone();
    let keepalive_cancel = cancel.clone();

    let (authenticated, ()) = handshake::initiate::<future_form::Sendable, _, _, _, _>(
        WebSocketHandshake::new(ws_stream),
        move |ws_handshake, peer_id| {
            let (ws, sender_fut, keepalive_task) = WebSocket::new_with_keepalive(
                ws_handshake.into_inner(),
                inbound,
                peer_id,
                keepalive,
                TokioSleeper,
            );

            let ws_conn = UnifiedWebSocket::Dialed(ws.clone());

            let listen_ws = ws.clone();
            tokio::spawn(async move {
                tokio::select! {
                    () = listen_cancel.cancelled() => {
                        tracing::debug!(uri = %listen_uri, "Shutting down listener for peer");
                    }
                    result = listen_ws.listen() => {
                        if let Err(e) = result {
                            tracing::info!(uri = %listen_uri, error = %e, "WebSocket listener disconnected");
                        }
                    }
                }
            });

            let sender_cancel = cancel;
            tokio::spawn(async move {
                tokio::select! {
                    () = sender_cancel.cancelled() => {
                        tracing::debug!(uri = %sender_uri, "Shutting down sender for peer");
                    }
                    result = sender_fut => {
                        if let Err(e) = result {
                            tracing::info!(uri = %sender_uri, error = %e, "WebSocket sender disconnected");
                        }
                    }
                }
            });

            let keepalive_fut = keepalive_task.into_future();
            tokio::spawn(async move {
                tokio::select! {
                    () = keepalive_cancel.cancelled() => {
                        tracing::debug!(uri = %keepalive_uri, "Shutting down keepalive for peer");
                    }
                    outcome = keepalive_fut => {
                        tracing::debug!(uri = %keepalive_uri, ?outcome, "keepalive task for peer exited");
                    }
                }
            });

            (
                MessageTransport::new(UnifiedTransport::WebSocket(ws_conn)),
                (),
            )
        },
        signer,
        audience,
        now,
        nonce,
    )
    .await?;

    let remote_id = authenticated.peer_id();
    tracing::info!(peer = %remote_id, "Handshake complete: connected to peer");

    subduction.add_connection(authenticated).await?;
    ephemeral.subscribe_peer(remote_id).await;
    tracing::info!(uri = %uri_str, "Connected to peer");

    Ok(remote_id)
}

/// Connect to a peer via Iroh (QUIC) transport (outbound).
#[allow(clippy::too_many_arguments)]
async fn try_connect_iroh<H: CliWireHandler>(
    endpoint: &iroh::Endpoint,
    addr: EndpointAddr,
    subduction: &CliSubduction<H>,
    ephemeral: &CliEphemeralHandler,
    signer: &MemorySigner,
    service_name: &str,
    max_frame_size: usize,
    cancel: CancellationToken,
) -> Result<PeerId, eyre::Error> {
    let node_id = addr.id;
    tracing::info!(node_id = %node_id, service_name = %service_name, "iroh: connecting via discovery");

    let audience = Audience::discover(service_name.as_bytes());

    let connect_result = subduction_iroh::client::connect(
        endpoint,
        addr,
        signer,
        audience,
        Nonce::from_entropy(subduction.entropy_source()),
        max_frame_size,
    )
    .await?;

    let authenticated = connect_result.authenticated;
    let listener_task = connect_result.listener_task;
    let sender_task = connect_result.sender_task;

    let listener_cancel = cancel.clone();
    let sender_cancel = cancel;

    tokio::spawn(async move {
        tokio::select! {
            () = listener_cancel.cancelled() => {
                tracing::debug!(node_id = %node_id, "iroh: shutting down listener for peer");
            }
            result = listener_task => {
                if let Err(e) = result {
                    tracing::info!(node_id = %node_id, error = %e, "iroh: listener disconnected");
                }
            }
        }
    });

    tokio::spawn(async move {
        tokio::select! {
            () = sender_cancel.cancelled() => {
                tracing::debug!(node_id = %node_id, "iroh: shutting down sender for peer");
            }
            result = sender_task => {
                if let Err(e) = result {
                    tracing::info!(node_id = %node_id, error = %e, "iroh: sender disconnected");
                }
            }
        }
    });

    let remote_id = authenticated.peer_id();
    let auth = authenticated.map(|c| MessageTransport::new(UnifiedTransport::Iroh(c)));
    subduction.add_connection(auth).await?;
    ephemeral.subscribe_peer(remote_id).await;
    subduction
        .full_sync_with_peer(&remote_id, true, CallTimeout::Default)
        .await;

    tracing::info!(node_id = %node_id, peer = %remote_id, "iroh: added peer");
    Ok(remote_id)
}

/// Why a `--max-message-size` value was refused.
#[derive(Debug, thiserror::Error)]
enum MessageSizeError {
    /// Not a whole number of bytes.
    #[error(transparent)]
    Parse(#[from] core::num::ParseIntError),

    /// Below [`MIN_MESSAGE_SIZE`].
    #[error("{size} bytes is below the minimum of {MIN_MESSAGE_SIZE} bytes (64 KiB)")]
    TooSmall {
        /// The value given.
        size: usize,
    },
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use clap::Parser;

    use super::{AuthMode, MIN_MESSAGE_SIZE, MessageSizeError, ServerArgs, message_size};

    #[test]
    fn message_size_accepts_the_minimum_and_nothing_below_it() {
        assert_eq!(
            message_size(&MIN_MESSAGE_SIZE.to_string()).ok(),
            Some(MIN_MESSAGE_SIZE)
        );
        let below = MIN_MESSAGE_SIZE - 1;
        assert!(matches!(
            message_size(&below.to_string()),
            Err(MessageSizeError::TooSmall { size }) if size == below
        ));
        assert!(matches!(
            message_size("50MiB"),
            Err(MessageSizeError::Parse(_))
        ));
    }

    #[test]
    fn max_frame_size_may_be_below_the_message_minimum() {
        let args = parse(&["--max-frame-size", "16384"]);
        assert_eq!(args.max_frame_size(), 16384);
        assert!(ServerArgs::try_parse_from(["server", "--max-frame-size", "0"]).is_err());
    }

    fn parse(extra: &[&str]) -> ServerArgs {
        let mut argv = vec!["server"];
        argv.extend_from_slice(extra);
        ServerArgs::try_parse_from(argv).expect("args parse")
    }

    #[test]
    fn auth_defaults_to_keyhive() {
        let args = parse(&[]);
        assert_eq!(args.auth, AuthMode::Keyhive);
        assert!(args.auth.keyhive_enabled());
        // Cache refresh defaults on, and is eligible to run in keyhive mode.
        assert!(args.keyhive_cache_refresh);
    }

    #[test]
    fn auth_open_disables_keyhive() {
        let args = parse(&["--auth", "open"]);
        assert_eq!(args.auth, AuthMode::Open);
        assert!(!args.auth.keyhive_enabled());
    }

    #[test]
    fn keyhive_cache_refresh_is_settable() {
        let args = parse(&["--keyhive-cache-refresh", "false"]);
        assert!(!args.keyhive_cache_refresh);
    }
}
