//! Tests for round-trip communication between Subduction peers using `WebSocket`s.

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};
use subduction_core::{
    subduction::{AddOptions, WriteSync},
    test_utils::commit_record,
};
use testresult::TestResult;

use future_form::Sendable;
use rand::Rng;
use sedimentree_core::{
    blob::Blob, crypto::digest::Digest, depth::CountLeadingZeroBytes, id::SedimentreeId,
    loose_commit::id::CommitId,
};
use subduction_core::{
    effects::config::Config,
    handler::sync::SyncHandler,
    handshake::audience::Audience,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{Subduction, builder::SubductionBuilder, listener_future::ListenerFuture},
    timeout::call::CallTimeout,
    transport::message::MessageTransport,
};
use subduction_crypto::signer::memory::MemorySigner;
use subduction_websocket::{
    DEFAULT_MAX_MESSAGE_SIZE,
    tokio::{
        TimeoutTokio, TokioSpawn, TrackedTokioSpawn, client::TokioWebSocketClient,
        server::TokioWebSocketServer,
    },
    websocket::KeepAlive,
};
use tokio_util::task::TaskTracker;

const FORWARD: AddOptions = AddOptions {
    sync: WriteSync::Forward,
    if_absent: false,
};

static TRACING: OnceLock<()> = OnceLock::new();

fn init_tracing() {
    TRACING.get_or_init(|| {
        tracing_subscriber::fmt().with_env_filter("warn").init();
    });
}

const HANDSHAKE_MAX_DRIFT: Duration = Duration::from_secs(60);

fn test_signer(seed: u8) -> MemorySigner {
    MemorySigner::from_bytes(&[seed; 32])
}

fn random_commit_id() -> CommitId {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    CommitId::new(bytes)
}

/// Poll `cond` until it holds or `timeout` elapses. A sync round returns
/// once the requested data has been *sent*; the responder ingests it
/// asynchronously, so assertions about the responder's state must poll.
async fn wait_until<F, Fut>(timeout: Duration, mut cond: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: core::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if cond().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

const INGEST_WAIT: Duration = Duration::from_secs(2);

type Cfg = Config<MemoryStorage, OpenPolicy, MemorySigner, TimeoutTokio, TokioSpawn>;

type TestSubduction = Arc<
    Subduction<
        'static,
        Sendable,
        Cfg,
        TokioWebSocketClient<MemorySigner>,
        SyncHandler<Sendable, Cfg, TokioWebSocketClient<MemorySigner>, CountLeadingZeroBytes>,
    >,
>;

type TestHandler =
    Arc<SyncHandler<Sendable, Cfg, TokioWebSocketClient<MemorySigner>, CountLeadingZeroBytes>>;

#[allow(clippy::type_complexity)]
fn setup_client_subduction(
    signer: MemorySigner,
) -> (
    TestSubduction,
    TestHandler,
    ListenerFuture<'static, Sendable>,
    subduction_core::connection::manager::ManagerFuture<Sendable>,
) {
    SubductionBuilder::new()
        .signer(signer)
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(TimeoutTokio)
        .build::<Sendable, TokioWebSocketClient<MemorySigner>>()
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn batch_sync() -> TestResult {
    init_tracing();

    let server_signer = test_signer(0);
    let client_signer = test_signer(1);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;

    let mut blob_bytes1 = [0u8; 64];
    let mut blob_bytes2 = [0u8; 64];
    let mut blob_bytes3 = [0u8; 64];

    rand::rng().fill_bytes(&mut blob_bytes1);
    rand::rng().fill_bytes(&mut blob_bytes2);
    rand::rng().fill_bytes(&mut blob_bytes3);

    let blob1 = Blob::new(blob_bytes1.to_vec());
    let blob2 = Blob::new(blob_bytes2.to_vec());
    let blob3 = Blob::new(blob_bytes3.to_vec());

    ///////////////////
    // SERVER SETUP //
    ///////////////////

    let sed_id = SedimentreeId::new([0u8; 32]);

    let (server_subduction, _server_handler, listener_fut, manager_fut) = SubductionBuilder::new()
        .signer(server_signer)
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TrackedTokioSpawn::new(TaskTracker::new()))
        .timer(TimeoutTokio)
        .build::<Sendable, MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>>();
    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    server_subduction
        .add(
            sed_id,
            commit_record(sed_id, random_commit_id(), BTreeSet::new(), blob1),
            FORWARD,
        )
        .await?;

    let inserted = server_subduction
        .get_commits(sed_id)
        .await
        .ok_or("sedimentree exists")?;
    assert_eq!(inserted.len(), 1);

    let server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction.clone(),
    )
    .await?;

    let bound = server.address();

    ///////////////////
    // CLIENT SETUP //
    ///////////////////

    let (client, _client_handler, listener_fut, client_manager_fut) =
        setup_client_subduction(client_signer.clone());

    tokio::spawn(client_manager_fut);
    tokio::spawn(listener_fut);

    let uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;
    let (client_ws, listener_fut, sender_fut, _keepalive_task) =
        TokioWebSocketClient::new(uri, client_signer, Audience::known(server_peer_id)).await?;

    tokio::spawn(async {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async {
        sender_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    assert_eq!(client.connected_peer_ids().await.len(), 0);
    client.add_connection(client_ws).await?;
    assert_eq!(client.connected_peer_ids().await.len(), 1);

    client
        .add(
            sed_id,
            commit_record(sed_id, random_commit_id(), BTreeSet::new(), blob2),
            FORWARD,
        )
        .await?;
    client
        .add(
            sed_id,
            commit_record(sed_id, random_commit_id(), BTreeSet::new(), blob3),
            FORWARD,
        )
        .await?;

    assert_eq!(server_subduction.connected_peer_ids().await.len(), 1);

    // NOTE: listener_fut (spawned above) already runs Subduction::listen().
    // Do NOT spawn a second client.listen() — two listeners on the same
    // msg_queue would race and cause flaky behavior.

    ///////////
    // SYNC //
    //////////

    assert_eq!(client.connected_peer_ids().await.len(), 1);
    assert_eq!(server_subduction.connected_peer_ids().await.len(), 1);

    client
        .full_sync_with_all_peers(CallTimeout::TimeoutMillis(100))
        .await;

    // Verify both sides have all 3 commits after sync. The client's two
    // commits travel in the sync round's second half; poll for the server
    // to ingest them.
    let server_has_all = wait_until(INGEST_WAIT, || async {
        server_subduction
            .get_commits(sed_id)
            .await
            .is_some_and(|c| c.len() == 3)
    })
    .await;
    assert!(
        server_has_all,
        "server should have 3 commits after sync, has {:?}",
        server_subduction.get_commits(sed_id).await.map(|c| c.len())
    );

    let server_updated = server_subduction
        .get_commits(sed_id)
        .await
        .ok_or("sedimentree exists")?;
    let client_updated = client
        .get_commits(sed_id)
        .await
        .ok_or("sedimentree exists")?;

    assert_eq!(
        client_updated.len(),
        3,
        "client should have 3 commits after sync"
    );

    // Verify the digests match between server and client
    let server_digests: BTreeSet<_> = server_updated.iter().map(Digest::hash).collect();
    let client_digests: BTreeSet<_> = client_updated.iter().map(Digest::hash).collect();
    assert_eq!(
        server_digests, client_digests,
        "server and client should have the same commits"
    );

    Ok(())
}

/// Two-round convergence: after a bidirectional sync, a second sync round
/// should transfer zero items. This is a black-box test — it only observes
/// the public sync stats, not internal resolver or fingerprint state.
///
/// This serves as a regression test that a full initial sync does not
/// silently drop items that would later need to be re-sent: if that
/// happened, the second round would still show non-zero diffs.
/// Internal mechanisms such as `FingerprintResolver` snapshots and
/// `minimize_tree` pruning are not asserted here directly; they are only
/// indirectly exercised through the end-to-end sync behavior.
#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn second_sync_round_is_empty() -> TestResult {
    init_tracing();

    let server_signer = test_signer(10);
    let client_signer = test_signer(11);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;

    // Use distinct random blobs for each peer
    let mut rng = rand::rng();
    let mut blob_bytes = [[0u8; 64]; 4];
    for b in &mut blob_bytes {
        rng.fill_bytes(b);
    }

    let sed_id = SedimentreeId::new([1u8; 32]);

    // --- Server setup ---

    let (server, _server_handler, listener_fut, manager_fut) = SubductionBuilder::new()
        .signer(server_signer)
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TrackedTokioSpawn::new(TaskTracker::new()))
        .timer(TimeoutTokio)
        .build::<Sendable, MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>>();
    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    // Server has 2 commits
    server
        .add(
            sed_id,
            commit_record(
                sed_id,
                random_commit_id(),
                BTreeSet::new(),
                Blob::new(blob_bytes[0].to_vec()),
            ),
            FORWARD,
        )
        .await?;
    server
        .add(
            sed_id,
            commit_record(
                sed_id,
                random_commit_id(),
                BTreeSet::new(),
                Blob::new(blob_bytes[1].to_vec()),
            ),
            FORWARD,
        )
        .await?;

    let ws_server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server.clone(),
    )
    .await?;
    let bound = ws_server.address();

    // --- Client setup ---

    let (client, _client_handler, listener_fut, client_manager_fut) =
        setup_client_subduction(client_signer.clone());
    tokio::spawn(client_manager_fut);
    tokio::spawn(listener_fut);

    let uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;
    let (client_ws, ws_listener, ws_sender, _keepalive_task) =
        TokioWebSocketClient::new(uri, client_signer, Audience::known(server_peer_id)).await?;
    tokio::spawn(async { ws_listener.await.map_err(|e| eyre::eyre!("{e:?}")) });
    tokio::spawn(async { ws_sender.await.map_err(|e| eyre::eyre!("{e:?}")) });

    client.add_connection(client_ws).await?;

    // Client has 2 different commits
    client
        .add(
            sed_id,
            commit_record(
                sed_id,
                random_commit_id(),
                BTreeSet::new(),
                Blob::new(blob_bytes[2].to_vec()),
            ),
            FORWARD,
        )
        .await?;
    client
        .add(
            sed_id,
            commit_record(
                sed_id,
                random_commit_id(),
                BTreeSet::new(),
                Blob::new(blob_bytes[3].to_vec()),
            ),
            FORWARD,
        )
        .await?;

    // NOTE: listener_fut (spawned above) already runs Subduction::listen().
    // Do NOT spawn a second client.listen() — two listeners on the same
    // msg_queue would race and cause flaky behavior.

    // --- Round 1: exchange data ---

    let (round1_ok, round1_stats, _, _) = client
        .full_sync_with_all_peers(CallTimeout::TimeoutMillis(500))
        .await;
    assert!(round1_ok, "first sync round should succeed");
    assert!(
        round1_stats.total_received() > 0 || round1_stats.total_sent() > 0,
        "first round should transfer data (received={}, sent={})",
        round1_stats.total_received(),
        round1_stats.total_sent(),
    );

    // Both sides should have all 4 commits. The server ingests the
    // client's half of the exchange asynchronously, so poll for it.
    let server_has_all = wait_until(INGEST_WAIT, || async {
        server
            .get_commits(sed_id)
            .await
            .is_some_and(|c| c.len() == 4)
    })
    .await;
    assert!(
        server_has_all,
        "server should have all 4 commits, has {:?}",
        server.get_commits(sed_id).await.map(|c| c.len())
    );
    let client_commits = client
        .get_commits(sed_id)
        .await
        .ok_or("client should have sedimentree")?;
    assert_eq!(client_commits.len(), 4, "client should have all 4 commits");

    // --- Round 2: should be a no-op ---

    let (round2_ok, round2_stats, _, _) = client
        .full_sync_with_all_peers(CallTimeout::TimeoutMillis(500))
        .await;
    assert!(round2_ok, "second sync round should succeed");
    assert!(
        round2_stats.is_empty(),
        "second sync round should transfer zero items \
         (commits_received={}, fragments_received={}, \
         commits_sent={}, fragments_sent={})",
        round2_stats.commits_received,
        round2_stats.fragments_received,
        round2_stats.commits_sent,
        round2_stats.fragments_sent,
    );

    Ok(())
}

/// Idle healthy peer survives multiple keepalive cycles (no false-
/// positive Timeout).
#[tokio::test]
async fn keepalive_does_not_disconnect_idle_healthy_peer() -> TestResult {
    init_tracing();

    let server_signer = test_signer(30);
    let client_signer = test_signer(31);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;

    // Server: aggressive keepalive — 100 ms pings, 50 ms pong timeout, 2 misses.
    // A silent peer would close at `2 × (100 + 50) = 300 ms`; a healthy one stays up.
    let aggressive_keepalive = KeepAlive {
        ping_interval: Duration::from_millis(100),
        pong_timeout: Duration::from_millis(50),
        #[allow(clippy::expect_used, reason = "test-only literal")]
        missed_pong_threshold: core::num::NonZeroU32::new(2).expect("2 is non-zero"),
    };

    let (server_subduction, _server_handler, listener_fut, manager_fut) = SubductionBuilder::new()
        .signer(server_signer)
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TrackedTokioSpawn::new(TaskTracker::new()))
        .timer(TimeoutTokio)
        .build::<Sendable, MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>>();
    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let server = TokioWebSocketServer::new_with_keepalive(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        aggressive_keepalive,
        server_subduction.clone(),
        TaskTracker::new(),
    )
    .await?;
    let bound = server.address();

    // Client side: also aggressive, just to exercise both directions.
    let (client, _client_handler, listener_fut, client_manager_fut) =
        setup_client_subduction(client_signer.clone());
    tokio::spawn(client_manager_fut);
    tokio::spawn(listener_fut);

    let uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;
    let (client_ws, listener_fut, sender_fut, keepalive_task) = TokioWebSocketClient::with_options(
        uri,
        client_signer,
        Audience::known(server_peer_id),
        DEFAULT_MAX_MESSAGE_SIZE,
        aggressive_keepalive,
    )
    .await?;

    tokio::spawn(async {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    tokio::spawn(async {
        sender_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    let keepalive_handle = tokio::spawn(async move { keepalive_task.await });

    client.add_connection(client_ws).await?;
    assert_eq!(client.connected_peer_ids().await.len(), 1);
    assert_eq!(server_subduction.connected_peer_ids().await.len(), 1);

    // Idle for ~600 ms — well past the silent-peer timeout window
    // (`threshold × (ping + pong) = 2 × (100 + 50) = 300 ms`). Both
    // sides should stay connected because they're answering each
    // other's pings.
    tokio::time::sleep(Duration::from_millis(600)).await;

    assert_eq!(
        client.connected_peer_ids().await.len(),
        1,
        "client should still be connected after idle keepalive cycles"
    );
    assert_eq!(
        server_subduction.connected_peer_ids().await.len(),
        1,
        "server should still be connected after idle keepalive cycles"
    );

    // The keepalive task should not have exited.
    assert!(
        !keepalive_handle.is_finished(),
        "keepalive task should still be running for healthy idle peer"
    );

    Ok(())
}

/// Sad-path E2E: wedged client (listener aborted) → server's keepalive
/// detects → peer disappears from `connected_peer_ids()`. Exercises the
/// full keepalive→channel-close→`on_peer_disconnect` chain.
#[tokio::test]
async fn server_drops_peer_when_client_stops_responding_to_pings() -> TestResult {
    init_tracing();

    let server_signer = test_signer(50);
    let client_signer = test_signer(51);
    let server_peer_id = PeerId::from(server_signer.verifying_key());
    let client_peer_id = PeerId::from(client_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;

    // Aggressive: `2 × (80 ms ping + 40 ms pong) = 240 ms` expected close
    // window. We give it a 1s budget to absorb CI jitter.
    let aggressive = KeepAlive {
        ping_interval: Duration::from_millis(80),
        pong_timeout: Duration::from_millis(40),
        #[allow(clippy::expect_used, reason = "test-only literal")]
        missed_pong_threshold: core::num::NonZeroU32::new(2).expect("2 is non-zero"),
    };
    let detection_budget = Duration::from_secs(1);

    let (server_subduction, _server_handler, listener_fut, manager_fut) = SubductionBuilder::new()
        .signer(server_signer)
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TrackedTokioSpawn::new(TaskTracker::new()))
        .timer(TimeoutTokio)
        .build::<Sendable, MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>>();
    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let server = TokioWebSocketServer::new_with_keepalive(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        aggressive,
        server_subduction.clone(),
        TaskTracker::new(),
    )
    .await?;
    let bound = server.address();

    let (client, _client_handler, client_listener_fut, client_manager_fut) =
        setup_client_subduction(client_signer.clone());
    tokio::spawn(client_manager_fut);
    tokio::spawn(client_listener_fut);

    // Client connects WITHOUT its own keepalive — we only care about the
    // server's view here, and want to be sure the server's keepalive
    // path is what does the detection (not the client's).
    let uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;
    let (client_ws, client_ws_listener_fut, sender_fut, _keepalive_task) =
        TokioWebSocketClient::new(uri, client_signer, Audience::known(server_peer_id)).await?;

    // Capture the WebSocket listener handle so we can wedge the client.
    let ws_listener_handle = tokio::spawn(async {
        client_ws_listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    tokio::spawn(async {
        sender_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    client.add_connection(client_ws).await?;

    // Sanity: connection established on both sides, server's keepalive
    // is firing pings that the client's listener is answering.
    let initial_settle = Duration::from_millis(150);
    tokio::time::sleep(initial_settle).await;
    assert_eq!(
        server_subduction.connected_peer_ids().await.len(),
        1,
        "server should see the client before we wedge it"
    );

    // Wedge the client: abort the WebSocket listener. The TCP socket
    // stays open, but pings arriving from the server are now never
    // decoded or replied to. The server's keepalive should notice
    // within `threshold × (ping + pong) = 2 × (80 + 40) = 240 ms`.
    ws_listener_handle.abort();

    // Poll until the server notices, bounded by the detection budget.
    let deadline = tokio::time::Instant::now() + detection_budget;
    let poll_interval = Duration::from_millis(25);
    let mut last_seen: usize = usize::MAX;
    while tokio::time::Instant::now() < deadline {
        let peers = server_subduction.connected_peer_ids().await;
        last_seen = peers.len();
        if !peers.contains(&client_peer_id) {
            break;
        }
        tokio::time::sleep(poll_interval).await;
    }

    let peers = server_subduction.connected_peer_ids().await;
    assert!(
        !peers.contains(&client_peer_id),
        "server should have dropped the wedged client within {detection_budget:?}; \
         last poll saw {last_seen} peer(s): {peers:?}"
    );
    Ok(())
}
