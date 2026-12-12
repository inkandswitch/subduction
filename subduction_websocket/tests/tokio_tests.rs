//! Comprehensive tests for tokio WebSocket client and server

use future_form::Sendable;
use rand::Rng;
use sedimentree_core::{
    blob::Blob, depth::CountLeadingZeroBytes, id::SedimentreeId, loose_commit::id::CommitId,
};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};
use subduction_core::{
    connection::{Connection, Reconnect, message::SyncMessage},
    effects::config::Config,
    handler::sync::SyncHandler,
    handshake::audience::Audience,
    nonce_cache::NonceCache,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    remote_heads::RemoteHeads,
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
use testresult::TestResult;
use tokio_util::task::TaskTracker;
use tungstenite::http::Uri;

static TRACING: OnceLock<()> = OnceLock::new();

fn init_tracing() {
    TRACING.get_or_init(|| {
        tracing_subscriber::fmt().with_env_filter("warn").init();
    });
}

/// Maximum clock drift for handshake tests.
const HANDSHAKE_MAX_DRIFT: Duration = Duration::from_secs(60);

fn test_signer(seed: u8) -> MemorySigner {
    MemorySigner::from_bytes(&[seed; 32])
}

fn random_blob() -> Blob {
    let mut bytes = [0u8; 64];
    rand::rng().fill_bytes(&mut bytes);
    Blob::new(bytes.to_vec())
}

fn random_commit() -> (CommitId, BTreeSet<CommitId>, Blob) {
    let blob = random_blob();
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    (CommitId::new(bytes), BTreeSet::new(), blob)
}

fn random_commit_id() -> CommitId {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    CommitId::new(bytes)
}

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

type TrackedCfg = Config<MemoryStorage, OpenPolicy, MemorySigner, TimeoutTokio, TrackedTokioSpawn>;

type ServerSubduction = Arc<
    Subduction<
        'static,
        Sendable,
        TrackedCfg,
        MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>,
        SyncHandler<
            Sendable,
            TrackedCfg,
            MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>,
            CountLeadingZeroBytes,
        >,
    >,
>;

type ServerHandler = Arc<
    SyncHandler<
        Sendable,
        TrackedCfg,
        MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>,
        CountLeadingZeroBytes,
    >,
>;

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

#[allow(clippy::type_complexity)]
fn setup_server_subduction(
    signer: MemorySigner,
) -> (
    ServerSubduction,
    ServerHandler,
    ListenerFuture<'static, Sendable>,
    subduction_core::connection::manager::ManagerFuture<Sendable>,
) {
    SubductionBuilder::new()
        .signer(signer)
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TrackedTokioSpawn::new(TaskTracker::new()))
        .timer(TimeoutTokio)
        .build::<Sendable, MessageTransport<subduction_websocket::tokio::unified::UnifiedWebSocket>>()
}

#[tokio::test]
async fn client_reconnect() -> TestResult {
    init_tracing();

    let server_signer = test_signer(0);
    let client_signer = test_signer(1);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(server_signer);
        (sub, lfut, mfut)
    };

    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction.clone(),
    )
    .await?;

    let bound = server.address();
    let uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;

    let (mut client_ws, listener_fut, sender_fut, _keepalive_task) =
        TokioWebSocketClient::new(uri, client_signer, Audience::known(server_peer_id)).await?;

    tokio::spawn(async {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async {
        sender_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let initial_peer_id = client_ws.peer_id();

    // Send a message to verify connection works
    let test_msg = SyncMessage::HeadsUpdate {
        id: sedimentree_core::id::SedimentreeId::new([0u8; 32]),
        heads: RemoteHeads::default(),
    };
    client_ws.send(&test_msg).await?;

    // Trigger reconnect
    client_ws.reconnect().await?;

    // Verify peer ID is preserved after reconnect
    assert_eq!(client_ws.peer_id(), initial_peer_id);

    // Verify connection still works after reconnect
    client_ws.send(&test_msg).await?;

    Ok(())
}

/// After reconnect, the new connection's listener answers server pings —
/// otherwise the server would tear the connection down within
/// `threshold × (ping + pong)` ms.
#[tokio::test]
async fn client_reconnect_keeps_keepalive_alive() -> TestResult {
    init_tracing();

    let server_signer = test_signer(40);
    let client_signer = test_signer(41);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(server_signer);
        (sub, lfut, mfut)
    };
    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    // Aggressive: server pings every 80ms with a 40ms pong deadline and
    // tears connections down after 2 consecutive misses (~240ms).
    let aggressive = KeepAlive {
        ping_interval: Duration::from_millis(80),
        pong_timeout: Duration::from_millis(40),
        #[allow(clippy::expect_used, reason = "test-only literal")]
        missed_pong_threshold: core::num::NonZeroU32::new(2).expect("2 is non-zero"),
    };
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
    let uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;

    let (mut client_ws, listener_fut, sender_fut, keepalive_task) =
        TokioWebSocketClient::with_options(
            uri,
            client_signer,
            Audience::known(server_peer_id),
            DEFAULT_MAX_MESSAGE_SIZE,
            aggressive,
        )
        .await?;

    tokio::spawn(async move {
        let outcome = keepalive_task.await;
        tracing::debug!(?outcome, "initial keepalive task exited");
    });
    tokio::spawn(async {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });
    tokio::spawn(async {
        sender_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    // Let the initial connection settle and survive at least one keepalive
    // cycle — proves the initial wiring is sound.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = server_subduction.connected_peer_ids().await.len();
    assert!(
        before >= 1,
        "server should see the initial client connection (saw {before})"
    );

    // Reconnect — spawns a new connection and a new keepalive task.
    client_ws.reconnect().await?;

    // Idle past several keepalive cycles. The server's keepalive will
    // ping the new connection; if the new connection's listener weren't
    // alive (broken reconnect-keepalive wiring), the server would close
    // it within ~240ms.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // `>= 1` rather than `== 1`: the old connection may still be
    // visible (its listener task lingers until the server's keepalive
    // closes the dead socket — see the FIXME in
    // `subduction_websocket::tokio::client::reconnect`).
    let after = server_subduction.connected_peer_ids().await.len();
    assert!(
        after >= 1,
        "server should still see the reconnected client after multiple keepalive cycles (saw {after})"
    );
    Ok(())
}

#[tokio::test]
async fn server_graceful_shutdown() -> TestResult {
    init_tracing();

    let server_signer = test_signer(0);
    let client_signer = test_signer(1);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(server_signer);
        (sub, lfut, mfut)
    };

    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let mut server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction.clone(),
    )
    .await?;

    let bound = server.address();

    // Connect a client
    let uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;
    let (_client_ws, listener_fut, sender_fut, _keepalive_task) =
        TokioWebSocketClient::new(uri, client_signer.clone(), Audience::known(server_peer_id))
            .await?;

    tokio::spawn(async {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async {
        sender_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    // Stop the server
    server.stop();

    // Give it a moment to shut down
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Attempting to connect should fail
    let result = TokioWebSocketClient::new(
        format!("ws://{}:{}", bound.ip(), bound.port()).parse()?,
        test_signer(2),
        Audience::known(server_peer_id),
    )
    .await;

    assert!(
        result.is_err(),
        "Should not be able to connect to stopped server"
    );

    Ok(())
}

/// Test multiple concurrent clients syncing with a server.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn multiple_concurrent_clients() -> TestResult {
    init_tracing();

    let server_signer = test_signer(0);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let sed_id = SedimentreeId::new([0u8; 32]);

    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(server_signer);
        (sub, lfut, mfut)
    };

    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    // Add initial commit to server
    let (head1, parents1, blob1) = random_commit();
    server_subduction
        .add_commit(sed_id, head1, parents1, blob1)
        .await?;

    let server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction.clone(),
    )
    .await?;

    let bound = server.address();
    let _uri: Uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;

    // Create multiple clients
    let num_clients = 3;
    let mut clients: Vec<(TestSubduction, TestHandler)> = Vec::new();

    for i in 0..num_clients {
        let client_signer = test_signer(u8::try_from(i)? + 10);
        let (client, client_handler, listener_fut, actor_fut) =
            setup_client_subduction(client_signer.clone());

        tokio::spawn(actor_fut);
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

        client.add_connection(client_ws).await?;

        clients.push((client, client_handler));

        tokio::spawn({
            #[allow(clippy::expect_used)]
            let (inner_client, _) = clients.get(i).expect("client should exist").clone();
            async move {
                inner_client.listen().await?;
                Ok::<(), eyre::Report>(())
            }
        });
    }

    // Verify server sees all clients
    assert_eq!(
        server_subduction.connected_peer_ids().await.len(),
        num_clients
    );

    // Expected total: 1 server commit + num_clients client commits
    let expected_commits = num_clients + 1;

    // Phase 1: Each client syncs to get the server's initial commit and subscribe
    for (client, _) in &clients {
        client
            .sync_with_all_peers(sed_id, true, CallTimeout::TimeoutMillis(5_000))
            .await?;
    }

    // Phase 2: Each client adds its own commit
    for (client, _) in &clients {
        let (head, parents, blob) = random_commit();
        client.add_commit(sed_id, head, parents, blob).await?;
    }

    // Phase 3: All clients sync again to push their commits to the server
    for (client, _) in &clients {
        client
            .sync_with_all_peers(sed_id, true, CallTimeout::TimeoutMillis(5_000))
            .await?;
    }

    // Small delay to let server process all incoming commits
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Phase 4: Verify server has all commits
    let server_commits = server_subduction
        .get_commits(sed_id)
        .await
        .ok_or("sedimentree should exist on server")?;
    assert_eq!(
        server_commits.len(),
        expected_commits,
        "Server should have all {expected_commits} commits (1 server + {num_clients} clients)"
    );

    // Phase 5: All clients sync again to pull commits from other clients via server
    for (client, _) in &clients {
        client
            .sync_with_all_peers(sed_id, true, CallTimeout::TimeoutMillis(5_000))
            .await?;
    }

    // Phase 6: Verify all clients have all commits
    for (i, (client, _)) in clients.iter().enumerate() {
        let client_commits = client
            .get_commits(sed_id)
            .await
            .ok_or("sedimentree should exist on client")?;
        assert_eq!(
            client_commits.len(),
            expected_commits,
            "Client {i} should have all {expected_commits} commits"
        );
    }

    Ok(())
}

/// Before authenticating, a peer may send only the handshake budget. A frame
/// declared at 1 MiB is cut off once the budget has arrived, rather than
/// buffered whole under `max_message_size` while the server waits for the
/// rest.
#[tokio::test]
async fn unauthenticated_upload_is_cut_off_at_the_handshake_budget() -> TestResult {
    use subduction_websocket::counted::HANDSHAKE_READ_BUDGET;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    init_tracing();

    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(test_signer(0));
        (sub, lfut, mfut)
    };
    tokio::spawn(listener_fut);
    tokio::spawn(manager_fut);

    let server = TokioWebSocketServer::new(
        "127.0.0.1:0".parse()?,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction,
    )
    .await?;
    let bound = server.address();

    let mut tcp = tokio::net::TcpStream::connect(bound).await?;
    let upgrade = format!(
        "GET / HTTP/1.1\r\nHost: {bound}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    tcp.write_all(upgrade.as_bytes()).await?;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(tcp.read_u8().await?);
    }
    assert!(head.starts_with(b"HTTP/1.1 101"), "upgrade refused");

    // One binary frame, masked with a zero key, declaring 1 MiB.
    let declared: u64 = 1 << 20;
    let mut header = vec![0x82, 0x80 | 127];
    header.extend_from_slice(&declared.to_be_bytes());
    header.extend_from_slice(&[0; 4]);
    tcp.write_all(&header).await?;

    // Twice the budget, well short of the declared length. Writes may start
    // failing once the server hangs up.
    let chunk = vec![0u8; 16 * 1024];
    let mut sent = 0u64;
    while sent < 2 * HANDSHAKE_READ_BUDGET {
        if tcp.write_all(&chunk).await.is_err() {
            break;
        }
        sent += chunk.len() as u64;
    }

    let mut buf = [0u8; 64];
    let hung_up = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match tcp.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(
        hung_up.is_ok(),
        "the server must drop a peer that sends past the handshake budget"
    );
    Ok(())
}

#[tokio::test]
async fn connection_to_invalid_address() -> TestResult {
    init_tracing();

    let client_signer = test_signer(1);
    let fake_server_peer_id = PeerId::from(test_signer(0).verifying_key());

    // Try to connect to an address that's not listening
    let uri = "ws://127.0.0.1:9".parse()?; // Port 9 is discard protocol, unlikely to have WS server

    let result =
        TokioWebSocketClient::new(uri, client_signer, Audience::known(fake_server_peer_id)).await;

    assert!(result.is_err(), "Should fail to connect to invalid address");

    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn large_message_handling() -> TestResult {
    init_tracing();

    let server_signer = test_signer(0);
    let client_signer = test_signer(1);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let sed_id = SedimentreeId::new([0u8; 32]);

    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(server_signer);
        (sub, lfut, mfut)
    };

    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction.clone(),
    )
    .await?;

    let bound = server.address();

    let (client, _, listener_fut, actor_fut) = setup_client_subduction(client_signer.clone());

    tokio::spawn(actor_fut);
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

    client.add_connection(client_ws).await?;

    tokio::spawn({
        let inner_client = client.clone();
        async move {
            inner_client.listen().await?;
            Ok::<(), eyre::Report>(())
        }
    });

    // Create a large blob (1MB)
    let large_data = vec![42u8; 1024 * 1024];
    let large_blob = Blob::new(large_data);

    // Add large commit
    client
        .add_commit(sed_id, random_commit_id(), BTreeSet::new(), large_blob)
        .await?;

    // Sync with server
    client
        .full_sync_with_all_peers(CallTimeout::TimeoutMillis(5_000))
        .await;

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Verify server received the large commit
    let server_commits = server_subduction
        .get_commits(sed_id)
        .await
        .ok_or("sedimentree exists")?;
    assert_eq!(server_commits.len(), 1);

    Ok(())
}

/// Test that commits added in sequence are synced to the server.
///
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn message_ordering() -> TestResult {
    init_tracing();

    let server_signer = test_signer(0);
    let client_signer = test_signer(1);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let sed_id = SedimentreeId::new([0u8; 32]);

    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(server_signer);
        (sub, lfut, mfut)
    };

    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction.clone(),
    )
    .await?;

    let bound = server.address();

    let (client, _, listener_fut, actor_fut) = setup_client_subduction(client_signer.clone());

    tokio::spawn(actor_fut);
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

    client.add_connection(client_ws).await?;

    tokio::spawn({
        let inner_client = client.clone();
        async move {
            inner_client.listen().await?;
            Ok::<(), eyre::Report>(())
        }
    });

    // Add multiple commits in order
    for _ in 0..5 {
        let (head, parents, blob) = random_commit();
        client.add_commit(sed_id, head, parents, blob).await?;
    }

    // Sync all commits to server
    client
        .full_sync_with_all_peers(CallTimeout::TimeoutMillis(5_000))
        .await;

    // Small delay for server to process
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify server has all 5 commits
    let server_commits = server_subduction
        .get_commits(sed_id)
        .await
        .ok_or("sedimentree should exist")?;
    assert_eq!(server_commits.len(), 5, "server should have all 5 commits");

    Ok(())
}

#[tokio::test]
async fn server_try_connect_known_peer() -> TestResult {
    init_tracing();

    let server1_signer = test_signer(0);
    let server2_signer = test_signer(1);
    let server2_peer_id = PeerId::from(server2_signer.verifying_key());

    let addr1: SocketAddr = "127.0.0.1:0".parse()?;
    let server1 = TokioWebSocketServer::setup(
        addr1,
        TimeoutTokio,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server1_signer,
        None, // No discovery mode
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;

    let addr2: SocketAddr = "127.0.0.1:0".parse()?;
    let server2 = TokioWebSocketServer::setup(
        addr2,
        TimeoutTokio,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server2_signer,
        None, // No discovery mode
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;

    let server2_addr = server2.address();
    let uri: Uri = format!("ws://{}:{}", server2_addr.ip(), server2_addr.port()).parse()?;

    let connected_peer_id = server1.try_connect(uri, server2_peer_id).await?;

    assert_eq!(connected_peer_id, server2_peer_id);

    let peers = server1.subduction().connected_peer_ids().await;
    assert!(peers.contains(&server2_peer_id));

    Ok(())
}

#[tokio::test]
async fn server_try_connect_discover() -> TestResult {
    init_tracing();

    let server1_signer = test_signer(0);
    let server2_signer = test_signer(1);
    let server2_peer_id = PeerId::from(server2_signer.verifying_key());

    let service_name = "test.subduction.local";

    let addr1: SocketAddr = "127.0.0.1:0".parse()?;
    let server1 = TokioWebSocketServer::setup(
        addr1,
        TimeoutTokio,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server1_signer,
        Some(service_name),
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;

    let addr2: SocketAddr = "127.0.0.1:0".parse()?;
    let server2 = TokioWebSocketServer::setup(
        addr2,
        TimeoutTokio,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server2_signer,
        Some(service_name),
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;

    let server2_addr = server2.address();
    let uri: Uri = format!("ws://{}:{}", server2_addr.ip(), server2_addr.port()).parse()?;

    let connected_peer_id = server1.try_connect_discover(uri, service_name).await?;

    assert_eq!(connected_peer_id, server2_peer_id);

    let peers = server1.subduction().connected_peer_ids().await;
    assert!(peers.contains(&server2_peer_id));

    Ok(())
}

#[tokio::test]
async fn server_try_connect_discover_wrong_service_name() -> TestResult {
    init_tracing();

    let server1_signer = test_signer(0);
    let server2_signer = test_signer(1);

    let addr1: SocketAddr = "127.0.0.1:0".parse()?;
    let server1 = TokioWebSocketServer::setup(
        addr1,
        TimeoutTokio,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server1_signer,
        Some("service-a.local"),
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;

    let addr2: SocketAddr = "127.0.0.1:0".parse()?;
    let server2 = TokioWebSocketServer::setup(
        addr2,
        TimeoutTokio,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server2_signer,
        Some("service-b.local"),
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;

    let server2_addr = server2.address();
    let uri: Uri = format!("ws://{}:{}", server2_addr.ip(), server2_addr.port()).parse()?;

    let result = server1.try_connect_discover(uri, "service-a.local").await;

    assert!(
        result.is_err(),
        "Should fail to connect with mismatched service name"
    );

    Ok(())
}

/// Server adds 3 commits, client adds 3 commits, both converge to >= 6.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn bidirectional_sync_multiple_commits() -> TestResult {
    init_tracing();

    let server_signer = test_signer(0);
    let client_signer = test_signer(1);
    let server_peer_id = PeerId::from(server_signer.verifying_key());

    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let sed_id = SedimentreeId::new([3u8; 32]);

    let (server_subduction, listener_fut, manager_fut) = {
        let (sub, _handler, lfut, mfut) = setup_server_subduction(server_signer);
        (sub, lfut, mfut)
    };

    tokio::spawn(async move {
        listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async move {
        manager_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    let server = TokioWebSocketServer::new(
        addr,
        HANDSHAKE_MAX_DRIFT,
        DEFAULT_MAX_MESSAGE_SIZE,
        server_subduction.clone(),
    )
    .await?;

    let bound = server.address();

    let (client, _, client_listener_fut, client_actor_fut) =
        setup_client_subduction(client_signer.clone());

    tokio::spawn(client_actor_fut);
    tokio::spawn(client_listener_fut);

    let uri: Uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;
    let (client_ws, ws_listener_fut, ws_sender_fut, _keepalive_task) =
        TokioWebSocketClient::new(uri, client_signer, Audience::known(server_peer_id)).await?;

    tokio::spawn(async {
        ws_listener_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    tokio::spawn(async {
        ws_sender_fut.await?;
        Ok::<(), eyre::Report>(())
    });

    client.add_connection(client_ws).await?;

    tokio::spawn({
        let inner_client = client.clone();
        async move {
            inner_client.listen().await?;
            Ok::<(), eyre::Report>(())
        }
    });

    // Server adds 3 commits
    for i in 0..3u8 {
        let mut data = b"server-commit-".to_vec();
        data.push(i);
        server_subduction
            .add_commit(sed_id, random_commit_id(), BTreeSet::new(), Blob::new(data))
            .await?;
    }

    // Client adds 3 commits
    for i in 0..3u8 {
        let mut data = b"client-commit-".to_vec();
        data.push(i);
        client
            .add_commit(sed_id, random_commit_id(), BTreeSet::new(), Blob::new(data))
            .await?;
    }

    // Client syncs (pushes its commits, pulls server's commits)
    let (had_success, _stats, call_errs, io_errs) = client
        .full_sync_with_all_peers(CallTimeout::TimeoutMillis(5_000))
        .await;
    assert!(call_errs.is_empty(), "full_sync call errors: {call_errs:?}");
    assert!(io_errs.is_empty(), "full_sync IO errors: {io_errs:?}");
    assert!(had_success);

    tokio::time::sleep(Duration::from_millis(500)).await;

    let server_commits = server_subduction
        .get_commits(sed_id)
        .await
        .ok_or("server should have commits")?;
    let client_commits = client
        .get_commits(sed_id)
        .await
        .ok_or("client should have commits")?;

    assert!(
        server_commits.len() >= 6,
        "server should have >= 6 commits, got {}",
        server_commits.len()
    );
    assert!(
        client_commits.len() >= 6,
        "client should have >= 6 commits, got {}",
        client_commits.len()
    );

    Ok(())
}
