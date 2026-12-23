//! Integration tests for the HTTP long-poll transport.
//!
//! Exercises the full flow: server setup, client connection, Ed25519 handshake,
//! and data sync via Subduction's protocol over HTTP request-response pairs.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used,
    missing_docs,
    unreachable_pub
)]

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};

use future_form::Sendable;
use rand::Rng;
use sedimentree_core::{
    blob::Blob, depth::CountLeadingZeroBytes, id::SedimentreeId, loose_commit::id::CommitId,
};
use subduction_core::{
    connection::test_utils::TokioSpawn,
    effects::config::Config,
    handler::sync::SyncHandler,
    handshake::{
        self,
        audience::{Audience, DiscoveryId},
    },
    nonce_cache::NonceCache,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{
        Subduction,
        batch::{AddOptions, WriteSync},
        builder::SubductionBuilder,
    },
    test_utils::commit_record,
    timeout::call::CallTimeout,
    timestamp::TimestampSeconds,
    transport::message::MessageTransport,
};
use subduction_crypto::{entropy::Random, nonce::Nonce, signer::memory::MemorySigner};
use subduction_http_longpoll::{
    DEFAULT_MAX_BODY_SIZE, SESSION_ID_HEADER,
    client::HttpLongPollClient,
    http_client::reqwest_client::ReqwestHttpClient,
    server::{LongPollHandler, track_response},
    session::SessionId,
    transport::HttpLongPollTransport,
};
use subduction_websocket::timeout::FuturesTimerTimeout;
use testresult::TestResult;
use tokio::net::TcpListener;

const FORWARD: AddOptions = AddOptions {
    sync: WriteSync::Forward,
};

const POLL_TIMEOUT: Duration = Duration::from_secs(2);
const REQUEST_TIMEOUT: CallTimeout = CallTimeout::TimeoutMillis(5_000);
const HANDSHAKE_MAX_DRIFT: Duration = Duration::from_secs(60);
const SERVICE_NAME: &str = "test-service";

type Cfg = Config<MemoryStorage, OpenPolicy, MemorySigner, FuturesTimerTimeout, TokioSpawn>;

type TestSubduction = Arc<
    Subduction<
        'static,
        Sendable,
        Cfg,
        MessageTransport<HttpLongPollTransport>,
        SyncHandler<Sendable, Cfg, MessageTransport<HttpLongPollTransport>, CountLeadingZeroBytes>,
        CountLeadingZeroBytes,
    >,
>;

fn init_tracing() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
            )
            .with_test_writer()
            .init();
    });
}

fn signer(seed: u8) -> MemorySigner {
    MemorySigner::from_bytes(&[seed; 32])
}

fn random_commit_id() -> CommitId {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    CommitId::new(bytes)
}

// ─── Test Server Harness ─────────────────────────────────────────────────────

struct TestServer {
    sessions: subduction_http_longpoll::session::SessionStore,
    subduction: TestSubduction,
    address: SocketAddr,
    /// Dropping the sender signals cancellation to the accept loop.
    _cancel: async_channel::Sender<()>,
}

impl TestServer {
    async fn start(seed: u8) -> Self {
        Self::start_with_body_limit(seed, DEFAULT_MAX_BODY_SIZE).await
    }

    // Leave the background tasks unstarted so tests can drive individual requests.
    async fn open_session(&self, seed: u8) -> TestResult<SessionId> {
        let url = format!("http://{}", self.address);
        let connected = HttpLongPollClient::new(&url, ReqwestHttpClient::new())
            .connect_discover::<Sendable, _>(
                &signer(seed),
                SERVICE_NAME,
                TimestampSeconds::now(),
                Nonce::random(),
            )
            .await?;
        Ok(connected.session_id)
    }

    async fn start_with_body_limit(seed: u8, max_body_size: usize) -> Self {
        let sig = signer(seed);
        let peer_id = PeerId::from(sig.verifying_key());
        let discovery_id = DiscoveryId::new(SERVICE_NAME.as_bytes());
        let discovery_audience: Option<Audience> = Some(Audience::discover_id(discovery_id));

        let (subduction, _handler, listener_fut, manager_fut): (TestSubduction, _, _, _) =
            SubductionBuilder::new()
                .signer(sig.clone())
                .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
                .spawner(TokioSpawn)
                .discovery_id(discovery_id)
                .timer(FuturesTimerTimeout)
                .build::<Sendable, MessageTransport<HttpLongPollTransport>>();

        tokio::spawn(listener_fut);
        tokio::spawn(manager_fut);

        let handler = LongPollHandler::new(
            sig,
            Arc::new(NonceCache::default()),
            peer_id,
            discovery_audience,
            HANDSHAKE_MAX_DRIFT,
            FuturesTimerTimeout,
        )
        .with_poll_timeout(POLL_TIMEOUT)
        .with_max_body_size(max_body_size);

        let tcp = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = tcp.local_addr().expect("local_addr");

        let (cancel_tx, cancel_rx) = async_channel::bounded::<()>(1);
        let sessions = handler.sessions().clone();
        let accept_subduction = subduction.clone();

        tokio::spawn(async move {
            accept_loop(tcp, accept_subduction, handler, cancel_rx).await;
        });

        Self {
            sessions,
            subduction,
            address,
            _cancel: cancel_tx,
        }
    }
}

async fn accept_loop(
    tcp: TcpListener,
    subduction: TestSubduction,
    handler: LongPollHandler<MemorySigner, FuturesTimerTimeout>,
    cancel: async_channel::Receiver<()>,
) {
    use tokio::task::JoinSet;

    let mut conns = JoinSet::new();

    loop {
        tokio::select! {
            _ = cancel.recv() => break,
            res = tcp.accept() => {
                match res {
                    Ok((stream, addr)) => {
                        let handler = handler.clone();
                        let subduction = subduction.clone();

                        conns.spawn(async move {
                            serve_http_connection(stream, addr, handler, subduction).await;
                        });
                    }
                    Err(e) => {
                        tracing::error!("accept error: {e}");
                    }
                }
            }
        }
    }

    while conns.join_next().await.is_some() {}
}

async fn serve_http_connection(
    tcp: tokio::net::TcpStream,
    addr: SocketAddr,
    handler: LongPollHandler<MemorySigner, FuturesTimerTimeout>,
    subduction: TestSubduction,
) {
    use hyper_util::rt::TokioIo;

    let io = TokioIo::new(tcp);
    let (abort, registration) = futures::future::AbortHandle::new_pair();

    let service = hyper::service::service_fn(move |req| {
        let handler = handler.clone();
        let abort = abort.clone();
        let subduction = subduction.clone();
        async move {
            let resp = match handler.handle(req).await {
                Ok(resp) => resp,
                Err(e) => {
                    tracing::error!("fatal handler error: {e}");
                    hyper::Response::new(http_body_util::Full::new(hyper::body::Bytes::from(
                        e.to_string(),
                    )))
                }
            };

            // After a successful handshake, add connection to Subduction
            if resp.status() == hyper::StatusCode::OK
                && let Some(session_hdr) = resp
                    .headers()
                    .get(subduction_http_longpoll::SESSION_ID_HEADER)
                && let Ok(sid_str) = session_hdr.to_str()
                && let Some(sid) = SessionId::from_hex(sid_str)
                && let Some(auth) = handler.take_authenticated(&sid).await
                && let Err(e) = subduction
                    .add_connection(auth.map(MessageTransport::new))
                    .await
            {
                tracing::error!("failed to add HTTP long-poll connection: {e}");
            }

            Ok::<_, hyper::Error>(track_response(resp, abort))
        }
    });

    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    builder.http1().writev(true); // Advance tracked buffers on socket writes.
    let conn = builder.serve_connection(io, service);

    if let Ok(Err(e)) = futures::future::Abortable::new(conn, registration).await {
        tracing::debug!("HTTP connection from {addr} ended: {e}");
    }
}

// ─── Client Helper ───────────────────────────────────────────────────────────

async fn connected_client(seed: u8, server_addr: SocketAddr) -> TestSubduction {
    let client_signer = signer(seed);

    let (client, _handler, listener_fut, manager_fut): (TestSubduction, _, _, _) =
        SubductionBuilder::new()
            .signer(client_signer.clone())
            .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
            .spawner(TokioSpawn)
            .timer(FuturesTimerTimeout)
            .build::<Sendable, MessageTransport<HttpLongPollTransport>>();

    tokio::spawn(listener_fut);
    tokio::spawn(manager_fut);

    let base_url = format!("http://{server_addr}");
    let lp_client = HttpLongPollClient::new(&base_url, ReqwestHttpClient::new());

    let result = lp_client
        .connect_discover(
            &client_signer,
            SERVICE_NAME,
            TimestampSeconds::now(),
            Nonce::random(),
        )
        .await
        .expect("client connect");

    // Spawn background tasks
    tokio::spawn(result.poll_task);
    tokio::spawn(result.send_task);

    client
        .add_connection(result.authenticated.map(MessageTransport::new))
        .await
        .expect("add_connection");
    client
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn handshake_connects_peers() -> TestResult {
    init_tracing();

    let server = TestServer::start(0).await;
    let client = connected_client(1, server.address).await;

    // Give the connection manager time to process
    tokio::time::sleep(Duration::from_millis(200)).await;

    let server_peers = server.subduction.connected_peer_ids().await;
    let client_peers = client.connected_peer_ids().await;

    let server_peer_id = server.subduction.peer_id();
    let client_peer_id = client.peer_id();

    assert!(
        server_peers.contains(&client_peer_id),
        "server should see client as connected peer. server sees: {server_peers:?}, expected client {client_peer_id}"
    );
    assert!(
        client_peers.contains(&server_peer_id),
        "client should see server as connected peer. client sees: {client_peers:?}, expected server {server_peer_id}"
    );

    Ok(())
}

// ─── Known-Peer Client Helper ────────────────────────────────────────────────

/// Connect to a server using a known peer ID (non-discovery).
async fn connected_client_known_peer(
    seed: u8,
    server_addr: SocketAddr,
    server_peer_id: PeerId,
) -> TestSubduction {
    let client_signer = signer(seed);

    let (client, _handler, listener_fut, manager_fut): (TestSubduction, _, _, _) =
        SubductionBuilder::new()
            .signer(client_signer.clone())
            .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
            .spawner(TokioSpawn)
            .timer(FuturesTimerTimeout)
            .build::<Sendable, MessageTransport<HttpLongPollTransport>>();

    tokio::spawn(listener_fut);
    tokio::spawn(manager_fut);

    let base_url = format!("http://{server_addr}");
    let lp_client = HttpLongPollClient::new(&base_url, ReqwestHttpClient::new());

    let result = lp_client
        .connect(
            &client_signer,
            server_peer_id,
            TimestampSeconds::now(),
            Nonce::random(),
        )
        .await
        .expect("client connect with known peer");

    // Spawn background tasks
    tokio::spawn(result.poll_task);
    tokio::spawn(result.send_task);

    client
        .add_connection(result.authenticated.map(MessageTransport::new))
        .await
        .expect("add_connection");
    client
}

fn random_blob() -> Blob {
    let mut bytes = [0u8; 64];
    rand::rng().fill_bytes(&mut bytes);
    Blob::new(bytes.to_vec())
}

// ─── Additional Tests ────────────────────────────────────────────────────────

#[tokio::test]
async fn known_peer_connect() -> TestResult {
    init_tracing();

    let server = TestServer::start(40).await;
    let server_peer_id = server.subduction.peer_id();
    let client = connected_client_known_peer(41, server.address, server_peer_id).await;

    tokio::time::sleep(Duration::from_millis(200)).await;

    let server_peers = server.subduction.connected_peer_ids().await;
    let client_peers = client.connected_peer_ids().await;

    assert!(
        server_peers.contains(&client.peer_id()),
        "server should see client as connected"
    );
    assert!(
        client_peers.contains(&server_peer_id),
        "client should see server as connected"
    );

    // Verify data flows over the known-peer connection
    let sed_id = SedimentreeId::new([40u8; 32]);
    client
        .add(
            sed_id,
            commit_record(
                sed_id,
                random_commit_id(),
                BTreeSet::new(),
                Blob::new(b"known-peer-data".to_vec()),
            )?,
            FORWARD,
        )
        .await?;

    let (had_success, _stats, call_errs, io_errs) =
        client.full_sync_with_all_peers(REQUEST_TIMEOUT).await;
    assert!(call_errs.is_empty(), "call errors: {call_errs:?}");
    assert!(io_errs.is_empty(), "IO errors: {io_errs:?}");
    assert!(had_success);

    tokio::time::sleep(Duration::from_millis(500)).await;

    let server_commits = server.subduction.get_commits(sed_id).await;
    assert!(server_commits.is_some(), "server should have the commit");

    Ok(())
}

#[tokio::test]
async fn multiple_concurrent_clients() -> TestResult {
    init_tracing();

    let server = TestServer::start(50).await;
    let sed_id = SedimentreeId::new([50u8; 32]);

    // Server adds an initial commit
    server
        .subduction
        .add(
            sed_id,
            commit_record(sed_id, random_commit_id(), BTreeSet::new(), random_blob())?,
            FORWARD,
        )
        .await?;

    let num_clients = 3;
    let mut clients = Vec::new();

    for i in 0..num_clients {
        let client =
            connected_client(51 + u8::try_from(i).expect("< 256 clients"), server.address).await;
        clients.push(client);
    }

    tokio::time::sleep(Duration::from_millis(200)).await;

    // Verify server sees all clients
    assert_eq!(
        server.subduction.connected_peer_ids().await.len(),
        num_clients,
        "server should see all {num_clients} clients"
    );

    // Phase 1: Each client syncs to get the server's initial commit
    for client in &clients {
        client
            .sync_with_all_peers(sed_id, true, REQUEST_TIMEOUT)
            .await?;
    }

    // Phase 2: Each client adds its own commit
    for client in &clients {
        client
            .add(
                sed_id,
                commit_record(sed_id, random_commit_id(), BTreeSet::new(), random_blob())?,
                FORWARD,
            )
            .await?;
    }

    // Phase 3: All clients sync their commits to the server
    for client in &clients {
        client
            .sync_with_all_peers(sed_id, true, REQUEST_TIMEOUT)
            .await?;
    }

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Phase 4: Verify server has all commits (1 server + 3 clients)
    let expected = num_clients + 1;
    let server_commits = server
        .subduction
        .get_commits(sed_id)
        .await
        .expect("server should have commits");
    assert_eq!(
        server_commits.len(),
        expected,
        "server should have all {expected} commits"
    );

    // Phase 5: All clients sync to pull the other clients' commits via server
    for client in &clients {
        client
            .sync_with_all_peers(sed_id, true, REQUEST_TIMEOUT)
            .await?;
    }

    // Phase 6: Verify all clients converged
    for (i, client) in clients.iter().enumerate() {
        let commits = client
            .get_commits(sed_id)
            .await
            .expect("client should have commits");
        assert_eq!(
            commits.len(),
            expected,
            "client {i} should have all {expected} commits"
        );
    }

    Ok(())
}

#[tokio::test]
async fn large_message_handling() -> TestResult {
    init_tracing();

    let server = TestServer::start(60).await;
    let client = connected_client(61, server.address).await;

    tokio::time::sleep(Duration::from_millis(200)).await;

    let sed_id = SedimentreeId::new([60u8; 32]);

    // 1 MB blob
    let mut large_data = vec![0u8; 1_000_000];
    rand::rng().fill_bytes(&mut large_data);
    let blob = Blob::new(large_data);

    client
        .add(
            sed_id,
            commit_record(sed_id, random_commit_id(), BTreeSet::new(), blob)?,
            FORWARD,
        )
        .await?;

    let (had_success, _stats, call_errs, io_errs) =
        client.full_sync_with_all_peers(REQUEST_TIMEOUT).await;
    assert!(call_errs.is_empty(), "call errors: {call_errs:?}");
    assert!(io_errs.is_empty(), "IO errors: {io_errs:?}");
    assert!(had_success);

    tokio::time::sleep(Duration::from_millis(500)).await;

    let server_commits = server
        .subduction
        .get_commits(sed_id)
        .await
        .expect("server should have commits");
    assert!(!server_commits.is_empty());

    // Verify blob data is intact on server
    let server_blobs = server
        .subduction
        .get_blobs(sed_id)
        .await?
        .expect("server should have blobs");
    assert!(
        server_blobs.iter().any(|b| b.as_slice().len() == 1_000_000),
        "server should have the 1MB blob"
    );

    Ok(())
}

/// All commits from a multi-commit batch are delivered. Sync convergence is
/// set-based over content-addressed commits, so per-commit ordering is not a
/// protocol guarantee — this verifies complete delivery, not order.
#[tokio::test]
async fn multiple_commits_all_delivered() -> TestResult {
    init_tracing();

    let server = TestServer::start(70).await;
    let client = connected_client(71, server.address).await;

    tokio::time::sleep(Duration::from_millis(200)).await;

    let sed_id = SedimentreeId::new([70u8; 32]);

    // Add 5 commits.
    for i in 0..5u8 {
        let mut data = b"commit-".to_vec();
        data.push(i);
        client
            .add(
                sed_id,
                commit_record(sed_id, random_commit_id(), BTreeSet::new(), Blob::new(data))?,
                FORWARD,
            )
            .await?;
    }

    let (had_success, _stats, call_errs, io_errs) =
        client.full_sync_with_all_peers(REQUEST_TIMEOUT).await;
    assert!(call_errs.is_empty(), "call errors: {call_errs:?}");
    assert!(io_errs.is_empty(), "IO errors: {io_errs:?}");
    assert!(had_success);

    tokio::time::sleep(Duration::from_millis(500)).await;

    let server_commits = server
        .subduction
        .get_commits(sed_id)
        .await
        .expect("server should have commits");
    assert_eq!(server_commits.len(), 5, "server should have all 5 commits");

    Ok(())
}

#[tokio::test]
async fn disconnect_and_reconnect() -> TestResult {
    init_tracing();

    let server = TestServer::start(80).await;
    let server_peer_id = server.subduction.peer_id();

    // First connection
    let client1 = connected_client(81, server.address).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let sed_id = SedimentreeId::new([80u8; 32]);
    client1
        .add(
            sed_id,
            commit_record(
                sed_id,
                random_commit_id(),
                BTreeSet::new(),
                Blob::new(b"before-disconnect".to_vec()),
            )?,
            FORWARD,
        )
        .await?;

    let (had_success, _, call_errs, io_errs) =
        client1.full_sync_with_all_peers(REQUEST_TIMEOUT).await;
    assert!(call_errs.is_empty());
    assert!(io_errs.is_empty());
    assert!(had_success);

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Disconnect
    client1.disconnect_from_peer(&server_peer_id).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Server adds a commit while client is disconnected
    server
        .subduction
        .add(
            sed_id,
            commit_record(
                sed_id,
                random_commit_id(),
                BTreeSet::new(),
                Blob::new(b"while-disconnected".to_vec()),
            )?,
            FORWARD,
        )
        .await?;

    // Reconnect with a fresh client that uses the same signer
    let client2 = connected_client_known_peer(81, server.address, server_peer_id).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Sync: client2 should get both the original commit and the server's new commit
    let result = client2
        .sync_with_all_peers(sed_id, true, REQUEST_TIMEOUT)
        .await?;

    let had_success = result.values().any(|(success, _, _)| *success);
    assert!(had_success, "sync should succeed after reconnect");

    tokio::time::sleep(Duration::from_millis(500)).await;

    let client_commits = client2
        .get_commits(sed_id)
        .await
        .expect("client should have commits after reconnect");
    assert!(
        client_commits.len() >= 2,
        "client should have >= 2 commits (original + server's), got {}",
        client_commits.len()
    );

    Ok(())
}

#[tokio::test]
async fn server_to_client_sync() -> TestResult {
    init_tracing();

    let server = TestServer::start(20).await;
    let client = connected_client(21, server.address).await;

    tokio::time::sleep(Duration::from_millis(200)).await;

    let sed_id = SedimentreeId::new([2u8; 32]);
    let blob = Blob::new(b"hello from server".to_vec());
    server
        .subduction
        .add(
            sed_id,
            commit_record(sed_id, random_commit_id(), BTreeSet::new(), blob)?,
            FORWARD,
        )
        .await
        .expect("add commit");

    // Use sync_all (not full_sync) because the client doesn't know about
    // this sedimentree yet — full_sync only iterates locally known IDs.
    let result = client
        .sync_with_all_peers(sed_id, true, REQUEST_TIMEOUT)
        .await
        .expect("sync_all");

    let had_success = result.values().any(|(success, _, _)| *success);
    let call_errs: Vec<_> = result
        .values()
        .flat_map(|(_, _, errs)| errs.iter())
        .collect();

    assert!(call_errs.is_empty(), "sync_all call errors: {call_errs:?}");
    assert!(had_success, "sync_all should have had at least one success");

    // Give time for blob resolution
    tokio::time::sleep(Duration::from_millis(500)).await;

    let client_commits = client.get_commits(sed_id).await;
    assert!(
        client_commits.is_some(),
        "client should have commits for sed_id"
    );
    let commits = client_commits.unwrap();
    assert!(
        !commits.is_empty(),
        "client should have at least one commit"
    );

    Ok(())
}

#[tokio::test]
async fn bidirectional_sync() -> TestResult {
    init_tracing();

    let server = TestServer::start(30).await;
    let client = connected_client(31, server.address).await;

    tokio::time::sleep(Duration::from_millis(200)).await;

    let sed_id = SedimentreeId::new([3u8; 32]);

    // Server adds commits
    for i in 0..3u8 {
        let mut data = b"server-commit-".to_vec();
        data.push(i);
        let blob = Blob::new(data);
        server
            .subduction
            .add(
                sed_id,
                commit_record(sed_id, random_commit_id(), BTreeSet::new(), blob)?,
                FORWARD,
            )
            .await
            .expect("server add commit");
    }

    // Client adds commits
    for i in 0..3u8 {
        let mut data = b"client-commit-".to_vec();
        data.push(i);
        let blob = Blob::new(data);
        client
            .add(
                sed_id,
                commit_record(sed_id, random_commit_id(), BTreeSet::new(), blob)?,
                FORWARD,
            )
            .await
            .expect("client add commit");
    }

    // Client syncs
    let (had_success, _stats, call_errs, io_errs) =
        client.full_sync_with_all_peers(REQUEST_TIMEOUT).await;

    assert!(call_errs.is_empty(), "full_sync call errors: {call_errs:?}");
    assert!(io_errs.is_empty(), "full_sync IO errors: {io_errs:?}");
    assert!(
        had_success,
        "full_sync should have had at least one success"
    );

    // Give time for blob resolution
    tokio::time::sleep(Duration::from_millis(500)).await;

    let server_commits = server
        .subduction
        .get_commits(sed_id)
        .await
        .expect("server should have commits");
    let client_commits = client
        .get_commits(sed_id)
        .await
        .expect("client should have commits");

    // Both should have at least 6 commits (3 from each side)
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

#[tokio::test]
async fn server_shutdown_rejects_new_connections() -> TestResult {
    init_tracing();

    let server = TestServer::start(90).await;
    let address = server.address;

    // Verify a client can connect before shutdown
    let client = connected_client(91, address).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let server_peers = server.subduction.connected_peer_ids().await;
    assert!(
        !server_peers.is_empty(),
        "server should have at least one connected peer before shutdown"
    );

    // Shut down the server by dropping the cancel sender and the server itself,
    // which drops the TcpListener via the accept loop exiting.
    drop(server);
    tokio::time::sleep(Duration::from_millis(500)).await;

    // A new client attempting to connect should fail.
    // Use a short timeout to avoid hanging if the TCP socket is lingering.
    let client_signer = signer(92);
    let base_url = format!("http://{address}");
    let lp_client = HttpLongPollClient::new(&base_url, ReqwestHttpClient::new());

    let connect_fut = lp_client.connect_discover(
        &client_signer,
        SERVICE_NAME,
        TimestampSeconds::now(),
        Nonce::random(),
    );

    let result = tokio::time::timeout(Duration::from_secs(3), connect_fut).await;

    assert!(
        result.is_err() || result.unwrap().is_err(),
        "should not be able to connect to a shut-down server"
    );

    // The pre-existing client reference is still valid (just disconnected)
    drop(client);

    Ok(())
}

/// Client connects with a wrong known `PeerId`. The server should reject the
/// handshake because the audience doesn't match.
#[tokio::test]
async fn connect_wrong_known_peer_rejected() -> TestResult {
    init_tracing();

    let server = TestServer::start(95).await;

    // Fabricate a PeerId that doesn't match the server's identity
    let wrong_peer_id = PeerId::from(signer(255).verifying_key());

    let client_signer = signer(96);
    let base_url = format!("http://{}", server.address);
    let lp_client = HttpLongPollClient::new(&base_url, ReqwestHttpClient::new());

    let result = lp_client
        .connect(
            &client_signer,
            wrong_peer_id,
            TimestampSeconds::now(),
            Nonce::random(),
        )
        .await;

    assert!(result.is_err(), "connection with wrong peer ID should fail");

    Ok(())
}

/// Client connects via discovery with a wrong service name. The server should
/// reject the handshake because the discovery audience doesn't match.
#[tokio::test]
async fn connect_wrong_discovery_service_rejected() -> TestResult {
    init_tracing();

    let server = TestServer::start(97).await;

    let client_signer = signer(98);
    let base_url = format!("http://{}", server.address);
    let lp_client = HttpLongPollClient::new(&base_url, ReqwestHttpClient::new());

    let result = lp_client
        .connect_discover(
            &client_signer,
            "wrong-service-name",
            TimestampSeconds::now(),
            Nonce::random(),
        )
        .await;

    assert!(
        result.is_err(),
        "connection with wrong service name should fail"
    );

    Ok(())
}

/// A handshake body arrives before the client is authenticated, so it is
/// capped at `handshake::MAX_MESSAGE_SIZE`, far below the configured body
/// limit, and an oversized one is refused with 413 rather than 500.
#[tokio::test]
async fn oversized_handshake_body_is_refused_with_413() -> TestResult {
    init_tracing();

    let server = TestServer::start(100).await;

    let response = reqwest::Client::new()
        .post(format!("http://{}/lp/handshake", server.address))
        .body(vec![0u8; handshake::MAX_MESSAGE_SIZE + 1])
        .send()
        .await?;

    assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    Ok(())
}

/// `with_max_body_size` caps what an authenticated client may send: a body at
/// the limit is accepted, and one byte more is refused with 413.
#[tokio::test]
async fn send_body_over_the_configured_limit_is_refused_with_413() -> TestResult {
    const LIMIT: usize = 128 * 1024;

    init_tracing();

    let server = TestServer::start_with_body_limit(101, LIMIT).await;
    let base_url = format!("http://{}", server.address);

    let session = server.open_session(102).await?.to_hex();

    let http = reqwest::Client::new();
    let send = |len: usize| {
        http.post(format!("{base_url}/lp/send"))
            .header(SESSION_ID_HEADER, &session)
            .body(vec![0u8; len])
            .send()
    };

    assert!(send(LIMIT).await?.status().is_success());
    assert_eq!(
        send(LIMIT + 1).await?.status(),
        reqwest::StatusCode::PAYLOAD_TOO_LARGE
    );
    Ok(())
}

/// POST `body` to `path` with chunked encoding, so the server learns the size
/// only by reading, and return the response status.
async fn post_chunked(address: SocketAddr, path: &str, body: &[u8]) -> TestResult<u16> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut tcp = tokio::net::TcpStream::connect(address).await?;
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: {address}\r\nTransfer-Encoding: chunked\r\n\
         Connection: close\r\n\r\n"
    );
    tcp.write_all(head.as_bytes()).await?;
    tcp.write_all(body).await?;

    let mut response = Vec::new();
    tcp.read_to_end(&mut response).await?;
    let status = response
        .get(9..12)
        .and_then(|code| core::str::from_utf8(code).ok())
        .ok_or("no status line")?;
    Ok(status.parse()?)
}

/// Chunked encoding of `data` in 4 KiB chunks, with the terminating chunk.
fn chunked(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for chunk in data.chunks(4096) {
        out.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        out.extend_from_slice(chunk);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"0\r\n\r\n");
    out
}

/// Without a declared length, the limit is found while streaming. Going over
/// it is the client's fault (413); a body that cannot be read at all is a bad
/// request (400), not "too large".
#[tokio::test]
async fn streamed_bodies_are_refused_by_the_right_status() -> TestResult {
    init_tracing();

    let server = TestServer::start(103).await;

    let oversized = chunked(&vec![0u8; handshake::MAX_MESSAGE_SIZE + 1]);
    assert_eq!(
        post_chunked(server.address, "/lp/handshake", &oversized).await?,
        413
    );

    let malformed = b"zz\r\nnot a chunk\r\n0\r\n\r\n";
    assert_eq!(
        post_chunked(server.address, "/lp/handshake", malformed).await?,
        400
    );
    Ok(())
}

#[tokio::test]
async fn dropping_the_last_client_handle_stops_both_tasks() -> TestResult {
    let server = TestServer::start(0).await;
    let url = format!("http://{}", server.address);
    let mut client = HttpLongPollClient::new(&url, ReqwestHttpClient::new())
        .connect_discover::<Sendable, _>(
            &signer(1),
            SERVICE_NAME,
            TimestampSeconds::now(),
            Nonce::random(),
        )
        .await?;
    let last = client.authenticated.inner().clone();
    drop(client.authenticated);
    assert!(futures::poll!(&mut client.poll_task).is_pending());
    assert!(futures::poll!(&mut client.send_task).is_pending());
    drop(last);
    assert!(futures::poll!(&mut client.poll_task).is_ready());
    assert!(futures::poll!(&mut client.send_task).is_ready());
    Ok(())
}

#[tokio::test]
async fn expiry_interrupts_stalled_upload_and_removes_peer() -> TestResult {
    use std::time::Instant;
    use subduction_core::connection::message::{RemoveSubscriptions, SyncMessage};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    init_tracing();
    let server = TestServer::start(0).await;
    let peer = PeerId::from(signer(1).verifying_key());
    let session = server.open_session(1).await?.to_hex();
    let idle = POLL_TIMEOUT + Duration::from_secs(60);
    let sessions = &server.sessions;
    let before_recv = Instant::now();
    reqwest::Client::new()
        .post(format!("http://{}/lp/recv", server.address))
        .header(SESSION_ID_HEADER, &session)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(sessions.expire_idle(before_recv + idle, idle).await, 0);

    let limit = Duration::from_secs(5);
    let body = SyncMessage::RemoveSubscriptions(RemoveSubscriptions {
        ids: vec![SedimentreeId::from_bytes([0; 32])],
    })
    .encode();
    let start_upload = async || -> TestResult<tokio::net::TcpStream> {
        let mut tcp = tokio::net::TcpStream::connect(server.address).await?;
        let head = format!(
            "POST /lp/send HTTP/1.1\r\nHost: {}\r\n{SESSION_ID_HEADER}: {session}\r\n\
             Content-Length: {}\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n",
            server.address,
            body.len()
        );
        tcp.write_all(head.as_bytes()).await?;

        // Hyper sends 100 only once the handler has started reading the body.
        let mut interim = [0; 25];
        tokio::time::timeout(limit, tcp.read_exact(&mut interim)).await??;
        assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
        Ok(tcp)
    };

    let mut tcp = start_upload().await?;
    let before_body = Instant::now();
    tcp.write_all(&body).await?;
    let mut response = Vec::new();
    tokio::time::timeout(limit, tcp.read_to_end(&mut response)).await??;
    assert!(response.starts_with(b"HTTP/1.1 204"));
    assert_eq!(sessions.expire_idle(before_body + idle, idle).await, 0);

    let before_send = Instant::now();
    let mut tcp = start_upload().await?;
    assert!(server.subduction.connected_peer_ids().await.contains(&peer));
    assert_eq!(sessions.expire_idle(before_send + idle, idle).await, 0);
    assert_eq!(sessions.expire_idle(Instant::now() + idle, idle).await, 1);

    let mut response = Vec::new();
    tokio::time::timeout(limit, tcp.read_to_end(&mut response)).await??;
    assert!(response.starts_with(b"HTTP/1.1 404"));
    tokio::time::timeout(limit, async {
        while server.subduction.connected_peer_ids().await.contains(&peer) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn expiry_tracks_downloads_across_socket_reuse() -> TestResult {
    use std::time::Instant;

    use http_body_util::{BodyExt, Empty};
    use hyper::{Request, StatusCode, body::Bytes, client::conn::http1};
    use hyper_util::rt::TokioIo;
    use subduction_core::transport::Transport;
    use tokio::{net::TcpSocket, time::timeout};

    // Keep enough data queued to block the server even after we read half.
    const HALF: usize = 8 * 1024 * 1024;

    let server = TestServer::start(0).await;
    let idle = POLL_TIMEOUT + Duration::from_secs(60);
    let socket = TcpSocket::new_v4()?;
    socket.set_recv_buffer_size(64 * 1024)?;
    let tcp = socket.connect(server.address).await?;
    let (mut sender, conn) = http1::handshake(TokioIo::new(tcp)).await?;
    tokio::spawn(conn);
    let poll = |id: SessionId| {
        Request::post("/lp/recv")
            .header("host", server.address.to_string())
            .header(SESSION_ID_HEADER, id.to_hex())
            .body(Empty::<Bytes>::new())
    };

    let first = server.open_session(1).await?;
    let entry = server.sessions.get(&first).await.unwrap();
    Transport::<Sendable>::send_bytes(&entry.connection, b"done").await?;
    let response = sender.send_request(poll(first)?).await?;
    assert_eq!(response.collect().await?.to_bytes(), "done");
    let completed = Instant::now();

    let second = server.open_session(2).await?;
    let entry = server.sessions.get(&second).await.unwrap();
    Transport::<Sendable>::send_bytes(&entry.connection, &vec![7; HALF * 2]).await?;
    sender.ready().await?;
    let mut response = sender.send_request(poll(second)?).await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(server.sessions.expire_idle(completed + idle, idle).await, 1);
    assert!(server.sessions.get(&first).await.is_none());

    // The same socket must still deliver the second response and renew its session.
    let before_read = Instant::now();
    let mut received = 0;
    while received < HALF {
        let frame = response.frame().await.ok_or("download ended early")??;
        received += frame.into_data().expect("data frame").len();
    }
    let sessions = &server.sessions;
    assert_eq!(sessions.expire_idle(before_read + idle, idle).await, 0);
    assert_eq!(sessions.expire_idle(Instant::now() + idle, idle).await, 1);
    assert!(
        timeout(Duration::from_secs(5), response.collect())
            .await?
            .is_err()
    );
    Ok(())
}
