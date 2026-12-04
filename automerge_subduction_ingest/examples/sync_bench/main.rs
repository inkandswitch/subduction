//! Times a Subduction sync of each egwalker document between two local nodes.
//!
//! Node A (a WebSocket server on 127.0.0.1) is seeded with the document's
//! sedimentree. Node B starts empty, connects, and pulls it. Only the pull is
//! timed: reading the `.am` file, ingesting it into a sedimentree, seeding A,
//! and connecting B all happen outside the timed region. Rebuilding the
//! Automerge document from the pulled blobs is timed separately.
//!
//! `am.rs` holds the automerge-specific parts, so the same harness builds
//! against different automerge versions.
//!
//! ```sh
//! cargo run --release -p automerge_subduction_ingest --example sync_bench -- \
//!   --dir ../automerge/rust/benchmark-battery/egwalker-paper --iters 10
//! ```

#![allow(clippy::print_stdout, clippy::print_stderr, missing_docs)]

mod am;

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use clap::Parser;
use eyre::{Result, WrapErr, eyre};
use future_form::Sendable;
use sedimentree_core::{
    blob::Blob, depth::CountLeadingZeroBytes, id::SedimentreeId, sedimentree::Sedimentree,
};
use subduction_core::{
    handshake::audience::Audience, nonce_cache::NonceCache, policy::open::OpenPolicy,
    storage::memory::MemoryStorage, subduction::builder::SubductionBuilder,
    timeout::call::CallTimeout, transport::message::MessageTransport,
};
use subduction_crypto::signer::memory::MemorySigner;
use subduction_websocket::{
    DEFAULT_MAX_MESSAGE_SIZE,
    tokio::{TimeoutTokio, TokioSpawn, client::TokioWebSocketClient, server::TokioWebSocketServer},
};

/// A document ready to seed a node: everything ingestion produces.
pub(crate) struct Prepared {
    pub sedimentree: Sedimentree,
    pub blobs: Vec<Blob>,
    pub fragments: usize,
    pub loose: usize,
    pub changes: usize,
}

#[derive(Debug, Parser)]
struct Args {
    /// Directory holding the egwalker `.am` files.
    #[arg(long)]
    dir: PathBuf,

    /// Comma-separated document names (file stems).
    #[arg(long, default_value = "S1,S2,S3,C1,C2,A1,A2")]
    docs: String,

    /// Measured syncs per document (one extra warm-up sync is discarded).
    #[arg(long, default_value = "10")]
    iters: usize,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

/// One pull of `prepared` from a fresh node A into a fresh node B.
/// Returns (sync time, document rebuild time).
#[allow(clippy::too_many_lines)]
async fn sync_once(id: SedimentreeId, prepared: &Prepared) -> Result<(Duration, Duration)> {
    // Node A: server, seeded locally (untimed).
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let mut server = TokioWebSocketServer::setup(
        addr,
        TimeoutTokio,
        Duration::from_secs(60),
        DEFAULT_MAX_MESSAGE_SIZE,
        MemorySigner::generate(),
        None,
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await
    .map_err(|e| eyre!("server setup failed: {e}"))?;
    server
        .subduction()
        .store_sedimentree(id, prepared.sedimentree.clone(), prepared.blobs.clone())
        .await
        .map_err(|e| eyre!("seeding node A failed: {e}"))?;
    let server_peer = server.peer_id();
    let bound = server.address();

    // Node B: empty client, connected (untimed).
    let signer = MemorySigner::generate();
    let (client, _handler, listener_fut, manager_fut) = SubductionBuilder::new()
        .signer(signer.clone())
        .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(TimeoutTokio)
        .build::<Sendable, MessageTransport<TokioWebSocketClient<MemorySigner>>>();
    let mut tasks = vec![
        tokio::spawn(async move {
            let _ = listener_fut.await;
        }),
        tokio::spawn(async move {
            let _ = manager_fut.await;
        }),
    ];
    let uri: tungstenite::http::Uri = format!("ws://{}:{}", bound.ip(), bound.port()).parse()?;
    let (authenticated, ws_listener, ws_sender, ws_keepalive) =
        TokioWebSocketClient::new(uri, signer, Audience::known(server_peer))
            .await
            .wrap_err("client connect failed")?;
    tasks.push(tokio::spawn(async move {
        let _unused = ws_listener.await;
    }));
    tasks.push(tokio::spawn(async move {
        let _unused = ws_sender.await;
    }));
    tasks.push(tokio::spawn(async move {
        let _ = ws_keepalive.await;
    }));
    client
        .add_connection(authenticated.map(MessageTransport::new))
        .await
        .wrap_err("add_connection failed")?;

    // Timed: B pulls the document from A.
    let start = Instant::now();
    let (found, _stats, errors) = client
        .sync_with_peer(&server_peer, id, false, CallTimeout::Uncapped)
        .await
        .map_err(|e| eyre!("sync failed: {e}"))?;
    let sync = start.elapsed();

    if !found {
        eyre::bail!("node A did not answer the sync");
    }
    if !errors.is_empty() {
        eyre::bail!("sync reported {} connection error(s)", errors.len());
    }

    // Untimed check: B now holds exactly A's blobs.
    let pulled: Vec<Blob> = client
        .get_blobs(id)
        .await
        .map_err(|e| eyre!("reading blobs failed: {e}"))?
        .map(|b| b.into_iter().collect())
        .unwrap_or_default();
    let want_bytes: usize = prepared.blobs.iter().map(|b| b.as_slice().len()).sum();
    let got_bytes: usize = pulled.iter().map(|b| b.as_slice().len()).sum();
    if pulled.len() != prepared.blobs.len() || got_bytes != want_bytes {
        eyre::bail!(
            "incomplete sync: {} blobs / {} bytes, expected {} / {}",
            pulled.len(),
            got_bytes,
            prepared.blobs.len(),
            want_bytes
        );
    }

    // Timed separately: rebuild the Automerge document from what B pulled.
    let start = Instant::now();
    let changes = am::load_doc(&pulled)?;
    let load = start.elapsed();
    if changes != prepared.changes {
        eyre::bail!(
            "rebuilt document has {changes} changes, expected {}",
            prepared.changes
        );
    }

    for t in tasks {
        t.abort();
    }
    server.stop_and_drain().await;
    Ok((sync, load))
}

fn json_list(xs: &[f64]) -> String {
    let items: Vec<String> = xs.iter().map(|x| format!("{x:.3}")).collect();
    format!("[{}]", items.join(","))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    for (n, name) in args.docs.split(',').enumerate() {
        let path = args.dir.join(format!("{name}.am"));
        let bytes =
            std::fs::read(&path).wrap_err_with(|| format!("failed to read {}", path.display()))?;
        #[allow(clippy::cast_possible_truncation)]
        let id = SedimentreeId::new([n as u8 + 1; 32]);

        let start = Instant::now();
        let prepared = match am::prepare(&bytes, id) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("[{}] {name}: SKIPPED, cannot ingest: {e}", am::LABEL);
                continue;
            }
        };
        let ingest = start.elapsed();
        let blob_bytes: usize = prepared.blobs.iter().map(|b| b.as_slice().len()).sum();
        eprintln!(
            "[{}] {name}: {} changes -> {} fragments + {} loose, {} bytes (ingest {:.0} ms, untimed)",
            am::LABEL,
            prepared.changes,
            prepared.fragments,
            prepared.loose,
            blob_bytes,
            ms(ingest)
        );

        let mut sync_ms = Vec::with_capacity(args.iters);
        let mut load_ms = Vec::with_capacity(args.iters);
        for i in 0..=args.iters {
            let (sync, load) = sync_once(id, &prepared).await?;
            if i > 0 {
                sync_ms.push(ms(sync));
                load_ms.push(ms(load));
            }
        }
        println!(
            "{{\"label\":\"{}\",\"doc\":\"{name}\",\"changes\":{},\"fragments\":{},\"loose\":{},\"blob_bytes\":{blob_bytes},\"sync_ms\":{},\"load_ms\":{}}}",
            am::LABEL,
            prepared.changes,
            prepared.fragments,
            prepared.loose,
            json_list(&sync_ms),
            json_list(&load_ms),
        );
    }
    Ok(())
}
