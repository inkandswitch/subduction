//! A client types one character at a time into a text field and syncs to a
//! server after every character. Reports what the server ends up holding and
//! what a fresh client then has to pull.
//!
//! `am.rs` holds the automerge-specific parts (which pieces to push after each
//! change), so the same harness builds against different automerge versions.
//!
//! ```sh
//! cargo run --release -p automerge_subduction_ingest --example char_sync -- --chars 5000
//! ```

#![allow(clippy::print_stdout, clippy::print_stderr, missing_docs)]

mod am;

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use clap::Parser;
use eyre::{Result, WrapErr, eyre};
use future_form::Sendable;
use sedimentree_core::{
    blob::Blob,
    depth::{CountLeadingZeroBytes, DepthMetric},
    id::SedimentreeId,
    loose_commit::id::CommitId,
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

pub(crate) enum Kind {
    Loose,
    Fragment,
}

/// One thing to push: a loose commit (`boundary` = parents) or a fragment.
pub(crate) struct Piece {
    pub kind: Kind,
    pub head: [u8; 32],
    pub boundary: Vec<[u8; 32]>,
    pub checkpoints: Vec<[u8; 32]>,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Parser)]
struct Args {
    /// Number of single-character changes.
    #[arg(long, default_value = "5000")]
    chars: usize,

    /// Which pieces the client pushes; see `am.rs`.
    #[arg(long, default_value = am::DEFAULT_STRATEGY)]
    strategy: String,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

fn median(xs: &[f64]) -> f64 {
    let mut v = xs.to_vec();
    v.sort_by(f64::total_cmp);
    v.get(v.len() / 2).copied().unwrap_or(0.0)
}

/// An empty Subduction node connected to the server at `$bound`.
macro_rules! connect {
    ($bound:expr, $server_peer:expr, $tasks:expr) => {{
        let signer = MemorySigner::generate();
        let (client, _handler, listener_fut, manager_fut) = SubductionBuilder::new()
            .signer(signer.clone())
            .storage(MemoryStorage::default(), Arc::new(OpenPolicy))
            .spawner(TokioSpawn)
            .timer(TimeoutTokio)
            .build::<Sendable, MessageTransport<TokioWebSocketClient<MemorySigner>>>();
        $tasks.push(tokio::spawn(async move {
            let _unused = listener_fut.await;
        }));
        $tasks.push(tokio::spawn(async move {
            let _unused = manager_fut.await;
        }));
        let uri: tungstenite::http::Uri =
            format!("ws://{}:{}", $bound.ip(), $bound.port()).parse()?;
        let (authenticated, ws_listener, ws_sender, ws_keepalive) =
            TokioWebSocketClient::new(uri, signer, Audience::known($server_peer))
                .await
                .wrap_err("client connect failed")?;
        $tasks.push(tokio::spawn(async move {
            let _unused = ws_listener.await;
        }));
        $tasks.push(tokio::spawn(async move {
            let _unused = ws_sender.await;
        }));
        $tasks.push(tokio::spawn(async move {
            let _unused = ws_keepalive.await;
        }));
        client
            .add_connection(authenticated.map(MessageTransport::new))
            .await
            .wrap_err("add_connection failed")?;
        client
    }};
}

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<()> {
    let args = Args::parse();
    let id = SedimentreeId::new([7; 32]);
    let metric = CountLeadingZeroBytes;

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
    let server_peer = server.peer_id();
    let bound = server.address();
    let mut tasks = Vec::new();

    let client = connect!(bound, server_peer, tasks);
    let mut writer = am::Writer::new(&args.strategy)?;

    let (mut t_am, mut t_store) = (Duration::ZERO, Duration::ZERO);
    let mut sync_ms = Vec::with_capacity(args.chars);
    let (mut loose_pushed, mut fragments_pushed, mut bytes_pushed) = (0usize, 0usize, 0usize);
    // Boundary (level >= 1) heads, and which of them went out as a loose commit.
    let mut boundary_heads = BTreeSet::new();
    let mut boundary_heads_sent_loose = BTreeSet::new();

    let total = Instant::now();
    for i in 0..args.chars {
        let start = Instant::now();
        let (now, later) = writer.type_char(i)?;
        t_am += start.elapsed();

        let mut sync_this_char = 0.0;
        for (phase, pieces) in [now, later].into_iter().enumerate() {
            if phase == 1 && pieces.is_empty() {
                continue;
            }

            let start = Instant::now();
            let mut saw_boundary = false;
            for p in pieces {
                let head = CommitId::new(p.head);
                let boundary: BTreeSet<CommitId> =
                    p.boundary.into_iter().map(CommitId::new).collect();
                bytes_pushed += p.bytes.len();
                if metric.to_depth(head).is_boundary() {
                    boundary_heads.insert(head);
                    saw_boundary = true;
                }
                match p.kind {
                    Kind::Loose => {
                        loose_pushed += 1;
                        if metric.to_depth(head).is_boundary() {
                            boundary_heads_sent_loose.insert(head);
                        }
                        client
                            .store_commit(id, head, boundary, Blob::new(p.bytes))
                            .await
                            .map_err(|e| eyre!("store_commit failed: {e}"))?;
                        if std::env::var_os("CHAR_SYNC_TRACE").is_some() && saw_boundary {
                            let cs = client.get_commits(id).await.unwrap_or_default();
                            eprintln!(
                                "char {i}: after store_commit of boundary head, writer tree = {} loose (has head: {})",
                                cs.len(),
                                cs.iter().any(|c| c.head() == head)
                            );
                        }
                    }
                    Kind::Fragment => {
                        fragments_pushed += 1;
                        let checkpoints: Vec<CommitId> =
                            p.checkpoints.into_iter().map(CommitId::new).collect();
                        client
                            .store_fragment(id, head, boundary, &checkpoints, Blob::new(p.bytes))
                            .await
                            .map_err(|e| eyre!("store_fragment failed: {e}"))?;
                    }
                }
            }
            if std::env::var_os("CHAR_SYNC_TRACE").is_some() && saw_boundary {
                let cs = client.get_commits(id).await.unwrap_or_default();
                let fs = client.get_fragments(id).await.unwrap_or_default();
                eprintln!(
                    "char {i}: after storing boundary pieces, writer tree = {} loose, {} fragments",
                    cs.len(),
                    fs.len()
                );
            }
            t_store += start.elapsed();

            let start = Instant::now();
            let (found, stats, errors) = client
                .sync_with_peer(&server_peer, id, false, CallTimeout::Uncapped)
                .await
                .map_err(|e| eyre!("sync failed: {e}"))?;
            sync_this_char += ms(start.elapsed());
            if std::env::var_os("CHAR_SYNC_TRACE").is_some()
                && (stats.commits_received > 0 || stats.fragments_sent > 0)
            {
                eprintln!(
                    "char {i} phase {phase}: sync sent {} commits + {} fragments, received {} commits + {} fragments",
                    stats.commits_sent,
                    stats.fragments_sent,
                    stats.commits_received,
                    stats.fragments_received
                );
            }
            if !found || !errors.is_empty() {
                eyre::bail!("sync after char {i} failed");
            }
        }
        sync_ms.push(sync_this_char);
    }
    let total = total.elapsed();

    // What the server holds now.
    let srv = server.subduction();
    let srv_loose = srv.get_commits(id).await.unwrap_or_default();
    let srv_fragments = srv.get_fragments(id).await.unwrap_or_default();
    let srv_blobs: Vec<Blob> = srv
        .get_blobs(id)
        .await
        .map_err(|e| eyre!("reading server blobs failed: {e}"))?
        .map(|b| b.into_iter().collect())
        .unwrap_or_default();
    let srv_bytes: usize = srv_blobs.iter().map(|b| b.as_slice().len()).sum();

    let cl_loose = client.get_commits(id).await.unwrap_or_default();
    let cl_fragments = client.get_fragments(id).await.unwrap_or_default();
    eprintln!(
        "writer's own tree: {} loose, {} fragments",
        cl_loose.len(),
        cl_fragments.len()
    );
    if std::env::var_os("CHAR_SYNC_TRACE").is_some() {
        for f in &srv_fragments {
            eprintln!(
                "server fragment head={:?} boundary={:?}",
                f.head(),
                f.boundary()
            );
        }
        let heads: BTreeSet<CommitId> = srv_loose
            .iter()
            .map(sedimentree_core::loose_commit::LooseCommit::head)
            .collect();
        let linked = srv_loose
            .iter()
            .filter(|c| c.parents().iter().any(|p| heads.contains(p)))
            .count();
        let orphan_parent = srv_loose
            .iter()
            .filter(|c| !c.parents().is_empty() && !c.parents().iter().any(|p| heads.contains(p)))
            .count();
        let rootless = srv_loose.iter().filter(|c| c.parents().is_empty()).count();
        eprintln!(
            "server loose: {linked} with a loose parent, {orphan_parent} whose parent is not loose, {rootless} with no parents"
        );
        let re = sedimentree_core::sedimentree::Sedimentree::new(
            srv_fragments.clone(),
            srv_loose.clone(),
        )
        .minimize(&metric);
        eprintln!(
            "re-minimized: {} loose, {} fragments",
            re.loose_commits().count(),
            re.fragments().count()
        );
        for h in &boundary_heads {
            eprintln!(
                "boundary head {h:?}: loose on server = {}",
                heads.contains(h)
            );
        }
    }

    // A fresh client pulls the document.
    let fresh = connect!(bound, server_peer, tasks);
    let start = Instant::now();
    let (found, _stats, errors) = fresh
        .sync_with_peer(&server_peer, id, false, CallTimeout::Uncapped)
        .await
        .map_err(|e| eyre!("fresh sync failed: {e}"))?;
    let pull = start.elapsed();
    if !found || !errors.is_empty() {
        eyre::bail!("fresh client sync failed");
    }
    let pulled: Vec<Blob> = fresh
        .get_blobs(id)
        .await
        .map_err(|e| eyre!("reading blobs failed: {e}"))?
        .map(|b| b.into_iter().collect())
        .unwrap_or_default();
    let pulled_bytes: usize = pulled.iter().map(|b| b.as_slice().len()).sum();
    let start = Instant::now();
    let text_len = am::load_doc(&pulled)?;
    let load = start.elapsed();
    if text_len != args.chars {
        eyre::bail!(
            "fresh client rebuilt {text_len} characters, expected {}",
            args.chars
        );
    }

    let n = sync_ms.len();
    let window = (n / 10).max(1);
    let first = median(sync_ms.get(..window).unwrap_or(&[]));
    let last = median(sync_ms.get(n - window..).unwrap_or(&[]));

    println!(
        "{{\"label\":\"{}\",\"strategy\":\"{}\",\"chars\":{},\"total_ms\":{:.1},\"automerge_ms\":{:.1},\"store_ms\":{:.1},\"sync_total_ms\":{:.1},\"sync_first_decile_ms\":{:.3},\"sync_last_decile_ms\":{:.3},\"loose_pushed\":{},\"fragments_pushed\":{},\"bytes_pushed\":{},\"boundary_heads\":{},\"boundary_heads_sent_loose\":{},\"fragment_members\":{},\"server_loose\":{},\"server_fragments\":{},\"server_blobs\":{},\"server_bytes\":{},\"pull_blobs\":{},\"pull_bytes\":{},\"pull_ms\":{:.2},\"load_ms\":{:.2}}}",
        am::LABEL,
        args.strategy,
        args.chars,
        ms(total),
        ms(t_am),
        ms(t_store),
        sync_ms.iter().sum::<f64>(),
        first,
        last,
        loose_pushed,
        fragments_pushed,
        bytes_pushed,
        boundary_heads.len(),
        boundary_heads_sent_loose.len(),
        writer.fragment_members(),
        srv_loose.len(),
        srv_fragments.len(),
        srv_blobs.len(),
        srv_bytes,
        pulled.len(),
        pulled_bytes,
        ms(pull),
        ms(load),
    );

    for t in tasks {
        t.abort();
    }
    server.stop_and_drain().await;
    Ok(())
}
