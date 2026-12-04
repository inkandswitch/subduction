//! End to end: a fragment that arrives first as a loose commit and then whole
//! subsumes the loose commits beneath it on both peers, and they stay pruned
//! across later syncs. A peer that missed the loose commit for the fragment's
//! head is sent it along with the fragment.
//!
//! ```text
//!   a    depth 0   ┐
//!   │              │
//!   b    depth 0   ├ fragment headed by c
//!   │              │
//!   c    depth 1   ┘
//!   │
//!   d    depth 0
//! ```

use std::{collections::BTreeSet, net::SocketAddr, sync::Arc, time::Duration};

use future_form::Sendable;
use sedimentree_core::{
    blob::Blob, depth::CountLeadingZeroBytes, id::SedimentreeId, loose_commit::id::CommitId,
};
use subduction_core::{
    handshake::audience::Audience,
    nonce_cache::NonceCache,
    policy::open::OpenPolicy,
    storage::{memory::MemoryStorage, traits::Storage},
    subduction::builder::SubductionBuilder,
    timeout::call::CallTimeout,
    transport::message::MessageTransport,
};
use subduction_crypto::signer::memory::MemorySigner;
use subduction_websocket::{
    DEFAULT_MAX_MESSAGE_SIZE,
    tokio::{TimeoutTokio, TokioSpawn, client::TokioWebSocketClient, server::TokioWebSocketServer},
};
use testresult::TestResult;

/// An empty node connected to the server.
macro_rules! connect {
    ($bound:expr, $server_peer:expr) => {
        connect!($bound, $server_peer, MemoryStorage::default())
    };
    ($bound:expr, $server_peer:expr, $storage:expr) => {{
        let signer = MemorySigner::generate();
        let (client, _handler, listener_fut, manager_fut) = SubductionBuilder::new()
            .signer(signer.clone())
            .storage($storage, Arc::new(OpenPolicy))
            .spawner(TokioSpawn)
            .timer(TimeoutTokio)
            .build::<Sendable, MessageTransport<TokioWebSocketClient<MemorySigner>>>();
        tokio::spawn(async move {
            let _unused = listener_fut.await;
        });
        tokio::spawn(async move {
            let _unused = manager_fut.await;
        });
        let uri: tungstenite::http::Uri =
            format!("ws://{}:{}", $bound.ip(), $bound.port()).parse()?;
        let (authenticated, ws_listener, ws_sender, ws_keepalive) =
            TokioWebSocketClient::new(uri, signer, Audience::known($server_peer)).await?;
        tokio::spawn(async move {
            let _unused = ws_listener.await;
        });
        tokio::spawn(async move {
            let _unused = ws_sender.await;
        });
        tokio::spawn(async move {
            let _unused = ws_keepalive.await;
        });
        client
            .add_connection(authenticated.map(MessageTransport::new))
            .await?;
        client
    }};
}

/// Sync `$node` with the server and fail the test if the sync did not run.
macro_rules! sync {
    ($node:expr, $server_peer:expr, $id:expr) => {{
        let (found, _stats, errors) = $node
            .sync_with_peer(&$server_peer, $id, false, CallTimeout::Uncapped)
            .await?;
        assert!(found && errors.is_empty(), "sync failed");
    }};
}

/// The loose commit heads `$node` holds, as a sorted set.
macro_rules! loose {
    ($node:expr, $id:expr) => {
        $node
            .get_commits($id)
            .await
            .unwrap_or_default()
            .iter()
            .map(|c| c.head())
            .collect::<BTreeSet<CommitId>>()
    };
}

/// Wait until `$node` holds exactly `$want` loose commits and `$fragments`
/// fragments. Data the requester sends back after a sync lands
/// asynchronously, so the final state is polled for.
macro_rules! settle {
    ($node:expr, $id:expr, $want:expr, $fragments:expr, $what:expr) => {{
        let want: BTreeSet<CommitId> = $want.into_iter().collect();
        let mut seen = (BTreeSet::new(), 0);
        for _ in 0..100 {
            seen = (
                loose!($node, $id),
                $node.get_fragments($id).await.unwrap_or_default().len(),
            );
            if seen.0 == want && seen.1 == $fragments {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(seen, (want, $fragments), "{}", $what);
    }};
}

const fn commit_id(first: u8, rest: u8) -> CommitId {
    let mut bytes = [rest; 32];
    bytes[0] = first;
    CommitId::new(bytes)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn loose_head_then_whole_fragment_prunes_and_stays_pruned() -> TestResult {
    let id = SedimentreeId::new([9; 32]);
    let a = commit_id(1, 1);
    let b = commit_id(2, 2);
    let c = commit_id(0, 3); // one leading zero byte: depth 1
    let d = commit_id(4, 4);
    let none = BTreeSet::<CommitId>::new;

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
    .await?;
    let server_peer = server.peer_id();
    let bound = server.address();
    let srv = server.subduction().clone();

    let writer = connect!(bound, server_peer);
    // A peer that follows along and holds every commit loose.
    let follower = connect!(bound, server_peer);

    // a and b, then c as a loose commit linking it to b.
    writer
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    writer
        .store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    writer
        .store_commit(id, c, BTreeSet::from([b]), Blob::new(b"c".to_vec()))
        .await?;
    sync!(writer, server_peer, id);
    settle!(srv, id, [a, b, c], 0, "server holds a, b and c loose");

    sync!(follower, server_peer, id);
    settle!(
        follower,
        id,
        [a, b, c],
        0,
        "follower holds a, b and c loose"
    );

    // The whole fragment headed by c. The writer prunes at once.
    writer
        .store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    settle!(writer, id, none(), 1, "writer knows a and b are inside c");

    // Requester holds only the fragment; responder holds the loose chain.
    // The server must take the fragment without handing a and b back.
    sync!(writer, server_peer, id);
    settle!(srv, id, none(), 1, "server knows a and b are inside c");
    settle!(
        writer,
        id,
        none(),
        1,
        "the server did not send a and b back"
    );

    // Requester holds the loose chain; responder holds only the fragment.
    // The follower must take the fragment without sending a and b back.
    sync!(follower, server_peer, id);
    settle!(
        follower,
        id,
        none(),
        1,
        "follower knows a and b are inside c"
    );
    settle!(srv, id, none(), 1, "the follower did not send a and b back");

    // Later edits and repeated syncs leave it that way.
    writer
        .store_commit(id, d, BTreeSet::from([c]), Blob::new(b"d".to_vec()))
        .await?;
    for _ in 0..2 {
        sync!(writer, server_peer, id);
        sync!(follower, server_peer, id);
    }
    settle!(srv, id, [d], 1, "server: only d is loose");
    settle!(writer, id, [d], 1, "writer: only d is loose");
    settle!(follower, id, [d], 1, "follower: only d is loose");

    // A fresh peer pulls the fragment and d, not a, b or c.
    let fresh = connect!(bound, server_peer);
    sync!(fresh, server_peer, id);
    settle!(fresh, id, [d], 1, "fresh peer: the fragment and d");
    let blobs = fresh
        .get_blobs(id)
        .await?
        .map_or(0, |b| b.into_iter().count());
    assert_eq!(blobs, 2, "one fragment blob and one loose commit blob");

    server.stop_and_drain().await;
    Ok(())
}

/// The server and the follower hold a and b, but never saw c as a loose
/// commit: the writer built both the loose commit and the whole fragment
/// before it synced, and pruned at once. Whoever hands over the fragment
/// hands over the loose commit for its head too, so the receiver can prune.
#[tokio::test]
async fn peer_that_never_held_the_loose_head_is_sent_it() -> TestResult {
    let id = SedimentreeId::new([9; 32]);
    let a = commit_id(1, 1);
    let b = commit_id(2, 2);
    let c = commit_id(0, 3); // one leading zero byte: depth 1
    let d = commit_id(4, 4);
    let none = BTreeSet::<CommitId>::new;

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
    .await?;
    let server_peer = server.peer_id();
    let bound = server.address();
    let srv = server.subduction().clone();

    let writer = connect!(bound, server_peer);
    let follower = connect!(bound, server_peer);

    writer
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    writer
        .store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    sync!(writer, server_peer, id);
    settle!(srv, id, [a, b], 0, "server holds a and b loose");
    sync!(follower, server_peer, id);
    settle!(follower, id, [a, b], 0, "follower holds a and b loose");

    // Loose c and the whole fragment, both before any sync.
    writer
        .store_commit(id, c, BTreeSet::from([b]), Blob::new(b"c".to_vec()))
        .await?;
    writer
        .store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    settle!(writer, id, none(), 1, "writer knows a and b are inside c");

    // The server offers a and b, which the writer has pruned. The writer
    // drops them, and sends loose c with the fragment the server asked for.
    sync!(writer, server_peer, id);
    settle!(srv, id, none(), 1, "server was sent loose c and pruned");
    settle!(writer, id, none(), 1, "writer did not take a and b back");

    // The follower offers a and b, which the server has pruned. The server
    // sends loose c with the fragment.
    sync!(follower, server_peer, id);
    settle!(
        follower,
        id,
        none(),
        1,
        "follower was sent loose c and pruned"
    );
    settle!(srv, id, none(), 1, "server did not take a and b back");

    writer
        .store_commit(id, d, BTreeSet::from([c]), Blob::new(b"d".to_vec()))
        .await?;
    for _ in 0..2 {
        sync!(writer, server_peer, id);
        sync!(follower, server_peer, id);
    }
    settle!(srv, id, [d], 1, "server: only d is loose");
    settle!(writer, id, [d], 1, "writer: only d is loose");
    settle!(follower, id, [d], 1, "follower: only d is loose");

    server.stop_and_drain().await;
    Ok(())
}

/// The follower got the fragment but never the loose commit for its head,
/// so it still holds a and b. When it offers them to the server, which
/// dropped them under the fragment, the server does not take them back and
/// sends loose c. A node restarted on the same storage does the same.
#[tokio::test]
async fn peer_holding_the_fragment_but_not_its_loose_head_is_sent_it() -> TestResult {
    let id = SedimentreeId::new([9; 32]);
    let a = commit_id(1, 1);
    let b = commit_id(2, 2);
    let c = commit_id(0, 3); // one leading zero byte: depth 1
    let none = BTreeSet::<CommitId>::new;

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
    .await?;
    let server_peer = server.peer_id();
    let bound = server.address();
    let srv = server.subduction().clone();

    // Writer and server: a, b, loose c, then the fragment. Both prune.
    let writer_storage = MemoryStorage::default();
    let writer = connect!(bound, server_peer, writer_storage.clone());
    writer
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    writer
        .store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    writer
        .store_commit(id, c, BTreeSet::from([b]), Blob::new(b"c".to_vec()))
        .await?;
    sync!(writer, server_peer, id);
    settle!(srv, id, [a, b, c], 0, "server holds a, b and c loose");
    writer
        .store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    sync!(writer, server_peer, id);
    settle!(srv, id, none(), 1, "server pruned");

    // Follower: a, b and the fragment, but never loose c.
    let follower = connect!(bound, server_peer);
    follower
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    follower
        .store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    follower
        .store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    settle!(follower, id, [a, b], 1, "follower cannot prune a and b");

    // Follower asks the server.
    sync!(follower, server_peer, id);
    settle!(
        follower,
        id,
        none(),
        1,
        "follower was sent loose c and pruned"
    );
    settle!(srv, id, none(), 1, "server did not take a and b back");

    // A writer restarted on its old storage rebuilds the index from what is
    // stored, so it still refuses a. A second stuck peer is healed too.
    let stuck = connect!(bound, server_peer);
    stuck
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    stuck
        .store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    stuck
        .store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    drop(writer);
    let restarted = connect!(bound, server_peer, writer_storage);
    settle!(restarted, id, none(), 1, "restarted writer loads pruned");
    restarted
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    settle!(
        restarted,
        id,
        none(),
        1,
        "a is not taken back after a reload"
    );
    assert_eq!(
        restarted.compact(id, 1_000, 1_000_000).await?.commits,
        3,
        "covered records found at startup are deleted at once"
    );

    sync!(stuck, server_peer, id);
    settle!(stuck, id, none(), 1, "second stuck peer was sent loose c");
    settle!(srv, id, none(), 1, "server still pruned");

    server.stop_and_drain().await;
    Ok(())
}

/// A stuck peer: a and b loose plus the fragment, but never loose c.
macro_rules! stuck_peer {
    ($bound:expr, $server_peer:expr, $id:expr, $a:expr, $b:expr, $c:expr) => {{
        let peer = connect!($bound, $server_peer);
        peer.store_commit($id, $a, BTreeSet::new(), Blob::new(b"a".to_vec()))
            .await?;
        peer.store_commit($id, $b, BTreeSet::from([$a]), Blob::new(b"b".to_vec()))
            .await?;
        peer.store_fragment($id, $c, BTreeSet::new(), &[], Blob::new(b"abc".to_vec()))
            .await?;
        peer
    }};
}

/// Compacting keeps the covered records for the retention window, so a
/// peer offering a and b is recognised and sent loose c. After the window
/// the records for a, b and loose c are deleted and forgotten.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn compaction_deletes_covered_records_after_the_window() -> TestResult {
    let id = SedimentreeId::new([9; 32]);
    let a = commit_id(1, 1);
    let b = commit_id(2, 2);
    let c = commit_id(0, 3); // one leading zero byte: depth 1
    let none = BTreeSet::<CommitId>::new;

    let storage = MemoryStorage::default();
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let mut server = TokioWebSocketServer::setup(
        addr,
        TimeoutTokio,
        Duration::from_secs(60),
        DEFAULT_MAX_MESSAGE_SIZE,
        MemorySigner::generate(),
        None,
        storage.clone(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;
    let server_peer = server.peer_id();
    let bound = server.address();
    let srv = server.subduction().clone();

    let writer = connect!(bound, server_peer);
    writer
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    writer
        .store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    writer
        .store_commit(id, c, BTreeSet::from([b]), Blob::new(b"c".to_vec()))
        .await?;
    sync!(writer, server_peer, id);
    settle!(srv, id, [a, b, c], 0, "server holds a, b and c loose");
    writer
        .store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    sync!(writer, server_peer, id);
    settle!(srv, id, none(), 1, "server pruned");

    let stored = || async { Storage::<Sendable>::list_commit_ids(&storage, id).await };
    let all = BTreeSet::from([a, b, c]);

    // The first call starts the window; nothing is deleted inside it.
    let stats = srv.compact(id, 1_000, 500).await?;
    assert_eq!((stats.commits, stats.fragments), (0, 0));
    assert_eq!(srv.compact(id, 1_400, 500).await?.commits, 0);
    assert_eq!(stored().await?.into_iter().collect::<BTreeSet<_>>(), all);

    // Inside the window: recognised, not taken back, sent loose c.
    let early = stuck_peer!(bound, server_peer, id, a, b, c);
    sync!(early, server_peer, id);
    settle!(
        early,
        id,
        none(),
        1,
        "early peer was sent loose c and pruned"
    );
    settle!(srv, id, none(), 1, "server did not take a and b back");

    // After the window: the records for a, b and loose c are deleted.
    let stats = srv.compact(id, 1_500, 500).await?;
    assert_eq!((stats.commits, stats.fragments), (3, 0));
    assert!(stored().await?.is_empty(), "only the fragment is stored");
    assert_eq!(srv.compact(id, 9_000, 500).await?.commits, 0);

    // A fresh peer is served from what is left.
    let fresh = connect!(bound, server_peer);
    sync!(fresh, server_peer, id);
    settle!(fresh, id, none(), 1, "fresh peer gets the fragment");
    let blobs = fresh
        .get_blobs(id)
        .await?
        .map_or(0, |blobs| blobs.into_iter().count());
    assert_eq!(blobs, 1, "one fragment blob");

    // A peer that turns up late still holds a and b. They are no longer
    // recognised, so the server takes them, and they stay loose.
    let late = stuck_peer!(bound, server_peer, id, a, b, c);
    sync!(late, server_peer, id);
    settle!(srv, id, [a, b], 1, "server took a and b from the late peer");

    server.stop_and_drain().await;
    Ok(())
}

/// A commit id with exactly `depth` leading zero bytes.
fn id_at_depth(depth: usize, tag: u8) -> CommitId {
    let mut bytes = [tag; 32];
    for byte in bytes.iter_mut().take(depth) {
        *byte = 0;
    }
    CommitId::new(bytes)
}

/// Wait until the only fragment `$node` holds has boundary `$boundary`.
macro_rules! settle_boundary {
    ($node:expr, $id:expr, $boundary:expr, $what:expr) => {{
        let want = vec![BTreeSet::from($boundary)];
        let mut seen = Vec::new();
        for _ in 0..100 {
            seen = $node
                .get_fragments($id)
                .await
                .unwrap_or_default()
                .iter()
                .map(|f| f.boundary().clone())
                .collect::<Vec<_>>();
            if seen == want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(seen, want, "{}", $what);
    }};
}

/// Two fragments can share a head: a depth-1 piece that stops at the
/// previous depth-1 commit, and the whole depth-2 fragment. A node keeps
/// one per head, and the whole one wins on every peer and in storage.
///
/// ```text
///   r    depth 2   ── the whole fragment's boundary
///   │
///   m    depth 1   ── the piece's boundary
///   │
///   h    depth 2   ── head of both
/// ```
#[tokio::test]
async fn the_whole_fragment_replaces_a_piece_under_the_same_head() -> TestResult {
    let id = SedimentreeId::new([13; 32]);
    let h = id_at_depth(2, 7);
    let m = id_at_depth(1, 8);
    let r = id_at_depth(2, 9);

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
    .await?;
    let server_peer = server.peer_id();
    let bound = server.address();
    let srv = server.subduction().clone();

    let storage = MemoryStorage::default();
    let piece_holder = connect!(bound, server_peer, storage.clone());
    let whole_holder = connect!(bound, server_peer);

    piece_holder
        .store_fragment(
            id,
            h,
            BTreeSet::from([m]),
            &[],
            Blob::new(b"piece".to_vec()),
        )
        .await?;
    sync!(piece_holder, server_peer, id);
    settle_boundary!(srv, id, [m], "server holds the piece");

    whole_holder
        .store_fragment(
            id,
            h,
            BTreeSet::from([r]),
            &[m],
            Blob::new(b"whole".to_vec()),
        )
        .await?;
    sync!(whole_holder, server_peer, id);
    settle_boundary!(srv, id, [r], "the whole fragment replaced the piece");
    settle_boundary!(
        whole_holder,
        id,
        [r],
        "the piece the server sent back is ignored"
    );

    sync!(piece_holder, server_peer, id);
    settle_boundary!(piece_holder, id, [r], "the piece's holder takes the whole");

    // The piece arriving again changes nothing.
    piece_holder
        .store_fragment(
            id,
            h,
            BTreeSet::from([m]),
            &[],
            Blob::new(b"piece".to_vec()),
        )
        .await?;
    settle_boundary!(piece_holder, id, [r], "a later piece is ignored");

    // Storage holds the whole fragment alone, and a restart finds it.
    let stored = Storage::<Sendable>::load_fragments(&storage, id).await?;
    assert_eq!(
        stored
            .iter()
            .map(|v| v.payload().boundary().clone())
            .collect::<Vec<_>>(),
        [BTreeSet::from([r])],
        "the piece's record was replaced"
    );
    let restarted = connect!(bound, server_peer, storage.clone());
    settle_boundary!(restarted, id, [r], "a restart reads the whole fragment");

    // In sync: nothing moves on a further round.
    sync!(piece_holder, server_peer, id);
    settle_boundary!(srv, id, [r], "server unchanged");

    server.stop_and_drain().await;
    Ok(())
}

/// A fragment whose head could head a fragment but whose boundary is an
/// ordinary commit holds one commit. Stored as a fragment it would be taken
/// to cover the range below its head; it is stored as a loose commit.
#[tokio::test]
async fn a_loose_commit_stored_as_a_fragment_is_kept_as_a_commit() -> TestResult {
    let id = SedimentreeId::new([14; 32]);
    let a = commit_id(1, 1);
    let b = commit_id(2, 2);
    let c = commit_id(0, 3);
    let none = BTreeSet::<CommitId>::new;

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
    .await?;
    let server_peer = server.peer_id();
    let bound = server.address();
    let srv = server.subduction().clone();
    let writer = connect!(bound, server_peer);

    writer
        .store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    writer
        .store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    // c alone, handed over as a fragment that stops at b.
    writer
        .store_fragment(id, c, BTreeSet::from([b]), &[], Blob::new(b"c".to_vec()))
        .await?;
    settle!(
        writer,
        id,
        [a, b, c],
        0,
        "c is a loose commit; a and b stay"
    );

    sync!(writer, server_peer, id);
    settle!(srv, id, [a, b, c], 0, "the server holds the same");

    // The whole fragment then subsumes all three, as it does for a loose c.
    writer
        .store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    settle!(writer, id, none(), 1, "a, b and c are inside the fragment");
    sync!(writer, server_peer, id);
    settle!(srv, id, none(), 1, "and on the server");

    server.stop_and_drain().await;
    Ok(())
}

/// Deleting what one range left behind must not cut short the window of a
/// range covered later: compaction keeps the resident tree, and with it the
/// marks for what is not due yet.
#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn compaction_keeps_the_window_of_later_ranges() -> TestResult {
    let id = SedimentreeId::new([10; 32]);
    let (a, b, c) = (commit_id(1, 1), commit_id(2, 2), commit_id(0, 3));
    let (d, e, f) = (commit_id(1, 4), commit_id(2, 5), commit_id(0, 6));
    let none = BTreeSet::<CommitId>::new;

    let storage = MemoryStorage::default();
    let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let mut server = TokioWebSocketServer::setup(
        addr,
        TimeoutTokio,
        Duration::from_secs(60),
        DEFAULT_MAX_MESSAGE_SIZE,
        MemorySigner::generate(),
        None,
        storage.clone(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;
    let srv = server.subduction().clone();
    let stored = || async {
        Storage::<Sendable>::list_commit_ids(&storage, id)
            .await
            .map(|ids| ids.into_iter().collect::<BTreeSet<_>>())
    };

    // First range, covered and marked at 1_000.
    srv.store_commit(id, a, none(), Blob::new(b"a".to_vec()))
        .await?;
    srv.store_commit(id, b, BTreeSet::from([a]), Blob::new(b"b".to_vec()))
        .await?;
    srv.store_commit(id, c, BTreeSet::from([b]), Blob::new(b"c".to_vec()))
        .await?;
    srv.store_fragment(id, c, none(), &[], Blob::new(b"abc".to_vec()))
        .await?;
    assert_eq!(srv.compact(id, 1_000, 500).await?.commits, 0);

    // Second range, covered after that.
    srv.store_commit(id, d, BTreeSet::from([c]), Blob::new(b"d".to_vec()))
        .await?;
    srv.store_commit(id, e, BTreeSet::from([d]), Blob::new(b"e".to_vec()))
        .await?;
    srv.store_commit(id, f, BTreeSet::from([e]), Blob::new(b"f".to_vec()))
        .await?;
    srv.store_fragment(id, f, BTreeSet::from([c]), &[], Blob::new(b"def".to_vec()))
        .await?;

    // The first range is due and goes; the second is marked at 1_500.
    assert_eq!(srv.compact(id, 1_500, 500).await?.commits, 3);
    assert_eq!(stored().await?, BTreeSet::from([d, e, f]));

    // Still inside the second range's window.
    assert_eq!(srv.compact(id, 1_600, 500).await?.commits, 0);
    assert_eq!(stored().await?, BTreeSet::from([d, e, f]));

    assert_eq!(srv.compact(id, 2_000, 500).await?.commits, 3);
    assert!(stored().await?.is_empty());

    server.stop_and_drain().await;
    Ok(())
}
