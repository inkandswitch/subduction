//! Heads notifications must quiesce once two peers have converged.
//!
//! An observer that syncs on every notification must terminate once peers
//! converge: each sync answers with `responder_heads`, and reporting
//! unchanged heads would restart the loop.
//!
//! Unit tests of the filter itself live in `subduction_core::remote_heads`;
//! these tests exercise the wiring through a running node.

#![allow(clippy::expect_used, clippy::panic)]

use core::convert::Infallible;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use future_form::Sendable;
use futures::{FutureExt, StreamExt, future::BoxFuture};
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    depth::CountLeadingZeroBytes,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::{
        message::SyncMessage,
        test_utils::{ChannelTransport, InstantTimeout, TokioSpawn},
    },
    effects::config::Config,
    handler::{Handler, sync::SyncHandler},
    peer::id::PeerId,
    policy::{connection::ConnectionPolicy, open::OpenPolicy, storage::StoragePolicy},
    remote_heads::{
        FilteredHeadsNotifier, RemoteHeads, RemoteHeadsObserver, RemoteHeadsStream,
        RunRemoteHeadsObserver,
    },
    storage::memory::MemoryStorage,
    subduction::{
        Subduction,
        batch::{AddOptions, WriteSync},
        builder::SubductionBuilder,
    },
    test_utils::commit_record,
    timeout::call::CallTimeout,
    transport::message::MessageTransport,
};
use subduction_crypto::{
    signed::Signed, signer::memory::MemorySigner, verified_author::VerifiedAuthor,
};
use testresult::TestResult;

type Conn = MessageTransport<ChannelTransport>;

type Cfg<P> = Config<MemoryStorage, P, MemorySigner, InstantTimeout, TokioSpawn>;

type NodeHandler<P> = Arc<SyncHandler<Sendable, Cfg<P>, Conn, CountLeadingZeroBytes>>;

type Node<P> = Arc<
    Subduction<
        'static,
        Sendable,
        Cfg<P>,
        Conn,
        SyncHandler<Sendable, Cfg<P>, Conn, CountLeadingZeroBytes>,
    >,
>;

/// Refuses every write.
#[derive(Debug, Clone, Copy)]
struct DenyWrites;

#[derive(Debug, thiserror::Error)]
#[error("writes are refused")]
struct WritesRefused;

impl ConnectionPolicy<Sendable> for DenyWrites {
    type ConnectionDisallowed = Infallible;

    fn authorize_connect(&self, _peer: PeerId) -> BoxFuture<'_, Result<(), Infallible>> {
        Box::pin(async { Ok(()) })
    }
}

impl StoragePolicy<Sendable> for DenyWrites {
    type FetchDisallowed = Infallible;
    type PutDisallowed = WritesRefused;

    fn authorize_fetch(
        &self,
        _peer: PeerId,
        _id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Infallible>> {
        Box::pin(async { Ok(()) })
    }

    fn authorize_put(
        &self,
        _requestor: PeerId,
        _author: VerifiedAuthor,
        _id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), WritesRefused>> {
        Box::pin(async { Err(WritesRefused) })
    }

    fn filter_authorized_fetch(
        &self,
        _peer: PeerId,
        ids: Vec<SedimentreeId>,
    ) -> BoxFuture<'_, Vec<SedimentreeId>> {
        Box::pin(async move { ids })
    }
}

/// Remembers every report on a node's [`RemoteHeadsStream`].
///
/// Reads drain whatever is pending first. `notify` enqueues before it
/// returns, so a read right after an operation sees its reports with no
/// settling delay.
#[derive(Clone, Debug, Default)]
struct RecordingObserver(Arc<Mutex<Recording>>);

#[derive(Debug, Default)]
struct Recording {
    stream: Option<RemoteHeadsStream>,
    seen: Vec<(SedimentreeId, PeerId, RemoteHeads)>,
}

impl RecordingObserver {
    fn attach(&self, stream: RemoteHeadsStream) {
        self.0.lock().expect("poisoned").stream = Some(stream);
    }

    fn deliveries(&self) -> Vec<(SedimentreeId, PeerId, RemoteHeads)> {
        let mut recording = self.0.lock().expect("poisoned");
        let Recording { stream, seen } = &mut *recording;
        if let Some(stream) = stream {
            seen.extend(
                core::iter::from_fn(|| stream.next().now_or_never().flatten())
                    .map(|e| (e.id, e.peer, e.heads)),
            );
        }
        seen.clone()
    }

    fn count(&self) -> usize {
        self.deliveries().len()
    }

    fn heads(&self) -> Vec<Vec<CommitId>> {
        self.deliveries()
            .into_iter()
            .map(|(_, _, h)| h.heads)
            .collect()
    }
}

fn signer(seed: u8) -> MemorySigner {
    MemorySigner::from_bytes(&[seed; 32])
}

fn peer_id(seed: u8) -> PeerId {
    PeerId::from(signer(seed).verifying_key())
}

fn node(seed: u8, observer: &RecordingObserver) -> Node<OpenPolicy> {
    node_with_policy(seed, observer, OpenPolicy).0
}

fn node_with_policy<P>(
    seed: u8,
    observer: &RecordingObserver,
    policy: P,
) -> (Node<P>, NodeHandler<P>)
where
    P: ConnectionPolicy<Sendable> + StoragePolicy<Sendable> + Clone + Send + Sync + 'static,
    <P as StoragePolicy<Sendable>>::PutDisallowed: Send + Sync + 'static,
    <P as StoragePolicy<Sendable>>::FetchDisallowed: Send + Sync + 'static,
    <P as ConnectionPolicy<Sendable>>::ConnectionDisallowed: Send + Sync + 'static,
{
    let (sd, handler, listener, manager) = SubductionBuilder::new()
        .signer(signer(seed))
        .storage(MemoryStorage::new(), Arc::new(policy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, Conn>();
    observer.attach(sd.remote_heads());

    tokio::spawn(listener);
    tokio::spawn(manager);
    (sd, handler)
}

/// Connect `a` and `b` over a channel pair, returning `a`'s side.
async fn connect_nodes<PA, PB>(
    a: &Node<PA>,
    a_seed: u8,
    b: &Node<PB>,
    b_seed: u8,
) -> TestResult<Authenticated<Conn, Sendable>>
where
    PA: ConnectionPolicy<Sendable> + StoragePolicy<Sendable> + Send + Sync + 'static,
    <PA as StoragePolicy<Sendable>>::PutDisallowed: Send + Sync + 'static,
    <PA as StoragePolicy<Sendable>>::FetchDisallowed: Send + Sync + 'static,
    <PA as ConnectionPolicy<Sendable>>::ConnectionDisallowed: Send + Sync + 'static,
    PB: ConnectionPolicy<Sendable> + StoragePolicy<Sendable> + Send + Sync + 'static,
    <PB as StoragePolicy<Sendable>>::PutDisallowed: Send + Sync + 'static,
    <PB as StoragePolicy<Sendable>>::FetchDisallowed: Send + Sync + 'static,
    <PB as ConnectionPolicy<Sendable>>::ConnectionDisallowed: Send + Sync + 'static,
{
    let (ta, tb) = ChannelTransport::pair();

    // Direction only affects subscription propagation, which is not exercised here.
    let a_side = Authenticated::new_for_test(
        MessageTransport::new(ta),
        peer_id(b_seed),
        Direction::Dialed,
    );
    a.add_connection(a_side.clone()).await?;
    b.add_connection(Authenticated::new_for_test(
        MessageTransport::new(tb),
        peer_id(a_seed),
        Direction::Accepted,
    ))
    .await?;
    Ok(a_side)
}

/// Syncs with the reporting peer on every report: the app pattern this
/// module exists for.
struct SyncOnHeads {
    node: Arc<OnceLock<Weak<NodeInner<OpenPolicy>>>>,
    calls: Arc<AtomicUsize>,
}

type NodeInner<P> = Subduction<
    'static,
    Sendable,
    Cfg<P>,
    Conn,
    SyncHandler<Sendable, Cfg<P>, Conn, CountLeadingZeroBytes>,
>;

impl RemoteHeadsObserver<Sendable> for SyncOnHeads {
    fn on_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        _heads: RemoteHeads,
    ) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(node) = self.node.get().and_then(Weak::upgrade) {
                // Calls back into the node from the observer: on #299 this
                // waited on the lock the observer was called under.
                drop(
                    node.sync_with_peer(&peer, id, true, CallTimeout::TimeoutMillis(500))
                        .await,
                );
            }
        })
    }
}

/// Wait until `calls` stops changing for a while, returning its value.
async fn settled(calls: &AtomicUsize) -> usize {
    let mut last = calls.load(Ordering::SeqCst);
    loop {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let now = calls.load(Ordering::SeqCst);
        if now == last {
            return now;
        }
        last = now;
    }
}

/// An async observer that syncs on every report may
/// call back into the node without deadlocking, and goes quiet once the
/// peers have converged, including after a later change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn syncing_observer_reenters_and_quiesces() -> TestResult {
    let calls = Arc::new(AtomicUsize::new(0));
    let slot = Arc::new(OnceLock::new());
    let (a, _handler, listener, manager) = SubductionBuilder::new()
        .signer(signer(41))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, Conn>();
    slot.set(Arc::downgrade(&a))
        .map_err(|_| "observer slot already set")?;
    tokio::spawn(listener);
    tokio::spawn(manager);
    let observer_task = tokio::spawn(Sendable::run_remote_heads_observer(
        a.remote_heads(),
        SyncOnHeads {
            node: Arc::clone(&slot),
            calls: Arc::clone(&calls),
        },
    ));

    let b = node(42, &RecordingObserver::default());
    connect_nodes(&a, 41, &b, 42).await?;

    let doc = SedimentreeId::new([40u8; 32]);
    for (round, commit) in [[1u8; 32], [2u8; 32]].into_iter().enumerate() {
        b.add(
            doc,
            commit_record(
                doc,
                CommitId::new(commit),
                BTreeSet::new(),
                Blob::new(commit.to_vec()),
            )?,
            AddOptions {
                sync: WriteSync::Forward,
            },
        )
        .await?;
        a.sync_with_peer(&peer_id(42), doc, true, CallTimeout::TimeoutMillis(500))
            .await?;

        let after = tokio::time::timeout(Duration::from_secs(10), settled(&calls))
            .await
            .map_err(|_| format!("round {round}: observer kept firing (no quiescence)"))?;
        assert!(after > 0, "round {round}: observer never ran");
        assert!(
            after <= 4 * (round + 1),
            "round {round}: {after} observer calls; expected a handful per change"
        );
    }

    // Shutdown ends the node's heads streams, so the observer task returns
    // on its own; nothing has to abort it.
    a.shutdown();
    tokio::time::timeout(Duration::from_secs(10), observer_task)
        .await
        .map_err(|_| "observer task outlived shutdown")??;

    Ok(())
}

/// `sync_with_peer` reports `responder_heads` before returning, so no settling
/// is needed between rounds.
#[tokio::test]
async fn repeated_sync_of_converged_trees_stops_notifying() -> TestResult {
    let observer = RecordingObserver::default();
    let a = node(1, &observer);
    let b = node(2, &RecordingObserver::default());
    connect_nodes(&a, 1, &b, 2).await?;

    let doc = SedimentreeId::new([9u8; 32]);

    b.add(
        doc,
        commit_record(
            doc,
            CommitId::new([1u8; 32]),
            BTreeSet::new(),
            Blob::new(b"only commit".to_vec()),
        )?,
        AddOptions {
            sync: WriteSync::Forward,
        },
    )
    .await?;

    a.sync_with_peer(&peer_id(2), doc, true, CallTimeout::TimeoutMillis(500))
        .await?;
    let after_first = observer.count();
    assert!(after_first >= 1, "the first sync reports B's heads");

    for _ in 0..5 {
        a.sync_with_peer(&peer_id(2), doc, true, CallTimeout::TimeoutMillis(500))
            .await?;
    }

    let distinct: BTreeSet<Vec<CommitId>> = observer.heads().into_iter().collect();
    assert_eq!(distinct.len(), 1, "one distinct heads value: {distinct:?}");
    assert_eq!(
        observer.count(),
        after_first,
        "syncing a converged tree re-reported unchanged heads"
    );

    Ok(())
}

#[tokio::test]
async fn changed_heads_still_notify() -> TestResult {
    let observer = RecordingObserver::default();
    let a = node(3, &observer);
    let b = node(4, &RecordingObserver::default());
    connect_nodes(&a, 3, &b, 4).await?;

    let doc = SedimentreeId::new([8u8; 32]);

    for i in 1..=3u8 {
        b.add(
            doc,
            commit_record(
                doc,
                CommitId::new([i; 32]),
                BTreeSet::new(),
                Blob::new(vec![i; 16]),
            )?,
            AddOptions {
                sync: WriteSync::Forward,
            },
        )
        .await?;
        a.sync_with_peer(&peer_id(4), doc, true, CallTimeout::TimeoutMillis(500))
            .await?;

        // Read each round: an unread queue coalesces to the latest heads.
        observer.deliveries();
    }

    let distinct: BTreeSet<Vec<CommitId>> = observer.heads().into_iter().collect();
    assert_eq!(distinct.len(), 3, "each new commit is a distinct report");
    Ok(())
}

/// How a test ends `a`'s session with `b`.
#[derive(Debug, Clone, Copy)]
enum Disconnect {
    FromPeer,
    Connection,
}

/// Every proactive disconnect clears the filter's entries for the peer
/// through `Handler::on_peer_disconnect`, so a reconnecting peer's unchanged
/// heads are reported again.
async fn reported_again_after(how: Disconnect, doc: SedimentreeId) -> TestResult {
    let observer = RecordingObserver::default();
    let a = node(5, &observer);
    let b = node(6, &RecordingObserver::default());
    let a_side = connect_nodes(&a, 5, &b, 6).await?;

    b.add(
        doc,
        commit_record(
            doc,
            CommitId::new([1u8; 32]),
            BTreeSet::new(),
            Blob::new(b"before".to_vec()),
        )?,
        AddOptions {
            sync: WriteSync::Forward,
        },
    )
    .await?;
    a.sync_with_peer(&peer_id(6), doc, true, CallTimeout::TimeoutMillis(500))
        .await?;
    let before = observer.count();
    assert!(before >= 1);

    match how {
        Disconnect::FromPeer => {
            a.disconnect_from_peer(&peer_id(6)).await?;
        }

        Disconnect::Connection => {
            a.disconnect(&a_side).await?;
        }
    }

    connect_nodes(&a, 5, &b, 6).await?;
    a.sync_with_peer(&peer_id(6), doc, true, CallTimeout::TimeoutMillis(500))
        .await?;

    assert!(
        observer.count() > before,
        "after {how:?} the peer's heads are reported again"
    );
    Ok(())
}

#[tokio::test]
async fn disconnect_from_peer_clears_filter_state() -> TestResult {
    reported_again_after(Disconnect::FromPeer, SedimentreeId::new([3u8; 32])).await
}

#[tokio::test]
async fn disconnecting_one_connection_clears_filter_state() -> TestResult {
    reported_again_after(Disconnect::Connection, SedimentreeId::new([5u8; 32])).await
}

/// One peer's reports never cost another peer's: with several peers
/// reporting at once on a multi-threaded runtime, every change is delivered
/// to a reader that keeps up.
/// A filter shared by all peers behind a `try_lock` (as on `main`) loses some.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_peers_are_all_delivered() -> TestResult {
    const PEERS: u8 = 4;
    const ROUNDS: u64 = 200;

    let observer = RecordingObserver::default();
    let notifier = Arc::new(FilteredHeadsNotifier::new());
    observer.attach(notifier.subscribe());
    let doc = SedimentreeId::new([16u8; 32]);

    for round in 1..=ROUNDS {
        let mut head = [0u8; 32];
        head[..8].copy_from_slice(&round.to_be_bytes());
        let reports = (0..PEERS).map(|p| {
            let notifier = Arc::clone(&notifier);
            tokio::spawn(async move {
                notifier
                    .notify(
                        doc,
                        PeerId::new([p; 32]),
                        RemoteHeads {
                            counter: round,
                            heads: vec![CommitId::new(head)],
                        },
                    )
                    .await;
            })
        });
        for report in futures::future::join_all(reports).await {
            report?;
        }

        // Read every round: an unread queue would coalesce a pair's rounds
        // into its latest, by design.
        assert_eq!(
            observer.count(),
            usize::from(PEERS) * usize::try_from(round)?,
            "round {round}: every change from every peer is delivered"
        );
    }

    Ok(())
}

/// A sender that restarts while its old connection still looks live is
/// reported from its first message. Its new counter starts below the old
/// session's marks, and the peer never fully leaves, so only the reset in
/// `Handler::on_peer_connect` keeps those reports from being dropped as
/// stale.
#[tokio::test]
async fn restarted_sender_behind_a_half_open_connection_is_reported() -> TestResult {
    const DOC: SedimentreeId = SedimentreeId::new([17u8; 32]);

    let observer = RecordingObserver::default();
    let (a, handler) = node_with_policy(31, &observer, OpenPolicy);
    // Heads reports name trees the receiver holds (they acknowledge data it
    // sent), so `a` must hold DOC.
    a.add(
        DOC,
        commit_record(
            DOC,
            CommitId::new([0xEE; 32]),
            BTreeSet::new(),
            Blob::new(vec![1]),
        )?,
        AddOptions::default(),
    )
    .await?;

    let report = |counter, head: u8| SyncMessage::HeadsUpdate {
        id: DOC,
        heads: RemoteHeads {
            counter,
            heads: vec![CommitId::new([head; 32])],
        },
    };

    // The far ends stay alive, so neither connection is seen to close.
    let (old_transport, _old_far_end) = ChannelTransport::pair();
    let old_conn = Authenticated::new_for_test(
        MessageTransport::new(old_transport),
        peer_id(32),
        Direction::Accepted,
    );
    a.add_connection(old_conn.clone()).await?;
    handler.handle(&old_conn, report(1_000, 1)).await?;
    assert_eq!(observer.count(), 1);

    // The same identity, restarted: a fresh connection, counter from 1.
    let (new_transport, _new_far_end) = ChannelTransport::pair();
    let new_conn = Authenticated::new_for_test(
        MessageTransport::new(new_transport),
        peer_id(32),
        Direction::Accepted,
    );
    a.add_connection(new_conn.clone()).await?;
    handler.handle(&new_conn, report(1, 2)).await?;

    assert_eq!(
        observer.heads(),
        vec![
            vec![CommitId::new([1u8; 32])],
            vec![CommitId::new([2u8; 32])]
        ],
        "the restarted sender's first report was dropped as stale"
    );
    Ok(())
}

/// Heads on a push the storage policy refuses never reach the observer.
/// Drives the handler directly so the outcome is observable without settling.
mod policy_denied_pushes {
    use super::*;

    const DOC: SedimentreeId = SedimentreeId::new([13u8; 32]);
    const REFUSED: CommitId = CommitId::new([1u8; 32]);

    fn sender_heads() -> RemoteHeads {
        RemoteHeads {
            counter: 1,
            heads: vec![REFUSED],
        }
    }

    async fn assert_not_notified(message: SyncMessage) -> TestResult {
        let observer = RecordingObserver::default();
        let (locked, handler) = node_with_policy(21, &observer, DenyWrites);
        let (transport, _far_end) = ChannelTransport::pair();
        let conn = Authenticated::new_for_test(
            MessageTransport::new(transport),
            peer_id(22),
            Direction::Accepted,
        );

        handler.handle(&conn, message).await?;

        assert_eq!(
            locked.get_commits(DOC).await.map_or(0, |c| c.len()),
            0,
            "the policy should have refused the write"
        );
        assert!(
            observer.deliveries().is_empty(),
            "heads from a refused push reached the observer: {:?}",
            observer.deliveries()
        );
        Ok(())
    }

    #[tokio::test]
    async fn commit() -> TestResult {
        let blob = Blob::new(b"refused".to_vec());
        let commit = LooseCommit::new(DOC, REFUSED, BTreeSet::new(), BlobMeta::new(&blob))
            .expect("valid metadata");
        let signed = Signed::seal::<Sendable, _>(&signer(22), commit).await;

        assert_not_notified(SyncMessage::LooseCommit {
            id: DOC,
            commit: signed.into_signed(),
            blob,
            sender_heads: sender_heads(),
        })
        .await
    }

    #[tokio::test]
    async fn fragment() -> TestResult {
        let blob = Blob::new(b"refused".to_vec());
        let fragment = Fragment::new(DOC, REFUSED, BTreeSet::new(), &[], BlobMeta::new(&blob))
            .expect("valid metadata");
        let signed = Signed::seal::<Sendable, _>(&signer(22), fragment).await;

        assert_not_notified(SyncMessage::Fragment {
            id: DOC,
            fragment: signed.into_signed(),
            blob,
            sender_heads: sender_heads(),
        })
        .await
    }
}

/// Heads on a push that fails validation never reach the observer. The
/// policy is open, so the refusal comes from the signature or blob check.
mod invalid_pushes {
    use super::*;

    const DOC: SedimentreeId = SedimentreeId::new([14u8; 32]);
    const HEAD: CommitId = CommitId::new([2u8; 32]);

    async fn sealed(blob: &Blob) -> Signed<LooseCommit> {
        let commit = LooseCommit::new(DOC, HEAD, BTreeSet::new(), BlobMeta::new(blob))
            .expect("valid metadata");
        Signed::seal::<Sendable, _>(&signer(24), commit)
            .await
            .into_signed()
    }

    async fn assert_not_notified(commit: Signed<LooseCommit>, blob: Blob) -> TestResult {
        let observer = RecordingObserver::default();
        let (open, handler) = node_with_policy(23, &observer, OpenPolicy);
        let (transport, _far_end) = ChannelTransport::pair();
        let conn = Authenticated::new_for_test(
            MessageTransport::new(transport),
            peer_id(24),
            Direction::Accepted,
        );

        handler
            .handle(
                &conn,
                SyncMessage::LooseCommit {
                    id: DOC,
                    commit,
                    blob,
                    sender_heads: RemoteHeads {
                        counter: 1,
                        heads: vec![HEAD],
                    },
                },
            )
            .await?;

        assert_eq!(
            open.get_commits(DOC).await.map_or(0, |c| c.len()),
            0,
            "the push should have been rejected"
        );
        assert!(
            observer.deliveries().is_empty(),
            "heads from a rejected push reached the observer: {:?}",
            observer.deliveries()
        );
        Ok(())
    }

    #[tokio::test]
    async fn bad_signature() -> TestResult {
        let blob = Blob::new(b"tampered".to_vec());
        let mut bytes = sealed(&blob).await.into_bytes();
        // The signature is the last 64 bytes; corrupt its first byte so the
        // message still decodes but no longer verifies.
        let signature_start = bytes.len() - 64;
        *bytes
            .get_mut(signature_start)
            .expect("a signed message ends in a 64-byte signature") ^= 1;
        assert_not_notified(Signed::try_decode(&bytes)?, blob).await
    }

    #[tokio::test]
    async fn blob_mismatch() -> TestResult {
        let claimed = Blob::new(b"claimed".to_vec());
        let commit = sealed(&claimed).await;
        assert_not_notified(commit, Blob::new(b"actual, different".to_vec())).await
    }
}

/// Allows connections and writes, refuses every read.
#[derive(Debug, Clone, Copy)]
struct DenyReads;

#[derive(Debug, thiserror::Error)]
#[error("reads are refused")]
struct ReadsRefused;

impl ConnectionPolicy<Sendable> for DenyReads {
    type ConnectionDisallowed = Infallible;

    fn authorize_connect(&self, _peer: PeerId) -> BoxFuture<'_, Result<(), Infallible>> {
        Box::pin(async { Ok(()) })
    }
}

impl StoragePolicy<Sendable> for DenyReads {
    type FetchDisallowed = ReadsRefused;
    type PutDisallowed = Infallible;

    fn authorize_fetch(
        &self,
        _peer: PeerId,
        _id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), ReadsRefused>> {
        Box::pin(async { Err(ReadsRefused) })
    }

    fn authorize_put(
        &self,
        _requestor: PeerId,
        _author: VerifiedAuthor,
        _id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Infallible>> {
        Box::pin(async { Ok(()) })
    }

    fn filter_authorized_fetch(
        &self,
        _peer: PeerId,
        _ids: Vec<SedimentreeId>,
    ) -> BoxFuture<'_, Vec<SedimentreeId>> {
        Box::pin(async { Vec::new() })
    }
}

/// `HeadsUpdate` heads are unverified claims, and observers act on them, so
/// a peer that may not read a tree cannot report heads for it.
#[tokio::test]
async fn heads_update_needs_read_access() -> TestResult {
    let observer = RecordingObserver::default();
    let (_node, handler) = node_with_policy(41, &observer, DenyReads);
    let (transport, _far_end) = ChannelTransport::pair();
    let conn = Authenticated::new_for_test(
        MessageTransport::new(transport),
        peer_id(42),
        Direction::Accepted,
    );

    handler
        .handle(
            &conn,
            SyncMessage::HeadsUpdate {
                id: SedimentreeId::new([43u8; 32]),
                heads: RemoteHeads {
                    counter: 1,
                    heads: vec![CommitId::new([44u8; 32])],
                },
            },
        )
        .await?;

    assert!(
        observer.deliveries().is_empty(),
        "heads from a peer without read access reached the observer: {:?}",
        observer.deliveries()
    );
    Ok(())
}
