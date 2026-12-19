//! Undecodable frames through a running node.
//!
//! The unit tests in `transport::message` cover `MessageTransport` alone. Here
//! a stale pre-`SUK\x01` Keyhive frame (the one that took down the Patchwork
//! deploy) precedes every frame one node sends: the other node must still
//! sync, keep the link, count each skipped frame, and name the sending peer in
//! its warning.
//!
//! The test runs on a current-thread runtime under a thread-local metrics
//! recorder and log subscriber, so spawned readers report into them without
//! global state.

use std::{
    collections::BTreeSet,
    io::Write,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use future_form::Sendable;
use futures::future::BoxFuture;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use sedimentree_core::{
    blob::Blob,
    depth::CountLeadingZeroBytes,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::test_utils::{ChannelClosed, ChannelTransport, InstantTimeout, TokioSpawn},
    effects::config::Config,
    handler::sync::SyncHandler,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{
        Subduction,
        batch::{AddOptions, WriteSync},
        builder::SubductionBuilder,
        per_peer_sync::SyncOutcome,
    },
    test_utils::{commit_record, make_signer},
    timeout::call::CallTimeout,
    transport::{Transport, message::MessageTransport},
};
use subduction_crypto::signer::memory::MemorySigner;
use testresult::TestResult;

const COMMITS: u16 = 20;

/// Sends a stale Keyhive frame before every frame, when `inject` is set.
#[derive(Clone, Debug)]
struct Injecting {
    inner: ChannelTransport,
    inject: bool,
    injected: Arc<AtomicUsize>,
}

impl PartialEq for Injecting {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl Transport<Sendable> for Injecting {
    type SendError = ChannelClosed;
    type RecvError = ChannelClosed;
    type DisconnectionError = core::convert::Infallible;

    fn send_bytes(&self, bytes: &[u8]) -> BoxFuture<'_, Result<(), ChannelClosed>> {
        let bytes = bytes.to_vec();
        Box::pin(async move {
            if self.inject {
                Transport::<Sendable>::send_bytes(
                    &self.inner,
                    b"SUK\x00\x00\x00\x00\x0c\xa1\x01\x02\x03",
                )
                .await?;
                self.injected.fetch_add(1, Ordering::SeqCst);
            }
            Transport::<Sendable>::send_bytes(&self.inner, &bytes).await
        })
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, ChannelClosed>> {
        Transport::<Sendable>::recv_bytes(&self.inner)
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), core::convert::Infallible>> {
        Transport::<Sendable>::disconnect(&self.inner)
    }
}

type Conn = MessageTransport<Injecting>;
type Cfg = Config<MemoryStorage, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn>;
type Node = Arc<
    Subduction<
        'static,
        Sendable,
        Cfg,
        Conn,
        SyncHandler<Sendable, Cfg, Conn, CountLeadingZeroBytes>,
    >,
>;

fn node(seed: u8) -> (Node, PeerId) {
    let signer = make_signer(seed);
    let peer = PeerId::from(signer.verifying_key());
    let (node, _handler, listener, manager) = SubductionBuilder::new()
        .signer(signer)
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, Conn>();
    tokio::spawn(listener);
    tokio::spawn(manager);
    (node, peer)
}

fn head(n: u16) -> CommitId {
    let mut bytes = [0x5a; 32];
    bytes[..2].copy_from_slice(&n.to_be_bytes());
    CommitId::new(bytes)
}

fn commit(id: SedimentreeId, n: u16) -> TestResult<(LooseCommit, Blob)> {
    let parents = n
        .checked_sub(1)
        .map(head)
        .into_iter()
        .collect::<BTreeSet<_>>();
    Ok(commit_record(
        id,
        head(n),
        parents,
        Blob::new(n.to_be_bytes().to_vec()),
    )?)
}

async fn commit_count(node: &Node, id: SedimentreeId) -> usize {
    node.get_commits(id)
        .await
        .map_or(0, |commits| commits.len())
}

/// What a stale-frame sync from `a` to `b` left behind.
struct Outcome {
    sender: PeerId,
    injected: usize,
}

/// Sync `COMMITS` commits from A to B while A precedes every frame with a
/// stale one, then forward one more commit over the same link.
async fn sync_through_stale_frames() -> TestResult<Outcome> {
    let (a, peer_a) = node(1);
    let (b, peer_b) = node(2);
    let id = SedimentreeId::new([9; 32]);
    for n in 0..COMMITS {
        a.add(id, commit(id, n)?, AddOptions::default()).await?;
    }

    let injected = Arc::new(AtomicUsize::new(0));
    let (to_b, to_a) = ChannelTransport::pair();
    let a_side = Injecting {
        inner: to_b,
        inject: true,
        injected: Arc::clone(&injected),
    };
    let b_side = Injecting {
        inner: to_a,
        inject: false,
        injected: Arc::default(),
    };
    a.add_connection(Authenticated::new_for_test(
        MessageTransport::new(a_side),
        peer_b,
        Direction::Accepted,
    ))
    .await?;
    b.add_connection(Authenticated::new_for_test(
        MessageTransport::new(b_side),
        peer_a,
        Direction::Dialed,
    ))
    .await?;

    let (synced, _, errors) = b
        .sync_with_peer(&peer_a, id, true, CallTimeout::Default)
        .await?;
    assert_eq!(synced, SyncOutcome::Synced, "sync failed: {errors:?}");
    assert_eq!(commit_count(&b, id).await, usize::from(COMMITS));

    // The link was never dropped: a forwarded write still crosses it.
    a.add(
        id,
        commit(id, COMMITS)?,
        AddOptions {
            sync: WriteSync::Forward,
        },
    )
    .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while commit_count(&b, id).await <= usize::from(COMMITS) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await?;

    Ok(Outcome {
        sender: peer_a,
        injected: injected.load(Ordering::SeqCst),
    })
}

fn current_thread() -> TestResult<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?)
}

fn undecodable_count(snapshotter: &Snapshotter) -> u64 {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            let DebugValue::Counter(n) = value else {
                return None;
            };
            (key.key().name() == "subduction_frames_undecodable_total").then_some(n)
        })
        .unwrap_or(0)
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    fn text(&self) -> TestResult<String> {
        let bytes = self.0.lock().map_err(|_| "log buffer poisoned")?.clone();
        Ok(String::from_utf8(bytes)?)
    }
}

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| std::io::Error::other("log buffer poisoned"))?
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// One run under both captures. `tracing` caches whether a callsite is enabled
/// for the whole process, so a second test reaching the warning first without
/// a subscriber would silence it here.
///
/// Operators commonly filter at WARN, so the `connection` span that carries
/// the peer must survive that filter, or the warning cannot say who sent the
/// frame.
#[test]
fn stale_frames_are_skipped_counted_and_attributed_to_the_sender() -> TestResult {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || writer.clone())
        .finish();
    let outcome = tracing::subscriber::with_default(subscriber, || {
        metrics::with_local_recorder(&recorder, || {
            current_thread()?.block_on(sync_through_stale_frames())
        })
    })?;

    assert!(
        outcome.injected > 0,
        "the sync sent no frames to inject before"
    );
    assert_eq!(
        undecodable_count(&snapshotter),
        u64::try_from(outcome.injected)?,
        "every stale frame is counted once"
    );

    let text = logs.text()?;
    let warnings: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("skipping undecodable frame"))
        .collect();
    assert_eq!(warnings.len(), outcome.injected, "{text}");
    let span = format!("connection{{peer={}}}", outcome.sender);
    for line in warnings {
        assert!(line.contains(&span), "no sender in: {line}");
        assert!(line.contains(r"schema=SUK\x00"), "no schema in: {line}");
    }
    Ok(())
}
