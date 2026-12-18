//! Driving the periodic event cache on a tokio runtime.
//!
//! A relay answers every keyhive round from its event cache, so a grant it
//! ingests reaches the grantee only after the cache is rebuilt. Rebuilding on
//! a fixed tick alone makes every grant wait for that tick. [`refresh_loop`]
//! also rebuilds as soon as [`RefreshOnIngest`] reports that a frame changed
//! keyhive:
//!
//! ```text
//!   frame ingested ─▶ RefreshOnIngest ─▶ wake ─┐
//!   tick (fallback) ───────────────────────────┴─▶ refresh_loop
//!                                                    │
//!                                                    ▼
//!                                                  rebuild_cache, if keyhive
//!                                                  changed, then changed_peers
//!                                                  (tokio blocking pool)
//!                                                    │
//!                                                    ▼
//!                                                  a task per peer whose pair
//!                                                  digest differs from the last
//!                                                  one recorded, each starting
//!                                                  a round (opening SyncCheck)
//! ```
//!
//! Wakeups that arrive during a pass collapse into one more pass, and the
//! pause after a pass is at least as long as the pass took, so a stream of
//! ingests costs at most about half of one core. Starting rounds from this
//! side lets a peer that only answers rounds catch up as soon as there is
//! something new for it, instead of on its own next tick. Comparing digests
//! on every pass, not only after a rebuild, retries a peer whose round did
//! not get through.

use alloc::{collections::BTreeSet, sync::Arc};
use core::{pin::pin, time::Duration};
use std::sync::{Mutex, PoisonError};

use dupe::Dupe;
use future_form::Sendable;
use futures::future::{Either, select};
use subduction_core::peer::id::PeerId;
use tokio::{
    runtime::Handle,
    sync::{Notify, Semaphore},
    task,
    time::{self, Instant},
};

use crate::{
    CacheVersion, Candidates, KeyhiveAccess, KeyhivePeerId, KeyhiveProtocol, MessageOutcome,
    connection::KeyhiveConnection, handler::OutcomeObserver, message::PairDigest,
    storage::KeyhiveStorage,
};

/// How long a round started by the loop may take to start, as long as
/// its first frame waits for room in the peer's outbound queue.
const ROUND_START_TIMEOUT: Duration = Duration::from_secs(10);

/// How many rounds the loop lets start at once. Starting one computes and
/// hashes the peer's pair on an async worker, so a change that touches
/// thousands of peers must not start them all together.
const MAX_STARTING_ROUNDS: usize = 32;

/// Wakes [`refresh_loop`] when a keyhive frame changes keyhive.
///
/// Pass it as the [`KeyhiveHandler`](crate::handler::KeyhiveHandler)'s
/// observer, and a clone of it to [`refresh_loop`].
#[derive(Debug, Clone, Default)]
pub struct RefreshOnIngest(Arc<Notify>);

impl RefreshOnIngest {
    /// A trigger no frame has woken yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask for a rebuild, as an ingest does.
    pub fn wake(&self) {
        // One stored permit at most: wakes during a rebuild become one more.
        self.0.notify_one();
    }

    /// Wait for the next wake, or return at once for one that came while
    /// nobody waited.
    pub async fn woken(&self) {
        self.0.notified().await;
    }
}

impl OutcomeObserver for RefreshOnIngest {
    fn on_outcome(&self, _peer: PeerId, outcome: MessageOutcome) {
        if outcome.ingested {
            self.wake();
        }
    }
}

/// When [`refresh_loop`] rebuilds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshSchedule {
    period: Duration,
    min_gap: Duration,
}

impl RefreshSchedule {
    /// Rebuild at least every `period`, and when woken, but never sooner
    /// after the previous rebuild ended than `min_gap` or that rebuild's own
    /// duration, whichever is longer. `None` if `period` is zero.
    #[must_use]
    pub const fn new(period: Duration, min_gap: Duration) -> Option<Self> {
        if period.is_zero() {
            None
        } else {
            Some(Self { period, min_gap })
        }
    }

    /// The longest the cache goes without a rebuild.
    #[must_use]
    pub const fn period(&self) -> Duration {
        self.period
    }

    /// The shortest pause between the end of one rebuild and the start of
    /// the next, however quick the rebuild was.
    #[must_use]
    pub const fn min_gap(&self) -> Duration {
        self.min_gap
    }
}

/// Rebuild `protocol`'s event cache if keyhive changed, and start a round
/// with each peer whose pair digest differs from the one last recorded,
/// whenever `trigger` is woken and at least every period, as `schedule`
/// says. Runs until dropped. A period too long to add to the current
/// `Instant` means the loop runs only when woken.
///
/// A rebuild is CPU-bound and never yields, so it runs on tokio's blocking
/// pool: on a worker it would hold up every task scheduled there for its
/// whole duration, which on a one- or two-core server is most of them.
///
/// Each round starts in its own task, so a peer whose connection does not
/// take the frame delays only its own round. A peer whose round is still
/// starting is skipped until it has started or timed out.
///
/// # Panics
///
/// Panics if not called from within a tokio runtime.
pub async fn refresh_loop<
    K: KeyhiveAccess<Sendable> + Dupe + Send + Sync + 'static,
    Conn: KeyhiveConnection<Sendable, SendError: 'static> + Send + Sync + 'static,
    Store: KeyhiveStorage<Sendable> + Send + Sync + 'static,
>(
    protocol: Arc<KeyhiveProtocol<K, Conn, Store, Sendable>>,
    schedule: RefreshSchedule,
    trigger: RefreshOnIngest,
) {
    let runtime = Handle::current();
    let rounds = Rounds::new();
    let mut compared: Option<CacheVersion> = None;
    let mut tick = time::interval_at(first_tick(schedule.period), schedule.period);
    // A rebuild longer than the period must not be followed by a burst of
    // catch-up rebuilds.
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        let _: Either<_, _> = select(pin!(tick.tick()), pin!(trigger.woken())).await;
        let started = Instant::now();
        let (version, changed) = rebuild_and_compare(&protocol, &runtime, compared).await;
        let took = started.elapsed();
        compared = version.or(compared);
        rounds.start(&protocol, changed);

        // Wakes meanwhile collapse into the one stored permit.
        time::sleep(took.max(schedule.min_gap)).await;
    }
}

/// The rounds the loop has started: at most one starting per peer, and at
/// most [`MAX_STARTING_ROUNDS`] starting at once.
#[derive(Debug)]
struct Rounds {
    starting: Arc<Mutex<BTreeSet<KeyhivePeerId>>>,
    permits: Arc<Semaphore>,
}

impl Rounds {
    fn new() -> Self {
        Self {
            starting: Arc::default(),
            permits: Arc::new(Semaphore::new(MAX_STARTING_ROUNDS)),
        }
    }

    /// Start a round, each in its own task, with every changed peer whose
    /// previous round is not still starting.
    fn start<
        K: KeyhiveAccess<Sendable> + Dupe + Send + Sync + 'static,
        Conn: KeyhiveConnection<Sendable, SendError: 'static> + Send + Sync + 'static,
        Store: KeyhiveStorage<Sendable> + Send + Sync + 'static,
    >(
        &self,
        protocol: &Arc<KeyhiveProtocol<K, Conn, Store, Sendable>>,
        changed: Vec<(KeyhivePeerId, PairDigest)>,
    ) {
        for (peer, digest) in changed {
            let Some(guard) = self.claim(&peer) else {
                continue;
            };

            let (protocol, permits) = (Arc::clone(protocol), Arc::clone(&self.permits));
            tokio::spawn(start_round(protocol, permits, peer, digest, guard));
        }
    }

    /// Mark `peer`'s round as starting, unless one already is.
    fn claim(&self, peer: &KeyhivePeerId) -> Option<StartingGuard> {
        let claimed = self
            .starting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(peer.clone());

        claimed.then(|| StartingGuard {
            starting: Arc::clone(&self.starting),
            peer: peer.clone(),
        })
    }
}

/// Unmarks its peer's round as starting when dropped.
#[derive(Debug)]
struct StartingGuard {
    starting: Arc<Mutex<BTreeSet<KeyhivePeerId>>>,
    peer: KeyhivePeerId,
}

impl Drop for StartingGuard {
    fn drop(&mut self) {
        self.starting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.peer);
    }
}

/// When the first tick comes: one period from now, or as far off as an
/// `Instant` goes for a period too long to add.
fn first_tick(period: Duration) -> Instant {
    const FAR_FUTURE: Duration = Duration::from_secs(60 * 60 * 24 * 365 * 30);

    let now = Instant::now();
    now.checked_add(period)
        .or_else(|| now.checked_add(FAR_FUTURE))
        .unwrap_or(now)
}

/// Rebuild the cache if keyhive changed, then list the peers whose pair
/// digest differs from the one last recorded, all on the blocking pool.
/// Returns the cache version compared against, unless the task failed.
///
/// Every connected peer is compared when the cache changed since
/// `compared`, whoever rebuilt it; otherwise only the peers owed a round
/// (just added, or whose last round has not been seen to land), so an idle
/// pass hashes nothing.
async fn rebuild_and_compare<
    K: KeyhiveAccess<Sendable> + Dupe + Send + Sync + 'static,
    Conn: KeyhiveConnection<Sendable, SendError: 'static> + Send + Sync + 'static,
    Store: KeyhiveStorage<Sendable> + Send + Sync + 'static,
>(
    protocol: &Arc<KeyhiveProtocol<K, Conn, Store, Sendable>>,
    runtime: &Handle,
    compared: Option<CacheVersion>,
) -> (Option<CacheVersion>, Vec<(KeyhivePeerId, PairDigest)>) {
    let (protocol, runtime) = (Arc::clone(protocol), runtime.clone());
    task::spawn_blocking(move || {
        runtime.block_on(async {
            if let Err(error) = protocol.rebuild_cache().await {
                tracing::warn!(%error, "keyhive cache refresh failed");
            }

            let version = protocol.cache_version().await;
            let candidates = if compared == Some(version) {
                Candidates::Owed
            } else {
                Candidates::All
            };

            (Some(version), protocol.changed_peers(candidates).await)
        })
    })
    .await
    .unwrap_or_else(|error| {
        tracing::warn!(%error, "keyhive cache refresh task failed");
        (None, Vec::new())
    })
}

async fn start_round<
    K: KeyhiveAccess<Sendable> + Dupe + Send + Sync + 'static,
    Conn: KeyhiveConnection<Sendable, SendError: 'static> + Send + Sync + 'static,
    Store: KeyhiveStorage<Sendable> + Send + Sync + 'static,
>(
    protocol: Arc<KeyhiveProtocol<K, Conn, Store, Sendable>>,
    permits: Arc<Semaphore>,
    peer: KeyhivePeerId,
    digest: PairDigest,
    _starting: StartingGuard,
) {
    let Ok(_permit) = permits.acquire_owned().await else {
        return;
    };

    match time::timeout(
        ROUND_START_TIMEOUT,
        protocol.sync_changed_peer(&peer, digest),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::debug!(%peer, %error, "keyhive round started by the refresh loop failed");
        }
        Err(_elapsed) => {
            tracing::debug!(%peer, "keyhive round started by the refresh loop timed out");
        }
    }
}

#[cfg(all(test, feature = "test-utils"))]
#[allow(clippy::expect_used)]
mod tests {
    use alloc::vec;

    use futures::FutureExt as _;
    use keyline::power::Power;

    use super::*;
    use crate::{
        MemoryKeyhiveStorage,
        runtime::{SendableRuntimeKeyhive, init_sendable_keyhive},
        signed_message::SignedMessage,
        test_utils::ChannelSendError,
    };

    type Protocol =
        KeyhiveProtocol<SendableRuntimeKeyhive, TestConn, MemoryKeyhiveStorage, Sendable>;

    /// A connection that delivers to a channel, or never takes a frame.
    #[derive(Clone)]
    enum TestConn {
        Open(KeyhivePeerId, async_channel::Sender<SignedMessage>),
        Stuck(KeyhivePeerId),
    }

    impl KeyhiveConnection<Sendable> for TestConn {
        type SendError = ChannelSendError;

        fn peer_id(&self) -> KeyhivePeerId {
            match self {
                Self::Open(peer, _) | Self::Stuck(peer) => peer.clone(),
            }
        }

        fn send(
            &self,
            message: SignedMessage,
        ) -> futures::future::BoxFuture<'_, Result<(), ChannelSendError>> {
            match self {
                Self::Open(_, tx) => {
                    let tx = tx.clone();
                    async move { tx.send(message).await.map_err(|_| ChannelSendError) }.boxed()
                }
                Self::Stuck(_) => futures::future::pending().boxed(),
            }
        }
    }

    async fn keyhive(seed: u8) -> (SendableRuntimeKeyhive, KeyhivePeerId, Vec<u8>) {
        let signer: keyhive_crypto::signer::memory::MemorySigner =
            ed25519_dalek::SigningKey::from_bytes(&[seed; 32]).into();
        let (keyhive, peer, card) = init_sendable_keyhive(signer).await.expect("keyhive");
        (keyhive, peer, card.to_bytes())
    }

    /// A relay whose Keyhive knows Bob and Carol, connected to Bob over a
    /// channel and to Carol over a connection that never takes a frame.
    async fn relay_with_a_stuck_peer() -> (
        Arc<Protocol>,
        SendableRuntimeKeyhive,
        KeyhivePeerId,
        async_channel::Receiver<SignedMessage>,
    ) {
        let (relay, relay_id, relay_card) = keyhive(1).await;
        let (bob, bob_id, _) = keyhive(2).await;
        let (carol, carol_id, _) = keyhive(3).await;
        for other in [&bob, &carol] {
            let card = other.generate_contact_card().await.expect("card");
            relay
                .receive_contact_card(&card)
                .await
                .expect("receive card");
        }

        let protocol = Arc::new(Protocol::new(
            Arc::new(async_lock::Mutex::new(relay.dupe())),
            MemoryKeyhiveStorage::new(),
            relay_id,
            relay_card,
        ));
        let (to_bob, bob_inbox) = async_channel::unbounded();
        protocol
            .add_peer(bob_id.clone(), TestConn::Open(bob_id.clone(), to_bob))
            .await;
        protocol
            .add_peer(carol_id.clone(), TestConn::Stuck(carol_id.clone()))
            .await;
        // The loop only starts rounds with peers that speak Keyhive.
        protocol.mark_speaking(&bob_id).await;
        protocol.mark_speaking(&carol_id).await;
        (protocol, relay, bob_id, bob_inbox)
    }

    async fn a_frame_arrives(inbox: &async_channel::Receiver<SignedMessage>) -> bool {
        let arrived = time::timeout(Duration::from_secs(5), inbox.recv())
            .await
            .is_ok_and(|frame| frame.is_ok());
        while inbox.try_recv().is_ok() {}
        arrived
    }

    const fn schedule(period: Duration) -> RefreshSchedule {
        RefreshSchedule::new(period, Duration::from_millis(10)).expect("non-zero period")
    }

    #[test]
    fn a_zero_period_is_refused() {
        assert_eq!(RefreshSchedule::new(Duration::ZERO, Duration::ZERO), None);
    }

    /// A peer whose connection never takes a frame does not hold up the
    /// loop: later changes still reach the other peers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stuck_peer_does_not_hold_up_the_others() {
        let (protocol, relay, bob_id, bob_inbox) = relay_with_a_stuck_peer().await;
        let trigger = RefreshOnIngest::new();
        let refresh = tokio::spawn(refresh_loop(
            Arc::clone(&protocol),
            schedule(Duration::from_secs(3600)),
            trigger.clone(),
        ));

        trigger.wake();
        assert!(a_frame_arrives(&bob_inbox).await, "first round reaches bob");

        let group = relay.generate_group(vec![]).await.expect("group");
        relay
            .add_member(bob_id.to_identifier().expect("bob"), group, Power::Read)
            .await
            .expect("add bob");
        trigger.wake();
        assert!(
            a_frame_arrives(&bob_inbox).await,
            "a later change still reaches bob"
        );
        refresh.abort();
    }

    /// A change another caller already rebuilt into the cache still gets
    /// its round: the loop compares digests whether or not it rebuilt.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_change_someone_else_rebuilt_still_gets_its_round() {
        let (protocol, relay, bob_id, bob_inbox) = relay_with_a_stuck_peer().await;
        let trigger = RefreshOnIngest::new();
        let refresh = tokio::spawn(refresh_loop(
            Arc::clone(&protocol),
            schedule(Duration::from_secs(3600)),
            trigger.clone(),
        ));
        trigger.wake();
        assert!(a_frame_arrives(&bob_inbox).await, "first round");

        let group = relay.generate_group(vec![]).await.expect("group");
        relay
            .add_member(bob_id.to_identifier().expect("bob"), group, Power::Read)
            .await
            .expect("add bob");
        protocol
            .refresh_cache()
            .await
            .expect("someone else rebuilds");
        trigger.wake();
        assert!(a_frame_arrives(&bob_inbox).await, "bob still gets a round");
        refresh.abort();
    }

    /// A peer whose round failed gets one on a later pass with nothing new
    /// in keyhive, once it has a connection that takes frames.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_round_is_retried_without_a_new_change() {
        let (protocol, _relay, bob_id, _old_inbox) = relay_with_a_stuck_peer().await;
        let (closed, closed_inbox) = async_channel::unbounded();
        drop(closed_inbox);
        protocol
            .add_peer(bob_id.clone(), TestConn::Open(bob_id.clone(), closed))
            .await;
        let trigger = RefreshOnIngest::new();
        let refresh = tokio::spawn(refresh_loop(
            Arc::clone(&protocol),
            schedule(Duration::from_millis(100)),
            trigger.clone(),
        ));
        trigger.wake();
        time::sleep(Duration::from_millis(300)).await;

        let (open, bob_inbox) = async_channel::unbounded();
        protocol
            .add_peer(bob_id.clone(), TestConn::Open(bob_id, open))
            .await;
        assert!(a_frame_arrives(&bob_inbox).await, "the tick retries bob");
        refresh.abort();
    }

    /// A period too long to add to an `Instant` doesn't panic: the loop
    /// runs when woken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_endless_period_runs_only_when_woken() {
        let (protocol, _relay, _bob_id, bob_inbox) = relay_with_a_stuck_peer().await;
        let trigger = RefreshOnIngest::new();
        let refresh = tokio::spawn(refresh_loop(
            Arc::clone(&protocol),
            schedule(Duration::MAX),
            trigger.clone(),
        ));
        trigger.wake();
        assert!(a_frame_arrives(&bob_inbox).await, "a wake still rebuilds");
        assert!(!refresh.is_finished(), "the loop is still running");
        refresh.abort();
    }

    /// The loop rebuilds when woken, not at startup and not before its
    /// period.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rebuilds_wait_for_a_wake_or_the_period() {
        let (protocol, _relay, _bob_id, bob_inbox) = relay_with_a_stuck_peer().await;
        let trigger = RefreshOnIngest::new();
        let refresh = tokio::spawn(refresh_loop(
            Arc::clone(&protocol),
            schedule(Duration::from_secs(3600)),
            trigger.clone(),
        ));

        time::sleep(Duration::from_millis(300)).await;
        assert!(bob_inbox.is_empty(), "no rebuild at startup");

        trigger.wake();
        assert!(a_frame_arrives(&bob_inbox).await, "a wake rebuilds");
        refresh.abort();
    }

    /// Without a wake, the period alone rebuilds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_period_rebuilds_without_a_wake() {
        let (protocol, _relay, _bob_id, bob_inbox) = relay_with_a_stuck_peer().await;
        let refresh = tokio::spawn(refresh_loop(
            Arc::clone(&protocol),
            schedule(Duration::from_millis(200)),
            RefreshOnIngest::new(),
        ));

        assert!(a_frame_arrives(&bob_inbox).await, "the tick rebuilds");
        refresh.abort();
    }
}
