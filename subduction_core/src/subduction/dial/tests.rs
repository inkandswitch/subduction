use super::*;
use crate::{
    authenticated::{Authenticated, Direction},
    connection::test_utils::{ChannelClosed, ChannelTransport, TokioSpawn, TokioTimeout},
    handler::sync::SyncHandler,
    handshake::rejection::RejectionReason,
    nonce_cache::NonceCache,
    policy::open::OpenPolicy,
    remote_heads::RemoteHeads,
    storage::memory::MemoryStorage,
    subduction::builder::SubductionBuilder,
    test_utils::{ChannelConn, TestEffects, TestNode, make_peer_id, make_signer, spawn_node},
    timestamp::TimestampSeconds,
};
use futures::future::BoxFuture;
use sedimentree_core::{depth::CountLeadingZeroBytes, id::SedimentreeId};
use std::cell::OnceCell;
use testresult::TestResult;

std::thread_local! {
    static ORIGIN: OnceCell<tokio::time::Instant> = const { OnceCell::new() };
}

impl Clock<Sendable> for TokioTimeout {
    fn monotonic() -> Duration {
        ORIGIN.with(|origin| origin.get_or_init(tokio::time::Instant::now).elapsed())
    }

    fn wall_time() -> TimestampSeconds {
        TimestampSeconds::new(42)
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

struct Script {
    open: async_channel::Receiver<Result<ChannelTransport, ChannelClosed>>,
    attempts: async_channel::Sender<()>,
}

impl Dialer<Sendable> for Script {
    type Wire = ChannelTransport;
    type Error = ChannelClosed;

    fn connect(&self) -> BoxFuture<'_, Result<Self::Wire, Self::Error>> {
        Box::pin(async move {
            self.attempts.send(()).await.map_err(|_| ChannelClosed)?;
            self.open.recv().await.map_err(|_| ChannelClosed)?
        })
    }
}

fn script() -> (
    Script,
    async_channel::Sender<Result<ChannelTransport, ChannelClosed>>,
    async_channel::Receiver<()>,
) {
    let (open, rx) = async_channel::unbounded();
    let (log, attempts) = async_channel::unbounded();
    (
        Script {
            open: rx,
            attempts: log,
        },
        open,
        attempts,
    )
}

fn options() -> TestResult<DialOptions> {
    Ok(DialOptions {
        retry: Some(BackoffPolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(60),
            BackoffPolicy::default().healthy_after(),
        )?),
        settle_after: Some(Duration::from_secs(4)),
        ..DialOptions::default()
    })
}

async fn state(dial: &DialHandle, state: DialState) -> TestResult<DialStatus> {
    Ok(tokio::time::timeout(Duration::from_secs(10), async {
        let mut current = dial.status();
        while current.state != state {
            assert_ne!(current.state, DialState::Closed);
            current = dial.changed(current.revision).await;
        }

        current
    })
    .await?)
}

#[tokio::test(start_paused = true)]
async fn startup_counts_before_poll_and_through_backoff_then_retries_in_background() -> TestResult {
    let (local, peer) = spawn_node::<ChannelConn, _>(10, TokioTimeout);
    let (script, open, attempts) = script();
    let dial = local.dial(script, Audience::known(peer), options()?)?;
    assert!(dial.status().blocks_lookup_settlement);
    assert!(
        attempts.is_empty(),
        "spawning the attempt doesn't poll it inline"
    );
    assert_eq!(local.pending_dial_windows(), 1);
    open.try_send(Err(ChannelClosed))?;
    attempts.recv().await?;
    let backoff = state(&dial, DialState::Backoff).await?;
    assert!(backoff.blocks_lookup_settlement);
    assert_eq!(
        backoff.last_failure,
        Some(DialFailure::Open("channel closed".into()))
    );
    tokio::time::advance(Duration::from_secs(4)).await;
    tokio::task::yield_now().await;
    assert_eq!(local.pending_dial_windows(), 0);
    let background = dial.status();
    assert_eq!(background.state, DialState::Backoff);
    assert!(!background.blocks_lookup_settlement);
    tokio::time::advance(Duration::from_secs(60)).await;
    attempts.recv().await?;
    open.try_send(Err(ChannelClosed))?;
    assert!(
        !state(&dial, DialState::Backoff)
            .await?
            .blocks_lookup_settlement
    );
    dial.retry_now();
    attempts.recv().await?;
    assert!(!dial.status().blocks_lookup_settlement);
    dial.close().await;
    assert_eq!(dial.status().state, DialState::Closed);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn peer_disconnect_stops_a_known_dial_in_backoff_but_not_discovery() -> TestResult {
    let (node, peer) = spawn_node::<ChannelConn, _>(16, TokioTimeout);
    let (known, open, _attempts) = script();
    let known = node.dial(known, Audience::known(peer), options()?)?;
    let (discovery, _open, _discovery_attempts) = script();
    let discovery = node.dial(discovery, Audience::discover(b"service"), options()?)?;
    open.try_send(Err(ChannelClosed))?;
    state(&known, DialState::Backoff).await?;
    assert_eq!(node.pending_dial_windows(), 2);
    assert!(node.connected_peer_ids().await.is_empty());
    assert_eq!(node.total_connection_count().await, 0);
    assert!(node.get_connection(&peer).await.is_none());
    assert!(
        !node.disconnect_from_peer(&peer).await?,
        "no live link removed"
    );
    state(&known, DialState::Closed).await?;
    assert!(discovery.status().blocks_lookup_settlement);
    assert_eq!(node.pending_dial_windows(), 1);
    discovery.close().await;
    assert_eq!(node.pending_dial_windows(), 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn shutdown_rejects_new_dials_and_joins_admitted_supervisors() -> TestResult {
    use crate::{
        connection::test_utils::TokioSpawn, policy::open::OpenPolicy,
        storage::memory::MemoryStorage, subduction::builder::SubductionBuilder,
        test_utils::make_signer,
    };

    let (node, _handler, listener, _manager) = SubductionBuilder::new()
        .signer(make_signer(15))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(TokioTimeout)
        .build::<Sendable, ChannelConn>();
    let audience = Audience::discover(b"offline");
    let (opener, _open, attempts) = script();
    let handle = node.dial(opener, audience, options()?)?;
    node.shutdown();
    let (late, _, _) = script();
    assert!(matches!(
        node.dial(late, audience, options()?),
        Err(DialError::Closed)
    ));
    // The supervisor hasn't been polled. It must finish before the listener exits.
    let mut listener = Box::pin(listener);
    assert!(futures::poll!(&mut listener).is_pending());
    listener.await?;
    assert_eq!(handle.status().state, DialState::Closed);
    assert!(!handle.status().blocks_lookup_settlement);
    assert!(attempts.is_empty(), "no opener should run after shutdown");
    Ok(())
}

async fn provide_wire(
    open: &async_channel::Sender<Result<ChannelTransport, ChannelClosed>>,
    remote: &TestNode<ChannelConn, TokioTimeout>,
    remote_peer: PeerId,
    local_peer: PeerId,
    discovery: Option<Audience>,
) -> TestResult<ChannelTransport> {
    let (outbound, inbound) = ChannelTransport::pair();
    open.try_send(Ok(outbound.clone()))?;
    let (accepted, ()) = handshake::respond::<Sendable, _, _, _, _>(
        WireHandshake(inbound),
        |WireHandshake(wire), _| (MessageTransport::new(wire), ()),
        remote.signer(),
        &NonceCache::default(),
        remote_peer,
        discovery,
        TokioTimeout::wall_time(),
        Duration::from_secs(1),
    )
    .await?;
    assert_eq!(accepted.peer_id(), local_peer);
    remote.add_connection(accepted).await?;
    Ok(outbound)
}

async fn lose_wire(
    local: &TestNode<ChannelConn, TokioTimeout>,
    peer: PeerId,
    wire: &ChannelTransport,
) -> TestResult {
    let conn = local
        .links
        .view()
        .routes(&[peer])
        .await
        .into_iter()
        .find(|conn| conn.inner().inner() == wire)
        .ok_or("wire not registered")?;
    assert!(local.remove_connection(&conn).await.is_some());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn recovery_guard_is_atomic_with_removal_and_flapping_does_not_renew_it() -> TestResult {
    let (local, local_peer) = spawn_node::<ChannelConn, _>(11, TokioTimeout);
    let (remote, remote_peer) = spawn_node::<ChannelConn, _>(12, TokioTimeout);
    let (script, open, attempts) = script();
    let dial = local.dial(script, Audience::known(remote_peer), options()?)?;
    let original = provide_wire(&open, &remote, remote_peer, local_peer, None).await?;
    attempts.recv().await?;
    state(&dial, DialState::Connected).await?;
    lose_wire(&local, remote_peer, &original).await?;
    assert!(
        dial.status().blocks_lookup_settlement,
        "recovery is visible at removal, not the next supervisor poll"
    );
    assert_eq!(local.pending_dial_windows(), 1);
    state(&dial, DialState::Backoff).await?;
    tokio::time::advance(Duration::from_secs(3)).await;
    dial.retry_now();
    attempts.recv().await?;
    let replacement = provide_wire(&open, &remote, remote_peer, local_peer, None).await?;
    assert!(
        !state(&dial, DialState::Connected)
            .await?
            .blocks_lookup_settlement
    );
    lose_wire(&local, remote_peer, &replacement).await?;
    assert!(dial.status().blocks_lookup_settlement);
    assert_eq!(local.pending_dial_windows(), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(local.pending_dial_windows(), 0);
    assert!(!dial.status().blocks_lookup_settlement);
    local.shutdown();
    dial.close().await;
    assert_eq!(dial.status().state, DialState::Closed);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn dialer_returning_a_registered_wire_stops_before_handshake() -> TestResult {
    let (local, local_peer) = spawn_node::<ChannelConn, _>(13, TokioTimeout);
    let (remote, remote_peer) = spawn_node::<ChannelConn, _>(14, TokioTimeout);
    let (first, open, attempts) = script();
    let first = local.dial(first, Audience::known(remote_peer), options()?)?;
    let wire = provide_wire(&open, &remote, remote_peer, local_peer, None).await?;
    attempts.recv().await?;
    state(&first, DialState::Connected).await?;

    let (second, reused, _attempts) = script();
    let second = local.dial(second, Audience::known(remote_peer), options()?)?;
    let started = tokio::time::Instant::now();
    reused.try_send(Ok(wire.clone()))?;
    let closed = state(&second, DialState::Closed).await?;
    assert_eq!(closed.last_failure, Some(DialFailure::AlreadyRegistered));
    assert!(
        started.elapsed() < options()?.attempt_timeout,
        "no handshake waits on the live link's reader"
    );

    assert_eq!(first.status().state, DialState::Connected);
    let routes = local.links.view().routes(&[remote_peer]).await;
    assert_eq!(routes.len(), 1);
    assert!(
        routes.iter().any(|conn| conn.inner().inner() == &wire),
        "the existing link keeps its wire"
    );
    local.shutdown();
    first.close().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn discovery_pins_its_first_peer_until_disconnected() -> TestResult {
    let (local, local_peer) = spawn_node::<ChannelConn, _>(17, TokioTimeout);
    let (remote, remote_peer) = spawn_node::<ChannelConn, _>(18, TokioTimeout);
    let service = Audience::discover(b"service");
    let (script, open, attempts) = script();
    let dial = local.dial(script, service, options()?)?;
    let first = provide_wire(&open, &remote, remote_peer, local_peer, Some(service)).await?;
    attempts.recv().await?;
    state(&dial, DialState::Connected).await?;

    lose_wire(&local, remote_peer, &first).await?;
    state(&dial, DialState::Backoff).await?;
    dial.retry_now();
    attempts.recv().await?;
    // Without the service name, the remote accepts only a challenge to its own key.
    provide_wire(&open, &remote, remote_peer, local_peer, None).await?;
    state(&dial, DialState::Connected).await?;

    assert!(local.disconnect_from_peer(&remote_peer).await?);
    state(&dial, DialState::Closed).await?;
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert!(
        attempts.is_empty(),
        "an explicit disconnect does not redial"
    );
    assert_eq!(local.pending_dial_windows(), 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn clock_drift_rejection_is_retried() -> TestResult {
    let (local, local_peer) = spawn_node::<ChannelConn, _>(19, TokioTimeout);
    let (remote, remote_peer) = spawn_node::<ChannelConn, _>(20, TokioTimeout);
    let (script, open, attempts) = script();
    let dial = local.dial(script, Audience::known(remote_peer), options()?)?;
    let (outbound, inbound) = ChannelTransport::pair();
    open.try_send(Ok(outbound))?;
    let skewed = handshake::respond::<Sendable, _, _, _, _>(
        WireHandshake(inbound),
        |WireHandshake(wire), _| (MessageTransport::new(wire), ()),
        remote.signer(),
        &NonceCache::default(),
        remote_peer,
        None,
        TimestampSeconds::new(42 + 3600),
        Duration::from_secs(60),
    )
    .await;
    assert!(skewed.is_err(), "the skewed responder rejects");
    attempts.recv().await?;
    let backoff = state(&dial, DialState::Backoff).await?;
    assert!(matches!(
        backoff.last_failure,
        Some(DialFailure::Handshake(AuthenticateError::Rejected {
            reason: RejectionReason::ClockDrift,
            ..
        }))
    ));

    dial.retry_now();
    attempts.recv().await?;
    provide_wire(&open, &remote, remote_peer, local_peer, None).await?;
    state(&dial, DialState::Connected).await?;
    local.shutdown();
    dial.close().await;
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("refused for good")]
struct Refused;

/// Fails every open with an error that another attempt cannot fix.
struct Refusing;

impl Dialer<Sendable> for Refusing {
    type Wire = ChannelTransport;
    type Error = Refused;

    fn connect(&self) -> BoxFuture<'_, Result<Self::Wire, Self::Error>> {
        Box::pin(async { Err(Refused) })
    }

    fn is_retryable(_error: &Refused) -> bool {
        false
    }
}

#[tokio::test(start_paused = true)]
async fn non_retryable_open_error_closes_a_retrying_dial() -> TestResult {
    let (local, _) = spawn_node::<ChannelConn, _>(21, TokioTimeout);
    let dial = local.dial(Refusing, Audience::known(make_peer_id(22)), options()?)?;
    let closed = state(&dial, DialState::Closed).await?;
    assert_eq!(
        closed.last_failure,
        Some(DialFailure::Open("refused for good".into()))
    );
    assert_eq!(local.pending_dial_windows(), 0);
    Ok(())
}

type Inner = SyncHandler<Sendable, TestEffects<TokioTimeout>, ChannelConn, CountLeadingZeroBytes>;
type StallingNode =
    Arc<Subduction<'static, Sendable, TestEffects<TokioTimeout>, ChannelConn, Stall>>;

const ONBOARDING: Duration = Duration::from_secs(60);

/// Which handler hook never finishes in time.
#[derive(Clone, Copy)]
enum Hook {
    /// `on_peer_connect` never returns.
    PeerConnect,
    /// `on_connection_ready` outlasts the attempt timeout.
    ConnectionReady,
}

/// Delegates to the sync handler, stalling one hook.
struct Stall {
    inner: Arc<Inner>,
    hook: Hook,
}

impl Handler<Sendable, ChannelConn> for Stall {
    type Message = SyncMessage;
    type HandlerError = <Inner as Handler<Sendable, ChannelConn>>::HandlerError;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<ChannelConn, Sendable>,
        message: Self::Message,
    ) -> BoxFuture<'a, Result<(), Self::HandlerError>> {
        self.inner.handle(conn, message)
    }

    fn on_peer_connect(&self, peer: PeerId) -> BoxFuture<'_, ()> {
        match self.hook {
            Hook::PeerConnect => Box::pin(std::future::pending()),
            Hook::ConnectionReady => self.inner.on_peer_connect(peer),
        }
    }

    fn on_connection_ready(&self, peer: PeerId) -> Option<BoxFuture<'_, ()>> {
        match self.hook {
            Hook::PeerConnect => self.inner.on_connection_ready(peer),
            Hook::ConnectionReady => Some(Box::pin(tokio::time::sleep(ONBOARDING))),
        }
    }

    fn on_peer_disconnect(&self, peer: PeerId) -> BoxFuture<'_, ()> {
        self.inner.on_peer_disconnect(peer)
    }
}

impl RemoteHeadsNotifier<Sendable> for Stall {
    fn notify_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> BoxFuture<'_, ()> {
        self.inner.notify_remote_heads(id, peer, heads)
    }
}

fn stalling_node(seed: u8, hook: Hook) -> (StallingNode, PeerId) {
    let (node, listener, manager, ()) = SubductionBuilder::new()
        .signer(make_signer(seed))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(TokioTimeout)
        .build_composed::<Sendable, ChannelConn, Stall, ()>(|inner| {
            (Arc::new(Stall { inner, hook }), ())
        });
    tokio::spawn(listener);
    tokio::spawn(manager);
    (node, make_peer_id(seed))
}

#[tokio::test(start_paused = true)]
async fn slow_onboarding_does_not_roll_back_a_confirmed_dial() -> TestResult {
    let (local, local_peer) = stalling_node(15, Hook::ConnectionReady);
    let (remote, remote_peer) = spawn_node::<ChannelConn, _>(16, TokioTimeout);
    let (script, open, attempts) = script();
    let dial = local.dial(script, Audience::known(remote_peer), options()?)?;
    provide_wire(&open, &remote, remote_peer, local_peer, None).await?;
    attempts.recv().await?;
    state(&dial, DialState::Connected).await?;

    tokio::time::advance(ONBOARDING + options()?.attempt_timeout).await;
    tokio::task::yield_now().await;
    assert_eq!(dial.status().state, DialState::Connected);
    assert_eq!(local.links.view().routes(&[remote_peer]).await.len(), 1);
    assert!(attempts.is_empty(), "no redial after onboarding");
    local.shutdown();
    dial.close().await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelled_add_connection_does_not_leave_an_unread_link() -> TestResult {
    let (local, _) = stalling_node(23, Hook::PeerConnect);
    let peer = make_peer_id(24);
    let (wire, _remote) = ChannelTransport::pair();
    let conn = Authenticated::new_for_test(MessageTransport::new(wire), peer, Direction::Accepted);
    let adding = tokio::time::timeout(Duration::from_secs(1), local.add_connection(conn)).await;
    assert!(
        adding.is_err(),
        "the caller gave up while on_peer_connect was pending"
    );

    tokio::time::timeout(Duration::from_secs(10), async {
        // Sleeping, not yielding, lets the paused clock reach the timeout.
        while local.connection_count(&peer).await > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await?;
    assert!(local.connected_peer_ids().await.is_empty());
    Ok(())
}
