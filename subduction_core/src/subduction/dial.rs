//! Node-owned outbound transports and their lookup settlement windows.

use super::{
    ListenError, ManagedCall, ManagedConnection, RemoteHeadsNotifier, Subduction, SyncMessage,
    error::AddConnectionError,
    links::Link,
    startup::{SettlementWindow, Startup},
};
use crate::{
    clock::Clock,
    connection::{Connection, backoff::exponential_delay},
    effects::{Effects, LocalEffects, SendableEffects},
    handler::Handler,
    handshake::{self, AuthenticateError, Handshake, audience::Audience},
    peer::id::PeerId,
    transport::{Transport, message::MessageTransport},
};
use alloc::{
    string::{String, ToString},
    sync::{Arc, Weak},
    vec::Vec,
};
use core::{fmt::Debug, pin::pin, time::Duration};
use event_listener::Event;
use future_form::{FutureForm, Local, Sendable, future_form};
use futures::future::{FutureExt, select};
use sedimentree_core::depth::DepthMetric;
use spin::Mutex;
use subduction_crypto::{entropy::EntropySource, nonce::Nonce};

/// An opener for one outbound attempt. Dropping the attempt future cancels it;
/// the opener must clean up any resources it has not handed to the node.
pub trait Dialer<F: FutureForm> {
    /// A newly opened wire, which the node authenticates before registering.
    ///
    /// Two wires must be equal only if they are the same connection. The link
    /// registry deduplicates by equality, so a wire that compares by value
    /// (such as address and peer) would make a second socket to the same
    /// endpoint look like the existing link. A dial whose dialer returns an
    /// already registered wire stops.
    type Wire: Transport<F>;
    /// Failure to open the wire.
    type Error: core::error::Error;

    /// Open a wire, without authenticating or retrying it.
    fn connect(&self) -> F::Future<'_, Result<Self::Wire, Self::Error>>;

    /// Whether a dial with backoff should try again after `error`. A `false`
    /// closes the dial, for errors that another attempt cannot fix.
    fn is_retryable(_error: &Self::Error) -> bool {
        true
    }
}

/// Exponential retry with jitter (between half and all of each nominal delay).
///
/// ```
/// # use core::time::Duration;
/// # use subduction_core::subduction::dial::{BackoffPolicy, InvalidBackoff};
/// let policy = BackoffPolicy::new(
///     Duration::from_millis(500),
///     Duration::from_secs(60),
///     Duration::from_secs(10),
/// )?;
/// assert_eq!(policy.max_delay(), Duration::from_secs(60));
///
/// assert_eq!(
///     BackoffPolicy::new(Duration::ZERO, Duration::from_secs(1), Duration::from_secs(1)),
///     Err(InvalidBackoff::ZeroInitialDelay),
/// );
/// # Ok::<(), InvalidBackoff>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPolicy {
    initial_delay: Duration,
    max_delay: Duration,
    healthy_after: Duration,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(30),
            healthy_after: Duration::from_secs(5),
        }
    }
}

impl BackoffPolicy {
    /// A policy that waits `initial_delay` before the first retry, doubling up
    /// to `max_delay`. A wire that survives `healthy_after` resets backoff and
    /// renews the recovery budget.
    ///
    /// The recovery window is bounded only against links that drop before
    /// `healthy_after`; a zero `healthy_after` counts every link as healthy.
    ///
    /// # Errors
    /// `initial_delay` must be positive and `max_delay` at least `initial_delay`.
    pub const fn new(
        initial_delay: Duration,
        max_delay: Duration,
        healthy_after: Duration,
    ) -> Result<Self, InvalidBackoff> {
        if initial_delay.is_zero() {
            return Err(InvalidBackoff::ZeroInitialDelay);
        }

        if max_delay.as_nanos() < initial_delay.as_nanos() {
            return Err(InvalidBackoff::MaxBelowInitial {
                initial_delay,
                max_delay,
            });
        }

        Ok(Self {
            initial_delay,
            max_delay,
            healthy_after,
        })
    }

    /// Nominal delay before the first retry.
    #[must_use]
    pub const fn initial_delay(&self) -> Duration {
        self.initial_delay
    }

    /// Maximum nominal delay.
    #[must_use]
    pub const fn max_delay(&self) -> Duration {
        self.max_delay
    }

    /// Time a registered wire must survive to reset backoff and renew the recovery budget.
    #[must_use]
    pub const fn healthy_after(&self) -> Duration {
        self.healthy_after
    }

    /// The delay before retry `failures`, scaled by `jitter` (a uniform sample).
    fn delay(self, failures: u32, jitter: u16) -> Duration {
        let sample = f64::from(jitter) / f64::from(u16::MAX);
        exponential_delay(
            self.initial_delay,
            self.max_delay,
            failures,
            0.5 + sample * 0.5,
        )
        .max(Duration::from_nanos(1))
    }
}

/// Node policy for one logical dial.
#[derive(Debug, Clone, Copy)]
pub struct DialOptions {
    /// Automatic retry policy. Omit to make a single attempt.
    pub retry: Option<BackoffPolicy>,
    /// Deadline for opening, authenticating, and registering one wire. Must be positive.
    pub attempt_timeout: Duration,
    /// Maximum time this dial can block settlement at startup or in a recovery window.
    /// `None` never blocks. Expiry does not stop retries.
    pub settle_after: Option<Duration>,
}

impl Default for DialOptions {
    fn default() -> Self {
        Self {
            retry: None,
            attempt_timeout: Duration::from_secs(10),
            settle_after: None,
        }
    }
}

/// The current state of the logical connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DialState {
    /// Waiting for or running the initial/new physical attempt.
    Connecting,
    /// An authenticated physical connection is registered.
    Connected,
    /// Waiting to retry.
    Backoff,
    /// No further attempts will be made.
    Closed,
}

/// An observable dial snapshot. Revisions allow observers to wait without races.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DialStatus {
    /// Snapshot revision.
    pub revision: u64,
    /// Current connection state.
    pub state: DialState,
    /// Current or last registered identity.
    pub peer_id: Option<PeerId>,
    /// Last attempt failure or reason the wire was lost.
    pub last_failure: Option<DialFailure>,
    /// Whether this logical connection currently holds a lookup settlement guard.
    pub blocks_lookup_settlement: bool,
}

/// Control for a node-owned dial. Dropping a handle does not stop the dial.
#[derive(Debug, Clone)]
pub struct DialHandle(Arc<Session>);

impl DialHandle {
    /// Read the current status.
    #[must_use]
    pub fn status(&self) -> DialStatus {
        self.0.status()
    }

    /// Wait for a change after `revision`. Returns immediately when closed.
    pub async fn changed(&self, revision: u64) -> DialStatus {
        loop {
            let listener = self.0.changed.listen();
            let status = self.status();
            if status.revision != revision || status.state == DialState::Closed {
                return status;
            }

            listener.await;
        }
    }

    /// End the current backoff early without changing the settlement deadline.
    pub fn retry_now(&self) {
        self.0.update(|s| {
            if s.state == DialState::Backoff {
                s.state = DialState::Connecting;
                true
            } else {
                false
            }
        });
    }

    /// Stop retries and await any cleanup this dial owns. A transport must
    /// finish disconnecting for this to complete. Safe to call more than once.
    pub async fn close(&self) {
        self.0.stop();
        self.0.wait_until(|s| s.state == DialState::Closed).await;
    }
}

#[derive(Debug, Default)]
struct RegistryState {
    closed: bool,
    sessions: Vec<Weak<Session>>,
}

#[derive(Debug, Default)]
pub(super) struct Registry {
    state: Mutex<RegistryState>,
    startup: Arc<Startup>,
}

impl Registry {
    pub(super) fn pending(&self) -> usize {
        self.startup.pending()
    }

    fn admit(&self, dial: &Arc<Session>) -> Result<(), DialError> {
        let mut registry = self.state.lock();
        if registry.closed {
            return Err(DialError::Closed);
        }

        registry.sessions.retain(|dial| dial.strong_count() > 0);
        registry.sessions.push(Arc::downgrade(dial));
        Ok(())
    }

    /// Once admission is sealed, no later supervisor can escape this join.
    pub(super) async fn drained(&self) {
        let sessions: Vec<_> = self
            .state
            .lock()
            .sessions
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for session in sessions {
            session.wait_until(|s| s.state == DialState::Closed).await;
        }
    }

    pub(super) fn stop(&self, peer: Option<PeerId>) {
        let sessions = {
            let mut registry = self.state.lock();
            registry.closed |= peer.is_none();
            registry
                .sessions
                .iter()
                .filter_map(Weak::upgrade)
                .collect::<Vec<_>>()
        };

        if peer.is_none() {
            self.startup.close();
        }

        for session in sessions {
            if peer.is_none_or(|peer| {
                session.expected == Some(peer) || session.data.lock().peer_id == Some(peer)
            }) {
                session.stop();
            }
        }
    }
}

#[derive(Debug)]
struct Data {
    state: DialState,
    revision: u64,
    peer_id: Option<PeerId>,
    last_failure: Option<DialFailure>,
    stopping: bool,
    lost: bool,
    failures: u32,
    connected_at: Option<Duration>,
    recovery_start: Option<Duration>,
}

#[derive(Debug)]
pub(super) struct Session {
    expected: Option<PeerId>,
    data: Mutex<Data>,
    changed: Event,
    window: SettlementWindow,
    startup: Arc<Startup>,
    now: fn() -> Duration,
    settle_after: Option<Duration>,
    backoff: Option<BackoffPolicy>,
}

impl Session {
    fn new(
        audience: Audience,
        startup: Arc<Startup>,
        now: fn() -> Duration,
        options: DialOptions,
    ) -> Result<Arc<Self>, DialError> {
        if options.attempt_timeout.is_zero() {
            return Err(DialError::ZeroAttemptTimeout);
        }

        Ok(Arc::new(Self {
            expected: match audience {
                Audience::Known(peer) => Some(peer),
                Audience::Discover(_) => None,
            },
            data: Mutex::new(Data {
                revision: 0,
                state: DialState::Connecting,
                peer_id: None,
                last_failure: None,
                stopping: false,
                lost: false,
                failures: 0,
                connected_at: None,
                recovery_start: None,
            }),
            changed: Event::new(),
            window: SettlementWindow::default(),
            startup,
            now,
            settle_after: options.settle_after,
            backoff: options.retry,
        }))
    }

    fn begin_attempt(&self) -> bool {
        self.update(|s| {
            if s.stopping {
                return false;
            }

            s.lost = false;
            s.state = DialState::Connecting;
            true
        })
    }

    pub(super) fn confirm_before(&self, peer: PeerId, deadline: Duration) -> Result<(), Failure> {
        if self.now() >= deadline {
            return Err(Failure::transient(DialFailure::TimedOut));
        }

        self.update(|s| {
            if s.lost || s.stopping {
                return false;
            }

            s.peer_id = Some(peer);
            s.state = DialState::Connected;
            s.connected_at = Some(self.now());
            self.window.release();
            true
        })
        .then_some(())
        .ok_or_else(|| Failure::transient(DialFailure::LostDuringRegistration))
    }

    fn now(&self) -> Duration {
        (self.now)()
    }

    fn update<U: FnOnce(&mut Data) -> bool>(&self, modify: U) -> bool {
        let notify = {
            let mut s = self.data.lock();
            if modify(&mut s) {
                s.revision = s.revision.wrapping_add(1);
                true
            } else {
                false
            }
        };

        if notify {
            self.changed.notify(usize::MAX);
        }

        notify
    }

    fn arm(&self, start: Duration) {
        if let Some(at) = self.settle_after.map(|wait| start.saturating_add(wait))
            && at > self.now()
        {
            self.window.hold_until(&self.startup, at);
        }
    }

    fn status(&self) -> DialStatus {
        let s = self.data.lock();
        DialStatus {
            revision: s.revision,
            state: s.state,
            peer_id: s.peer_id,
            last_failure: s.last_failure.clone(),
            blocks_lookup_settlement: self.window.is_held(),
        }
    }

    fn stop(&self) {
        self.update(|s| {
            if s.stopping || s.state == DialState::Closed {
                return false;
            }

            s.stopping = true;
            self.window.release();
            true
        });
    }

    fn finish(&self) {
        self.update(|s| {
            self.window.release();
            s.state = DialState::Closed;
            true
        });
    }

    async fn wait_until<P: Fn(&Data) -> bool>(&self, check: P) {
        loop {
            let listener = self.changed.listen();
            if check(&self.data.lock()) {
                return;
            }

            listener.await;
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Removal {
    Unexpected,
    Explicit,
    Rollback,
}

impl Session {
    /// Called while removing the matching mux, before a lookup can see the loss.
    pub(super) fn detach(&self, removal: Removal) {
        if matches!(removal, Removal::Rollback) {
            return;
        }

        self.update(|s| {
            if s.lost {
                return false;
            }

            s.lost = true;
            if matches!(removal, Removal::Explicit) {
                s.stopping = true;
                self.window.release();
                return true;
            }

            if s.stopping {
                return true;
            }

            if let Some(connected_at) = s.connected_at.take() {
                let now = self.now();
                if let Some(backoff) = self.backoff {
                    if now.saturating_sub(connected_at) >= backoff.healthy_after {
                        s.recovery_start = None;
                        s.failures = 0;
                    }

                    let start = *s.recovery_start.get_or_insert(now);
                    self.arm(start);
                }

                s.state = DialState::Connecting;
                s.last_failure = Some(DialFailure::Lost);
            }

            true
        });
    }
}

struct Finish(Arc<Session>);
impl Drop for Finish {
    fn drop(&mut self) {
        self.0.finish();
    }
}

// Only the handshaker needs mutable access; the transport itself remains reusable
// for disconnect if authentication or registration fails.
struct WireHandshake<T>(T);
macro_rules! impl_wire_handshake {
    ($form:ty, $boxed:ident $(, $bounds:tt)*) => {
        impl<T: Transport<$form> $(+ $bounds)*> Handshake<$form> for WireHandshake<T>
        where T::SendError: $( $bounds + )* 'static,
              T::RecvError: $( $bounds + )* 'static,
        {
            type Error = WireFailure<T::SendError, T::RecvError>;
            fn send(&mut self, bytes: Vec<u8>) -> <$form as FutureForm>::Future<'_, Result<(), Self::Error>> {
                async move { self.0.send_bytes(&bytes).await.map_err(WireFailure::Send) }.$boxed()
            }

            fn recv(&mut self) -> <$form as FutureForm>::Future<'_, Result<Vec<u8>, Self::Error>> {
                async move { self.0.recv_bytes().await.map_err(WireFailure::Recv) }.$boxed()
            }
        }
    };
}

impl_wire_handshake!(Local, boxed_local);
impl_wire_handshake!(Sendable, boxed, Send, Sync);

#[derive(Debug)]
pub(super) struct Failure {
    cause: DialFailure,
    retryable: bool,
}

impl Failure {
    pub(super) const fn transient(cause: DialFailure) -> Self {
        Self {
            cause,
            retryable: true,
        }
    }

    const fn terminal(cause: DialFailure) -> Self {
        Self {
            cause,
            retryable: false,
        }
    }

    const fn stopped() -> Self {
        Self::terminal(DialFailure::Cancelled)
    }

    const fn already_registered() -> Self {
        Self::terminal(DialFailure::AlreadyRegistered)
    }
}

type DialNode<F, E, T, H, M> = Subduction<'static, F, E, MessageTransport<T>, H, M>;

/// Exactly one owner at each suspension point, including during manager handoff.
enum Owned<F: FutureForm, T: Clone> {
    Nothing,
    /// Opened by this attempt but not yet checked against the registry. It may
    /// be another link's wire, so cleanup disconnects it only if no link holds it.
    Unchecked(T),
    Wire(T),
    Registered(Arc<Link<MessageTransport<T>, F>>),
}

/// Runtime-form adapter for [`Subduction::dial`]. The `Sendable` task may run
/// on a worker thread; a `Local` task can keep a non-`Send` dialer or transport.
pub trait DialTask<Node, D>: FutureForm {
    /// Admit the dial synchronously and construct its supervisor for the node to spawn.
    ///
    /// # Errors
    /// Returns an error if the node is closed or the options are invalid.
    fn prepare_dial(
        node: &Arc<Node>,
        dialer: D,
        audience: Audience,
        options: DialOptions,
    ) -> Result<(DialHandle, Self::Future<'static, ()>), DialError>;
}

#[future_form(
    Sendable where
        E: SendableEffects,
        T: Send + Sync,
        T::SendError: Send + Sync,
        T::RecvError: Send + Sync,
        T::DisconnectionError: Send + Sync,
        H: Send + Sync,
        M: Send + Sync,
        D: Send + Sync,
    Local where E: LocalEffects
)]
impl<F: FutureForm, E, T, H, M, D> DialTask<DialNode<F, E, T, H, M>, D> for F
where
    F: super::SubductionFutureForm<'static, MessageTransport<T>, H::Message> + 'static,
    E: Effects<F>,
    E::Timer: Clock<F>,
    T: Transport<F> + 'static,
    T::SendError: 'static,
    T::RecvError: 'static,
    T::DisconnectionError: 'static,
    D: Dialer<F, Wire = T> + 'static,
    H: Handler<F, MessageTransport<T>> + RemoteHeadsNotifier<F> + 'static,
    H::Message: From<SyncMessage>,
    H::HandlerError: Into<ListenError<F, E::Storage, MessageTransport<T>, H::Message>>,
    M: DepthMetric + 'static,
{
    fn prepare_dial(
        node: &Arc<DialNode<F, E, T, H, M>>,
        dialer: D,
        audience: Audience,
        options: DialOptions,
    ) -> Result<(DialHandle, Self::Future<'static, ()>), DialError> {
        let session = Session::new(
            audience,
            node.dials.startup.clone(),
            E::Timer::monotonic,
            options,
        )?;
        node.dials.admit(&session)?;
        {
            let state = session.data.lock();
            if !state.stopping {
                session.arm(session.now());
            }
        }

        let node_ref = Arc::downgrade(node);
        let timer = node.timer.clone();
        // Capture the guard even if the spawner drops the task without polling it.
        let finish = Finish(session.clone());
        let handle = DialHandle(session.clone());
        let task = F::from_future(async move {
            let _finish = finish;
            let supervisor = Supervisor {
                node: node_ref,
                timer: timer.clone(),
                dialer,
                audience,
                options,
                session: session.clone(),
            };

            // Poll expiry independently of attempts and cleanup.
            let _ = select(
                pin!(supervisor.run()),
                pin!(session.window.expire(&timer, || {
                    session.update(|_| true);
                })),
            )
            .await;
        });
        Ok((handle, task))
    }
}

struct Supervisor<N, Timer, D> {
    node: Weak<N>,
    timer: Timer,
    dialer: D,
    audience: Audience,
    options: DialOptions,
    session: Arc<Session>,
}

impl<F, E, T, H, M, D> Supervisor<DialNode<F, E, T, H, M>, E::Timer, D>
where
    F: super::SubductionFutureForm<'static, MessageTransport<T>, H::Message> + 'static,
    E: Effects<F>,
    E::Timer: Clock<F>,
    T: Transport<F> + 'static,
    WireHandshake<T>: Handshake<F, Error = WireFailure<T::SendError, T::RecvError>>,
    D: Dialer<F, Wire = T>,
    MessageTransport<T>: Connection<F, H::Message>,
    H: Handler<F, MessageTransport<T>> + RemoteHeadsNotifier<F>,
    H::Message: From<SyncMessage>,
    H::HandlerError: Into<ListenError<F, E::Storage, MessageTransport<T>, H::Message>>,
    ManagedConnection<MessageTransport<T>, F, E::Timer>: ManagedCall<
            F,
            H::Message,
            SendError = <MessageTransport<T> as Connection<F, H::Message>>::SendError,
        >,
    M: DepthMetric,
{
    async fn run(mut self) {
        while self.session.begin_attempt() {
            let mut resources = Owned::Nothing;
            let failure = match self.connect(&mut resources).await {
                Ok(link) => {
                    // Later attempts must reach the identity discovery first found.
                    self.audience = Audience::known(link.connection().peer_id());
                    if let Some(node) = self.node.upgrade() {
                        let _ = select(
                            pin!(node.onboard(link.connection())),
                            pin!(self.session.wait_until(|s| s.stopping || s.lost)),
                        )
                        .await;
                    }

                    self.session.wait_until(|s| s.stopping || s.lost).await;
                    Failure::transient(DialFailure::Lost)
                }

                Err(failure) => failure,
            };

            let backoff = self.session.backoff.filter(|_| failure.retryable);
            self.clean_up(resources, backoff.is_none()).await;
            if !self.wait_to_retry(failure, backoff).await {
                break;
            }
        }
    }

    async fn connect(
        &self,
        owned: &mut Owned<F, T>,
    ) -> Result<Arc<Link<MessageTransport<T>, F>>, Failure> {
        let deadline = self
            .session
            .now()
            .saturating_add(self.options.attempt_timeout);
        futures::select_biased! {
            () = self.session.wait_until(|s| s.stopping).fuse() => Err(Failure::stopped()),
            () = self.timer.sleep(self.options.attempt_timeout).fuse() => Err(Failure::transient(DialFailure::TimedOut)),
            result = self.establish(owned,deadline).fuse() => result,
        }
    }

    async fn establish(
        &self,
        owned: &mut Owned<F, T>,
        deadline: Duration,
    ) -> Result<Arc<Link<MessageTransport<T>, F>>, Failure> {
        let wire = self.dialer.connect().await.map_err(|error| Failure {
            retryable: D::is_retryable(&error),
            cause: DialFailure::Open(report(&error)),
        })?;
        let Some(node) = self.node.upgrade() else {
            *owned = Owned::Wire(wire);
            return Err(Failure::stopped());
        };

        // A registered wire's reader is consuming its frames, so a handshake
        // over it would stall until the attempt timeout.
        *owned = Owned::Unchecked(wire.clone());
        if node.links.holds(&MessageTransport::new(wire.clone())).await {
            *owned = Owned::Nothing;
            return Err(Failure::already_registered());
        }

        *owned = Owned::Wire(wire.clone());
        let (auth, ()) = handshake::initiate::<F, _, _, _, _>(
            WireHandshake(wire),
            |WireHandshake(wire), _| (MessageTransport::new(wire), ()),
            node.signer(),
            self.audience,
            E::Timer::wall_time(),
            Nonce::from_bytes(node.entropy_source().bytes()),
        )
        .await
        .map_err(|error: AuthenticateError<_>| Failure {
            retryable: error.is_transient(),
            cause: DialFailure::Handshake(error.map_transport(|wire| report(&wire))),
        })?;
        let entry = node
            .admit_connection(&auth, Some(self.session.clone()))
            .await
            .map_err(admission)?;
        let Some((entry, reader)) = entry else {
            // Lost a race with another registration of the same wire.
            *owned = Owned::Nothing;
            return Err(Failure::already_registered());
        };

        *owned = Owned::Registered(entry.clone());
        node.handoff(&entry, reader).await.map_err(admission)?;
        node.links.confirm_dial(&entry, deadline).await?;
        Ok(entry)
    }

    async fn clean_up(&self, owned: Owned<F, T>, terminal: bool) {
        if terminal {
            self.session.update(|_| self.session.window.release());
        }

        let wire = match owned {
            Owned::Nothing => return,
            Owned::Unchecked(wire) => {
                if let Some(node) = self.node.upgrade()
                    && node.links.holds(&MessageTransport::new(wire.clone())).await
                {
                    return;
                }

                wire
            }
            Owned::Wire(wire) => wire,
            Owned::Registered(entry) => {
                if let Some(node) = self.node.upgrade() {
                    node.release_registration(entry).await;
                    return;
                }

                entry.connection().inner().inner().clone()
            }
        };

        if let Err(error) = wire.disconnect().await {
            tracing::warn!(%error, "dial transport disconnect failed");
        }
    }

    async fn wait_to_retry(&self, failure: Failure, backoff: Option<BackoffPolicy>) -> bool {
        let session = &self.session;
        // Draw only for a retry that will happen: a draw may call out to JS or
        // a hardware RNG, and shifts a seeded stream. A node that is gone has
        // no retry left to spread out.
        let delay = backoff.map(|policy| {
            let jitter = self
                .node
                .upgrade()
                .map_or(0, |node| u16::from_le_bytes(node.entropy_source().bytes()));
            policy.delay(session.data.lock().failures, jitter)
        });
        let scheduled = session.update(|s| {
            if s.stopping {
                return false;
            }

            s.last_failure = Some(failure.cause);
            if delay.is_some() {
                s.state = DialState::Backoff;
                s.failures = s.failures.saturating_add(1);
            }

            true
        });
        let Some(delay) = delay.filter(|_| scheduled) else {
            return false;
        };

        let _ = select(
            pin!(self.timer.sleep(delay)),
            pin!(session.wait_until(|s| s.stopping || s.state != DialState::Backoff)),
        )
        .await;
        true
    }
}

/// Synchronous dial admission errors.
#[derive(Debug, Clone, Copy, thiserror::Error)]
pub enum DialError {
    /// The node no longer admits dials.
    #[error("Subduction is closing or closed")]
    Closed,
    /// `DialOptions::attempt_timeout` is zero, so every attempt would time out.
    #[error("attempt timeout must be positive")]
    ZeroAttemptTimeout,
}

/// Why [`BackoffPolicy::new`] rejected its delays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidBackoff {
    /// The first retry would not wait.
    #[error("initial delay must be positive")]
    ZeroInitialDelay,

    /// The cap is below the first delay.
    #[error("max delay {max_delay:?} is below initial delay {initial_delay:?}")]
    MaxBelowInitial {
        /// The requested first delay.
        initial_delay: Duration,
        /// The requested cap.
        max_delay: Duration,
    },
}

/// Why an attempt failed or a link ended, as shown in [`DialStatus::last_failure`].
///
/// Errors from the dialer, the transport, and the connection policy are kept
/// as text with their whole source chain: the status is shared across threads
/// and with JavaScript, where those types cannot travel.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DialFailure {
    /// The dialer could not open a wire.
    #[error("{0}")]
    Open(String),

    /// Authentication failed or the responder rejected the challenge.
    #[error(transparent)]
    Handshake(AuthenticateError<String>),

    /// The node refused to register the authenticated link.
    #[error(transparent)]
    Admission(AddConnectionError<String>),

    /// The attempt did not finish within `attempt_timeout`.
    #[error("connection attempt timed out")]
    TimedOut,

    /// The registered link was lost.
    #[error("connection lost")]
    Lost,

    /// The link was lost before the dial could confirm it.
    #[error("connection lost during registration")]
    LostDuringRegistration,

    /// The dial stopped while an attempt was running.
    #[error("connection attempt cancelled")]
    Cancelled,

    /// The dialer returned a wire that is already a registered link.
    #[error("dialer returned an already registered transport")]
    AlreadyRegistered,
}

/// The wire failed during the handshake.
#[derive(Debug, thiserror::Error)]
enum WireFailure<S, R> {
    /// Sending failed.
    #[error(transparent)]
    Send(S),

    /// Receiving failed.
    #[error(transparent)]
    Recv(R),
}

/// An error and its sources as one line.
fn report<E: core::error::Error + ?Sized>(error: &E) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }

    text
}

/// A policy refusal may lift later, for example once membership syncs, so it
/// is retried; shutdown and a closed connection manager are final.
fn admission<D: core::error::Error>(error: AddConnectionError<D>) -> Failure {
    let (retryable, error) = match error {
        AddConnectionError::ShuttingDown => (false, AddConnectionError::ShuttingDown),
        AddConnectionError::ConnectionDisallowed(reason) => (
            true,
            AddConnectionError::ConnectionDisallowed(report(&reason)),
        ),
        AddConnectionError::SendToClosedChannel => (false, AddConnectionError::SendToClosedChannel),
    };
    Failure {
        cause: DialFailure::Admission(error),
        retryable,
    }
}

#[cfg(all(test, feature = "std"))]
mod tests;
