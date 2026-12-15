//! Keyhive-enabled Subduction nodes for end-to-end tests.
//!
//! A [`Node`] is a whole Subduction instance with the keyhive runtime wired in
//! the way an application wires it:
//!
//! ```text
//!             one connection per peer
//!   ┌─────────────────────────────────────────┐
//!   │ NodeMessage::Sync  ──▶ SyncHandler       │──▶ SubductionKeyhive gates
//!   │ NodeMessage::Keyhive ─▶ KeyhiveHandler  │    connect / fetch / put
//!   └─────────────────────────────────────────┘
//! ```
//!
//! Keyhive (`SUK`) frames share the connection with sync (`SUM`) traffic, and
//! [`SubductionKeyhive`] over the same Keyhive the protocol updates is the
//! storage policy. Nodes are generic over the transport, so one harness drives
//! in-memory channel pairs and real network clients alike. [`NodeMessage`] is
//! wire-compatible with the CLI's message envelope (minus ephemeral traffic),
//! so a node can talk to a running server.

use std::{boxed::Box, fmt, sync::Arc, time::Duration, vec::Vec};

use async_lock::Mutex;
use dupe::Dupe;
use future_form::Sendable;
use futures::{FutureExt, future::BoxFuture};
use keyhive_crypto::identifier::Identifier;
use sedimentree_core::{
    codec::{
        decode::Decode,
        encode::Encode,
        error::{DecodeError, UnknownSchema},
    },
    depth::CountLeadingZeroBytes,
    id::SedimentreeId,
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::{
        message::{
            BatchSyncResponse, MESSAGE_SCHEMA, SyncMessage, TryAsBatchSyncResponse,
            TryAsSubscribeRequest,
        },
        test_utils::{ChannelTransport, TokioSpawn},
    },
    effects::config::Config,
    handler::{Handler, sync::SyncHandler},
    peer::id::PeerId,
    remote_heads::{RemoteHeads, RemoteHeadsNotifier},
    storage::memory::MemoryStorage,
    subduction::{
        Subduction,
        builder::SubductionBuilder,
        error::{AddConnectionError, IoError, ListenError},
    },
    timeout::{TimedOut, Timeout},
    transport::{Transport, message::MessageTransport},
};
use subduction_crypto::signer::memory::MemorySigner;

use crate::{
    KEYHIVE_SCHEMA, KeyhiveMessage, KeyhiveProtocolError, MemoryKeyhiveStorage,
    handler::{HandlerProtocol, KeyhiveHandler, PeerConnections},
    policy::SubductionKeyhive,
    refresh::RefreshOnIngest,
    runtime::{RuntimeKeyline, SendableRuntimeKeyhive, init_sendable_keyhive},
};

/// How long [`eventually`] waits by default.
pub const CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long [`stays`] watches for something that must not happen.
///
/// Data that is accepted lands within milliseconds in these tests, so a
/// regression that accepts what it should refuse shows up well inside this.
pub const SETTLE_WINDOW: Duration = Duration::from_millis(500);

/// What a transport needs for a [`Node`] to run over it.
pub trait NodeTransport:
    Transport<
        Sendable,
        SendError: Send + Sync + 'static,
        RecvError: Send + Sync + 'static,
        DisconnectionError: Send + Sync + 'static,
    > + Clone
    + PartialEq
    + fmt::Debug
    + Send
    + Sync
    + 'static
{
}

impl<T> NodeTransport for T where
    T: Transport<
            Sendable,
            SendError: Send + Sync + 'static,
            RecvError: Send + Sync + 'static,
            DisconnectionError: Send + Sync + 'static,
        > + Clone
        + PartialEq
        + fmt::Debug
        + Send
        + Sync
        + 'static
{
}

/// A node's Subduction connection.
pub type NodeConn<T> = MessageTransport<T>;

/// The storage policy: membership in the node's own Keyhive.
pub type NodePolicy = SubductionKeyhive<
    Sendable,
    keyhive_crypto::signer::memory::MemorySigner,
    crate::change_id::ChangeId,
    Vec<u8>,
    keyhive_content::store::memory::MemoryCiphertextStore<crate::change_id::ChangeId, Vec<u8>>,
    keyhive_core::listener::no_listener::NoListener,
    rand::rand_core::UnwrapErr<rand::rngs::SysRng>,
    RuntimeKeyline,
>;

/// The keyhive protocol a node runs.
pub type NodeProtocol<T> =
    HandlerProtocol<SendableRuntimeKeyhive, MemoryKeyhiveStorage, NodeConn<T>, Sendable>;

/// A node's effects: in-memory storage, keyhive membership as policy.
pub type NodeEffects = Config<MemoryStorage, NodePolicy, MemorySigner, TokioTimeout, TokioSpawn>;

/// A node's sync handler.
pub type NodeSyncHandler<T> =
    SyncHandler<Sendable, NodeEffects, NodeConn<T>, CountLeadingZeroBytes>;

/// A node's keyhive handler.
pub type NodeKeyhiveHandler<T> = KeyhiveHandler<
    Sendable,
    SendableRuntimeKeyhive,
    MemoryKeyhiveStorage,
    NodeConn<T>,
    RefreshOnIngest,
>;

/// A node's Subduction instance.
pub type NodeSubduction<T> =
    Subduction<'static, Sendable, NodeEffects, NodeConn<T>, NodeHandler<T>, CountLeadingZeroBytes>;

type NodeListenError<T> = ListenError<Sendable, MemoryStorage, NodeConn<T>, NodeMessage>;

/// A Subduction instance running the keyhive protocol, with keyhive
/// membership as its storage policy.
pub struct Node<T: NodeTransport> {
    /// The Subduction instance.
    pub subduction: Arc<NodeSubduction<T>>,

    /// The keyhive handler. Its protocol shares the policy's Keyhive.
    pub keyhive_handler: NodeKeyhiveHandler<T>,

    /// The node's Keyhive. Changes are visible to the protocol and the policy.
    pub keyhive: SendableRuntimeKeyhive,

    /// Woken whenever a keyhive frame changes the Keyhive, for a
    /// [`refresh_loop`](crate::refresh::refresh_loop).
    pub refresh_on_ingest: RefreshOnIngest,

    signer: MemorySigner,
}

impl<T: NodeTransport> Node<T> {
    /// A node whose Subduction and Keyhive identities share the signing key
    /// `[seed; 32]`, as the CLI derives them.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Init`] if the Keyhive can't be generated.
    pub async fn new(seed: u8) -> Result<Self, NodeError> {
        Self::from_key([seed; 32]).await
    }

    /// A node whose Subduction and Keyhive identities share the signing key
    /// `key`, as the CLI derives them.
    ///
    /// # Errors
    ///
    /// Returns [`NodeError::Init`] if the Keyhive can't be generated.
    pub async fn from_key(key: [u8; 32]) -> Result<Self, NodeError> {
        let keyhive_signer: keyhive_crypto::signer::memory::MemorySigner =
            ed25519_dalek::SigningKey::from_bytes(&key).into();
        let (keyhive, keyhive_peer_id, contact_card) = init_sendable_keyhive(keyhive_signer)
            .await
            .map_err(NodeError::Init)?;

        let protocol = Arc::new(NodeProtocol::new(
            Arc::new(Mutex::new(keyhive.dupe())),
            MemoryKeyhiveStorage::new(),
            keyhive_peer_id,
            contact_card.to_bytes(),
        ));

        let policy = Arc::new(SubductionKeyhive::new(keyhive.dupe()));
        let signer = MemorySigner::from_bytes(&key);
        let refresh_on_ingest = RefreshOnIngest::new();
        let observer = refresh_on_ingest.clone();
        let (subduction, listener, manager, keyhive_handler) = SubductionBuilder::new()
            .signer(signer.clone())
            .storage(MemoryStorage::new(), policy)
            .spawner(TokioSpawn)
            .timer(TokioTimeout)
            .build_composed::<Sendable, NodeConn<T>, NodeHandler<T>, _>(|sync| {
                let keyhive: NodeKeyhiveHandler<T> =
                    KeyhiveHandler::new(protocol, sync.connections(), observer);
                (
                    Arc::new(NodeHandler {
                        sync,
                        keyhive: keyhive.clone(),
                    }),
                    keyhive,
                )
            });
        tokio::spawn(listener);
        tokio::spawn(manager);

        Ok(Self {
            subduction,
            keyhive_handler,
            keyhive,
            refresh_on_ingest,
            signer,
        })
    }

    /// The node's Subduction peer ID.
    #[must_use]
    pub fn peer_id(&self) -> PeerId {
        self.subduction.peer_id()
    }

    /// The node's Subduction signer, for handshakes.
    #[must_use]
    pub const fn signer(&self) -> &MemorySigner {
        &self.signer
    }

    /// The node's Keyhive identity.
    #[must_use]
    pub fn identifier(&self) -> Identifier {
        self.keyhive.id().into()
    }

    /// Register an authenticated connection with Subduction, as a server
    /// does when a peer connects. The keyhive handler registers the peer
    /// itself, from [`Handler::on_connection_ready`].
    ///
    /// # Errors
    ///
    /// Returns an error if the connection policy refuses the peer.
    pub async fn attach(
        &self,
        auth: Authenticated<NodeConn<T>, Sendable>,
    ) -> Result<(), AddConnectionError<keyhive_crypto::identifier::InvalidIdentifier>> {
        self.subduction.add_connection(auth).await?;
        Ok(())
    }

    /// Start a keyhive sync with every connected peer. It runs to completion
    /// over the connections; use [`eventually`] to wait for its effects.
    ///
    /// # Errors
    ///
    /// Returns an error if a sync request can't be built or sent.
    pub async fn sync_keyhive(
        &self,
    ) -> Result<
        (),
        KeyhiveProtocolError<
            SendableRuntimeKeyhive,
            PeerConnections<NodeConn<T>, Sendable>,
            Sendable,
        >,
    > {
        self.keyhive_handler.protocol().sync_keyhive(None).await
    }
}

impl Node<ChannelTransport> {
    /// Connect two nodes over an in-memory channel pair, `self` dialing.
    ///
    /// # Errors
    ///
    /// Returns an error if either side's connection policy refuses the other.
    pub async fn connect(
        &self,
        other: &Self,
    ) -> Result<(), AddConnectionError<keyhive_crypto::identifier::InvalidIdentifier>> {
        let (ours, theirs) = ChannelTransport::pair();
        self.attach(Authenticated::new_for_test(
            MessageTransport::new(ours),
            other.peer_id(),
            Direction::Dialed,
        ))
        .await?;
        let accepted = other
            .attach(Authenticated::new_for_test(
                MessageTransport::new(theirs),
                self.peer_id(),
                Direction::Accepted,
            ))
            .await;
        if accepted.is_err() {
            // Undo our half, so a refused connection leaves no live peer
            // behind that later syncs would send into and time out on.
            let Ok(_) = self.subduction.disconnect_from_peer(&other.peer_id()).await;
            self.keyhive_handler.remove_peer(other.peer_id()).await;
        }
        accepted
    }
}

impl<T: NodeTransport> fmt::Debug for Node<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("peer_id", &self.peer_id())
            .finish_non_exhaustive()
    }
}

/// Wait until `check` holds, polling every few milliseconds.
///
/// Each check is cut off at the deadline, so a slow one can't overrun
/// `timeout`. A check that does its own network calls should give them a
/// timeout well under `timeout`, or a single lost response uses up the whole
/// budget and leaves no time to retry.
///
/// # Errors
///
/// Returns [`NotConverged`] if `check` still fails after `timeout`.
pub async fn eventually<F: FnMut() -> Fut, Fut: Future<Output = bool>>(
    what: &'static str,
    timeout: Duration,
    mut check: F,
) -> Result<(), NotConverged> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if matches!(tokio::time::timeout_at(deadline, check()).await, Ok(true)) {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(NotConverged::new(what));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Check that `check` keeps holding for `window`, polling every few
/// milliseconds.
///
/// The negative counterpart of [`eventually`]. A node handles pushed data
/// asynchronously and doesn't report a refused put, so checking a refusal
/// once, right after the push, proves nothing: the data may simply not have
/// arrived yet. `window` is how long a regression gets to show itself.
///
/// # Errors
///
/// Returns [`StoppedHolding`] as soon as `check` fails.
pub async fn stays<F: FnMut() -> Fut, Fut: Future<Output = bool>>(
    what: &'static str,
    window: Duration,
    mut check: F,
) -> Result<(), StoppedHolding> {
    let deadline = tokio::time::Instant::now() + window;
    loop {
        if !check().await {
            return Err(StoppedHolding::new(what));
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A [`Timeout`] on the Tokio timer, so a lost response fails a call instead
/// of hanging the test.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioTimeout;

impl Timeout<Sendable> for TokioTimeout {
    fn timeout<'a, T: 'a>(
        &'a self,
        dur: Duration,
        fut: BoxFuture<'a, T>,
    ) -> BoxFuture<'a, Result<T, TimedOut>> {
        async move { tokio::time::timeout(dur, fut).await.map_err(|_| TimedOut) }.boxed()
    }
}

/// The wire envelope a node speaks: sync or keyhive traffic, told apart by
/// the 4-byte schema header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeMessage {
    /// A sync-protocol message (`SUM\x00`).
    Sync(Box<SyncMessage>),

    /// A keyhive-protocol message (`SUK\x00`).
    Keyhive(KeyhiveMessage),
}

impl From<SyncMessage> for NodeMessage {
    fn from(msg: SyncMessage) -> Self {
        Self::Sync(Box::new(msg))
    }
}

impl From<KeyhiveMessage> for NodeMessage {
    fn from(msg: KeyhiveMessage) -> Self {
        Self::Keyhive(msg)
    }
}

impl TryAsBatchSyncResponse for NodeMessage {
    fn try_as_batch_sync_response(&self) -> Option<&BatchSyncResponse> {
        match self {
            Self::Sync(sync) => sync.try_as_batch_sync_response(),
            Self::Keyhive(_) => None,
        }
    }
}

impl TryAsSubscribeRequest for NodeMessage {
    fn try_as_subscribe_request(&self) -> Option<SedimentreeId> {
        match self {
            Self::Sync(sync) => sync.try_as_subscribe_request(),
            Self::Keyhive(_) => None,
        }
    }
}

impl Encode for NodeMessage {
    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Sync(msg) => Encode::encode(msg.as_ref()),
            Self::Keyhive(msg) => msg.encode(),
        }
    }

    fn encoded_size(&self) -> usize {
        match self {
            Self::Sync(msg) => msg.encoded_size(),
            Self::Keyhive(msg) => msg.encoded_size(),
        }
    }
}

impl Decode for NodeMessage {
    const MIN_SIZE: usize = 8;

    fn try_decode(buf: &[u8]) -> Result<Self, DecodeError> {
        let schema: [u8; 4] =
            buf.get(0..4)
                .and_then(|s| s.try_into().ok())
                .ok_or(DecodeError::MessageTooShort {
                    type_name: "NodeMessage schema",
                    need: 4,
                    have: buf.len(),
                })?;

        match schema {
            MESSAGE_SCHEMA => SyncMessage::try_decode(buf).map(|m| Self::Sync(Box::new(m))),
            KEYHIVE_SCHEMA => KeyhiveMessage::try_decode(buf).map(Self::Keyhive),
            _ => Err(UnknownSchema {
                got: schema,
                accepted: &[MESSAGE_SCHEMA, KEYHIVE_SCHEMA],
            }
            .into()),
        }
    }
}

/// Dispatches [`NodeMessage`]s to the sync and keyhive handlers.
pub struct NodeHandler<T: NodeTransport> {
    sync: Arc<NodeSyncHandler<T>>,
    keyhive: NodeKeyhiveHandler<T>,
}

impl<T: NodeTransport> fmt::Debug for NodeHandler<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeHandler").finish_non_exhaustive()
    }
}

impl<T: NodeTransport> RemoteHeadsNotifier<Sendable> for NodeHandler<T> {
    fn notify_remote_heads(
        &self,
        id: SedimentreeId,
        peer: PeerId,
        heads: RemoteHeads,
    ) -> BoxFuture<'_, ()> {
        RemoteHeadsNotifier::<Sendable>::notify_remote_heads(self.sync.as_ref(), id, peer, heads)
    }
}

impl<T: NodeTransport> Handler<Sendable, NodeConn<T>> for NodeHandler<T> {
    type Message = NodeMessage;
    type HandlerError = NodeListenError<T>;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<NodeConn<T>, Sendable>,
        message: NodeMessage,
    ) -> BoxFuture<'a, Result<(), Self::HandlerError>> {
        async move {
            match message {
                NodeMessage::Sync(msg) => {
                    Handler::<Sendable, NodeConn<T>>::handle(self.sync.as_ref(), conn, *msg)
                        .await
                        .map_err(rewrap_listen_error)
                }
                NodeMessage::Keyhive(msg) => {
                    if let Err(e) =
                        Handler::<Sendable, NodeConn<T>>::handle(&self.keyhive, conn, msg).await
                    {
                        tracing::warn!(error = %e, "keyhive handler error");
                    }
                    Ok(())
                }
            }
        }
        .boxed()
    }

    fn on_peer_connect(&self, peer: PeerId) -> BoxFuture<'_, ()> {
        async move {
            Handler::<Sendable, NodeConn<T>>::on_peer_connect(self.sync.as_ref(), peer).await;
            Handler::<Sendable, NodeConn<T>>::on_peer_connect(&self.keyhive, peer).await;
        }
        .boxed()
    }

    fn on_connection_ready<'a>(
        &'a self,
        conn: &'a Authenticated<NodeConn<T>, Sendable>,
    ) -> Option<BoxFuture<'a, ()>> {
        Handler::<Sendable, NodeConn<T>>::on_connection_ready(&self.keyhive, conn)
    }

    fn on_peer_disconnect(&self, peer: PeerId) -> BoxFuture<'_, ()> {
        async move {
            Handler::<Sendable, NodeConn<T>>::on_peer_disconnect(self.sync.as_ref(), peer).await;
            Handler::<Sendable, NodeConn<T>>::on_peer_disconnect(&self.keyhive, peer).await;
        }
        .boxed()
    }
}

fn rewrap_listen_error<T: NodeTransport>(
    err: ListenError<Sendable, MemoryStorage, NodeConn<T>, SyncMessage>,
) -> NodeListenError<T> {
    match err {
        ListenError::IoError(io) => ListenError::IoError(match io {
            IoError::Storage(e) => IoError::Storage(e),
            IoError::StorageInterrupted => IoError::StorageInterrupted,
            IoError::Load(e) => IoError::Load(e),
            IoError::ConnSend(e) => IoError::ConnSend(e),
            IoError::ConnRecv(e) => IoError::ConnRecv(e),
            IoError::ConnCall(e) => IoError::ConnCall(e),
            IoError::BlobMismatch(e) => IoError::BlobMismatch(e),
        }),
        ListenError::TrySendError => ListenError::TrySendError,
    }
}

/// Errors building a [`Node`].
#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    /// The Keyhive couldn't be generated. The runtime reports this as text.
    #[error("keyhive init: {0}")]
    Init(std::string::String),
}

/// A condition [`eventually`] waited on never held.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("did not converge: {0}")]
pub struct NotConverged(&'static str);

impl NotConverged {
    /// The condition `what` never held.
    #[must_use]
    pub const fn new(what: &'static str) -> Self {
        Self(what)
    }
}

/// A condition [`stays`] watched stopped holding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("stopped holding: {0}")]
pub struct StoppedHolding(&'static str);

impl StoppedHolding {
    /// The condition `what` stopped holding.
    #[must_use]
    pub const fn new(what: &'static str) -> Self {
        Self(what)
    }
}
