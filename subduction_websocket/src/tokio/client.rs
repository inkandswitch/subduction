//! # Subduction [`WebSocket`] client for Tokio

use alloc::vec::Vec;

use crate::{
    DEFAULT_MAX_MESSAGE_SIZE,
    error::{DisconnectionError, RecvError, RunError, SendError},
    handshake::{WebSocketHandshake, WebSocketHandshakeError},
    sleep::TokioSleeper,
    tokio::stream::{DialStream, dial},
    websocket::{KeepAlive, KeepAliveTask, ListenerTask, SenderTask, WebSocket},
};
use future_form::{FutureForm, Sendable};
use futures::{FutureExt, future::BoxFuture};

use subduction_core::{
    authenticated::Authenticated,
    connection::{Connection, message::SyncMessage},
    handshake::{self, AuthenticateError, audience::Audience},
    timestamp::TimestampSeconds,
    transport::{
        Transport,
        message::{MessageRecvError, MessageTransport},
    },
};
use subduction_crypto::{entropy::Random, nonce::Nonce, signer::Signer};
use tungstenite::{http::Uri, protocol::WebSocketConfig};

/// Error type for client connection.
#[derive(Debug, thiserror::Error)]
pub enum ClientConnectError {
    /// WebSocket connection error.
    #[error("WebSocket error: {0}")]
    WebSocket(#[from] tungstenite::Error),

    /// Handshake failed.
    #[error("handshake error: {0}")]
    Handshake(#[from] AuthenticateError<WebSocketHandshakeError>),
}

/// A single authenticated Tokio [`WebSocket`] session. To connect again,
/// construct a fresh client and drive its returned tasks.
#[derive(Debug, Clone)]
pub struct TokioWebSocketClient {
    socket: WebSocket<DialStream, Sendable>,
}

impl TokioWebSocketClient {
    /// Create a new [`TokioWebSocketClient`] connection with
    /// [`KeepAlive::balanced`] settings.
    ///
    /// Performs the handshake protocol to authenticate both sides and
    /// returns listener, sender, and keepalive tasks for the caller to drive.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection could not be established or handshake fails.
    pub async fn new<S: Signer<Sendable>>(
        address: Uri,
        signer: S,
        audience: Audience,
    ) -> Result<
        (
            Authenticated<Self, Sendable>,
            ListenerTask<'static>,
            SenderTask<'static>,
            KeepAliveTask<Sendable>,
        ),
        ClientConnectError,
    > {
        Self::with_options(
            address,
            signer,
            audience,
            Nonce::random(),
            DEFAULT_MAX_MESSAGE_SIZE,
            KeepAlive::balanced(),
        )
        .await
    }

    /// Like [`Self::new`] but with a custom tungstenite `max_message_size`
    /// (and matching `max_frame_size`).
    ///
    /// # Errors
    ///
    /// Returns an error if the connection could not be established or handshake fails.
    pub async fn with_max_message_size<S: Signer<Sendable>>(
        address: Uri,
        signer: S,
        audience: Audience,
        max_message_size: usize,
    ) -> Result<
        (
            Authenticated<Self, Sendable>,
            ListenerTask<'static>,
            SenderTask<'static>,
            KeepAliveTask<Sendable>,
        ),
        ClientConnectError,
    > {
        Self::with_options(
            address,
            signer,
            audience,
            Nonce::random(),
            max_message_size,
            KeepAlive::balanced(),
        )
        .await
    }

    /// Like [`Self::new`] but with an explicit [`KeepAlive`] config
    /// (mostly for tests that need aggressive timings).
    ///
    /// # Errors
    ///
    /// Returns an error if the connection could not be established or handshake fails.
    pub async fn with_keepalive<S: Signer<Sendable>>(
        address: Uri,
        signer: S,
        audience: Audience,
        keepalive: KeepAlive,
    ) -> Result<
        (
            Authenticated<Self, Sendable>,
            ListenerTask<'static>,
            SenderTask<'static>,
            KeepAliveTask<Sendable>,
        ),
        ClientConnectError,
    > {
        Self::with_options(
            address,
            signer,
            audience,
            Nonce::random(),
            DEFAULT_MAX_MESSAGE_SIZE,
            keepalive,
        )
        .await
    }

    /// Full constructor exposing every option in one call.
    ///
    /// `nonce` is the handshake challenge's nonce. Draw it from the caller's
    /// entropy source with [`Nonce::from_entropy`]; the other constructors
    /// draw one from the platform's RNG.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection could not be established or handshake fails.
    pub async fn with_options<S: Signer<Sendable>>(
        address: Uri,
        signer: S,
        audience: Audience,
        nonce: Nonce,
        max_message_size: usize,
        keepalive: KeepAlive,
    ) -> Result<
        (
            Authenticated<Self, Sendable>,
            ListenerTask<'static>,
            SenderTask<'static>,
            KeepAliveTask<Sendable>,
        ),
        ClientConnectError,
    > {
        tracing::info!(addr = %address, keepalive = true, "connecting to WebSocket server");
        let mut ws_config = WebSocketConfig::default();
        ws_config.max_message_size = Some(max_message_size);
        ws_config.max_frame_size = Some(max_message_size);
        let (ws_stream, inbound) = dial(address.clone(), Some(ws_config)).await?;

        let now = TimestampSeconds::now();

        let (authenticated, (sender_fut, keepalive_task)) =
            handshake::initiate::<Sendable, _, _, _, _>(
                WebSocketHandshake::new(ws_stream),
                |ws_handshake, peer_id| {
                    let (socket, sender_fut, keepalive_task) = WebSocket::new_with_keepalive(
                        ws_handshake.into_inner(),
                        inbound,
                        peer_id,
                        keepalive,
                        TokioSleeper,
                    );
                    (socket, (Sendable::from_future(sender_fut), keepalive_task))
                },
                &signer,
                audience,
                now,
                nonce,
            )
            .await?;

        let server_id = authenticated.peer_id();
        tracing::info!(peer = %server_id, "handshake complete: connected");

        let listener_socket = authenticated.inner().clone();
        let listener = ListenerTask::new(async move { listener_socket.listen().await }.boxed());
        let sender = SenderTask::new(sender_fut);
        let authenticated_client = authenticated.map(|socket| Self { socket });

        Ok((authenticated_client, listener, sender, keepalive_task))
    }

    /// Start listening for incoming messages.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// * the connection drops unexpectedly
    /// * a message could not be sent or received
    pub async fn listen(&self) -> Result<(), RunError> {
        self.socket.listen().await
    }
}

impl Transport<Sendable> for TokioWebSocketClient {
    type SendError = SendError;
    type RecvError = RecvError;
    type DisconnectionError = DisconnectionError;

    fn disconnect(&self) -> BoxFuture<'_, Result<(), Self::DisconnectionError>> {
        Transport::<Sendable>::disconnect(&self.socket)
    }

    fn send_bytes(&self, bytes: &[u8]) -> BoxFuture<'_, Result<(), Self::SendError>> {
        tracing::trace!(bytes = bytes.len(), "client sending");
        Transport::<Sendable>::send_bytes(&self.socket, bytes)
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, Self::RecvError>> {
        let socket = self.socket.clone();
        async move {
            tracing::debug!("client waiting to receive bytes");
            Transport::<Sendable>::recv_bytes(&socket).await
        }
        .boxed()
    }
}

/// Typed sync messages over the byte transport, decoded by [`MessageTransport`]
/// so undecodable frames follow the same policy as every other transport. For
/// other message types, wrap the client in a [`MessageTransport`].
impl Connection<Sendable, SyncMessage> for TokioWebSocketClient {
    type SendError = SendError;
    type RecvError = MessageRecvError<RecvError>;
    type DisconnectionError = DisconnectionError;

    fn disconnect(&self) -> BoxFuture<'_, Result<(), Self::DisconnectionError>> {
        Transport::<Sendable>::disconnect(self)
    }

    fn send(&self, message: &SyncMessage) -> BoxFuture<'_, Result<(), Self::SendError>> {
        let bytes = message.encode();
        let this = self.socket.clone();
        async move { Transport::<Sendable>::send_bytes(&this, &bytes).await }.boxed()
    }

    fn recv(&self) -> BoxFuture<'_, Result<SyncMessage, Self::RecvError>> {
        let transport = MessageTransport::new(self.socket.clone());
        async move { Connection::<Sendable, SyncMessage>::recv(&transport).await }.boxed()
    }
}

/// Identity, not address: the link registry deduplicates by equality, and two
/// sessions to the same server are separate connections.
impl PartialEq for TokioWebSocketClient {
    fn eq(&self, other: &Self) -> bool {
        self.socket == other.socket
    }
}
