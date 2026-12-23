//! Hyper-based HTTP server for long-poll transport.
//!
//! Handles incoming HTTP requests and routes them to the appropriate handler:
//!
//! | Endpoint            | Method | Purpose                               |
//! |---------------------|--------|---------------------------------------|
//! | `/lp/handshake`     | POST   | Ed25519 mutual authentication         |
//! | `/lp/send`          | POST   | Client sends a message to the server  |
//! | `/lp/recv`          | POST   | Client long-polls for the next message|
//! | `/lp/disconnect`    | POST   | Clean session teardown                |
//!
//! The server is designed to run alongside a WebSocket server on the same
//! TCP listener by dispatching based on request path.

use alloc::{string::ToString, sync::Arc, vec::Vec};
use std::time::{Duration, Instant};

use async_lock::Mutex;
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Buf, Bytes, Incoming},
};
use subduction_core::{
    authenticated::Authenticated,
    handshake::{self, audience::Audience},
    nonce_cache::NonceCache,
    peer::id::PeerId,
    timeout::Timeout,
    timestamp::TimestampSeconds,
};
use subduction_crypto::{
    entropy::{EntropySource, FromEntropy, OsEntropySource},
    signer::Signer,
};

use future_form::{FutureForm, Sendable};
use futures::{
    FutureExt,
    future::{AbortHandle, BoxFuture},
};

use crate::{
    DEFAULT_MAX_BODY_SIZE, DEFAULT_POLL_TIMEOUT_SECS, SESSION_ID_HEADER,
    error::ServerError,
    session::{Activity, SessionEntry, SessionId, SessionStore},
    transport::HttpLongPollTransport,
};

// Allow two more default poll periods for delayed requests and retries.
const SESSION_GRACE_PERIOD: Duration = Duration::from_secs(60);

/// Track download progress as Hyper writes the response.
///
/// Wrap the connection in [`futures::future::Abortable`] and pass its handle
/// here. Enable HTTP/1 vectored writes so Hyper advances the buffer on writes.
/// Expiry or disconnect can then abort an unfinished HTTP/1 response.
/// HTTP/2 shares the connection across streams. This helper neither closes
/// that connection nor resets the individual stream.
pub fn track_response(
    mut response: Response<Full<Bytes>>,
    abort: AbortHandle,
) -> Response<Full<impl Buf>> {
    let activity = response
        .extensions_mut()
        .remove::<(Activity, hyper::Version)>();
    response.map(|body| {
        let bytes = body.into_inner().unwrap_or_default();
        let download = activity.map(|(activity, version)| {
            let handle = Arc::new(abort);
            if matches!(version, hyper::Version::HTTP_10 | hyper::Version::HTTP_11) {
                activity.watch(&handle);
            }
            (activity, handle)
        });
        Full::new(TrackedBytes {
            size: bytes.len(),
            bytes,
            download,
        })
    })
}

// Hyper advances queued buffers as it writes. The guard lives only as long
// as this response, so expiry cannot cancel a later keep-alive request.
struct TrackedBytes {
    size: usize,
    bytes: Bytes,
    download: Option<(Activity, Arc<AbortHandle>)>,
}

impl Buf for TrackedBytes {
    fn remaining(&self) -> usize {
        self.bytes.len()
    }

    fn chunk(&self) -> &[u8] {
        &self.bytes
    }

    fn advance(&mut self, count: usize) {
        self.bytes.advance(count);
        if count != 0
            && let Some((activity, _)) = &self.download
        {
            if self.bytes.is_empty() {
                activity.finish_download(self.size);
                self.download = None;
            } else {
                activity.record(Instant::now());
            }
        }
    }
}

/// Server-side handler state, shared across request handlers.
#[derive(Debug, Clone)]
pub struct LongPollHandler<Sig, O: Timeout<Sendable> + Send + Sync, Ent = OsEntropySource> {
    sessions: SessionStore,
    signer: Sig,
    nonce_cache: Arc<NonceCache>,
    our_peer_id: PeerId,
    discovery_audience: Option<Audience>,
    handshake_max_drift: Duration,
    timeout: O,
    max_body_size: usize,
    poll_timeout: Duration,
    entropy: Ent,
}

impl<Sig: Signer<Sendable> + Clone + Send + Sync, O: Timeout<Sendable> + Clone + Send + Sync>
    LongPollHandler<Sig, O>
{
    /// Create a new long-poll handler. Session IDs come from the platform's
    /// RNG unless [`with_entropy_source`](LongPollHandler::with_entropy_source) sets a source.
    #[must_use]
    pub fn new(
        signer: Sig,
        nonce_cache: Arc<NonceCache>,
        our_peer_id: PeerId,
        discovery_audience: Option<Audience>,
        handshake_max_drift: Duration,
        timeout: O,
    ) -> Self {
        Self {
            sessions: SessionStore::new(),
            signer,
            nonce_cache,
            our_peer_id,
            discovery_audience,
            handshake_max_drift,
            timeout,
            max_body_size: DEFAULT_MAX_BODY_SIZE,
            poll_timeout: Duration::from_secs(DEFAULT_POLL_TIMEOUT_SECS),
            entropy: OsEntropySource,
        }
    }
}

impl<
    Sig: Signer<Sendable> + Clone + Send + Sync,
    O: Timeout<Sendable> + Clone + Send + Sync,
    Ent: EntropySource + Clone + Send + Sync,
> LongPollHandler<Sig, O, Ent>
{
    /// Draw session IDs from `entropy`. They are handed to clients as
    /// session tokens, so the source must be unpredictable.
    #[must_use]
    pub fn with_entropy_source<E: EntropySource>(self, entropy: E) -> LongPollHandler<Sig, O, E> {
        LongPollHandler {
            sessions: self.sessions,
            signer: self.signer,
            nonce_cache: self.nonce_cache,
            our_peer_id: self.our_peer_id,
            discovery_audience: self.discovery_audience,
            handshake_max_drift: self.handshake_max_drift,
            timeout: self.timeout,
            max_body_size: self.max_body_size,
            poll_timeout: self.poll_timeout,
            entropy,
        }
    }

    /// Set the maximum request body size for `POST /lp/send`.
    ///
    /// A larger body is answered with `413 Payload Too Large`. Handshake
    /// bodies are always capped at [`handshake::MAX_MESSAGE_SIZE`].
    #[must_use]
    pub const fn with_max_body_size(mut self, size: usize) -> Self {
        self.max_body_size = size;
        self
    }

    /// Set the long-poll timeout.
    /// The session idle timeout is this duration plus 60 seconds.
    #[must_use]
    pub const fn with_poll_timeout(mut self, timeout: Duration) -> Self {
        self.poll_timeout = timeout;
        self
    }

    /// Access the session store.
    #[must_use]
    pub const fn sessions(&self) -> &SessionStore {
        &self.sessions
    }

    /// Close idle sessions and return the number removed.
    ///
    /// Call periodically, even when no requests arrive. The default idle
    /// timeout is 90 seconds. Each poll renews the session, even if it
    /// returns 204. [`track_response`] allows up to five extra minutes for
    /// buffered downloads, ending that allowance on the next poll.
    pub async fn expire_idle_sessions(&self) -> usize {
        let idle = self.poll_timeout.saturating_add(SESSION_GRACE_PERIOD);
        self.sessions.expire_idle(Instant::now(), idle).await
    }

    /// Route an incoming HTTP request to the appropriate handler.
    ///
    /// Returns an HTTP response. Application errors are mapped to
    /// appropriate status codes — the only way this returns `Err` is if
    /// hyper's response builder itself fails (a bug, not a runtime condition).
    ///
    /// # Errors
    ///
    /// Returns `ServerError` if neither the handler nor the fallback
    /// error response could be built.
    pub async fn handle(
        &self,
        req: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, ServerError> {
        let method = req.method().clone();
        let path = req.uri().path();

        tracing::debug!(method = %method, path = path, "HTTP long-poll request");

        let response = match (&method, path) {
            (&Method::POST, "/lp/handshake") => self.handle_handshake(req).await,
            (&Method::POST, "/lp/send") => self.handle_send(req).await,
            (&Method::POST, "/lp/recv") => self.handle_recv(req).await,
            (&Method::POST, "/lp/disconnect") => self.handle_disconnect(req).await,
            _ => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::from_static(b"not found")))
                .map_err(ServerError::from),
        };

        match response {
            Ok(resp) => Ok(resp),
            Err(e) => {
                let status = e.status();
                // A 4xx is the client's fault, not ours: tell it why, but
                // don't log an error.
                if status.is_client_error() {
                    tracing::warn!(error = %e, %status, "request rejected");
                } else {
                    tracing::error!(error = %e, %status, "handler error");
                }
                Ok(error_response(status, &e)?)
            }
        }
    }

    /// Handle `POST /lp/handshake`.
    ///
    /// The client sends `Signed<Challenge>` bytes in the request body.
    /// The server responds with `Signed<Response>` bytes and a session ID header.
    /// The client is not authenticated yet, so its body is capped at
    /// [`handshake::MAX_MESSAGE_SIZE`], not at the configured body limit.
    async fn handle_handshake(
        &self,
        req: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, ServerError> {
        let body = read_body(req, handshake::MAX_MESSAGE_SIZE, None).await?;

        let response_slot: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));

        let http_handshake = HttpHandshake {
            challenge_bytes: Some(body),
            response_slot: response_slot.clone(),
        };

        let now = TimestampSeconds::now();

        let result = handshake::respond::<Sendable, _, _, _, _>(
            http_handshake,
            |_handshake, peer_id| {
                let conn = HttpLongPollTransport::new(peer_id);
                (conn.clone(), conn)
            },
            &self.signer,
            &self.nonce_cache,
            self.our_peer_id,
            self.discovery_audience,
            now,
            self.handshake_max_drift,
        )
        .await;

        let response_bytes = response_slot.lock().await.take();

        match result {
            Ok((authenticated, conn)) => {
                let peer_id = authenticated.peer_id();
                let session_id = SessionId::from_entropy(&self.entropy);

                tracing::info!(
                    peer = %peer_id,
                    session = %session_id,
                    "HTTP long-poll handshake complete"
                );

                self.sessions
                    .insert(
                        session_id,
                        SessionEntry {
                            peer_id,
                            connection: conn.clone(),
                            authenticated: Some(authenticated),
                        },
                    )
                    .await;

                let response_bytes = response_bytes.ok_or(ServerError::HandshakeNoResponse)?;

                Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header(SESSION_ID_HEADER, session_id.to_hex())
                    .header("content-type", "application/octet-stream")
                    .body(Full::new(Bytes::from(response_bytes)))?)
            }
            Err(e) => {
                tracing::warn!(error = %e, "handshake failed");

                if let Some(response_bytes) = response_bytes {
                    Ok(Response::builder()
                        .status(StatusCode::UNAUTHORIZED)
                        .header("content-type", "application/octet-stream")
                        .body(Full::new(Bytes::from(response_bytes)))?)
                } else {
                    Ok(Response::builder()
                        .status(StatusCode::UNAUTHORIZED)
                        .body(Full::new(Bytes::from(e.to_string())))?)
                }
            }
        }
    }

    /// Handle `POST /lp/send`.
    ///
    /// The client sends a binary-encoded message in the body.
    async fn handle_send(
        &self,
        req: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, ServerError> {
        let session_id = extract_session_id(&req)?;
        let (entry, activity) = self
            .sessions
            .for_request(&session_id, |a| a.record(Instant::now()))
            .await
            .ok_or(ServerError::SessionNotFound)?;

        // Expiry and disconnect must release even a partially buffered upload.
        let closed = entry.connection.closed();
        let read = read_body(req, self.max_body_size, Some(&activity));
        futures::pin_mut!(closed, read);
        let body = match futures::future::select(closed, read).await {
            futures::future::Either::Left(_) => return Err(ServerError::SessionNotFound),
            futures::future::Either::Right((body, _)) => body?,
        };

        tracing::debug!(
            peer = %entry.peer_id,
            bytes = body.len(),
            "POST /lp/send"
        );

        entry
            .connection
            .push_inbound(body)
            .await
            .map_err(|_| ServerError::SessionNotFound)?;

        Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Full::new(Bytes::new()))?)
    }

    /// Handle `POST /lp/recv`.
    ///
    /// Long-polls until an outbound message is available or the poll timeout expires.
    async fn handle_recv(
        &self,
        req: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, ServerError> {
        let session_id = extract_session_id(&req)?;
        let (entry, activity) = self
            .sessions
            .for_request(&session_id, Activity::begin_poll)
            .await
            .ok_or(ServerError::SessionNotFound)?;

        tracing::debug!(peer = %entry.peer_id, "POST /lp/recv: waiting");

        let pull_fut = Sendable::from_future(async move { entry.connection.pull_outbound().await });

        match self.timeout.timeout(self.poll_timeout, pull_fut).await {
            Ok(Ok(bytes)) => {
                tracing::debug!(bytes = bytes.len(), "POST /lp/recv: delivering");
                Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/octet-stream")
                    .extension((activity, req.version()))
                    .body(Full::new(Bytes::from(bytes)))?)
            }
            Ok(Err(_)) => {
                tracing::debug!("POST /lp/recv: channel closed");
                Ok(Response::builder()
                    .status(StatusCode::GONE)
                    .body(Full::new(Bytes::from_static(b"session closed")))?)
            }
            Err(_timed_out) => {
                tracing::debug!("POST /lp/recv: poll timeout");
                Ok(Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(Full::new(Bytes::new()))?)
            }
        }
    }

    /// Handle `POST /lp/disconnect`.
    async fn handle_disconnect(
        &self,
        req: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, ServerError> {
        let session_id = extract_session_id(&req)?;

        if let Some(entry) = self.sessions.remove(&session_id).await {
            tracing::info!(
                peer = %entry.peer_id,
                session = %session_id,
                "POST /lp/disconnect"
            );
            entry.connection.close();
        }

        Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Full::new(Bytes::new()))?)
    }

    /// Take the authenticated connection for a session (for Subduction registration).
    ///
    /// This removes the `Authenticated` wrapper from the session entry.
    /// The caller is responsible for registering it with `Subduction`.
    pub async fn take_authenticated(
        &self,
        session_id: &SessionId,
    ) -> Option<Authenticated<HttpLongPollTransport, Sendable>> {
        self.sessions.take_authenticated(session_id).await
    }
}

/// In-memory handshake transport for HTTP request-response.
///
/// Satisfies the `Handshake<Sendable>` trait by:
/// 1. Yielding pre-loaded challenge bytes on `recv()`
/// 2. Storing response bytes in a shared slot on `send()`
///
/// After `respond()` completes, the caller reads the response bytes
/// from the shared `response_slot`.
struct HttpHandshake {
    challenge_bytes: Option<Vec<u8>>,
    response_slot: Arc<Mutex<Option<Vec<u8>>>>,
}

impl subduction_core::handshake::Handshake<Sendable> for HttpHandshake {
    type Error = ServerError;

    fn send(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(), Self::Error>> {
        let slot = self.response_slot.clone();
        async move {
            *slot.lock().await = Some(bytes);
            Ok(())
        }
        .boxed()
    }

    fn recv(&mut self) -> BoxFuture<'_, Result<Vec<u8>, Self::Error>> {
        let bytes = self.challenge_bytes.take();
        async move { bytes.ok_or(ServerError::HandshakeNoChallenge) }.boxed()
    }
}

/// Extract the session ID from the `X-Session-Id` header.
fn extract_session_id<T>(req: &Request<T>) -> Result<SessionId, ServerError> {
    let header_value = req
        .headers()
        .get(SESSION_ID_HEADER)
        .ok_or(ServerError::InvalidSessionId)?;

    let header_str = header_value
        .to_str()
        .map_err(|_| ServerError::InvalidSessionId)?;

    SessionId::from_hex(header_str).ok_or(ServerError::InvalidSessionId)
}

/// Read the request body up to `max_size` bytes.
///
/// A body whose declared length (`Content-Length`) is over the limit is
/// refused without buffering any of it, and one that goes over while
/// streaming is refused at that point, so an oversized body is never fully
/// buffered. Either way the rest is then discarded, up to [`DRAIN_LIMIT`],
/// so the client reads the `413` instead of a connection reset.
async fn read_body(
    req: Request<Incoming>,
    max_size: usize,
    activity: Option<&Activity>,
) -> Result<Vec<u8>, ServerError> {
    let max = u64::try_from(max_size).unwrap_or(u64::MAX);
    let declared_too_large = req.body().size_hint().lower() > max;
    let mut body = req.into_body();
    if declared_too_large {
        drain(&mut body).await;
        return Err(ServerError::BodyTooLarge);
    }

    let mut buf = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| ServerError::BodyRead(alloc::boxed::Box::new(e)))?;
        if let Some(data) = frame.data_ref() {
            if buf.len().saturating_add(data.len()) > max_size {
                drain(&mut body).await;
                return Err(ServerError::BodyTooLarge);
            }
            if !data.is_empty()
                && let Some(activity) = activity
            {
                activity.record(Instant::now());
            }
            buf.extend_from_slice(data);
        }
    }

    Ok(buf)
}

/// How much of a refused body [`read_body`] discards before answering.
///
/// Closing a connection with request bytes still unread makes the kernel
/// send a reset, and the client can lose the `413` that was already sent.
/// Reading and dropping the rest avoids that for a body somewhat over the
/// limit. Past this, the client gets the reset: the server will not spend
/// unbounded time on a body it has refused.
const DRAIN_LIMIT: usize = 1024 * 1024;

/// Discard up to [`DRAIN_LIMIT`] bytes of `body`, without buffering them.
async fn drain(body: &mut Incoming) {
    let mut discarded = 0usize;
    while discarded < DRAIN_LIMIT {
        match body.frame().await {
            Some(Ok(frame)) => {
                discarded = discarded.saturating_add(frame.data_ref().map_or(0, Bytes::len));
            }
            Some(Err(_)) | None => break,
        }
    }
}

/// Build a simple error response.
fn error_response(
    status: StatusCode,
    err: &ServerError,
) -> Result<Response<Full<Bytes>>, hyper::http::Error> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(err.to_string())))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const IDLE: Duration = Duration::from_secs(90);

    #[test]
    fn buffered_download_allowance_ends_on_the_next_poll() {
        let activity = Activity::new();
        let (abort, _) = AbortHandle::new_pair();
        let mut response = Response::new(Full::new(Bytes::from_static(&[0; 8192])));
        response
            .extensions_mut()
            .insert((activity.clone(), hyper::Version::HTTP_11));
        let mut bytes = track_response(response, abort.clone())
            .into_body()
            .into_inner()
            .expect("nonempty body");
        bytes.advance(bytes.remaining());
        assert!(!activity.idle(Instant::now() + IDLE, IDLE));
        activity.begin_poll();
        assert!(activity.idle(Instant::now() + IDLE, IDLE));
        activity.close();
        assert!(!abort.is_aborted(), "the socket may have been reused");
    }

    #[test]
    fn buffered_download_allowance_is_bounded() {
        let activity = Activity::new();
        activity.finish_download(usize::MAX);
        let finished = Instant::now();
        let deadline = finished + Duration::from_secs(300) + IDLE;
        assert!(activity.idle(deadline, IDLE));

        // Uploads renew the session without restarting the download allowance.
        let upload = finished + Duration::from_secs(240);
        activity.record(upload);
        assert!(!activity.idle(upload + IDLE, IDLE));
        assert!(activity.idle(deadline, IDLE));
        activity.record(deadline);
        assert!(!activity.idle(deadline, IDLE));
        assert!(activity.idle(deadline + IDLE, IDLE));
    }
}
