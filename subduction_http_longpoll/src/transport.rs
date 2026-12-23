//! HTTP long-poll connection implementing [`Transport<Async>`].
//!
//! Unlike the WebSocket transport, the server has no background listener/sender
//! tasks. Instead, the HTTP server's request handlers directly push to and
//! pull from the internal channels:
//!
//! ```text
//! POST /lp/send   ──► inbound_writer  ──► inbound_reader  ──► recv_bytes()
//! send_bytes()    ──► outbound_tx     ──► outbound_rx      ──► POST /lp/recv
//! ```
//!
//! The `call()` method delegates request-response correlation to the shared
//! [`Multiplexer`](subduction_core::multiplexer::Multiplexer), identical to other transports.

use alloc::{sync::Arc, vec::Vec};
use core::sync::atomic::{AtomicU64, Ordering};

use async_lock::Mutex;
use future_form::{FutureForm, Local, Sendable, future_form};
use subduction_core::{peer::id::PeerId, transport::Transport};

use crate::error::{DisconnectionError, RecvError, SendError};

/// Labels each transport's log lines. Unique within the process; it carries
/// no identity (equality compares the shared state itself).
static NEXT_CHAN_ID: AtomicU64 = AtomicU64::new(0);

/// Channel capacity for outbound messages (server → client via `/lp/recv`).
const OUTBOUND_CHANNEL_CAPACITY: usize = 1024;

/// Channel capacity for inbound messages (client → server via `/lp/send`).
const INBOUND_CHANNEL_CAPACITY: usize = 128;

/// An outbound message, plus its enqueue instant under the `metrics` feature so
/// the drain side can record queue dwell. Without the feature the timestamp
/// field is gone — a zero-overhead newtype, and no `std::time` on wasm.
struct Outbound {
    bytes: Vec<u8>,
    #[cfg(feature = "metrics")]
    enqueued: std::time::Instant,
}

impl Outbound {
    // Const-eligible only without `metrics` (`Instant::now()` isn't const).
    #[allow(clippy::missing_const_for_fn)]
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            #[cfg(feature = "metrics")]
            enqueued: std::time::Instant::now(),
        }
    }
}

/// Shared interior state for an HTTP long-poll connection.
///
/// This struct is wrapped in an `Arc` so that clones share the same channels
/// and the client task cancellation guard.
#[derive(Debug)]
pub(crate) struct Driver {
    chan_id: u64,
    peer_id: PeerId,

    /// Raw bytes from `send_bytes()` / `call()` → picked up by `/lp/recv` handler.
    outbound_tx: async_channel::Sender<Outbound>,

    /// Raw bytes from `/lp/send` handler → picked up by `recv_bytes()`.
    inbound_writer: async_channel::Sender<Vec<u8>>,
    /// Server-facing receiver: the `/lp/recv` handler drains this.
    outbound_rx: async_channel::Receiver<Outbound>,

    /// Optional cancellation sender for caller-managed tasks. Set via
    /// [`HttpLongPollTransport::set_cancel_guard`] after construction.
    cancel_guard: Mutex<Option<async_channel::Sender<()>>>,
}

/// An HTTP long-poll connection that implements [`Transport<Async>`].
///
/// Created during handshake and stored in the [`SessionStore`](crate::session::SessionStore).
/// The server's HTTP handlers interact with this connection's channels to
/// bridge HTTP request-response pairs to Subduction's bidirectional protocol.
#[derive(Debug, Clone)]
pub struct HttpLongPollTransport {
    inner: Arc<Driver>,
    // Only application handles hold the reader. Dropping the last one
    // closes the channel and wakes both client tasks.
    inbound_reader: async_channel::Receiver<Vec<u8>>,
}

impl HttpLongPollTransport {
    /// Create a new HTTP long-poll connection for the given peer.
    #[must_use]
    pub fn new(peer_id: PeerId) -> Self {
        let (inbound_writer, inbound_reader) = async_channel::bounded(INBOUND_CHANNEL_CAPACITY);
        let (outbound_tx, outbound_rx) = async_channel::bounded(OUTBOUND_CHANNEL_CAPACITY);
        let chan_id = NEXT_CHAN_ID.fetch_add(1, Ordering::Relaxed);

        Self {
            inner: Arc::new(Driver {
                chan_id,
                peer_id,
                outbound_tx,
                inbound_writer,
                outbound_rx,
                cancel_guard: Mutex::new(None),
            }),
            inbound_reader,
        }
    }

    /// Store the cancel-channel sender so that background poll/send tasks stay
    /// alive for as long as this connection (and its clones) exist.
    ///
    /// When the connection is closed via [`Self::close`] or all clones are
    /// dropped, the guard is released and the tasks exit.
    pub async fn set_cancel_guard(&self, guard: async_channel::Sender<()>) {
        *self.inner.cancel_guard.lock().await = Some(guard);
    }

    pub(crate) fn driver(&self) -> Arc<Driver> {
        self.inner.clone()
    }

    #[cfg(feature = "server")]
    pub(crate) async fn closed(&self) {
        self.inner.inbound_writer.closed().await;
    }

    /// Push raw inbound bytes into the connection's channels.
    ///
    /// Called by HTTP handlers (server's `POST /lp/send`) or the client poll
    /// loop when a message arrives from the remote peer.
    ///
    /// All bytes go to the inbound channel for `recv_bytes()`. Response routing
    /// is handled by
    /// [`Subduction::listen`](subduction_core::subduction::Subduction::listen).
    ///
    /// # Errors
    ///
    /// Returns an error if the inbound channel is closed.
    pub async fn push_inbound(
        &self,
        bytes: Vec<u8>,
    ) -> Result<(), async_channel::SendError<Vec<u8>>> {
        self.inner.push_inbound(bytes).await
    }

    /// Pull the next outbound bytes destined for the client (via `POST /lp/recv`).
    ///
    /// Blocks until bytes are available or the channel closes.
    ///
    /// # Errors
    ///
    /// Returns an error if the outbound channel is closed.
    pub async fn pull_outbound(&self) -> Result<Vec<u8>, async_channel::RecvError> {
        self.inner.pull_outbound().await
    }

    /// Close the connection's channels, discard unsent messages and cancel background tasks.
    /// This does not send an HTTP disconnect request.
    pub fn close(&self) {
        self.inner.close();
    }
}

impl Driver {
    pub(crate) async fn push_inbound(
        &self,
        bytes: Vec<u8>,
    ) -> Result<(), async_channel::SendError<Vec<u8>>> {
        #[cfg(feature = "metrics")]
        subduction_core::metrics::network_frame("longpoll", "received", bytes.len());
        self.inbound_writer.send(bytes).await
    }

    pub(crate) async fn pull_outbound(&self) -> Result<Vec<u8>, async_channel::RecvError> {
        let item = self.outbound_rx.recv().await?;

        #[cfg(feature = "metrics")]
        {
            subduction_core::metrics::outbound_queue_dwell(
                "longpoll",
                item.enqueued.elapsed().as_secs_f64(),
                self.outbound_rx.len(),
            );
            subduction_core::metrics::network_frame("longpoll", "sent", item.bytes.len());
        }

        Ok(item.bytes)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.inbound_writer.is_closed()
    }

    pub(crate) async fn run_until_closed(&self, task: impl Future<Output = ()>) {
        let closed = core::pin::pin!(self.inbound_writer.closed());
        let task = core::pin::pin!(task);
        futures::future::select(closed, task).await;
        self.close();
    }

    fn close(&self) {
        self.inbound_writer.close();
        if self.outbound_tx.close() {
            // Closing a channel leaves its queued messages allocated until
            // the last handle drops. No task will send these now.
            while self.outbound_rx.try_recv().is_ok() {}
        }
        // Clear the cancel guard synchronously (try_lock avoids blocking close).
        if let Some(mut guard) = self.cancel_guard.try_lock() {
            *guard = None;
        }
    }
}

#[future_form(Sendable, Local)]
impl<Async: FutureForm> Transport<Async> for HttpLongPollTransport {
    type SendError = SendError;
    type RecvError = RecvError;
    type DisconnectionError = DisconnectionError;

    fn disconnect(&self) -> Async::Future<'_, Result<(), Self::DisconnectionError>> {
        tracing::info!(peer_id = %self.inner.peer_id, "HttpLongPoll::disconnect");
        let conn = self.clone();
        Async::from_future(async move {
            conn.close();
            Ok(())
        })
    }

    fn send_bytes(&self, bytes: &[u8]) -> Async::Future<'_, Result<(), Self::SendError>> {
        tracing::debug!(
            bytes = bytes.len(),
            peer = %self.inner.peer_id,
            "http-lp: sending outbound bytes"
        );

        let item = Outbound::new(bytes.to_vec());
        let tx = self.inner.outbound_tx.clone();
        Async::from_future(async move {
            // Try the fast path first (metrics only) so a full channel —
            // backpressure from a slow/absent poller — is counted before await.
            #[cfg(feature = "metrics")]
            let item = match tx.try_send(item) {
                Ok(()) => return Ok(()),
                Err(async_channel::TrySendError::Closed(_)) => return Err(SendError),
                Err(async_channel::TrySendError::Full(item)) => {
                    subduction_core::metrics::outbound_send_blocked("longpoll");
                    item
                }
            };
            tx.send(item).await.map_err(|_| SendError)?;
            Ok(())
        })
    }

    fn recv_bytes(&self) -> Async::Future<'_, Result<Vec<u8>, Self::RecvError>> {
        let chan = self.inbound_reader.clone();
        tracing::debug!(
            chan_id = self.inner.chan_id,
            peer = %self.inner.peer_id,
            "waiting on recv"
        );

        Async::from_future(async move {
            let bytes = chan.recv().await.map_err(|_| {
                tracing::debug!("inbound channel closed");
                RecvError
            })?;

            tracing::debug!(bytes = bytes.len(), "recv: inbound bytes");
            Ok(bytes)
        })
    }
}

impl PartialEq for HttpLongPollTransport {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use subduction_core::connection::message::SyncMessage;

    #[tokio::test]
    async fn peer_id_preserved() {
        let peer_id = PeerId::new([1u8; 32]);
        let conn = HttpLongPollTransport::new(peer_id);

        assert_eq!(conn.inner.peer_id, peer_id);
    }

    #[tokio::test]
    async fn push_inbound_and_recv() {
        use sedimentree_core::id::SedimentreeId;
        use subduction_core::{
            connection::{Connection, message::RemoveSubscriptions},
            transport::message::MessageTransport,
        };

        let peer_id = PeerId::new([2u8; 32]);
        let conn = HttpLongPollTransport::new(peer_id);

        let msg = SyncMessage::RemoveSubscriptions(RemoveSubscriptions {
            ids: alloc::vec![SedimentreeId::from_bytes([0u8; 32])],
        });

        conn.push_inbound(msg.encode()).await.expect("push ok");
        let mt = MessageTransport::new(conn);
        let received = Connection::<Sendable, SyncMessage>::recv(&mt)
            .await
            .expect("recv ok");

        assert!(matches!(received, SyncMessage::RemoveSubscriptions(_)));
    }

    #[tokio::test]
    async fn send_and_pull_outbound() {
        use sedimentree_core::id::SedimentreeId;
        use subduction_core::{
            connection::{Connection, message::RemoveSubscriptions},
            transport::message::MessageTransport,
        };

        let peer_id = PeerId::new([3u8; 32]);
        let conn = HttpLongPollTransport::new(peer_id);

        let msg = SyncMessage::RemoveSubscriptions(RemoveSubscriptions {
            ids: alloc::vec![SedimentreeId::from_bytes([0u8; 32])],
        });

        let mt = MessageTransport::new(conn.clone());
        Connection::<Sendable, SyncMessage>::send(&mt, &msg)
            .await
            .expect("send ok");
        let pulled = conn.pull_outbound().await.expect("pull ok");
        let decoded = SyncMessage::try_decode(&pulled).expect("decode ok");

        assert!(matches!(decoded, SyncMessage::RemoveSubscriptions(_)));
    }
}
