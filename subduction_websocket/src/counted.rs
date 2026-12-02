//! A stream wrapper that records inbound reads, so the keepalive can tell a
//! peer that is busy sending to us from a dead one.
//!
//! # Why this exists
//!
//! tungstenite keeps a partial frame in its own buffer and surfaces nothing
//! until the frame is complete. A peer uploading one large message therefore
//! looks silent from above, and its pong to our ping waits behind that frame
//! on the wire. Wrapping the socket _under_ tungstenite lets the keepalive see
//! bytes as they arrive:
//!
//! ```text
//! socket ──▶ Counted ──▶ tungstenite ──▶ WebSocket ──▶ keepalive
//!               │                                         ▲
//!               └──────────── InboundProgress ────────────┘
//! ```
//!
//! Wrap the socket before the WebSocket upgrade, then pass
//! [`Counted::progress`] to
//! [`WebSocket::new_with_keepalive`](crate::websocket::WebSocket::new_with_keepalive):
//!
//! ```ignore
//! let tcp = Counted::new(tcp);
//! let inbound = tcp.progress();
//! let ws = accept_hdr_async_with_config(tcp, callback, Some(config)).await?;
//! let (ws, sender, keepalive) =
//!     WebSocket::new_with_keepalive(ws, inbound, peer_id, KeepAlive::balanced(), TokioSleeper);
//! ```
//!
//! # Handshake budget
//!
//! tungstenite reads a message under the limit fixed when the socket is
//! upgraded, which is the large general limit. Before the peer has
//! authenticated, that lets anyone make the server buffer that much per
//! connection. [`Counted::with_handshake_budget`] caps the bytes read until
//! the handshake completes; going over fails the read. Passing the stream's
//! progress handle to
//! [`WebSocket::new_with_keepalive`](crate::websocket::WebSocket::new_with_keepalive)
//! (which happens once the handshake succeeds) lifts the cap; without a
//! keepalive, call [`InboundProgress::end_handshake`].
//!
//! Use it on the accepting side. A client cannot send anything further until
//! it has our handshake response, so nothing it sends after authenticating
//! is read before the cap is lifted. A dialing side has no such guarantee:
//! the server may start sending as soon as it has answered.
//!
//! # Cost
//!
//! The count goes up once per read that returns data, not once per byte:
//! one relaxed atomic add beside each socket read, one more while a
//! handshake budget is set, and one shared counter per connection.

use alloc::sync::Arc;
use core::{
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
};

use futures_util::{
    AsyncRead, AsyncWrite,
    io::{self, IoSlice, IoSliceMut},
};
use subduction_core::handshake;

/// Bytes an accepted connection may send before its handshake completes.
///
/// Covers the HTTP upgrade request, when it is read through the same
/// stream, and one handshake message of up to
/// [`handshake::MAX_MESSAGE_SIZE`].
pub const HANDSHAKE_READ_BUDGET: u64 = 2 * handshake::MAX_MESSAGE_SIZE as u64;

/// No budget: reads are only counted.
const UNLIMITED: u64 = u64::MAX;

/// A stream that records each read that returns data.
///
/// Implements the `futures` I/O traits, and with the `tokio_base` feature the
/// `tokio` ones, so it can sit directly on a `TcpStream` or under any adapter.
#[derive(Debug)]
pub struct Counted<S> {
    inner: S,
    reads: InboundProgress,
}

impl<S> Counted<S> {
    /// Wrap `inner`, counting from zero.
    #[must_use]
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            reads: InboundProgress::new(),
        }
    }

    /// Wrap `inner`, failing any read that takes the bytes read past
    /// `budget` until the handshake completes. See the
    /// [module docs](self#handshake-budget).
    #[must_use]
    pub fn with_handshake_budget(inner: S, budget: u64) -> Self {
        Self {
            inner,
            reads: InboundProgress::with_budget(budget),
        }
    }

    /// A handle to this stream's inbound progress, for a keepalive to watch.
    #[must_use]
    pub fn progress(&self) -> InboundProgress {
        self.reads.clone()
    }

    /// The wrapped stream.
    #[must_use]
    pub const fn get_ref(&self) -> &S {
        &self.inner
    }

    /// The wrapped stream, mutably. Reads through it are not counted.
    pub const fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// Unwrap the stream.
    #[must_use]
    pub fn into_inner(self) -> S {
        self.inner
    }
}

/// Evidence that bytes are arriving on one connection.
///
/// Outside this crate, only [`Counted::progress`] produces one, so a
/// keepalive that requires it always watches a real stream.
#[derive(Debug, Clone)]
pub struct InboundProgress(Arc<Progress>);

#[derive(Debug)]
struct Progress {
    reads: AtomicU64,

    /// Bytes still allowed before the handshake completes, or [`UNLIMITED`].
    budget_left: AtomicU64,

    /// The budget it started from, for the error.
    budget: u64,
}

impl InboundProgress {
    /// A counter that no stream feeds, for a connection without keepalive.
    pub(crate) fn new() -> Self {
        Self::with_budget(UNLIMITED)
    }

    fn with_budget(budget: u64) -> Self {
        Self(Arc::new(Progress {
            reads: AtomicU64::new(0),
            budget_left: AtomicU64::new(budget),
            budget,
        }))
    }

    /// Lift the stream's handshake budget, if it has one. Idempotent.
    ///
    /// [`WebSocket::new_with_keepalive`](crate::websocket::WebSocket::new_with_keepalive)
    /// calls this; call it directly only for a connection built without one.
    pub fn end_handshake(&self) {
        self.0.budget_left.store(UNLIMITED, Ordering::Release);
    }

    /// The number of reads that returned data so far. Only compared against
    /// an earlier value from the same handle.
    pub(crate) fn load(&self) -> u64 {
        self.0.reads.load(Ordering::Relaxed)
    }

    /// Record one read that returned `bytes`, charging them to the handshake
    /// budget while one is set.
    pub(crate) fn record(&self, bytes: usize) -> Result<(), HandshakeBudgetExceeded> {
        self.0.reads.fetch_add(1, Ordering::Relaxed);
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.0
            .budget_left
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                if left == UNLIMITED {
                    Some(left)
                } else {
                    left.checked_sub(bytes)
                }
            })
            .map(|_| ())
            .map_err(|_| HandshakeBudgetExceeded {
                budget: self.0.budget,
            })
    }
}

/// A peer sent more than its handshake budget before authenticating.
///
/// Surfaces as the [`io::Error`] of the read that went over, with kind
/// [`io::ErrorKind::InvalidData`].
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("peer sent more than {budget} bytes before completing the handshake")]
pub struct HandshakeBudgetExceeded {
    budget: u64,
}

impl From<HandshakeBudgetExceeded> for io::Error {
    fn from(exceeded: HandshakeBudgetExceeded) -> Self {
        Self::new(io::ErrorKind::InvalidData, exceeded)
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Counted<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = poll
            && n > 0
        {
            this.reads.record(n)?;
        }
        poll
    }

    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_read_vectored(cx, bufs);
        if let Poll::Ready(Ok(n)) = poll
            && n > 0
        {
            this.reads.record(n)?;
        }
        poll
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Counted<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_close(cx)
    }
}

#[cfg(feature = "tokio_base")]
impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Counted<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let poll = Pin::new(&mut this.inner).poll_read(cx, buf);
        let read = buf.filled().len().saturating_sub(before);
        if matches!(poll, Poll::Ready(Ok(()))) && read > 0 {
            this.reads.record(read)?;
        }
        poll
    }
}

#[cfg(feature = "tokio_base")]
impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Counted<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use futures::{AsyncReadExt, AsyncWriteExt, io::Cursor};
    use testresult::TestResult;

    use super::Counted;

    #[tokio::test]
    async fn counts_reads_that_return_data_but_not_eof() -> TestResult {
        let mut stream = Counted::new(Cursor::new(vec![1u8, 2, 3, 4, 5]));
        let progress = stream.progress();
        let mut buf = [0u8; 2];

        assert_eq!(stream.read(&mut buf).await?, 2);
        assert_eq!(stream.read(&mut buf).await?, 2);
        assert_eq!(progress.load(), 2);

        assert_eq!(stream.read(&mut buf).await?, 1);
        assert_eq!(stream.read(&mut buf).await?, 0, "EOF");
        assert_eq!(progress.load(), 3, "EOF is not progress");
        Ok(())
    }

    #[tokio::test]
    async fn writes_pass_through_and_are_not_counted() -> TestResult {
        let mut stream = Counted::new(Cursor::new(Vec::new()));
        let progress = stream.progress();

        stream.write_all(b"hello").await?;
        stream.flush().await?;

        assert_eq!(progress.load(), 0);
        assert_eq!(stream.into_inner().into_inner(), b"hello");
        Ok(())
    }

    #[tokio::test]
    async fn a_read_past_the_handshake_budget_fails() -> TestResult {
        let mut stream = Counted::with_handshake_budget(Cursor::new(vec![0u8; 10]), 6);
        let mut buf = [0u8; 4];

        assert_eq!(stream.read(&mut buf).await?, 4, "within the budget");
        let err = match stream.read(&mut buf).await {
            Ok(n) => return Err(format!("read {n} bytes past the budget").into()),
            Err(err) => err,
        };
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            err.get_ref()
                .and_then(|e| e.downcast_ref::<super::HandshakeBudgetExceeded>())
                .is_some(),
            "{err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn ending_the_handshake_lifts_the_budget() -> TestResult {
        let mut stream = Counted::with_handshake_budget(Cursor::new(vec![0u8; 10]), 4);
        let mut buf = [0u8; 4];

        assert_eq!(stream.read(&mut buf).await?, 4, "exactly the budget");
        stream.progress().end_handshake();
        assert_eq!(stream.read(&mut buf).await?, 4);
        assert_eq!(stream.read(&mut buf).await?, 2);
        assert_eq!(stream.progress().load(), 3, "reads are still counted");
        Ok(())
    }
}
