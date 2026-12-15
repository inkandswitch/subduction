//! Typed message layer over a [`Transport`](super::Transport).
//!
//! [`MessageTransport<T>`] wraps any transport and provides
//! [`Connection<K, M>`](crate::connection::Connection) for any
//! `M: Encode + Decode`. The `M` parameter is phantom — no runtime
//! overhead.

use future_form::{FutureForm, Local, Sendable, future_form};
use sedimentree_core::codec::{decode::Decode, encode::Encode, error::DecodeError};

use super::Transport;
use crate::connection::Connection;

/// How many frames in a row may fail to decode before `recv` gives up.
///
/// A peer on another protocol version sends the odd frame this side cannot
/// read among many it can, so a few in a row are skipped. A peer, or a
/// transport, whose frames almost never decode is not speaking a protocol
/// this side understands; past this many in a row the stream ends with
/// [`MessageRecvError::Undecodable`] instead of staying open while delivering
/// nothing.
pub const MAX_CONSECUTIVE_UNDECODABLE: usize = 64;

/// Typed message layer over a [`Transport`].
///
/// Wraps a transport and provides [`Connection<K, M>`] for any
/// `M: Encode + Decode`. The `M` parameter is phantom — no runtime
/// overhead.
///
/// # Example
///
/// ```ignore
/// let ws: WebSocket = ...;
/// let conn: MessageTransport<WebSocket> = MessageTransport::new(ws);
/// // conn now implements Connection<K, SyncMessage>, Connection<K, WireMessage>, etc.
/// ```
#[derive(Clone, PartialEq)]
pub struct MessageTransport<T> {
    inner: T,
}

impl<T: core::fmt::Debug> core::fmt::Debug for MessageTransport<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("MessageTransport")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<T> MessageTransport<T> {
    /// Wrap a transport.
    pub const fn new(inner: T) -> Self {
        Self { inner }
    }

    /// Access the inner transport.
    pub const fn inner(&self) -> &T {
        &self.inner
    }

    /// Consume and return the inner transport.
    pub fn into_inner(self) -> T {
        self.inner
    }
}

#[future_form(
    Sendable where
        T: Transport<Sendable> + Send + Sync,
        T::SendError: Send + 'static,
        T::RecvError: Send + 'static,
        T::DisconnectionError: Send + 'static,
        WireMsg: Encode + Decode + Send + 'static,
    Local where
        T: Transport<Local>,
        WireMsg: Encode + Decode + 'static
)]
impl<Async: FutureForm, T, WireMsg> Connection<Async, WireMsg> for MessageTransport<T> {
    type DisconnectionError = T::DisconnectionError;
    type SendError = T::SendError;
    type RecvError = MessageRecvError<T::RecvError>;

    fn disconnect(&self) -> Async::Future<'_, Result<(), Self::DisconnectionError>> {
        self.inner.disconnect()
    }

    fn send(&self, message: &WireMsg) -> Async::Future<'_, Result<(), Self::SendError>> {
        let bytes = message.encode();
        Async::from_future(async move { self.inner.send_bytes(&bytes).await })
    }

    /// Receive the next frame that decodes as `WireMsg`.
    ///
    /// Undecodable frames are logged and skipped rather than ending the
    /// connection. [`Transport::recv_bytes`] yields whole frames, so a bad
    /// frame cannot desynchronize the ones after it, and dropping the link
    /// would also discard every valid frame that follows — turning one
    /// peer's version skew (an unknown schema) or bug (a malformed frame)
    /// into an outage.
    ///
    /// The stream ends on a transport error, or after
    /// [`MAX_CONSECUTIVE_UNDECODABLE`] undecodable frames in a row: a link
    /// that only carries frames this side cannot read is closed rather than
    /// kept open delivering nothing.
    fn recv(&self) -> Async::Future<'_, Result<WireMsg, Self::RecvError>> {
        Async::from_future(async move {
            let mut undecodable = 0;
            loop {
                let bytes = self
                    .inner
                    .recv_bytes()
                    .await
                    .map_err(MessageRecvError::Transport)?;
                match WireMsg::try_decode(&bytes) {
                    Ok(msg) => break Ok(msg),
                    Err(error) => {
                        skip_undecodable(&bytes, &error);
                        undecodable += 1;
                        if undecodable >= MAX_CONSECUTIVE_UNDECODABLE {
                            tracing::warn!(
                                frames = undecodable,
                                "no frame in a row decoded; closing the connection"
                            );
                            break Err(MessageRecvError::Undecodable(error));
                        }
                    }
                }
            }
        })
    }
}

fn skip_undecodable(bytes: &[u8], error: &DecodeError) {
    #[cfg(feature = "metrics")]
    crate::metrics::frame_undecodable();

    // The schema prefix names the protocol and version that was sent, which
    // is what an operator needs to spot version skew.
    tracing::warn!(
        schema = %bytes.get(..4).unwrap_or(bytes).escape_ascii(),
        len = bytes.len(),
        %error,
        "skipping undecodable frame"
    );
}

/// Why [`MessageTransport`]'s `recv` ended the stream.
#[derive(Debug, thiserror::Error)]
pub enum MessageRecvError<R: core::error::Error> {
    /// The transport's recv failed: the link is gone.
    #[error("recv error: {0}")]
    Transport(R),

    /// [`MAX_CONSECUTIVE_UNDECODABLE`] frames in a row failed to decode, so
    /// the peer is not speaking a protocol this side understands. Holds the
    /// last frame's decode error.
    #[error("{MAX_CONSECUTIVE_UNDECODABLE} frames in a row failed to decode; last: {0}")]
    Undecodable(DecodeError),
}

#[cfg(all(test, feature = "test_utils"))]
#[allow(
    clippy::expect_used,
    reason = "test fixtures over a live in-memory channel"
)]
mod tests {
    use alloc::{boxed::Box, vec::Vec};

    use future_form::Sendable;
    use sedimentree_core::id::SedimentreeId;

    use super::{MAX_CONSECUTIVE_UNDECODABLE, MessageRecvError, MessageTransport};
    use crate::{
        connection::{
            Connection,
            message::{DataRequestRejected, SyncMessage},
            test_utils::{ChannelClosed, ChannelTransport},
        },
        transport::Transport,
    };

    #[derive(Debug, arbitrary::Arbitrary)]
    enum Frame {
        Valid(Box<SyncMessage>),
        Garbage(Vec<u8>),
        /// A run of frames that fail to decode, long enough to reach the cap.
        GarbageRun(u8),
    }

    /// Undecodable frames end the stream only in a run of
    /// [`MAX_CONSECUTIVE_UNDECODABLE`]: every frame that decodes before such a
    /// run arrives, in order, and otherwise only the transport closing ends
    /// `recv`.
    #[test]
    fn prop_undecodable_frames_are_skipped_up_to_the_cap() {
        bolero::check!()
            .with_arbitrary::<Vec<Frame>>()
            .for_each(|frames| {
                let wire: Vec<(Vec<u8>, Option<SyncMessage>)> = frames
                    .iter()
                    .flat_map(|frame| match frame {
                        Frame::Valid(msg) => {
                            let bytes = msg.encode();
                            // Arbitrary can build messages the codec
                            // normalizes; keep only exact round-trips.
                            if SyncMessage::try_decode(&bytes).ok().as_ref() == Some(&**msg) {
                                vec![(bytes, Some((**msg).clone()))]
                            } else {
                                Vec::new()
                            }
                        }
                        Frame::Garbage(bytes) => {
                            if SyncMessage::try_decode(bytes).is_err() {
                                vec![(bytes.clone(), None)]
                            } else {
                                Vec::new()
                            }
                        }
                        Frame::GarbageRun(n) => vec![(vec![0xff], None); usize::from(*n)],
                    })
                    .collect();

                // What `recv` should deliver, and whether a run hits the cap.
                let mut expected = Vec::new();
                let mut run = 0;
                let mut capped = false;
                for (_, msg) in &wire {
                    if let Some(msg) = msg {
                        expected.push(msg.clone());
                        run = 0;
                    } else {
                        run += 1;
                        if run >= MAX_CONSECUTIVE_UNDECODABLE {
                            capped = true;
                            break;
                        }
                    }
                }

                futures::executor::block_on(async {
                    let (tx, rx) = ChannelTransport::pair();
                    let send = async move {
                        for (bytes, _) in &wire {
                            // The receiver stops reading at the cap and drops.
                            if <ChannelTransport as Transport<Sendable>>::send_bytes(&tx, bytes)
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    };
                    let receive = async move {
                        let conn = MessageTransport::new(rx);
                        let mut received = Vec::new();
                        let end = loop {
                            match <_ as Connection<Sendable, SyncMessage>>::recv(&conn).await {
                                Ok(msg) => received.push(msg),
                                Err(e) => break e,
                            }
                        };
                        (received, end)
                    };
                    let ((), (received, end)) = futures::join!(send, receive);

                    assert_eq!(received, expected);
                    if capped {
                        assert!(matches!(end, MessageRecvError::Undecodable(_)), "{end:?}");
                    } else {
                        assert!(
                            matches!(end, MessageRecvError::Transport(ChannelClosed)),
                            "{end:?}"
                        );
                    }
                });
            });
    }

    #[test]
    fn one_short_of_the_cap_still_delivers() {
        futures::executor::block_on(async {
            let (tx, rx) = ChannelTransport::pair();
            let valid = SyncMessage::DataRequestRejected(DataRequestRejected {
                id: SedimentreeId::new([3; 32]),
            });
            let send = async {
                for _ in 1..MAX_CONSECUTIVE_UNDECODABLE {
                    <ChannelTransport as Transport<Sendable>>::send_bytes(&tx, b"junk")
                        .await
                        .expect("receiver alive");
                }
                <ChannelTransport as Transport<Sendable>>::send_bytes(&tx, &valid.encode())
                    .await
                    .expect("receiver alive");
            };
            let conn = MessageTransport::new(rx);
            let ((), got) =
                futures::join!(send, <_ as Connection<Sendable, SyncMessage>>::recv(&conn));
            assert_eq!(got.expect("delivered"), valid);
        });
    }

    #[test]
    fn a_full_run_of_undecodable_frames_ends_the_stream() {
        futures::executor::block_on(async {
            let (tx, rx) = ChannelTransport::pair();
            let send = async {
                for _ in 0..MAX_CONSECUTIVE_UNDECODABLE {
                    <ChannelTransport as Transport<Sendable>>::send_bytes(&tx, b"junk")
                        .await
                        .expect("receiver alive");
                }
            };
            let conn = MessageTransport::new(rx);
            let ((), end) =
                futures::join!(send, <_ as Connection<Sendable, SyncMessage>>::recv(&conn));
            assert!(
                matches!(end, Err(MessageRecvError::Undecodable(_))),
                "{end:?}"
            );
        });
    }

    /// The frame that took down the Patchwork deploy: a keyhive frame in
    /// the pre-`SUK\x01` envelope, read by a sync-only peer.
    #[test]
    fn stale_keyhive_frame_does_not_end_the_stream() {
        futures::executor::block_on(async {
            let (tx, rx) = ChannelTransport::pair();
            let after = SyncMessage::DataRequestRejected(DataRequestRejected {
                id: SedimentreeId::new([7; 32]),
            });

            let mut stale = b"SUK\x00".to_vec();
            stale.extend_from_slice(&[0, 0, 0, 12, 0xa1, 0x01, 0x02, 0x03]);

            <ChannelTransport as Transport<Sendable>>::send_bytes(&tx, &stale)
                .await
                .expect("receiver alive");
            <ChannelTransport as Transport<Sendable>>::send_bytes(&tx, &after.encode())
                .await
                .expect("receiver alive");

            let conn = MessageTransport::new(rx);
            let got = <_ as Connection<Sendable, SyncMessage>>::recv(&conn)
                .await
                .expect("stream stays open past the stale frame");
            assert_eq!(got, after);
        });
    }
}
