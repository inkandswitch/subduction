//! Manage connections to peers in the network.
//!
//! [`Connection<Async, WireMsg>`] models fire-and-forget cast + async recv (mailbox).
//! Transports implement this trait via [`MessageTransport`](crate::transport::message::MessageTransport).

pub mod backoff;
pub mod id;
pub mod managed;
pub mod manager;
pub mod message;
pub mod stats;

#[cfg(feature = "test_utils")]
pub mod test_utils;

use alloc::sync::Arc;

use future_form::FutureForm;
use sedimentree_core::codec::{decode::Decode, encode::Encode};
use thiserror::Error;

/// Fire-and-forget messaging (cast) and async receive (mailbox).
///
/// The message type `WireMsg` must know how to encode/decode itself to bytes.
/// Transports call `msg.encode()` in send and `WireMsg::try_decode(bytes)` in
/// recv — they never need to know what `WireMsg` _is_.
///
/// It is assumed that a [`Connection`] is authenticated to a particular peer.
/// Encrypting this channel is also strongly recommended.
pub trait Connection<Async: FutureForm + ?Sized, WireMsg: Encode + Decode>:
    Clone + PartialEq
{
    /// A problem when gracefully disconnecting.
    type DisconnectionError: core::error::Error;

    /// A problem when sending a message.
    type SendError: core::error::Error;

    /// A problem when receiving a message.
    type RecvError: core::error::Error;

    /// Disconnect from the peer gracefully.
    fn disconnect(&self) -> Async::Future<'_, Result<(), Self::DisconnectionError>>;

    /// Send a message (fire-and-forget).
    fn send(&self, message: &WireMsg) -> Async::Future<'_, Result<(), Self::SendError>>;

    /// Receive the next message from the peer.
    fn recv(&self) -> Async::Future<'_, Result<WireMsg, Self::RecvError>>;
}

// ── Blanket impls for Arc<T> ────────────────────────────────────────────

impl<T, Async, WireMsg> Connection<Async, WireMsg> for Arc<T>
where
    T: Connection<Async, WireMsg>,
    Async: FutureForm,
    WireMsg: Encode + Decode,
{
    type DisconnectionError = T::DisconnectionError;
    type SendError = T::SendError;
    type RecvError = T::RecvError;

    fn disconnect(&self) -> Async::Future<'_, Result<(), Self::DisconnectionError>> {
        T::disconnect(self)
    }

    fn send(&self, message: &WireMsg) -> Async::Future<'_, Result<(), Self::SendError>> {
        T::send(self, message)
    }

    fn recv(&self) -> Async::Future<'_, Result<WireMsg, Self::RecvError>> {
        T::recv(self)
    }
}

/// An error indicating that a connection is disallowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[cfg_attr(feature = "bolero", derive(bolero::generator::TypeGenerator))]
#[error("Connection disallowed")]
pub struct ConnectionDisallowed;
