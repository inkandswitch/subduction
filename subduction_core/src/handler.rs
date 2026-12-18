//! Message handler trait for the Subduction sync protocol.
//!
//! The [`Handler`] trait decouples _what to do with a message_ from
//! _how messages arrive_. It receives messages from authenticated
//! peers and processes them, returning success or an error that signals
//! the connection should be dropped.
//!
//! # Design
//!
//! A handler is a standalone type that owns whatever state it needs
//! (storage, connections, subscriptions, etc.) via [`Arc`]s passed at
//! construction time. The [`Subduction`] listen loop calls
//! [`Handler::handle`] for each message received from the wire.
//!
//! # Example
//!
//! ```ignore
//! struct MyHandler {
//!     storage: Arc<MyStorage>,
//! }
//!
//! impl<Async, Conn> Handler<Async, Conn> for MyHandler
//! where
//!     Async: FutureForm,
//!     Conn: Clone,
//! {
//!     type Message = SyncMessage;
//!     type HandlerError = MyError;
//!
//!     fn handle<'a>(
//!         &'a self,
//!         conn: &'a Authenticated<Conn, Async>,
//!         message: SyncMessage,
//!     ) -> Async::Future<'a, Result<(), MyError>> {
//!         Async::from_future(async move {
//!             // process message ...
//!             Ok(())
//!         })
//!     }
//!
//!     fn on_peer_connect(&self, _peer: PeerId) -> Async::Future<'_, ()> {
//!         Async::from_future(async {})
//!     }
//!
//!     fn on_peer_disconnect(&self, _peer: PeerId) -> Async::Future<'_, ()> {
//!         Async::from_future(async {})
//!     }
//! }
//! ```
//!
//! [`Arc`]: alloc::sync::Arc
//! [`Subduction`]: crate::subduction::Subduction
//! [`Connection::send`]: crate::connection::Connection::send

pub mod sync;

use future_form::FutureForm;
use sedimentree_core::codec::{decode::Decode, encode::Encode};

use crate::{
    authenticated::Authenticated,
    connection::message::{TryAsBatchSyncResponse, TryAsSubscribeRequest},
    peer::id::PeerId,
};

/// A handler for messages received from authenticated peers.
///
/// Implementors define what to do when a message arrives on a connection.
/// Any resources the handler needs (storage, sedimentrees, peer state, etc.)
/// must be provided at construction time.
///
/// # Error Semantics
///
/// Returning `Err` from [`handle`](Handler::handle) signals that the
/// connection is broken and should be dropped. If a handler wants to
/// be lenient about a particular message, it should return `Ok(())`
/// and log the issue internally.
///
/// # Type Parameters
///
/// `Conn` is minimally bounded (`Clone`) because [`Authenticated<Conn, Async>`]
/// requires it. Individual impls specify their own additional bounds
/// (e.g., `Conn: Connection<Async, SyncMessage>`).
///
/// [`Authenticated<Conn, Async>`]: crate::authenticated::Authenticated
pub trait Handler<Async: FutureForm, Conn: Clone> {
    /// The message type this handler processes.
    ///
    /// For the standard Subduction protocol, this is
    /// [`SyncMessage`](crate::connection::message::SyncMessage).
    /// Composed handlers typically use a wire envelope type (e.g.,
    /// `WireMessage`) and dispatch to sub-handlers via pattern matching.
    ///
    /// The
    /// [`TryAsBatchSyncResponse`](crate::connection::message::TryAsBatchSyncResponse)
    /// supertrait lets the
    /// [`Subduction`](crate::subduction::Subduction) listen loop route
    /// `BatchSyncResponse`s to pending roundtrip callers without a
    /// bespoke trait method. The
    /// [`TryAsSubscribeRequest`](crate::connection::message::TryAsSubscribeRequest)
    /// supertrait lets the listen loop forward inbound subscription
    /// requests to upstream peers in the same way.
    type Message: Encode
        + Decode
        + Clone
        + Send
        + core::fmt::Debug
        + 'static
        + TryAsBatchSyncResponse
        + TryAsSubscribeRequest;

    /// Error type returned by the handler.
    type HandlerError: core::error::Error;

    /// Handle a single message from an authenticated peer.
    ///
    /// The `conn` parameter is the authenticated connection the message
    /// arrived on. The handler may use it to send responses, but should
    /// not call `recv()` — the listen loop owns the receive side.
    ///
    /// The returned future borrows both `self` and `conn` for lifetime `'a`.
    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<Conn, Async>,
        message: Self::Message,
    ) -> Async::Future<'a, Result<(), Self::HandlerError>>;

    /// Called each time a new authenticated connection from `peer` is
    /// registered, before any message on it is dispatched.
    ///
    /// Fires for every connection, not just a peer's first: a sender that
    /// restarted may reconnect while its old connection still looks live
    /// here, so [`on_peer_disconnect`] never runs in between. Reset any
    /// state tied to the sender's *process* (such as counter high-water
    /// marks) here. Wrapping handlers must forward it to their inner
    /// handlers.
    ///
    /// [`on_peer_disconnect`]: Handler::on_peer_disconnect
    fn on_peer_connect(&self, peer: PeerId) -> Async::Future<'_, ()>;

    /// Optional onboarding after the reader has been handed to the manager.
    /// Unlike `on_peer_connect`, work here may require a responsive peer.
    /// A dial reports `Connected` before this runs, and the attempt timeout
    /// does not cover it.
    ///
    /// Fires for every admitted connection, including each redial of a
    /// supervised dial, with that connection: what to do can depend on it,
    /// such as on its [`Direction`]. Wrapping handlers must forward it to
    /// the inner handlers that implement it.
    ///
    /// [`Direction`]: crate::authenticated::Direction
    fn on_connection_ready<'a>(
        &'a self,
        _conn: &'a Authenticated<Conn, Async>,
    ) -> Option<Async::Future<'a, ()>> {
        None
    }

    /// Called once when a peer's last connection is removed, on every
    /// disconnect path.
    ///
    /// Use this hook to clean up per-peer state such as subscription
    /// maps, presence records, or other resources scoped to a peer's
    /// session lifetime.
    ///
    /// Fires exactly once per departure, whether the listen loop removed a
    /// failed connection or the application called [`disconnect`],
    /// [`disconnect_from_peer`], or [`shutdown`]; not while another
    /// connection to the peer is live. May fire for a peer whose handshake
    /// was rolled back before any message was seen, so implementations
    /// should tolerate unknown peers.
    ///
    /// [`disconnect`]: crate::subduction::Subduction::disconnect
    /// [`disconnect_from_peer`]: crate::subduction::Subduction::disconnect_from_peer
    /// [`shutdown`]: crate::subduction::Subduction::shutdown
    fn on_peer_disconnect(&self, peer: PeerId) -> Async::Future<'_, ()>;
}
