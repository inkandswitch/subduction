//! Storage policy for controlling read/write access to sedimentrees.

use alloc::vec::Vec;
use core::error::Error;

use future_form::FutureForm;
use sedimentree_core::id::SedimentreeId;

use subduction_crypto::verified_author::VerifiedAuthor;

use crate::peer::id::PeerId;

/// Override the connection-direction default for automatic sync initiation.
/// This never grants storage access or changes who can receive subscribed pushes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Upstream {
    /// A peer is upstream if we dialed any of its live connections.
    #[default]
    ByDirection,
    /// Treat this peer as upstream for this tree regardless of direction.
    Include,
    /// Do not initiate upstream sync for this tree with this peer.
    Exclude,
}

/// A policy for allowing or disallowing storage operations.
///
/// This trait performs authorization checks. To get a capability that bundles
/// authorization with storage access, use [`Subduction::authorize_fetch`] or
/// [`Subduction::authorize_put`].
pub trait StoragePolicy<Async: FutureForm> {
    /// Error type returned when fetch is disallowed.
    ///
    /// [`HasStoragePolicy`] mirrors the bounds on this and `PutDisallowed`;
    /// change both together.
    ///
    /// [`HasStoragePolicy`]: crate::effects::policy::HasStoragePolicy
    type FetchDisallowed: Error;

    /// Error type returned when put is disallowed.
    type PutDisallowed: Error;

    /// Optional per-tree initiation policy for relay and background publication.
    /// `None` is equivalent to [`Upstream::ByDirection`]. Explicit sync and
    /// ordinary lookup do not use this preference.
    fn upstream(
        &self,
        _peer: PeerId,
        _sedimentree_id: SedimentreeId,
    ) -> Option<Async::Future<'_, Upstream>> {
        None
    }

    /// Authorize fetching data for the given sedimentree.
    ///
    /// Also gates outgoing sync requests to `peer`: the peer must be allowed
    /// to fetch the document before we disclose its ID or inventory to them,
    /// even when the document is not yet stored locally.
    ///
    /// Returns `Ok(())` if the fetch is allowed, or an error if disallowed.
    fn authorize_fetch(
        &self,
        peer: PeerId,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::FetchDisallowed>>;

    /// Authorize putting data for the given sedimentree.
    ///
    /// The `author` is a [`VerifiedAuthor`] — the compiler guarantees
    /// the author's signing key has been cryptographically verified
    /// before this method is called.
    ///
    /// Returns `Ok(())` if the put is allowed, or an error if disallowed.
    fn authorize_put(
        &self,
        requestor: PeerId,
        author: VerifiedAuthor,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::PutDisallowed>>;

    /// Filter a list of sedimentree IDs to only those the peer is authorized to fetch.
    ///
    /// This is a batch authorization check, useful for filtering subscriptions
    /// when forwarding updates to peers.
    ///
    /// The default implementation checks each ID individually, but implementations
    /// may provide more efficient batch checks.
    fn filter_authorized_fetch(
        &self,
        peer: PeerId,
        ids: Vec<SedimentreeId>,
    ) -> Async::Future<'_, Vec<SedimentreeId>>;
}
