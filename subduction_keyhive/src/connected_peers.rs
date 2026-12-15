//! The peers a protocol has a connection to, each tagged with the
//! registration it came from.
//!
//! A peer that reconnects is registered again and gets a new
//! [`Registration`], so work started over its old connection can tell, when
//! it finishes, that the connection it used has been replaced.

use crate::{collections::Map, peer_id::KeyhivePeerId};

/// Which registration of a peer a connection came from. Never reused, even
/// for a peer that is removed and added again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Registration(u64);

/// Connected peers by id, with their connections and registrations.
#[derive(Debug)]
pub(crate) struct ConnectedPeers<Conn> {
    by_id: Map<KeyhivePeerId, (Registration, Conn)>,
    registrations: u64,
}

impl<Conn> ConnectedPeers<Conn> {
    /// No peers.
    pub(crate) fn new() -> Self {
        Self {
            by_id: Map::new(),
            registrations: 0,
        }
    }

    /// Register `conn` for `peer`, replacing any earlier connection.
    pub(crate) fn insert(&mut self, peer: KeyhivePeerId, conn: Conn) {
        self.registrations += 1;
        self.by_id
            .insert(peer, (Registration(self.registrations), conn));
    }

    /// Forget `peer`.
    pub(crate) fn remove(&mut self, peer: &KeyhivePeerId) {
        self.by_id.remove(peer);
    }

    /// `peer`'s connection.
    pub(crate) fn conn(&self, peer: &KeyhivePeerId) -> Option<&Conn> {
        self.by_id.get(peer).map(|(_, conn)| conn)
    }

    /// The registration `peer`'s current connection came from.
    pub(crate) fn registration(&self, peer: &KeyhivePeerId) -> Option<Registration> {
        self.by_id.get(peer).map(|(registration, _)| *registration)
    }

    /// Whether `peer` is connected.
    pub(crate) fn contains(&self, peer: &KeyhivePeerId) -> bool {
        self.by_id.contains_key(peer)
    }

    /// The connected peers' ids.
    pub(crate) fn ids(&self) -> impl Iterator<Item = &KeyhivePeerId> {
        self.by_id.keys()
    }
}
