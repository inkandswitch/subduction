//! The peers a protocol has a connection to, each tagged with the
//! registration it came from and its [`Standing`].
//!
//! A peer that reconnects is registered again and gets a new
//! [`Registration`], so work started over its old connection can tell, when
//! it finishes, that the connection it used has been replaced.

use crate::{collections::Map, peer_id::KeyhivePeerId, protocol::Standing};

/// Which registration of a peer a connection came from. Never reused, even
/// for a peer that is removed and added again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Registration(u64);

/// Connected peers by id, with their connections, registrations and standing.
#[derive(Debug)]
pub(crate) struct ConnectedPeers<Conn> {
    by_id: Map<KeyhivePeerId, Entry<Conn>>,
    registrations: u64,
}

#[derive(Debug)]
struct Entry<Conn> {
    registration: Registration,
    conn: Conn,
    standing: Standing,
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
    ///
    /// A peer that is already registered keeps its standing; a new one starts
    /// [`Standing::Silent`].
    pub(crate) fn insert(&mut self, peer: KeyhivePeerId, conn: Conn) {
        self.registrations += 1;
        let standing = self
            .by_id
            .get(&peer)
            .map_or(Standing::Silent, |entry| entry.standing);
        self.by_id.insert(
            peer,
            Entry {
                registration: Registration(self.registrations),
                conn,
                standing,
            },
        );
    }

    /// Mark `peer` as speaking Keyhive, if it is registered.
    pub(crate) fn mark_speaking(&mut self, peer: &KeyhivePeerId) {
        if let Some(entry) = self.by_id.get_mut(peer) {
            entry.standing = Standing::Speaking;
        }
    }

    /// `peer`'s standing, if it is registered.
    pub(crate) fn standing(&self, peer: &KeyhivePeerId) -> Option<Standing> {
        self.by_id.get(peer).map(|entry| entry.standing)
    }

    /// The ids of the registered peers that speak Keyhive.
    pub(crate) fn speaking_ids(&self) -> impl Iterator<Item = &KeyhivePeerId> {
        self.by_id
            .iter()
            .filter(|(_, entry)| entry.standing == Standing::Speaking)
            .map(|(id, _)| id)
    }

    /// Forget `peer`.
    pub(crate) fn remove(&mut self, peer: &KeyhivePeerId) {
        self.by_id.remove(peer);
    }

    /// `peer`'s connection.
    pub(crate) fn conn(&self, peer: &KeyhivePeerId) -> Option<&Conn> {
        self.by_id.get(peer).map(|entry| &entry.conn)
    }

    /// The registration `peer`'s current connection came from.
    pub(crate) fn registration(&self, peer: &KeyhivePeerId) -> Option<Registration> {
        self.by_id.get(peer).map(|entry| entry.registration)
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
