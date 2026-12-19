//! Live authenticated links. A peer may have zero, one, or several live links.

use alloc::{sync::Arc, vec::Vec};
use async_lock::{Mutex, MutexGuard};
use core::{
    fmt,
    future::Future,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use event_listener::{Event, EventListener};
use future_form::FutureForm;
use futures::future::{AbortHandle, AbortRegistration};
use sedimentree_core::{
    collections::{Map, Set},
    id::SedimentreeId,
    sedimentree::FingerprintSummary,
};

use super::{dial, error::AddConnectionError, peers};
use crate::{
    authenticated::Authenticated,
    connection::{
        managed::{CallError, ManagedCall, ManagedConnection},
        message::{BatchSyncRequest, BatchSyncResponse},
    },
    multiplexer::Multiplexer,
    peer::id::PeerId,
};

#[derive(Debug)]
pub(super) struct Link<C: Clone, F: FutureForm> {
    id: LinkId,
    connection: Authenticated<C, F>,
    mux: Arc<Multiplexer>,
    reader: AbortHandle,
    origin: Option<Arc<dial::Session>>,
}

impl<C: Clone, F: FutureForm> Link<C, F> {
    pub(super) const fn id(&self) -> LinkId {
        self.id
    }

    pub(super) const fn connection(&self) -> &Authenticated<C, F> {
        &self.connection
    }

    pub(super) async fn request_sync<Timer, WireMsg, Err: core::error::Error>(
        &self,
        timer: Timer,
        id: SedimentreeId,
        fingerprint_summary: FingerprintSummary,
        subscribe: bool,
        timeout: Option<Duration>,
    ) -> Result<BatchSyncResponse, CallError<Err>>
    where
        ManagedConnection<C, F, Timer>: ManagedCall<F, WireMsg, SendError = Err>,
    {
        let managed = ManagedConnection::new(self.connection.clone(), self.mux.clone(), timer);
        let req = BatchSyncRequest {
            id,
            req_id: managed.next_request_id(),
            fingerprint_summary,
            subscribe,
        };

        ManagedCall::<F, WireMsg>::call(&managed, req, timeout).await
    }
}

/// Only the caller that detached a registration gets to cancel its pending calls.
pub(super) struct DetachedLink<C: Clone, F: FutureForm>(Arc<Link<C, F>>);

impl<C: Clone, F: FutureForm> DetachedLink<C, F> {
    pub(super) fn connection(&self) -> &Authenticated<C, F> {
        &self.0.connection
    }

    pub(super) async fn close_pending(&self) {
        self.0.mux.close().await;
    }
}

/// Registration authority. Construct one per node, pass views to handlers, then move
/// the registry into the node. A view cannot be used to construct a second writer.
#[derive(Debug)]
pub struct LinkRegistry<C: Clone, F: FutureForm> {
    inner: Arc<Mutex<Registry<C, F>>>,
    changes: Arc<Event>,
    // Shutdown can seal admission synchronously while first-link bookkeeping is parked.
    sealed: AtomicBool,
}

/// A newly registered link and the cancellation token for its reader.
pub(super) type ReaderHandoff<C, F> = (Arc<Link<C, F>>, AbortRegistration);

/// Holds the registry lock for first-link bookkeeping. Dropping the guard
/// without committing neither publishes a route nor allocates a reader.
pub(super) struct PendingAdmission<'a, C: Clone, F: FutureForm> {
    registry: MutexGuard<'a, Registry<C, F>>,
    conn: &'a Authenticated<C, F>,
    origin: Option<Arc<dial::Session>>,
    sealed: &'a AtomicBool,
    first_for_peer: bool,
}

impl<C: Clone, F: FutureForm> PendingAdmission<'_, C, F> {
    pub(super) const fn is_first_for_peer(&self) -> bool {
        self.first_for_peer
    }

    /// Publish the link. Its multiplexer numbers requests from
    /// `first_request_id`, which the node draws from its entropy.
    pub(super) fn commit<D>(
        mut self,
        first_request_id: u64,
    ) -> Result<ReaderHandoff<C, F>, AddConnectionError<D>> {
        // Shutdown can seal while the caller is clearing subscriptions. If it
        // seals after this check, its drain waits for the lock and sees this link.
        if self.sealed.load(Ordering::Acquire) {
            return Err(AddConnectionError::ShuttingDown);
        }

        Ok(self
            .registry
            .insert(self.conn.clone(), self.origin, first_request_id))
    }
}

/// Read-only view shared with handlers. Routes are snapshots, not promises about future links.
#[derive(Debug)]
pub struct LinkView<C: Clone, F: FutureForm> {
    inner: Arc<Mutex<Registry<C, F>>>,
}

impl<C: Clone, F: FutureForm> Clone for LinkView<C, F> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<C: Clone, F: FutureForm> Default for LinkRegistry<C, F> {
    fn default() -> Self {
        let changes = Arc::new(Event::new());
        Self {
            inner: Arc::new(Mutex::new(Registry {
                by_peer: Map::new(),
                next: 0,
                changes: changes.clone(),
            })),
            changes,
            sealed: AtomicBool::new(false),
        }
    }
}

impl<C: Clone, F: FutureForm> LinkView<C, F> {
    /// All peers with at least one live link.
    pub async fn peer_ids(&self) -> Vec<PeerId> {
        self.inner.lock().await.by_peer.keys().copied().collect()
    }

    /// Current authenticated routes to the given peers, in registration order per peer.
    pub async fn routes(&self, peers: &[PeerId]) -> Vec<Authenticated<C, F>> {
        let links = self.inner.lock().await;
        peers
            .iter()
            .flat_map(|p| links.for_peer(p))
            .map(|link| link.connection.clone())
            .collect()
    }

    /// All currently registered routes.
    pub async fn all_routes(&self) -> Vec<Authenticated<C, F>> {
        self.inner
            .lock()
            .await
            .by_peer
            .values()
            .flatten()
            .map(|link| link.connection.clone())
            .collect()
    }
}

impl<C: Clone, F: FutureForm> LinkRegistry<C, F> {
    /// Give a handler read-only access to the live links of this node.
    #[must_use]
    pub fn view(&self) -> LinkView<C, F> {
        LinkView {
            inner: self.inner.clone(),
        }
    }

    pub(super) fn listen(&self) -> EventListener {
        self.changes.listen()
    }

    pub(super) fn seal(&self) {
        self.sealed.store(true, Ordering::Release);
    }

    /// Never clear a new session's subscriptions during an older session's teardown.
    pub(super) async fn if_absent<Fut: Future<Output = ()>>(
        &self,
        peer: &PeerId,
        cleanup: Fut,
    ) -> bool {
        let registry = self.inner.lock().await;
        if registry.by_peer.contains_key(peer) {
            return false;
        }

        cleanup.await;
        true
    }

    pub(super) async fn first_route(&self, peer: &PeerId) -> Option<Authenticated<C, F>> {
        self.inner
            .lock()
            .await
            .for_peer(peer)
            .first()
            .map(|l| l.connection.clone())
    }

    pub(super) async fn contains(&self, peer: &PeerId, id: LinkId) -> bool {
        self.inner.lock().await.find(peer, id).is_some()
    }

    pub(super) async fn snapshot_peer(&self, peer: &PeerId) -> Vec<Arc<Link<C, F>>> {
        self.inner.lock().await.for_peer(peer).to_vec()
    }

    pub(super) async fn snapshot(&self) -> Map<PeerId, Vec<Arc<Link<C, F>>>> {
        self.inner.lock().await.by_peer.clone()
    }

    pub(super) async fn watch_routes(&self) -> Vec<(PeerId, Arc<Link<C, F>>, LinkId)> {
        self.inner
            .lock()
            .await
            .by_peer
            .values()
            .flatten()
            .map(|l| (l.connection.peer_id(), l.clone(), l.id))
            .collect()
    }

    pub(super) async fn peer_ids(&self) -> Set<PeerId> {
        self.inner.lock().await.by_peer.keys().copied().collect()
    }

    pub(super) async fn upstream_peers(&self, originator: PeerId) -> Vec<PeerId> {
        peers::upstream_peers(
            self.inner
                .lock()
                .await
                .by_peer
                .iter()
                .map(|(peer, links)| (*peer, links.iter().map(|l| l.connection.direction()))),
            originator,
        )
    }

    pub(super) async fn count(&self) -> usize {
        self.inner.lock().await.count()
    }

    /// Confirm the handoff on the same registration, checking the deadline after
    /// acquiring the lock. Removal cannot interleave with releasing the dial's window.
    pub(super) async fn confirm_dial(
        &self,
        link: &Link<C, F>,
        deadline: Duration,
    ) -> Result<(), dial::Failure> {
        let peer = link.connection.peer_id();
        let registry = self.inner.lock().await;
        let session = registry
            .find(&peer, link.id)
            .and_then(|entry| entry.origin.as_ref())
            .ok_or_else(|| dial::Failure::transient(dial::DialFailure::LostDuringRegistration))?;
        session.confirm_before(peer, deadline)
    }

    pub(super) async fn remove_if_current(
        &self,
        peer: &PeerId,
        id: LinkId,
        why: dial::Removal,
    ) -> Option<(bool, DetachedLink<C, F>)> {
        self.inner.lock().await.remove(peer, id, why)
    }

    pub(super) async fn remove_peer(
        &self,
        peer: &PeerId,
        dials: &dial::Registry,
    ) -> Vec<DetachedLink<C, F>> {
        let mut registry = self.inner.lock().await;
        dials.stop(Some(*peer));
        registry.remove_peer(peer)
    }

    pub(super) async fn drain(&self) -> Map<PeerId, Vec<DetachedLink<C, F>>> {
        self.inner.lock().await.drain()
    }

    #[cfg(any(feature = "test_utils", test))]
    pub(super) async fn invariant_holds(&self, peer: &PeerId) -> bool {
        self.inner.lock().await.for_peer(peer).iter().all(|l| {
            l.connection.peer_id() == *peer && l.mux.peer_id() == *peer && !l.reader.is_aborted()
        })
    }

    /// Route only to the registration the reader observed, even if request IDs overlap.
    pub(super) async fn resolve(
        &self,
        peer: PeerId,
        id: LinkId,
        response: &BatchSyncResponse,
    ) -> bool {
        let mux = self
            .inner
            .lock()
            .await
            .find(&peer, id)
            .map(|link| link.mux.clone());
        match mux {
            Some(mux) => mux.resolve_pending(response).await,
            None => false,
        }
    }

    /// Populate a handler fixture without starting a node or a reader.
    ///
    /// # Panics
    /// Panics if the fixture has exhausted its link IDs.
    #[cfg(feature = "test_utils")]
    pub async fn add_for_test(&self, conn: Authenticated<C, F>) {
        self.inner.lock().await.insert(conn, None, 0);
    }

    /// Simulate removal in a handler fixture.
    #[cfg(feature = "test_utils")]
    pub async fn remove_peer_for_test(&self, peer: PeerId) {
        self.inner.lock().await.remove_peer(&peer);
    }
}

// Duplicate detection, which needs transport equality.
impl<C: Clone + PartialEq, F: FutureForm> LinkRegistry<C, F> {
    /// Return `None` for an exact duplicate. Otherwise, hold membership stable
    /// until the caller commits the link or drops the guard.
    pub(super) async fn begin_admission<'a, D>(
        &'a self,
        conn: &'a Authenticated<C, F>,
        origin: Option<Arc<dial::Session>>,
    ) -> Result<Option<PendingAdmission<'a, C, F>>, AddConnectionError<D>> {
        let registry = self.inner.lock().await;
        if self.sealed.load(Ordering::Acquire) {
            return Err(AddConnectionError::ShuttingDown);
        }

        let current = registry.for_peer(&conn.peer_id());
        if current.iter().any(|link| link.connection == *conn) {
            return Ok(None);
        }

        Ok(Some(PendingAdmission {
            first_for_peer: current.is_empty(),
            registry,
            conn,
            origin,
            sealed: &self.sealed,
        }))
    }

    pub(super) async fn current_link(&self, conn: &Authenticated<C, F>) -> Option<Arc<Link<C, F>>> {
        self.inner
            .lock()
            .await
            .for_peer(&conn.peer_id())
            .iter()
            .find(|l| l.connection == *conn)
            .cloned()
    }

    /// Whether any peer's link uses this transport. Unlike `current_link`,
    /// this works before a handshake has identified the peer.
    pub(super) async fn holds(&self, conn: &C) -> bool {
        self.inner
            .lock()
            .await
            .by_peer
            .values()
            .flatten()
            .any(|link| link.connection.inner() == conn)
    }
}

#[derive(Debug)]
struct Registry<C: Clone, F: FutureForm> {
    by_peer: Map<PeerId, Vec<Arc<Link<C, F>>>>,
    next: u64,
    changes: Arc<Event>,
}

impl<C: Clone, F: FutureForm> Registry<C, F> {
    fn count(&self) -> usize {
        self.by_peer.values().map(Vec::len).sum()
    }

    fn changed(&self) {
        #[cfg(feature = "metrics")]
        crate::metrics::set_connections_active(self.count());
        self.changes.notify(usize::MAX);
    }

    fn for_peer(&self, peer: &PeerId) -> &[Arc<Link<C, F>>] {
        self.by_peer.get(peer).map_or(&[], Vec::as_slice)
    }

    fn find(&self, peer: &PeerId, id: LinkId) -> Option<&Arc<Link<C, F>>> {
        self.for_peer(peer).iter().find(|link| link.id == id)
    }

    #[allow(
        clippy::expect_used,
        reason = "exhausting a node's u64 link IDs is not recoverable"
    )]
    fn insert(
        &mut self,
        connection: Authenticated<C, F>,
        origin: Option<Arc<dial::Session>>,
        first_request_id: u64,
    ) -> ReaderHandoff<C, F> {
        let id = LinkId::new(self.next);
        self.next = self.next.checked_add(1).expect("link ID space exhausted");
        let (reader, registration) = AbortHandle::new_pair();
        let peer = connection.peer_id();
        let link = Arc::new(Link {
            id,
            connection,
            origin,
            mux: Arc::new(Multiplexer::new(peer, first_request_id)),
            reader,
        });
        self.by_peer.entry(peer).or_default().push(link.clone());
        self.changed();
        (link, registration)
    }

    // Remove only the registration observed by the caller, never its replacement.
    fn remove(
        &mut self,
        peer: &PeerId,
        id: LinkId,
        why: dial::Removal,
    ) -> Option<(bool, DetachedLink<C, F>)> {
        let links = self.by_peer.get_mut(peer)?;
        let index = links.iter().position(|l| l.id == id)?;
        let link = links.remove(index);
        let last = links.is_empty();
        if last {
            self.by_peer.remove(peer);
        }

        if let Some(dial) = &link.origin {
            dial.detach(why);
        }

        link.reader.abort();
        self.changed();
        Some((last, DetachedLink(link)))
    }

    fn remove_peer(&mut self, peer: &PeerId) -> Vec<DetachedLink<C, F>> {
        let links = self.by_peer.remove(peer).unwrap_or_default();
        for link in &links {
            if let Some(dial) = &link.origin {
                dial.detach(dial::Removal::Explicit);
            }

            link.reader.abort();
        }

        if !links.is_empty() {
            self.changed();
        }

        links.into_iter().map(DetachedLink).collect()
    }

    fn drain(&mut self) -> Map<PeerId, Vec<DetachedLink<C, F>>> {
        let links = core::mem::take(&mut self.by_peer);
        for link in links.values().flatten() {
            link.reader.abort();
        }

        self.changed();
        links
            .into_iter()
            .map(|(p, links)| (p, links.into_iter().map(DetachedLink).collect()))
            .collect()
    }
}

/// Identifies one registration, not a transport or peer.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[cfg_attr(feature = "bolero", derive(bolero::generator::TypeGenerator))]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct LinkId(u64);

impl LinkId {
    /// Create a new [`LinkId`] from a `u64`.
    #[must_use]
    pub const fn new(id: u64) -> Self {
        LinkId(id)
    }

    /// Get the inner `u64` representation of the [`LinkId`].
    #[must_use]
    pub const fn as_u64(&self) -> u64 {
        self.0
    }
}

impl From<u64> for LinkId {
    fn from(value: u64) -> Self {
        LinkId(value)
    }
}

impl From<LinkId> for u64 {
    fn from(value: LinkId) -> Self {
        value.0
    }
}

impl fmt::Display for LinkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "conn-{}", self.as_u64())
    }
}

#[cfg(test)]
mod routing_tests {
    use core::convert::Infallible;

    use super::*;
    use crate::connection::{message::SyncResult, test_utils::MockConnection};

    #[tokio::test]
    #[should_panic(expected = "link ID space exhausted")]
    async fn registration_ids_do_not_wrap_at_exhaustion() {
        let (node, _listener, _manager) = crate::connection::test_utils::new_test_subduction();
        node.links.inner.lock().await.next = u64::MAX;
        let _ = node
            .add_connection(MockConnection::new().authenticated())
            .await;
    }

    #[tokio::test]
    async fn a_late_response_cannot_resolve_a_replacements_request()
    -> Result<(), alloc::boxed::Box<dyn core::error::Error>> {
        let links = LinkRegistry::default();
        let conn = MockConnection::new().authenticated();
        let peer = conn.peer_id();
        let admit = || async {
            links
                .begin_admission(&conn, None)
                .await?
                .map(|admission| admission.commit::<Infallible>(0))
                .transpose()
        };

        let (old, _) = admit().await?.ok_or("no link")?;
        let request = old.mux.next_request_id();
        let old_reply = old.mux.register_pending(request).await;
        let (_, detached) = links
            .remove_if_current(&peer, old.id, dial::Removal::Unexpected)
            .await
            .ok_or("not removed")?;
        detached.close_pending().await;
        assert!(old_reply.await.is_err());
        let (new, _) = admit().await?.ok_or("no replacement")?;
        let reply = new.mux.register_pending(request).await;
        let response = BatchSyncResponse {
            id: SedimentreeId::new([0; 32]),
            req_id: request,
            result: SyncResult::Unauthorized,
            responder_heads: crate::remote_heads::RemoteHeads::default(),
        };

        assert!(!links.resolve(peer, old.id, &response).await);
        assert!(links.resolve(peer, new.id, &response).await);
        assert_eq!(reply.await?.req_id, request);
        Ok(())
    }
}

#[cfg(all(test, feature = "std", feature = "bolero"))]
mod tests {
    use super::*;

    #[test]
    fn prop_roundtrip_u64() {
        bolero::check!().with_type::<u64>().for_each(|value| {
            let id = LinkId::from(*value);
            let back: u64 = id.into();
            assert_eq!(value, &back);
        });
    }
}
