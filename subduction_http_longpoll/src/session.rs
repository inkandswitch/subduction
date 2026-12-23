//! Session management for HTTP long-poll connections.
//!
//! Each authenticated client gets a [`SessionId`] that maps to server-side
//! channel state. Sessions are created during handshake and cleaned up on
//! disconnect or expiry.

use alloc::{collections::BTreeMap, sync::Arc};
use core::fmt;
#[cfg(feature = "server")]
use futures::future::AbortHandle;
#[cfg(feature = "server")]
use std::{
    sync::{Mutex as SyncMutex, Weak},
    time::{Duration, Instant},
};

use async_lock::Mutex;
use future_form::Sendable;
use subduction_core::{authenticated::Authenticated, peer::id::PeerId};
use subduction_crypto::entropy::{EntropySource, FromEntropy};

use crate::transport::HttpLongPollTransport;

// NOTE: SessionStore and SessionEntry are concrete on `Sendable` (not generic
// over `Async: FutureForm`) because they are exclusively used by the
// multi-threaded HTTP server, which requires `Send + Sync` state. The
// underlying `HttpLongPollTransport` itself is FutureForm-generic and
// implements `Transport<Async>` for both `Sendable` and `Local`; the
// `Sendable` choice here lives on `SessionEntry::authenticated:
// Option<Authenticated<HttpLongPollTransport, Sendable>>`. This mirrors the
// `subduction_websocket` pattern.

/// An opaque session identifier, assigned after successful handshake.
///
/// Encoded as a 32-byte hex string in HTTP headers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionId([u8; 16]);

impl SessionId {
    /// Encode the session ID as a hex string.
    #[must_use]
    pub fn to_hex(&self) -> alloc::string::String {
        let mut buf = alloc::string::String::with_capacity(32);
        for byte in &self.0 {
            use core::fmt::Write;
            let _ = write!(buf, "{byte:02x}");
        }
        buf
    }

    /// Decode a session ID from a hex string.
    ///
    /// # Errors
    ///
    /// Returns `None` if the string is not exactly 32 hex characters.
    #[must_use]
    pub fn from_hex(s: &str) -> Option<Self> {
        if s.len() != 32 {
            return None;
        }

        let mut bytes = [0u8; 16];
        #[allow(clippy::indexing_slicing)]
        for (i, chunk) in s.as_bytes().chunks_exact(2).enumerate() {
            let hi = hex_digit(chunk[0])?;
            let lo = hex_digit(chunk[1])?;
            bytes[i] = (hi << 4) | lo;
        }

        Some(Self(bytes))
    }
}

/// A session ID is handed to the peer as its session token, so the source
/// must be unpredictable. `SessionId::random()`, from
/// [`Random`](subduction_crypto::entropy::Random), draws from the platform's
/// RNG.
impl FromEntropy for SessionId {
    fn from_entropy<E: EntropySource>(source: &E) -> Self {
        Self(source.bytes())
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// Parse a single hex digit.
const fn hex_digit(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Thread-safe session store mapping [`SessionId`] to connection state.
#[derive(Debug, Clone)]
pub struct SessionStore {
    sessions: Arc<Mutex<BTreeMap<SessionId, StoredSession>>>,
}

#[derive(Debug)]
struct StoredSession {
    entry: SessionEntry,
    #[cfg(feature = "server")]
    activity: Activity,
}

// Hyper reports synchronous writes, so progress uses a per-session lock.
#[cfg(feature = "server")]
#[derive(Clone, Debug)]
pub(crate) struct Activity(Arc<SyncMutex<SessionState>>);

#[cfg(feature = "server")]
#[derive(Debug)]
struct SessionState {
    // The idle timer starts here. This can be in the future while a
    // completed write drains from socket or proxy buffers.
    active_until: Instant,
    // Each response owns its own handle, even on a reused connection.
    downloads: Option<Vec<Weak<AbortHandle>>>, // None after close.
}

#[cfg(feature = "server")]
impl Activity {
    pub(crate) fn new() -> Self {
        Self(Arc::new(SyncMutex::new(SessionState {
            active_until: Instant::now(),
            downloads: Some(Vec::new()),
        })))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn record(&self, until: Instant) {
        let mut state = self.lock();
        state.active_until = state.active_until.max(until);
    }

    pub(crate) fn begin_poll(&self) {
        // A new poll clears the previous download's allowance.
        let mut state = self.lock();
        state.active_until = Instant::now();
    }

    pub(crate) fn finish_download(&self, bytes: usize) {
        // We can't see how much data remains in socket or proxy buffers.
        // Allow slow readers one extra second per full 8 KiB of response.
        const BUFFER_DRAIN_BYTES_PER_SEC: usize = 8 * 1024;

        // Bound the delay if the client disappears. Without a cap, a
        // 50 MiB response would postpone idle expiry by over 100 minutes.
        const MAX_DOWNLOAD_ALLOWANCE: Duration = Duration::from_secs(5 * 60);

        let allowance = Duration::from_secs((bytes / BUFFER_DRAIN_BYTES_PER_SEC) as u64);
        self.record(Instant::now() + allowance.min(MAX_DOWNLOAD_ALLOWANCE));
    }

    pub(crate) fn watch(&self, abort: &Arc<AbortHandle>) {
        let mut state = self.lock();
        if let Some(downloads) = &mut state.downloads {
            downloads.retain(|h| h.strong_count() != 0);
            downloads.push(Arc::downgrade(abort));
        } else {
            drop(state);
            abort.abort();
        }
    }

    pub(crate) fn idle(&self, now: Instant, idle: Duration) -> bool {
        now.checked_duration_since(self.lock().active_until)
            .is_some_and(|elapsed| elapsed >= idle)
    }

    pub(crate) fn close(&self) {
        let downloads = self.lock().downloads.take().unwrap_or_default();
        for handle in downloads.iter().filter_map(Weak::upgrade) {
            handle.abort();
        }
    }
}

/// A single session entry containing the connection and peer identity.
#[derive(Debug, Clone)]
pub struct SessionEntry {
    /// The peer's identity.
    pub peer_id: PeerId,

    /// The connection channels for this session.
    pub connection: HttpLongPollTransport,

    /// The authenticated wrapper, present until consumed by Subduction registration.
    pub authenticated: Option<Authenticated<HttpLongPollTransport, Sendable>>,
}

impl SessionStore {
    /// Create a new empty session store.
    #[must_use]
    pub fn new() -> Self {
        Self {
            sessions: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Insert a new session.
    pub async fn insert(&self, id: SessionId, entry: SessionEntry) {
        let session = StoredSession {
            entry,
            #[cfg(feature = "server")]
            activity: Activity::new(),
        };
        self.sessions.lock().await.insert(id, session);
    }

    /// Look up a session by ID.
    pub async fn get(&self, id: &SessionId) -> Option<SessionEntry> {
        self.sessions.lock().await.get(id).map(|s| s.entry.clone())
    }

    /// Remove a session, returning the entry if it existed.
    pub async fn remove(&self, id: &SessionId) -> Option<SessionEntry> {
        let session = self.sessions.lock().await.remove(id)?;
        #[cfg(feature = "server")]
        session.activity.close();
        Some(session.entry)
    }
}

#[cfg(feature = "server")]
impl SessionStore {
    pub(crate) async fn take_authenticated(
        &self,
        id: &SessionId,
    ) -> Option<Authenticated<HttpLongPollTransport, Sendable>> {
        let mut sessions = self.sessions.lock().await;
        sessions.get_mut(id)?.entry.authenticated.take()
    }

    // Renew under the map lock so a sweep can't remove the session between
    // lookup and the start of the request.
    pub(crate) async fn for_request(
        &self,
        id: &SessionId,
        renew: impl FnOnce(&Activity),
    ) -> Option<(SessionEntry, Activity)> {
        let sessions = self.sessions.lock().await;
        let session = sessions.get(id)?;
        renew(&session.activity);
        Some((session.entry.clone(), session.activity.clone()))
    }

    /// Close sessions idle for at least `idle` and return the number removed.
    /// Choose a limit longer than a receive poll. Buffered downloads can
    /// delay the start of the idle timer by up to five minutes.
    pub async fn expire_idle(&self, now: Instant, idle: Duration) -> usize {
        // Check activity and remove each idle session in one map pass.
        // Release the map lock before waking listeners or dropping frames.
        let expired: alloc::vec::Vec<_> = self
            .sessions
            .lock()
            .await
            .extract_if(.., |_, s| s.activity.idle(now, idle))
            .map(|(_, s)| s)
            .collect();
        let count = expired.len();
        for session in expired {
            session.activity.close();
            session.entry.connection.close();
        }
        count
    }
}

impl Default for SessionStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, feature = "server"))]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn expire_only_abandoned_sessions() {
        let store = SessionStore::new();
        let live = SessionId([1; 16]);
        let lost = SessionId([2; 16]);
        let peer_id = PeerId::new([1; 32]);
        for id in [live, lost] {
            let entry = SessionEntry {
                peer_id,
                connection: HttpLongPollTransport::new(peer_id),
                authenticated: None,
            };
            store.insert(id, entry).await;
        }

        let start = Instant::now();
        let idle = Duration::from_secs(90);
        let renewed = start + Duration::from_secs(30);
        let (_, activity) = store
            .for_request(&live, |a| a.record(renewed))
            .await
            .expect("live session");
        activity.record(start); // Older progress must not move the timer back.
        assert_eq!(store.expire_idle(renewed, idle).await, 0);

        let entry = store.get(&lost).await.expect("still present");
        let mut poll = core::pin::pin!(entry.connection.pull_outbound());
        assert!(futures::poll!(&mut poll).is_pending());
        let sweep = start + idle;
        assert_eq!(store.expire_idle(sweep, idle).await, 1);
        assert!(matches!(
            futures::poll!(&mut poll),
            core::task::Poll::Ready(Err(_))
        ));
        assert!(entry.connection.push_inbound(alloc::vec![1]).await.is_err());
        assert!(
            store
                .for_request(&lost, Activity::begin_poll)
                .await
                .is_none()
        );
        assert!(store.remove(&lost).await.is_none());
        assert!(store.get(&live).await.is_some());
        assert_eq!(store.expire_idle(renewed + idle, idle).await, 1);
        assert_eq!(store.expire_idle(renewed + idle, idle).await, 0);
    }
}

#[cfg(all(test, feature = "std", feature = "bolero"))]
#[allow(clippy::expect_used)]
mod proptests {
    use super::*;

    #[test]
    fn prop_hex_roundtrip() {
        bolero::check!().with_type::<[u8; 16]>().for_each(|bytes| {
            let id = SessionId(*bytes);
            let hex = id.to_hex();
            assert_eq!(hex.len(), 32);
            let decoded = SessionId::from_hex(&hex).expect("roundtrip should succeed");
            assert_eq!(id, decoded);
        });
    }

    #[test]
    fn prop_hex_output_is_valid_lowercase_hex() {
        bolero::check!().with_type::<[u8; 16]>().for_each(|bytes| {
            let hex = SessionId(*bytes).to_hex();
            assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));
            assert!(hex.chars().all(|c| !c.is_ascii_uppercase()));
        });
    }

    #[test]
    fn prop_from_hex_rejects_non_32_char_strings() {
        bolero::check!().with_type::<String>().for_each(|s| {
            if s.len() != 32 {
                assert!(SessionId::from_hex(s).is_none());
            }
        });
    }

    #[test]
    fn prop_from_hex_rejects_non_hex_chars() {
        bolero::check!().with_type::<[u8; 16]>().for_each(|bytes| {
            let hex = SessionId(*bytes).to_hex();
            // Replace the first character with a non-hex char
            let corrupted = alloc::format!("z{}", &hex[1..]);
            assert!(SessionId::from_hex(&corrupted).is_none());
        });
    }
}
