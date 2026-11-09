//! Ongoing stored-data access for applications, not a durable event log.
//!
//! Catch-up and recovery markers do not end a stream, and stored bytes remain
//! opaque. Recovery replays current contents rather than every intervening write.
//! Only mutations through the node's storage capabilities are observed.
use crate::peer::id::PeerId;
use alloc::{boxed::Box, string::String, sync::Arc, vec::Vec};
use core::{
    pin::Pin,
    task::{Context, Poll},
};
use futures::{Stream, future::AbortHandle};
use sedimentree_core::{
    blob::has_meta::HasBlobMeta,
    codec::{
        decode::DecodeFields,
        encode::{Encode, EncodeFields},
        schema::Schema,
    },
    fragment::Fragment,
    loose_commit::LooseCommit,
};
use subduction_crypto::verified_meta::VerifiedMeta;

/// Verified metadata and its locally stored blob. Deduplicate by tree, kind,
/// and metadata content digest, not causal head. Replay may contain duplicates.
#[derive(Debug, Clone)]
pub enum StoredItem {
    /// A loose commit and blob.
    Commit(Arc<VerifiedMeta<LooseCommit>>),
    /// A fragment and blob.
    Fragment(Arc<VerifiedMeta<Fragment>>),
}
impl StoredItem {
    pub(crate) fn byte_len(&self) -> usize {
        match self {
            Self::Commit(v) => item_size(v),
            Self::Fragment(v) => item_size(v),
        }
    }
}
pub(crate) fn item_size<T: HasBlobMeta + Schema + EncodeFields + DecodeFields>(
    value: &VerifiedMeta<T>,
) -> usize {
    value
        .blob()
        .as_slice()
        .len()
        .saturating_add(value.payload().encoded_size().saturating_mul(2))
        .saturating_add(128)
}
/// This loader's document-sync status for a connected peer, not a claim of
/// ongoing replica equality. Timeouts and document interpretation belong to the
/// consumer; a nonresponsive peer can remain `Syncing` indefinitely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerSyncState {
    /// At least one attempt is pending and no current connection has synced.
    Syncing,
    /// A current connection completed accepted local processing, possibly with
    /// no data, or explicitly reported the document missing. Later data may arrive.
    Synced,
    /// No attempt remains pending or synced, and at least one failed or was
    /// refused remotely. This does not establish absence.
    Unavailable,
    /// All current connections were excluded by local document policy.
    Excluded,
}

/// One distinct connected peer in a complete [`WatchEvent::PeerStates`] snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerState {
    /// Authenticated peer identity.
    pub peer_id: PeerId,
    /// Aggregate status across the peer's current connection generations.
    pub status: PeerSyncState,
}

/// One event on an ongoing single-tree stream.
#[derive(Debug, Clone)]
pub enum WatchEvent {
    /// New or replayed stored data; duplicates are allowed.
    Item(StoredItem),
    /// All contents read by an initial/recovery scan precede this marker.
    StorageChecked,
    /// A snapshot of the state of all connected peers w.r.t this document.
    /// This is emitted once after the initial `StorageChecked` event (even
    /// if no peers are connected), and then wheneber the set of connected
    /// peers changes, or one of their sync states changes.
    PeerStates {
        /// Current distinct peers. An empty vector means no connected peers.
        peers: Vec<PeerState>,
    },
    /// Discard assumptions about the current view. A scan and `StorageChecked`
    /// follow; retired history need not be replayed.
    RescanRequired,
}
/// Terminal watch/loading failure. Unavailability does not prove global absence.
#[derive(Debug, Clone, thiserror::Error)]
pub enum LoadError {
    /// No current candidate supplied usable data for a collecting fetch.
    /// Ongoing loaders instead keep waiting for future connections and updates.
    #[error("no candidate peer supplied locally available data")]
    Unavailable,
    /// A collecting fetch, including delivery backpressure, exhausted its deadline.
    #[error("initial loading timed out")]
    TimedOut,
    /// The node closed or lost the ability to certify storage observation.
    #[error("stored-data observation closed")]
    Closed,
    /// Storage or local response processing failed.
    #[error("loading failed: {0}")]
    Operation(String),
}
/// Bounded ongoing delivery. Drop/close cancels this coordinator, not admitted
/// mutations. Snapshot reads can still materialize a whole tree and individual
/// items may exceed the notification budget. Markers never end the stream.
pub struct WatchStream {
    receiver: Pin<Box<async_channel::Receiver<StoredMessage>>>,
    pub(crate) terminal: Arc<spin::Mutex<Option<LoadError>>>,
    abort: AbortHandle,
    ended: bool,
    load_ready: bool,
}
/// Internal delivery includes a supplier barrier for the collecting adapter.
/// It must never appear as an application-visible stream event.
#[derive(Debug, Clone)]
pub(crate) enum WatchNotification {
    Event(WatchEvent),
    LoadReady,
}
pub(crate) struct StoredMessage {
    pub(crate) event: WatchNotification,
    // Private collecting-adapter readiness, not a richer public sync outcome.
    pub(crate) load_ready: bool,
    // Releasing the one delivery slot permits the driver to take another item.
    pub(crate) accepted: futures::channel::oneshot::Sender<()>,
}
impl WatchStream {
    pub(crate) fn new(
        receiver: async_channel::Receiver<StoredMessage>,
        terminal: Arc<spin::Mutex<Option<LoadError>>>,
        abort: AbortHandle,
    ) -> Self {
        Self {
            receiver: Box::pin(receiver),
            terminal,
            abort,
            ended: false,
            load_ready: false,
        }
    }
    pub(crate) const fn initial_load_complete(&self) -> bool {
        self.load_ready
    }

    /// Cancel the producer; pending reads wake with a closed error. Adapters
    /// can use this without retaining a stream borrow across a foreign await.
    #[must_use]
    pub fn abort_handle(&self) -> AbortHandle {
        self.abort.clone()
    }
    /// Stop this stream, release delivered/pending events, and finish iteration.
    pub fn close(&mut self) {
        self.abort.abort();
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
        self.ended = true;
    }
    /// Read the internal delivery protocol, including collecting readiness.
    pub(crate) fn poll_next_message(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<WatchNotification, LoadError>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        match self.receiver.as_mut().poll_next(cx) {
            Poll::Ready(Some(message)) => {
                // A readiness marker can occupy the slot while initial loading
                // expires or closes awaiting consumption. Do not certify it
                // after the terminal failure (ordinary queued items may remain).
                let error = if message.load_ready {
                    self.terminal.lock().take()
                } else {
                    None
                };
                if let Some(error) = error {
                    self.close();
                    return Poll::Ready(Some(Err(error)));
                }
                self.load_ready |= message.load_ready;
                let _ = message.accepted.send(());
                Poll::Ready(Some(Ok(message.event)))
            }
            Poll::Ready(None) => {
                self.ended = true;
                Poll::Ready(Some(Err(self
                    .terminal
                    .lock()
                    .take()
                    .unwrap_or(LoadError::Closed))))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}
impl Stream for WatchStream {
    type Item = Result<WatchEvent, LoadError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match core::task::ready!(self.poll_next_message(cx)) {
                Some(Ok(WatchNotification::Event(event))) => return Poll::Ready(Some(Ok(event))),
                Some(Ok(WatchNotification::LoadReady)) => {}
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => return Poll::Ready(None),
            }
        }
    }
}
impl Drop for WatchStream {
    fn drop(&mut self) {
        self.close();
    }
}
impl core::fmt::Debug for WatchStream {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("WatchStream")
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, StreamExt};

    #[test]
    fn private_readiness_is_hidden_from_public_stream() {
        let (sender, receiver) = async_channel::bounded(2);
        for (event, load_ready) in [
            (WatchNotification::LoadReady, true),
            (WatchNotification::Event(WatchEvent::StorageChecked), false),
        ] {
            let (accepted, _wait) = futures::channel::oneshot::channel();
            assert!(
                sender
                    .try_send(StoredMessage {
                        event,
                        load_ready,
                        accepted
                    })
                    .is_ok()
            );
        }
        let (abort, _registration) = AbortHandle::new_pair();
        let mut updates = WatchStream::new(receiver, Arc::new(spin::Mutex::new(None)), abort);
        assert!(matches!(
            updates.next().now_or_never(),
            Some(Some(Ok(WatchEvent::StorageChecked)))
        ));
        assert!(updates.initial_load_complete());
        assert!(updates.next().now_or_never().is_none());
    }

    #[test]
    fn queued_readiness_does_not_survive_terminal_initial_failure() {
        for event in [
            WatchNotification::Event(WatchEvent::StorageChecked),
            WatchNotification::LoadReady,
        ] {
            for error in [LoadError::TimedOut, LoadError::Closed] {
                let (sender, receiver) = async_channel::bounded(1);
                let (accepted, _wait) = futures::channel::oneshot::channel();
                assert!(
                    sender
                        .try_send(StoredMessage {
                            event: event.clone(),
                            load_ready: true,
                            accepted,
                        })
                        .is_ok()
                );
                let (abort, _registration) = AbortHandle::new_pair();
                let mut updates =
                    WatchStream::new(receiver, Arc::new(spin::Mutex::new(Some(error))), abort);
                assert!(matches!(
                    updates.next().now_or_never(),
                    Some(Some(Err(LoadError::TimedOut | LoadError::Closed)))
                ));
                assert!(!updates.initial_load_complete());
                assert!(matches!(updates.next().now_or_never(), Some(None)));
            }
        }
    }
}
