//! Ongoing stored-data access for applications, not a durable event log.
//!
//! Catch-up and recovery markers do not end a stream, and stored bytes remain
//! opaque. Recovery replays current contents rather than every intervening write.
//! Only mutations through the node's storage capabilities are observed.

mod checkpointed_buffer;

pub(crate) use checkpointed_buffer::{CheckpointedBuffer, Delivery};

use crate::{peer::id::PeerId, storage::state::TreeEpoch, subduction::startup::Stamp};
use alloc::{boxed::Box, string::String, sync::Arc, vec::Vec};
use core::{
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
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
    loose_commit::{LooseCommit, id::CommitId},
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

/// What the current connections to a peer established for this lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupOutcome {
    /// At least one round supplied accepted history.
    Supplied,
    /// A round finished without supplying usable history. This is not proof of absence.
    Empty,
    /// The round failed or the remote rejected it.
    Unavailable,
    /// Our own policy excluded this peer.
    Excluded,
}

/// A peer's settled lookup outcome, independent of other peers' outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupPeer {
    /// The connected peer's identity.
    pub peer_id: PeerId,
    /// The result from its current connection generations.
    pub outcome: LookupOutcome,
}

/// Progress of an opt-in lookup, ordered after the records it describes.
#[derive(Debug, Clone)]
pub enum Lookup {
    /// The initial local scan completed, without waiting for any peers.
    Local {
        /// Heads of the scanned storage view.
        heads: Vec<CommitId>,
    },
    /// Additional accepted history is available.
    Ready {
        /// Heads of the delivered storage view.
        heads: Vec<CommitId>,
    },
    /// Current lookup work is still pursuing history. It can resume after a
    /// settled result when new attempts or connections arrive.
    Searching,
    /// First attempts and all current connection generations have settled.
    /// An empty result is not proof of global absence. The watch stays live.
    Settled {
        /// Heads of the delivered storage view at settlement.
        heads: Vec<CommitId>,
        /// The distinct peers' outcomes, sorted by peer ID.
        peers: Vec<LookupPeer>,
    },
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
    /// if no peers are connected). Subsequent snapshots replace the previous
    /// view; intermediate transitions may coalesce when delivery stalls.
    PeerStates {
        /// Current distinct peers. An empty vector means no connected peers.
        peers: Vec<PeerState>,
    },
    /// A readiness marker for a stream opened with `load_and_watch_lookup`.
    Lookup(Lookup),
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
    /// A collecting fetch, including its storage reads, exhausted its deadline.
    #[error("initial loading timed out")]
    TimedOut,
    /// The node closed or lost the ability to certify storage observation.
    #[error("stored-data observation closed")]
    Closed,
    /// The observed tree was deleted locally.
    #[error("observed tree deleted locally")]
    Deleted,
    /// Storage or local response processing failed.
    #[error("loading failed: {0}")]
    Operation(String),
}
/// Bounded ongoing delivery. Drop/close cancels this coordinator, not admitted
/// mutations. Snapshot reads can still materialize a whole tree and individual
/// items may exceed the notification budget. Markers never end the stream.
pub struct WatchStream {
    producer: Option<Arc<async_channel::Receiver<()>>>,
    receiver: Pin<Box<async_channel::Receiver<Result<StoredMessage, LoadError>>>>,
    abort: AbortHandle,
    terminal: Arc<spin::Mutex<Option<LoadError>>>,
    ended: bool,
    epoch: Option<Arc<TreeEpoch>>,
    lookup_active: Arc<AtomicBool>,
}

/// A delivery may carry a lookup generation stamp to validate at consumption.
pub(crate) struct StoredMessage {
    pub(crate) event: WatchEvent,
    pub(crate) stamp: Option<Stamp>,
}

impl WatchStream {
    pub(crate) fn new(
        receiver: async_channel::Receiver<Result<StoredMessage, LoadError>>,
        abort: AbortHandle,
        terminal: Arc<spin::Mutex<Option<LoadError>>>,
    ) -> Self {
        Self {
            producer: None,
            receiver: Box::pin(receiver),
            abort,
            terminal,
            ended: false,
            epoch: None,
            lookup_active: Arc::default(),
        }
    }

    pub(crate) fn with_producer(mut self, stopped: async_channel::Receiver<()>) -> Self {
        self.producer = Some(Arc::new(stopped));
        self
    }
    /// A notification channel that closes when the producer exits, even if
    /// the consumer is idle. No values are sent on this channel.
    #[must_use]
    pub fn producer_stopped(&self) -> Option<async_channel::Receiver<()>> {
        self.producer.as_deref().cloned()
    }
    pub(crate) fn with_epoch(mut self, epoch: Arc<TreeEpoch>) -> Self {
        self.epoch = Some(epoch);
        self
    }

    pub(crate) fn with_lookup(mut self, active: Arc<AtomicBool>) -> Self {
        self.lookup_active = active;
        self
    }

    /// Stop computing lookup markers after the application is ready. Records
    /// and the ongoing subscription are unaffected.
    pub fn stop_lookup(&self) {
        self.lookup_active.store(false, Ordering::Relaxed);
    }

    /// Share the lookup stop flag with an FFI driver that cannot borrow the stream.
    #[must_use]
    pub fn lookup_stop_handle(&self) -> LookupStop {
        LookupStop(self.lookup_active.clone())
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
}
impl Stream for WatchStream {
    type Item = Result<WatchEvent, LoadError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.ended {
            return Poll::Ready(None);
        }
        loop {
            if self.epoch.as_ref().is_some_and(|epoch| epoch.retired()) {
                self.close();
                return Poll::Ready(Some(Err(LoadError::Deleted)));
            }
            match core::task::ready!(self.receiver.as_mut().poll_next(cx)) {
                Some(Ok(message)) => {
                    if message.stamp.as_ref().is_some_and(|stamp| !stamp.valid())
                        || (!self.lookup_active.load(Ordering::Relaxed)
                            && matches!(
                                &message.event,
                                WatchEvent::Lookup(
                                    Lookup::Ready { .. }
                                        | Lookup::Searching
                                        | Lookup::Settled { .. }
                                )
                            ))
                    {
                        continue;
                    }
                    return Poll::Ready(Some(Ok(message.event)));
                }
                other => {
                    self.ended = true;
                    return Poll::Ready(Some(Err(match other {
                        Some(Err(error)) => error,
                        _ => self.terminal.lock().take().unwrap_or(LoadError::Closed),
                    })));
                }
            }
        }
    }
}
/// A lightweight handle that can turn off lookup markers without locking the stream.
#[derive(Debug, Clone)]
pub struct LookupStop(Arc<AtomicBool>);
impl LookupStop {
    /// Stop computing and delivering new lookup markers.
    pub fn stop(&self) {
        self.0.store(false, Ordering::Relaxed);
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
    use alloc::vec;
    use futures::{FutureExt, StreamExt};

    #[test]
    fn a_queued_settlement_cannot_describe_a_replacement_connection() {
        use crate::subduction::startup::Startup;
        let startup = Arc::new(Startup::default());
        let (sender, receiver) = async_channel::bounded(2);
        let stale = startup.stamp();
        startup.connections_changing();
        for (stamp, heads) in [
            (stale, vec![]),
            (startup.stamp(), vec![CommitId::new([3; 32])]),
        ] {
            assert!(
                sender
                    .try_send(Ok(StoredMessage {
                        event: WatchEvent::Lookup(Lookup::Settled {
                            heads,
                            peers: vec![]
                        }),
                        stamp: Some(stamp),
                    }))
                    .is_ok()
            );
        }
        let (abort, _) = AbortHandle::new_pair();
        let active = Arc::new(core::sync::atomic::AtomicBool::new(true));
        let mut stream = WatchStream::new(receiver, abort, Arc::default()).with_lookup(active);
        assert!(
            matches!(stream.next().now_or_never(), Some(Some(Ok(WatchEvent::Lookup(Lookup::Settled { heads, .. })))) if heads == vec![CommitId::new([3; 32])])
        );
    }
}
