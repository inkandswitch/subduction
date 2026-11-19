//! Ongoing stored-data access for applications, not a durable event log.
//!
//! Catch-up and recovery markers do not end a stream, and stored bytes remain
//! opaque. Recovery replays current contents rather than every intervening write.
//! Only mutations through the node's storage capabilities are observed.

mod checkpointed_buffer;

pub(crate) use checkpointed_buffer::{CheckpointedBuffer, Delivery};

use crate::{peer::id::PeerId, storage::state::TreeEpoch};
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
    /// if no peers are connected). Subsequent snapshots replace the previous
    /// view; intermediate transitions may coalesce when delivery stalls.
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
    receiver: Pin<Box<async_channel::Receiver<Result<WatchEvent, LoadError>>>>,
    abort: AbortHandle,
    terminal: Arc<spin::Mutex<Option<LoadError>>>,
    ended: bool,
    epoch: Option<Arc<TreeEpoch>>,
}
impl WatchStream {
    pub(crate) fn new(
        receiver: async_channel::Receiver<Result<WatchEvent, LoadError>>,
        abort: AbortHandle,
        terminal: Arc<spin::Mutex<Option<LoadError>>>,
    ) -> Self {
        Self {
            receiver: Box::pin(receiver),
            abort,
            terminal,
            ended: false,
            epoch: None,
        }
    }
    pub(crate) fn with_epoch(mut self, epoch: Arc<TreeEpoch>) -> Self {
        self.epoch = Some(epoch);
        self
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
        if self.epoch.as_ref().is_some_and(|epoch| epoch.retired()) {
            self.close();
            return Poll::Ready(Some(Err(LoadError::Deleted)));
        }
        let event = core::task::ready!(self.receiver.as_mut().poll_next(cx))
            .unwrap_or_else(|| Err(self.terminal.lock().take().unwrap_or(LoadError::Closed)));
        self.ended = event.is_err();
        Poll::Ready(Some(event))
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
