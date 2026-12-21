//! Track changes to storage so old reads cannot put stale trees into the store.
//!
//! # Why this is needed
//!
//! Storage is the source of truth; the trees in the
//! [minimized tree store](crate::minimized_tree_store) are derived copies. A
//! write can save some items and then fail, or a deletion can remove some items
//! before returning an error. In either case, we remove the stored tree so the
//! next read loads what is actually in storage.
//!
//! Removing the tree alone is not enough, because another read may already be
//! in progress:
//!
//! 1. A reader loads the old tree from storage, but has not stored it yet.
//! 2. A write saves another commit, then fails. Its error handler removes the tree.
//! 3. The reader finishes and puts its old copy into the store, hiding the commit
//!    that was just saved.
//!
//! This module provides the information needed to detect that overlap and retry
//! the read instead of storing an outdated result.
//!
//! # How it works
//!
//! Each tree has a change counter (its "revision") and a count of writes or
//! deletes still in progress. The revision advances both when an operation starts
//! and when it finishes. An operation is normally finished only after it has
//! merged into or removed the stored tree, not just when its storage call
//! returns. A tree that is not stored is left that way; a later read will load it.
//! Storage handles created by the same powerbox share this information, so a
//! reader and a writer using different handles still track the same tree.
//!
//! Writers call [`TreeCoordination::track_mutation`] before submitting storage
//! work, then consume the tracking handle through [`TrackedMutation::persist`].
//! That operation owns persistence, store maintenance, settlement and notification.
//!
//! A reader filling an empty store uses [`Fetcher`](super::fetcher::Fetcher)
//! to scan metadata or full records. Both wait for pending writes and observe
//! the complete inventory. The scan yields the data and a [`cache::CacheRead`]
//! bound to this tree and store. The reader builds the tree, then consumes
//! that handle through [`cache::CacheRead::populate`].
//! If a mutation overlapped the read, populating requests a retry. The raw
//! validity check and settlement operations are private: callers cannot separate
//! them from the store critical sections implemented in [`mod@cache`].
//!
//! Each tree has a store lock. The final check and the populate happen under it,
//! and writers finish updating the counters under it when they merge into or
//! remove the stored tree. This prevents a writer from removing the tree between
//! a reader's successful check and its populate. A shared store adds its own
//! generation check, which catches writers on other nodes.
//!
//! Storage reads and writes do not hold the store or counter locks. The locks
//! protecting these counters are also released before waiting for a store lock.
//! Store hits take neither lock.
//!
//! # Watching stored changes
//!
//! Application streams use these same counters when reading their initial
//! contents or recovering after missed changes. A stream registers for updates
//! before reading storage, then checks the revision before accepting that read.
//! A concurrent write therefore cannot fall between the initial read and the
//! stream's later updates without being noticed.
//!
//! Completed writes queue their stored items for watchers whether or not the
//! tree is stored. Failed writes and deletions instead tell watchers to reread
//! storage. The queues are temporary, not a durable event history: each holds
//! at most 256 items or 4 MiB. Overflow also asks the watcher to reread. These
//! limits do not bound the size of a full storage read.
//!
//! Queue updates happen with the revision change under the tree lock; readers
//! and watchers are woken after the locks are released. Storage I/O and executor
//! calls never run while the counter locks are held.
//!
//! # Locking
//!
//! The registry mutex only finds or creates a tree and is released before using
//! that tree. Each tree then has one mutex protecting its revision, active count,
//! and all watcher queues. Accepting a read and clearing its covered updates is
//! one critical section; there is no separate queue lock to acquire in order.
//! Watch handles identify entries owned by the tree and remove them on drop.
//!
//! Store maintenance takes the tree's store lock before the tree lock. No code
//! holds the tree lock while waiting for the store, doing I/O, or notifying tasks.
//! Watch consumption also takes the tree lock, so consumers of the same tree
//! serialize their short queue operations with publication and read acceptance.
//!
//! # Limits
//!
//! This does not make storage operations atomic. The node runs admitted writes
//! in its own tasks, so dropping an API waiter does not abandon store maintenance.
//! If the executor drops an unfinished task, its guard marks the shared state
//! closed: backend work may still be running, so readers cannot assume it has
//! finished. The store keeps the tree from before that write; see the design
//! notes on a write lost mid-maintenance for when that matters.
//!
//! Other nodes sharing storage do not publish to our queues. While a tree is
//! watched, compare full storage scans with the set of record digests from
//! the last scan and the writes we announced. Records the watches haven't
//! been told about are queued for them, as a write's would be; a record that
//! disappeared requests the same recovery as queue overflow. This is
//! opportunistic: point reads and cache hits don't scan.

pub(crate) mod cache;
mod scan;
mod tree_residue;
pub(super) use scan::Inventory;
pub(crate) use scan::Scan;
pub(super) use tree_residue::TreeResidue;
pub(crate) use tree_residue::{Pending, RecordDigest, RecordKind, RecordRef, record_digest};

use crate::watch::{CheckpointedBuffer, Delivery, PeerState, StoredItem, WatchEvent};
use alloc::{
    sync::{Arc, Weak},
    vec::Vec,
};
use async_lock::Mutex as AsyncMutex;
use sedimentree_core::{collections::Map, id::SedimentreeId};
use spin::Mutex;

pub(crate) const MAX_PENDING_ITEMS: usize = 256;
pub(crate) const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
/// Idle trees are weakly registered; readers, mutations and watches retain them.
/// A tree's entry is removed when its last holder drops it, so the map holds
/// only live trees.
#[derive(Debug, Default)]
pub(crate) struct StorageState {
    trees: Mutex<Map<SedimentreeId, Weak<TreeState>>>,
    closed: core::sync::atomic::AtomicBool,
    changed: event_listener::Event,
}
impl StorageState {
    pub(crate) fn close(&self) {
        self.closed
            .store(true, core::sync::atomic::Ordering::Release);
        self.changed.notify(usize::MAX);
    }
    pub(crate) fn closed(&self) -> bool {
        self.closed.load(core::sync::atomic::Ordering::Acquire)
    }
    pub(crate) async fn wait_closed(&self) {
        loop {
            let listener = self.changed.listen();
            if self.closed() {
                return;
            }
            listener.await;
        }
    }
    pub(crate) fn tree(self: &Arc<Self>, id: SedimentreeId) -> TreeCoordination {
        let mut trees = self.trees.lock();
        if let Some(state) = trees.get(&id).and_then(Weak::upgrade) {
            return TreeCoordination { state };
        }
        let state = Arc::new(TreeState {
            id,
            owner: self.clone(),
            inner: Mutex::default(),
            store: AsyncMutex::new(()),
            changed: event_listener::Event::new(),
        });
        trees.insert(id, Arc::downgrade(&state));
        TreeCoordination { state }
    }
    pub(crate) fn watch(self: &Arc<Self>, id: SedimentreeId) -> Watch {
        let tree = self.tree(id).state;
        let (notify, receiver) = async_channel::bounded(1);
        let id = tree.inner.lock().register(notify);
        Watch { tree, id, receiver }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct WatchId(u64);

/// One lock covers both read validity and the updates covered by a valid read.
#[derive(Debug, Default)]
struct TreeInner {
    revision: u64,
    active_mutations: usize,
    next_watch_id: u64,
    watchers: Map<WatchId, WatchState>,
    announced: Option<TreeResidue>,
}
impl TreeInner {
    fn register(&mut self, notify: async_channel::Sender<()>) -> WatchId {
        let mut id = WatchId(self.next_watch_id);
        // Even after counter wrap, never replace an existing watch.
        while self.watchers.contains_key(&id) {
            id.0 = id.0.wrapping_add(1);
        }
        self.next_watch_id = id.0.wrapping_add(1);
        self.watchers.insert(
            id,
            WatchState {
                changes: CheckpointedBuffer::new(MAX_PENDING_ITEMS, MAX_PENDING_BYTES),
                notify,
            },
        );
        id
    }
}
/// The same revision validates minimized tree hydration and full-blob catch-up.
#[derive(Debug)]
struct TreeState {
    id: SedimentreeId,
    owner: Arc<StorageState>,
    inner: Mutex<TreeInner>,
    /// Serializes this tree's store maintenance: read validation with
    /// populating, and writes with settlement. Store hits do not take it.
    store: AsyncMutex<()>,
    changed: event_listener::Event,
}

impl Drop for TreeState {
    /// Remove this tree's entry. The entry may already name a newer state for
    /// the same id, registered after this one's last holder let go; only a
    /// dead entry is removed. `StorageState::tree` never drops a `TreeState`
    /// while it holds the map's lock, so this can't deadlock.
    fn drop(&mut self) {
        let mut trees = self.owner.trees.lock();
        if trees
            .get(&self.id)
            .is_some_and(|tree| tree.strong_count() == 0)
        {
            trees.remove(&self.id);
        }
    }
}

/// Track writes, deletes, and storage reads for one tree.
/// Clones share the same counters; neither the counters nor their ownership
/// mechanism are exposed to callers.
#[derive(Debug, Clone)]
pub(crate) struct TreeCoordination {
    state: Arc<TreeState>,
}
impl TreeCoordination {
    /// Whether the shared storage mutation driver has been closed.
    pub(crate) fn closed(&self) -> bool {
        self.state.owner.closed()
    }
    /// Stop accepting mutations through any capability from this powerbox.
    pub(crate) fn close(&self) {
        self.state.owner.close();
    }
    /// Wait until the shared storage mutation driver closes.
    pub(crate) async fn wait_closed(&self) {
        self.state.owner.wait_closed().await;
    }

    /// Mark a write or delete as pending, before starting its storage work.
    /// This only tracks the operation; it neither authorizes nor performs it.
    pub(crate) fn track_mutation(&self) -> TrackedMutation {
        let mut state = self.state.inner.lock();
        state.active_mutations += 1;
        state.revision = state.revision.wrapping_add(1);
        TrackedMutation {
            coordination: self.clone(),
            completed: false,
            wake: Vec::new(),
        }
    }

    /// Wait for pending mutations to finish, then prepare to read storage.
    ///
    /// The returned attempt does not lock storage or prevent new mutations.
    async fn prepare_read(&self) -> ReadAttempt {
        loop {
            // Listen first so a mutation finishing between the check and the
            // await cannot leave this reader waiting for a missed notification.
            let changed = self.state.changed.listen();
            if let Some(attempt) = self.try_read() {
                return attempt;
            }
            changed.await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_mutations(&self) {
        drop(self.prepare_read().await);
    }

    fn try_read(&self) -> Option<ReadAttempt> {
        let state = self.state.inner.lock();
        (state.active_mutations == 0).then(|| ReadAttempt {
            coordination: self.clone(),
            revision: state.revision,
            watched: !state.watchers.is_empty(),
        })
    }
}

/// A storage read's starting revision, tied to the tree it belongs to.
/// This is not a storage snapshot or a lock: overlapping mutations invalidate it.
#[derive(Debug)]
#[must_use = "check the attempt before using the storage read"]
struct ReadAttempt {
    coordination: TreeCoordination,
    revision: u64,
    watched: bool,
}
impl ReadAttempt {
    /// Compare a complete scan before discarding covered or duplicate records.
    /// Only the discovering read can still be accepted at the new revision:
    /// older snapshots must not clear the rescan request. A watch doing the
    /// scan itself clears its own request when it accepts this snapshot.
    ///
    /// Only additions: queue the new records for every watch (the items, or
    /// where to load them). Anything removed, or an inventory that can't name
    /// its records: request a rescan.
    fn observe(&mut self, inventory: &impl Inventory) {
        if !self.watched {
            return;
        }
        // Hash each record once, before taking the tree lock.
        let digests = inventory.digests();
        let actual = TreeResidue::from_digests(&digests);
        let mut state = self.coordination.state.inner.lock();
        if state.revision != self.revision || state.watchers.is_empty() {
            return;
        }
        if state.announced.as_ref() == Some(&actual) {
            return;
        }
        // Under the lock, only set lookups: no hashing.
        let added = match &state.announced {
            Some(expected) if expected.is_subset(&actual) => digests
                .iter()
                .enumerate()
                .filter(|(_, digest)| !expected.contains(digest))
                .map(|(index, digest)| inventory.pending(index, *digest))
                .collect::<Option<Vec<_>>>(),
            _ => None,
        };
        let first = state.announced.replace(actual).is_none();
        // Even the first scan may race an older, still unfinished snapshot.
        state.revision = state.revision.wrapping_add(1);
        self.revision = state.revision;
        if first {
            // All watches are still opening or already recovering.
            return;
        }
        let mut wake = Vec::new();
        for watch in state.watchers.values_mut() {
            match &added {
                Some(added) => {
                    for pending in added {
                        watch.changes.push(pending, pending.byte_len());
                    }
                }
                None => watch.changes.invalidate(),
            }
            wake.push(watch.notify.clone());
        }
        drop(state);
        for notify in wake {
            let _ = notify.try_send(());
        }
    }

    /// Whether no mutation has started or finished since this read was prepared.
    /// When storing the result, call this while holding the store lock and keep
    /// that lock until populating finishes; an earlier check is not enough.
    fn is_current(&self) -> bool {
        let state = self.coordination.state.inner.lock();
        state.active_mutations == 0 && state.revision == self.revision
    }
}

/// A pending write or delete, including store updates and watcher publication.
/// Consume with `persist`, which owns store maintenance and notification order.
/// Losing an unfinished driver closes observation: backend work may continue.
#[must_use = "keep the handle until storage and store work are complete"]
pub(crate) struct TrackedMutation {
    coordination: TreeCoordination,
    completed: bool,
    wake: Vec<async_channel::Sender<()>>,
}
impl TrackedMutation {
    pub(crate) fn observed(&self) -> bool {
        !self.coordination.state.inner.lock().watchers.is_empty()
    }
    /// Mark store work complete and queue persisted items (or a rescan request).
    /// Live-node completion is called only by the store integration, under the
    /// store lock. Drop also settles abandoned work, but closes coordination first
    /// rather than claiming its store maintenance succeeded.
    /// Calling this again is harmless; notification happens on drop, outside locks.
    fn complete(&mut self, items: Option<&[StoredItem]>) {
        if self.completed {
            return;
        }
        // Hash outside the tree mutex. A set, so an idempotent save adds
        // nothing new.
        let delta = items.map(TreeResidue::items);
        let mut state = self.coordination.state.inner.lock();
        if let (Some(sum), Some(delta)) = (&mut state.announced, delta) {
            sum.merge(delta);
        } else {
            state.announced = None;
        }
        state.active_mutations -= 1;
        state.revision = state.revision.wrapping_add(1);
        for watch in state.watchers.values_mut() {
            if let Some(items) = items {
                for item in items {
                    let pending = Pending::Item(item.clone());
                    watch.changes.push(&pending, pending.byte_len());
                }
            } else {
                watch.changes.invalidate();
            }
            // Retain only the wake-up sender, not queued data or registration.
            self.wake.push(watch.notify.clone());
        }
        self.completed = true;
    }
}
impl Drop for TrackedMutation {
    fn drop(&mut self) {
        if !self.completed {
            self.coordination.close();
        }
        self.complete(None);
        self.coordination.state.changed.notify(usize::MAX);
        for notify in &self.wake {
            let _ = notify.try_send(());
        }
    }
}
#[derive(Debug)]
struct WatchState {
    changes: CheckpointedBuffer<Pending, Vec<PeerState>>,
    notify: async_channel::Sender<()>,
}
/// What [`Watch::take_next`] hands the watch driver.
#[derive(Debug)]
pub(crate) enum Next {
    Event(WatchEvent),
    /// A record a scan found without its blob: load it, then deliver it.
    Load(RecordRef),
}

/// One watcher, registered before scanning and unregistered when its driver drops.
pub(crate) struct Watch {
    tree: Arc<TreeState>,
    id: WatchId,
    receiver: async_channel::Receiver<()>,
}
impl Watch {
    pub(crate) async fn notified(&self) {
        let _ = self.receiver.recv().await;
    }
    #[cfg(test)]
    /// Prepare a storage read after any pending mutations finish.
    async fn prepare_read(&self) -> ReadAttempt {
        TreeCoordination {
            state: self.tree.clone(),
        }
        .prepare_read()
        .await
    }
    /// Accept this watch's read and clear notifications covered by it.
    /// Validation and clearing are one operation under the tree mutex.
    fn finish_read(&self, attempt: &ReadAttempt) -> bool {
        let mut state = self.tree.inner.lock();
        if !Arc::ptr_eq(&self.tree, &attempt.coordination.state)
            || state.active_mutations != 0
            || state.revision != attempt.revision
        {
            return false;
        }
        let Some(watch) = state.watchers.get_mut(&self.id) else {
            return false;
        };
        watch.changes.snapshot_accepted();
        true
    }
    /// Snapshot markers follow accepted writes and recovery.
    pub(crate) fn peer_states(&self, peers: Vec<PeerState>) {
        let mut state = self.tree.inner.lock();
        let notify = state.watchers.get_mut(&self.id).map(|watch| {
            watch.changes.checkpoint(peers);
            watch.notify.clone()
        });
        drop(state);
        if let Some(notify) = notify {
            let _ = notify.try_send(());
        }
    }
    /// The next queued event, or a record to load and deliver as an item.
    pub(crate) fn take_next(&self) -> Option<Next> {
        Some(
            match self
                .tree
                .inner
                .lock()
                .watchers
                .get_mut(&self.id)?
                .changes
                .take()?
            {
                Delivery::Checkpoint(peers) => Next::Event(WatchEvent::PeerStates { peers }),
                Delivery::Change(Pending::Item(item)) => Next::Event(WatchEvent::Item(item)),
                Delivery::Change(Pending::Load(record)) => Next::Load(record),
                Delivery::NeedSnapshot => Next::Event(WatchEvent::RescanRequired),
            },
        )
    }

    /// The next queued event, for tests that never queue a record to load.
    #[cfg(test)]
    #[allow(clippy::panic, reason = "these tests queue no records to load")]
    pub(crate) fn take(&self) -> Option<WatchEvent> {
        match self.take_next()? {
            Next::Event(event) => Some(event),
            Next::Load(record) => panic!("unexpected record to load: {record:?}"),
        }
    }
}
impl Drop for Watch {
    fn drop(&mut self) {
        let mut state = self.tree.inner.lock();
        let removed = state.watchers.remove(&self.id);
        if state.watchers.is_empty() {
            state.announced = None;
        }
        drop(state);
        // Release queued data and the sender after releasing the tree lock.
        drop(removed);
    }
}

#[cfg(test)]
mod tests;
