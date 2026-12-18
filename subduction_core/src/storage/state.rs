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
//! watched, compare full storage scans with the sum of record digests from
//! the last scan and the writes we announced. A discrepancy requests the same
//! recovery as queue overflow. This is opportunistic: point reads and cache
//! hits don't scan.

pub(crate) mod cache;
mod scan;
mod tree_residue;
pub(super) use scan::Inventory;
pub(crate) use scan::Scan;
pub(super) use tree_residue::TreeResidue;

use crate::{
    subduction::watch_driver::LookupProgress,
    watch::{CheckpointedBuffer, Delivery, PeerState, StoredItem},
};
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
#[derive(Debug, Default)]
pub(crate) struct StorageState {
    trees: Mutex<Map<SedimentreeId, Weak<TreeState>>>,
    pub(crate) admission: Arc<super::mutation::admission::Admission>,
    closed: core::sync::atomic::AtomicBool,
    changed: event_listener::Event,
}
impl StorageState {
    pub(crate) fn close(&self) {
        self.admission.close();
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
        trees.retain(|_, tree| tree.strong_count() != 0);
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
    pub(crate) fn has_watch(&self, id: SedimentreeId) -> bool {
        let tree = self.trees.lock().get(&id).and_then(Weak::upgrade);
        tree.is_some_and(|tree| !tree.inner.lock().watchers.is_empty())
    }
    pub(crate) fn watch_unless_deleting(self: &Arc<Self>, id: SedimentreeId) -> Option<Watch> {
        self.admission.unless_deleting(id, || self.watch(id))
    }
    pub(crate) fn watch(self: &Arc<Self>, id: SedimentreeId) -> Watch {
        let tree = self.tree(id).state;
        let (notify, receiver) = async_channel::bounded(1);
        let (id, epoch) = {
            let mut inner = tree.inner.lock();
            (inner.register(notify), inner.epoch.clone())
        };
        Watch {
            tree,
            id,
            receiver,
            epoch,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct WatchId(u64);

/// One lock covers both read validity and the updates covered by a valid read.
#[derive(Debug, Default)]
struct TreeInner {
    revision: u64,
    epoch: Arc<TreeEpoch>,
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

/// A deletion retires the current epoch without retaining a tombstone in the
/// node's tree map. Active operations carry their original epoch.
#[derive(Debug, Default)]
pub(crate) struct TreeEpoch {
    retired: core::sync::atomic::AtomicBool,
    changed: event_listener::Event,
}
impl TreeEpoch {
    pub(crate) fn retired(&self) -> bool {
        self.retired.load(core::sync::atomic::Ordering::Acquire)
    }
    pub(crate) async fn wait_retired(&self) {
        loop {
            let changed = self.changed.listen();
            if self.retired() {
                return;
            }
            changed.await;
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
    /// Stop accepting mutations through any capability from this powerbox.
    pub(crate) fn close(&self) {
        self.state.owner.close();
    }
    /// Wait until the shared storage mutation driver closes.
    pub(crate) async fn wait_closed(&self) {
        self.state.owner.wait_closed().await;
    }

    pub(crate) fn epoch(&self) -> Arc<TreeEpoch> {
        self.state.inner.lock().epoch.clone()
    }

    pub(crate) fn in_epoch<T>(&self, epoch: &TreeEpoch, work: impl FnOnce() -> T) -> Option<T> {
        let state = self.state.inner.lock();
        core::ptr::eq(state.epoch.as_ref(), epoch).then(work)
    }

    pub(crate) fn admit_mutation(
        &self,
        exclusive: bool,
        delete: bool,
        local: bool,
        expected: Option<&TreeEpoch>,
    ) -> Result<super::mutation::admission::Admitted, super::mutation::admission::Rejected> {
        let (admitted, retired) =
            self.state
                .owner
                .admission
                .admit(self.state.id, exclusive, delete, local, || {
                    let mut state = self.state.inner.lock();
                    if expected.is_some_and(TreeEpoch::retired) {
                        return None;
                    }
                    Some(delete.then(|| {
                        let old = core::mem::take(&mut state.epoch);
                        old.retired
                            .store(true, core::sync::atomic::Ordering::Release);
                        (old, core::mem::take(&mut state.watchers))
                    }))
                })?;
        if let Some((epoch, watches)) = retired {
            epoch.changed.notify(usize::MAX);
            drop(watches);
        }
        Ok(admitted)
    }

    /// Begin the coordinated storage phase of an admitted mutation.
    pub(crate) fn track_mutation(&self) -> TrackedMutation {
        self.track_locked(&mut self.state.inner.lock())
    }

    fn track_locked(&self, state: &mut TreeInner) -> TrackedMutation {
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
    fn observe(&mut self, residue: impl FnOnce() -> TreeResidue) {
        if !self.watched {
            return;
        }
        let actual = residue();
        let mut state = self.coordination.state.inner.lock();
        if state.revision != self.revision || state.watchers.is_empty() {
            return;
        }
        let expected = state.announced.replace(actual);
        if expected == Some(actual) {
            return;
        }
        // Even the first scan may race an older, still unfinished snapshot.
        state.revision = state.revision.wrapping_add(1);
        self.revision = state.revision;
        if expected.is_none() {
            // All watches are still opening or already recovering.
            return;
        }
        let mut wake = Vec::new();
        for watch in state.watchers.values_mut() {
            watch.changes.invalidate();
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
        // Hash outside the tree mutex. Idempotent saves can overcount; the
        // next scan then conservatively requests recovery and resets the sum.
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
                    watch.changes.push(item, item.byte_len());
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
pub(crate) enum WatchCheckpoint {
    PeerStates(Vec<PeerState>),
    Lookup(LookupProgress),
}

#[derive(Debug)]
struct WatchState {
    changes: CheckpointedBuffer<StoredItem, WatchCheckpoint>,
    notify: async_channel::Sender<()>,
}
/// One watcher, registered before scanning and unregistered when its driver drops.
pub(crate) struct Watch {
    tree: Arc<TreeState>,
    id: WatchId,
    receiver: async_channel::Receiver<()>,
    pub(crate) epoch: Arc<TreeEpoch>,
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
    /// Checkpoints follow accepted writes and recovery.
    pub(crate) fn lookup_progress(&self, progress: LookupProgress) {
        self.update(|changes| {
            // Keep searching and settlement ordered for the current revision.
            // Older lookup progress cannot certify the current generation.
            changes.retain_checkpoints(|entry| match entry {
                WatchCheckpoint::PeerStates(_) => true,
                WatchCheckpoint::Lookup(progress) => progress.valid(),
            });
            if progress.valid() {
                changes.push_checkpoint(WatchCheckpoint::Lookup(progress));
            }
        });
    }

    pub(crate) fn peer_states(&self, peers: Vec<PeerState>) {
        self.update(|changes| {
            changes.checkpoint(WatchCheckpoint::PeerStates(peers), |entry| {
                matches!(entry, WatchCheckpoint::PeerStates(_))
            });
        });
    }

    fn update(&self, update: impl FnOnce(&mut CheckpointedBuffer<StoredItem, WatchCheckpoint>)) {
        let mut state = self.tree.inner.lock();
        let notify = state.watchers.get_mut(&self.id).map(|watch| {
            update(&mut watch.changes);
            watch.notify.clone()
        });
        drop(state);
        if let Some(notify) = notify {
            let _ = notify.try_send(());
        }
    }

    pub(crate) fn take(&self) -> Option<Delivery<StoredItem, WatchCheckpoint>> {
        self.tree
            .inner
            .lock()
            .watchers
            .get_mut(&self.id)?
            .changes
            .take()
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
