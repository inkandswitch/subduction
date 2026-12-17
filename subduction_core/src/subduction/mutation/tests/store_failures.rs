//! The node's handling of a store that fails or reports newer generations.
//!
//! The stock stores never do either, so these paths need a test double: a
//! single-node store with real generations and switchable failures, which
//! upholds the store's error contract itself (see
//! [`crate::minimized_tree_store`] § Errors).

use super::*;
use crate::{
    collections::bounded_sharded_map::Checkout,
    minimized_tree_store::{Lookup, Populate, resilient::ResilientMinimizedTreeStore},
    storage::state::cache::Resident,
};
use futures::future::BoxFuture;

use core::{
    convert::Infallible,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[derive(Debug, thiserror::Error)]
#[error("injected minimized tree store failure")]
struct Injected;

#[derive(Debug, Default)]
struct Switches {
    generation: AtomicU64,
    fail_get: AtomicBool,
    fail_populate: AtomicBool,
    fail_merge: AtomicBool,
    fail_remove: AtomicBool,
    /// Set by a failed `merge`/`remove`: the inner tree may be stale.
    poisoned: AtomicBool,
    /// Apply each merge, then never finish it, like a call whose reply is lost.
    hang_after_merge: AtomicBool,
    gets: AtomicUsize,
    populates: AtomicUsize,
    removes: AtomicUsize,
}

/// A store with one generation counter for every tree, bumped by `merge` and
/// `remove` and compared by `populate`. Each check-then-write is not atomic,
/// so this is only a faithful shared store for sequential tests.
///
/// A failed `merge` or `remove` poisons the store and bumps the generation:
/// lookups miss until a populate against the new generation replaces the
/// stale tree, and populates from before the failure are stale.
#[derive(Debug, Clone)]
struct FlakyStore {
    inner: Cache,
    switches: Arc<Switches>,
}

impl Default for FlakyStore {
    fn default() -> Self {
        Self {
            inner: Cache::new(),
            switches: Arc::default(),
        }
    }
}

impl FlakyStore {
    fn set(&self, switch: impl Fn(&Switches) -> &AtomicBool, on: bool) {
        switch(&self.switches).store(on, Ordering::SeqCst);
    }

    fn count(&self, counter: impl Fn(&Switches) -> &AtomicUsize) -> usize {
        counter(&self.switches).load(Ordering::SeqCst)
    }

    fn bump(&self) {
        self.switches.generation.fetch_add(1, Ordering::SeqCst);
    }

    fn poison(&self) {
        self.switches.poisoned.store(true, Ordering::SeqCst);
        self.bump();
    }

    fn is_poisoned(&self) -> bool {
        self.switches.poisoned.load(Ordering::SeqCst)
    }

    async fn resident_commits(&self) -> Option<usize> {
        self.inner
            .get_cloned(ID)
            .await
            .map(|tree| tree.loose_commits().count())
    }
}

fn never<T>(never: Infallible) -> T {
    match never {}
}

impl MinimizedTreeStore<Sendable> for FlakyStore {
    type Error = Injected;
    type Generation = u64;
    type Entry = Checkout<SedimentreeId, MinimizedSedimentree>;

    fn get(&self, id: SedimentreeId) -> BoxFuture<'_, Result<Lookup<Self::Entry, u64>, Injected>> {
        Sendable::from_future(async move {
            self.switches.gets.fetch_add(1, Ordering::SeqCst);
            if self.switches.fail_get.load(Ordering::SeqCst) {
                return Err(Injected);
            }
            if self.is_poisoned() {
                return Ok(Lookup::Miss(
                    self.switches.generation.load(Ordering::SeqCst),
                ));
            }
            Ok(
                match MinimizedTreeStore::<Sendable>::get(&self.inner, id)
                    .await
                    .unwrap_or_else(never)
                {
                    Lookup::Hit(entry) => Lookup::Hit(entry),
                    Lookup::Miss(()) => {
                        Lookup::Miss(self.switches.generation.load(Ordering::SeqCst))
                    }
                },
            )
        })
    }

    fn populate(
        &self,
        id: SedimentreeId,
        tree: MinimizedSedimentree,
        seen: u64,
    ) -> BoxFuture<'_, Result<Populate, Injected>> {
        Sendable::from_future(async move {
            self.switches.populates.fetch_add(1, Ordering::SeqCst);
            if self.switches.fail_populate.load(Ordering::SeqCst) {
                return Err(Injected);
            }
            if seen != self.switches.generation.load(Ordering::SeqCst) {
                return Ok(Populate::Stale);
            }
            if self.is_poisoned() {
                // Replace the stale tree rather than keep it as resident.
                MinimizedTreeStore::<Sendable>::remove(&self.inner, id)
                    .await
                    .unwrap_or_else(never);
                self.switches.poisoned.store(false, Ordering::SeqCst);
            }
            MinimizedTreeStore::<Sendable>::populate(&self.inner, id, tree, ())
                .await
                .unwrap_or_else(never);
            Ok(Populate::Populated)
        })
    }

    fn merge(&self, id: SedimentreeId, update: Sedimentree) -> BoxFuture<'_, Result<(), Injected>> {
        Sendable::from_future(async move {
            if self.switches.fail_merge.load(Ordering::SeqCst) {
                self.poison();
                return Err(Injected);
            }
            self.bump();
            MinimizedTreeStore::<Sendable>::merge(&self.inner, id, update)
                .await
                .unwrap_or_else(never);
            if self.switches.hang_after_merge.load(Ordering::SeqCst) {
                core::future::pending::<()>().await;
            }
            Ok(())
        })
    }

    fn remove(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Injected>> {
        Sendable::from_future(async move {
            self.switches.removes.fetch_add(1, Ordering::SeqCst);
            if self.switches.fail_remove.load(Ordering::SeqCst) {
                self.poison();
                return Err(Injected);
            }
            self.bump();
            MinimizedTreeStore::<Sendable>::remove(&self.inner, id)
                .await
                .unwrap_or_else(never);
            Ok(())
        })
    }
}

fn flaky_node() -> (StoragePowerbox<MemoryStorage, OpenPolicy>, FlakyStore) {
    let store = FlakyStore::default();
    (node_over(store.clone()), store)
}

fn node_over<Trees>(store: Trees) -> StoragePowerbox<MemoryStorage, OpenPolicy>
where
    Trees:
        MinimizedTreeStore<Sendable, Error: Send, Generation: Send + Sync> + Send + Sync + 'static,
{
    use crate::subduction::StorageTasks;
    <Sendable as StorageTasks<MemoryStorage, OpenPolicy, Trees>>::storage_powerbox(
        MemoryStorage::new(),
        Arc::new(OpenPolicy),
        store,
        TokioSpawn,
    )
}

async fn commit_count<Trees: MinimizedTreeStore<Sendable>>(
    store: &Trees,
    storage: &StoragePowerbox<MemoryStorage, OpenPolicy>,
) -> Option<usize> {
    ingest::read_cached(store, &storage.local_fetcher(ID), |tree| {
        tree.loose_commits().count()
    })
    .await
    .expect("storage read")
}

#[tokio::test]
async fn a_write_from_another_node_between_miss_and_populate_is_not_hidden() {
    let (storage, store) = flaky_node();
    let fetcher = storage.local_fetcher(ID);
    storage
        .local_putter(ID)
        .save_commit(item(1).await)
        .await
        .expect("seed");

    let coordination = fetcher.coordination();
    let Resident::Miss(seen) = coordination.lookup(&store).await else {
        panic!("seeding a write does not make the tree resident");
    };
    let (metadata, read) = fetcher
        .scan_metadata()
        .await
        .expect("scan")
        .for_cache::<Sendable, _>(&store, seen);
    let old = ingest::build_tree(metadata);

    // Another node writes to the shared storage and maintains the shared
    // store, bypassing this node's local coordination entirely.
    let incoming = item(2).await;
    let update = Sedimentree::new(Vec::new(), vec![incoming.payload().clone()]);
    persist(&fetcher, incoming).await.expect("remote write");
    MinimizedTreeStore::<Sendable>::merge(&store, ID, update)
        .await
        .expect("remote store maintenance");

    assert_eq!(
        read.populate(old, &mut |tree| tree.loose_commits().count())
            .await,
        Some(Some(1)),
        "the old read is served, as a hit a moment earlier would have been"
    );
    assert_eq!(
        store.resident_commits().await,
        None,
        "the generation moved, so the old read must not populate the store"
    );
    assert_eq!(
        commit_count(&store, &storage).await,
        Some(2),
        "the next read rebuilds from storage"
    );
    assert_eq!(store.resident_commits().await, Some(2));
}

#[tokio::test]
async fn a_stale_populate_serves_the_read_without_storing_it() {
    let (storage, store) = flaky_node();
    storage
        .local_putter(ID)
        .save_commit(item(1).await)
        .await
        .expect("seed");

    let fetcher = storage.local_fetcher(ID);
    let Resident::Miss(Some(seen)) = fetcher.coordination().lookup(&store).await else {
        panic!("miss with a generation");
    };
    store.bump();
    let (metadata, read) = fetcher
        .scan_metadata()
        .await
        .expect("scan")
        .for_cache::<Sendable, _>(&store, Some(seen));
    assert_eq!(
        read.populate(ingest::build_tree(metadata), &mut |_| ())
            .await,
        Some(Some(())),
        "a stale populate serves the read instead of retrying"
    );
    assert_eq!(store.count(|s| &s.populates), 1, "no retry");
    assert_eq!(store.resident_commits().await, None, "nothing stored");
    assert_eq!(commit_count(&store, &storage).await, Some(1));
    assert_eq!(store.count(|s| &s.populates), 2, "the next read populates");
    assert_eq!(store.resident_commits().await, Some(1));
}

#[tokio::test]
async fn a_failed_lookup_reads_storage_without_populating() {
    let (storage, store) = flaky_node();
    storage
        .local_putter(ID)
        .save_commit(item(1).await)
        .await
        .expect("seed");

    store.set(|s| &s.fail_get, true);
    assert_eq!(commit_count(&store, &storage).await, Some(1));
    assert_eq!(
        store.count(|s| &s.populates),
        0,
        "no generation to populate against"
    );
    assert_eq!(store.resident_commits().await, None);

    store.set(|s| &s.fail_get, false);
    assert_eq!(commit_count(&store, &storage).await, Some(1));
    assert_eq!(store.resident_commits().await, Some(1));
}

#[tokio::test]
async fn a_failed_populate_still_serves_the_read() {
    let (storage, store) = flaky_node();
    storage
        .local_putter(ID)
        .save_commit(item(1).await)
        .await
        .expect("seed");

    store.set(|s| &s.fail_populate, true);
    assert_eq!(commit_count(&store, &storage).await, Some(1));
    assert_eq!(store.count(|s| &s.populates), 1);
    assert_eq!(store.resident_commits().await, None);
}

#[tokio::test]
async fn a_failed_merge_does_not_hide_the_write() {
    let (storage, store) = flaky_node();
    let putter = storage.local_putter(ID);
    putter.save_commit(item(1).await).await.expect("seed");
    assert_eq!(commit_count(&store, &storage).await, Some(1));
    assert_eq!(store.resident_commits().await, Some(1), "warmed");

    // The write persists, but its store maintenance fails. The write still
    // succeeds: the store is only an optimization.
    store.set(|s| &s.fail_merge, true);
    putter.save_commit(item(2).await).await.expect("write");
    assert_eq!(
        store.resident_commits().await,
        Some(1),
        "the stale tree is still in the store"
    );

    // The node keeps no record of the failure and does not retry it; the
    // store stops serving the stale tree, so the read sees the write.
    let removes = store.count(|s| &s.removes);
    assert_eq!(commit_count(&store, &storage).await, Some(2));
    assert_eq!(
        store.count(|s| &s.removes),
        removes,
        "the node does not retry store maintenance"
    );
    assert_eq!(
        store.resident_commits().await,
        Some(2),
        "the read repopulated the store with the rebuilt tree"
    );
}

/// Times out any future that is not ready on its first poll.
#[derive(Debug, Clone, Copy)]
struct PollOnce;

impl crate::timeout::Timeout<Sendable> for PollOnce {
    fn timeout<'a, T: 'a>(
        &'a self,
        _dur: core::time::Duration,
        fut: BoxFuture<'a, T>,
    ) -> BoxFuture<'a, Result<T, crate::timeout::TimedOut>> {
        use futures::FutureExt;
        Box::pin(async move { fut.now_or_never().ok_or(crate::timeout::TimedOut) })
    }
}

type Wrapped = ResilientMinimizedTreeStore<FlakyStore, PollOnce>;

fn resilient_node(
    wrap: impl FnOnce(Wrapped) -> Wrapped,
) -> (StoragePowerbox<MemoryStorage, OpenPolicy>, Wrapped) {
    let store = wrap(ResilientMinimizedTreeStore::new(
        FlakyStore::default(),
        PollOnce,
        core::time::Duration::from_secs(1),
    ));
    (node_over(store.clone()), store)
}

#[tokio::test]
async fn a_merge_that_lands_then_times_out_is_removed_before_reuse() {
    let (storage, store) = resilient_node(|store| store);
    let putter = storage.local_putter(ID);
    putter.save_commit(item(1).await).await.expect("seed");
    assert_eq!(commit_count(&store, &storage).await, Some(1));

    // The merge reaches the store, but its reply never arrives.
    store.inner().set(|s| &s.hang_after_merge, true);
    putter.save_commit(item(2).await).await.expect("write");
    store.inner().set(|s| &s.hang_after_merge, false);

    // The wrapper cannot know whether the merge landed, so it treats the tree
    // as possibly stale and removes it before serving it again. The node
    // itself keeps no record of the failure.
    assert_eq!(commit_count(&store, &storage).await, Some(2));
    assert!(
        store.inner().count(|s| &s.removes) > 0,
        "the timed-out merge is followed by a remove"
    );
    assert_eq!(commit_count(&store, &storage).await, Some(2));
    assert_eq!(
        store.inner().resident_commits().await,
        Some(2),
        "repopulated from storage"
    );
}

#[tokio::test]
async fn an_open_breaker_serves_reads_from_storage_and_heals_after_it_closes() {
    // Open after one failure; while open, let every second call through.
    let (storage, store) = resilient_node(|store| store.with_breaker(1, 2));
    let putter = storage.local_putter(ID);
    putter.save_commit(item(1).await).await.expect("seed");
    assert_eq!(commit_count(&store, &storage).await, Some(1));

    // The write's merge fails and opens the breaker. The wrapper remembers
    // the tree, and its retried remove is refused while the breaker is open.
    store.inner().set(|s| &s.fail_merge, true);
    putter.save_commit(item(2).await).await.expect("write");
    store.inner().set(|s| &s.fail_merge, false);
    assert!(store.is_open(), "one failure opens the breaker");
    assert_eq!(
        store.inner().resident_commits().await,
        Some(1),
        "stale entry remains"
    );

    // Every read is correct while the breaker is open, and a retried remove
    // that gets through as a probe heals the tree.
    for _ in 0..4 {
        assert_eq!(commit_count(&store, &storage).await, Some(2));
    }
    assert!(!store.is_open(), "a successful probe closes the breaker");
    assert_eq!(commit_count(&store, &storage).await, Some(2));
    assert_eq!(
        store.inner().resident_commits().await,
        Some(2),
        "healed and repopulated"
    );
}
