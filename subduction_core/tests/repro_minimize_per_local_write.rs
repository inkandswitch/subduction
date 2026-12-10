//! Repro: every local `add` minimizes the whole sedimentree, so a burst of
//! one-commit writes costs O(N²).
//!
//! `MinimizedSedimentree` keeps a dirty flag so that "a burst of writes
//! followed by one `ensure_minimized` costs a single minimize instead of one
//! per write". The local write path defeats it: `submit_local_write` runs
//! `minimize_tree` after every committed write, and each pass walks every
//! loose commit in the tree.
//!
//! A wrapper tree store counts minimize passes: a checked-out tree that was
//! dirty when it left the store and is clean when it comes back was minimized
//! while it was out.

use std::{
    collections::BTreeSet,
    ops::{Deref, DerefMut},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use future_form::Sendable;
use futures::{FutureExt, future::BoxFuture};
use sedimentree_core::{
    blob::Blob,
    id::SedimentreeId,
    loose_commit::id::CommitId,
    sedimentree::{Sedimentree, minimized::MinimizedSedimentree},
};
use subduction_core::{
    connection::test_utils::{ChannelTransport, InstantTimeout, TokioSpawn},
    minimized_tree_store::{
        Lookup, MinimizedTreeStore, Populate, memory::MemoryMinimizedTreeStore,
    },
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{AddOptions, WriteSync, builder::SubductionBuilder},
    test_utils::commit_record,
    transport::message::MessageTransport,
};
use subduction_crypto::signer::memory::MemorySigner;
use testresult::TestResult;

type Conn = MessageTransport<ChannelTransport>;

/// Counts minimize passes and the loose commits each pass had to walk.
#[derive(Debug, Clone, Default)]
struct Counters {
    passes: Arc<AtomicUsize>,
    loose_commits_walked: Arc<AtomicUsize>,
}

#[derive(Clone, Default)]
struct CountingTrees {
    inner: MemoryMinimizedTreeStore,
    counters: Counters,
}

struct CountingEntry {
    inner: <MemoryMinimizedTreeStore as MinimizedTreeStore<Sendable>>::Entry,
    dirty_at_checkout: bool,
    counters: Counters,
}

impl Deref for CountingEntry {
    type Target = MinimizedSedimentree;

    fn deref(&self) -> &MinimizedSedimentree {
        &self.inner
    }
}

impl DerefMut for CountingEntry {
    fn deref_mut(&mut self) -> &mut MinimizedSedimentree {
        &mut self.inner
    }
}

impl Drop for CountingEntry {
    fn drop(&mut self) {
        if self.dirty_at_checkout && !self.inner.is_dirty() {
            self.counters.passes.fetch_add(1, Ordering::SeqCst);
            self.counters
                .loose_commits_walked
                .fetch_add(self.inner.loose_commits().count(), Ordering::SeqCst);
        }
    }
}

impl MinimizedTreeStore<Sendable> for CountingTrees {
    type Entry = CountingEntry;
    type Error = <MemoryMinimizedTreeStore as MinimizedTreeStore<Sendable>>::Error;
    type Generation = ();

    fn get(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Lookup<CountingEntry, ()>, Self::Error>> {
        async move {
            Ok(
                match MinimizedTreeStore::<Sendable>::get(&self.inner, id).await? {
                    Lookup::Hit(inner) => Lookup::Hit(CountingEntry {
                        dirty_at_checkout: inner.is_dirty(),
                        inner,
                        counters: self.counters.clone(),
                    }),
                    Lookup::Miss(()) => Lookup::Miss(()),
                },
            )
        }
        .boxed()
    }

    fn populate(
        &self,
        id: SedimentreeId,
        tree: MinimizedSedimentree,
        seen: (),
    ) -> BoxFuture<'_, Result<Populate, Self::Error>> {
        MinimizedTreeStore::<Sendable>::populate(&self.inner, id, tree, seen)
    }

    fn merge(
        &self,
        id: SedimentreeId,
        update: Sedimentree,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        MinimizedTreeStore::<Sendable>::merge(&self.inner, id, update)
    }

    fn remove(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Self::Error>> {
        MinimizedTreeStore::<Sendable>::remove(&self.inner, id)
    }
}

/// A commit id whose first byte is non-zero, so no commit is a fragment boundary.
fn commit_id(index: u16) -> CommitId {
    let mut bytes = [0u8; 32];
    bytes[0] = 0x0F;
    bytes[1..3].copy_from_slice(&index.to_be_bytes());
    CommitId::new(bytes)
}

#[tokio::test]
async fn a_burst_of_local_adds_minimizes_once() -> TestResult {
    const COMMITS: u16 = 500;
    let tree = SedimentreeId::new([0x42; 32]);
    let trees = CountingTrees::default();
    let counters = trees.counters.clone();

    let (node, _handler, listener, manager) = SubductionBuilder::new()
        .signer(MemorySigner::from_bytes(&[1; 32]))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .minimized_tree_store(trees)
        .build::<Sendable, Conn>();
    tokio::spawn(listener);
    tokio::spawn(manager);

    // One commit per `add`, the way automerge-repo stores each local change.
    let local = AddOptions {
        sync: WriteSync::LocalOnly,
        if_absent: false,
    };
    let mut parents = BTreeSet::new();
    for index in 0..COMMITS {
        let head = commit_id(index);
        let payload = Blob::new(index.to_be_bytes().to_vec());
        node.add(tree, commit_record(tree, head, parents, payload), local)
            .await?;
        parents = BTreeSet::from([head]);
    }

    // One read after the burst needs the minimal form once.
    assert_eq!(
        node.get_heads(tree).await?,
        Some(vec![commit_id(COMMITS - 1)])
    );

    let passes = counters.passes.load(Ordering::SeqCst);
    let walked = counters.loose_commits_walked.load(Ordering::SeqCst);
    assert!(
        passes <= 1,
        "{COMMITS} one-commit adds and one read ran {passes} minimize passes \
         over {walked} loose commits in total; expected at most 1 pass"
    );
    Ok(())
}
