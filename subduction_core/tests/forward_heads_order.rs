//! Forwarded local writes stamp heads in counter order.
//!
//! A subscriber keeps the heads with the highest counter it has seen from a
//! peer. If a forwarded write reads the tree's heads, and a later write then
//! stamps its push before the first one does, the higher counter carries the
//! older heads, and the subscriber believes this node is behind.

use core::{
    convert::Infallible,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use std::{collections::BTreeSet, sync::Arc};

use future_form::{FutureForm, Sendable};
use futures::future::BoxFuture;
use sedimentree_core::{
    blob::Blob,
    crypto::fingerprint::FingerprintSeed,
    id::SedimentreeId,
    sedimentree::{FingerprintSummary, Sedimentree, minimized::MinimizedSedimentree},
};
use subduction_core::{
    authenticated::Direction,
    connection::{
        message::{BatchSyncRequest, RequestId, SyncMessage},
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn},
    },
    minimized_tree_store::{
        Lookup, MinimizedTreeStore, Populate, memory::MemoryMinimizedTreeStore,
    },
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{
        batch::{AddOptions, WriteSync},
        builder::SubductionBuilder,
    },
    test_utils::{commit_record, make_head, make_signer},
};
use testresult::TestResult;

const FORWARD: AddOptions = AddOptions {
    sync: WriteSync::Forward,
};

/// Pauses one resident-tree read, armed by the test, after the tree has been read.
#[derive(Debug, Default)]
struct Gate {
    armed: AtomicBool,
    parked: AtomicBool,
    released: AtomicBool,
}

/// A memory tree store whose reads hand out a copy, so a read paused by the
/// [`Gate`] holds no lock.
#[derive(Clone)]
struct Gated {
    inner: MemoryMinimizedTreeStore,
    gate: Arc<Gate>,
}

impl Default for Gated {
    fn default() -> Self {
        Self {
            inner: MemoryMinimizedTreeStore::new(),
            gate: Arc::default(),
        }
    }
}

impl MinimizedTreeStore<Sendable> for Gated {
    type Error = Infallible;
    type Generation = <MemoryMinimizedTreeStore as MinimizedTreeStore<Sendable>>::Generation;
    type Entry = Box<MinimizedSedimentree>;

    fn get(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Lookup<Self::Entry, Self::Generation>, Infallible>> {
        Sendable::from_future(async move {
            let lookup = match MinimizedTreeStore::<Sendable>::get(&self.inner, id).await? {
                Lookup::Hit(entry) => Lookup::Hit(Box::new(MinimizedSedimentree::clone(&entry))),
                Lookup::Miss(generation) => return Ok(Lookup::Miss(generation)),
            };
            if self.gate.armed.swap(false, Ordering::SeqCst) {
                self.gate.parked.store(true, Ordering::SeqCst);
                while !self.gate.released.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            Ok(lookup)
        })
    }

    fn populate(
        &self,
        id: SedimentreeId,
        tree: MinimizedSedimentree,
        seen: Self::Generation,
    ) -> BoxFuture<'_, Result<Populate, Infallible>> {
        MinimizedTreeStore::<Sendable>::populate(&self.inner, id, tree, seen)
    }

    fn merge(
        &self,
        id: SedimentreeId,
        update: Sedimentree,
    ) -> BoxFuture<'_, Result<(), Infallible>> {
        MinimizedTreeStore::<Sendable>::merge(&self.inner, id, update)
    }

    fn remove(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Infallible>> {
        MinimizedTreeStore::<Sendable>::remove(&self.inner, id)
    }
}

#[tokio::test]
async fn a_later_counter_never_carries_older_heads() -> TestResult {
    let trees = Gated::default();
    let gate = Arc::clone(&trees.gate);
    let (node, _handler, listener, manager) = SubductionBuilder::new()
        .signer(make_signer(8))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .minimized_tree_store(trees)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();
    tokio::spawn(listener);
    tokio::spawn(manager);

    let id = SedimentreeId::new([4; 32]);
    let subscriber = PeerId::new([9; 32]);
    let (conn, handle) = ChannelMockConnection::new_with_handle(subscriber);
    node.add_connection(conn.authenticated_as(Direction::Accepted))
        .await?;
    handle
        .inbound_tx
        .send(SyncMessage::BatchSyncRequest(BatchSyncRequest {
            id,
            req_id: RequestId {
                requestor: subscriber,
                nonce: 1,
            },
            fingerprint_summary: FingerprintSummary::new(
                FingerprintSeed::new(0, 0),
                BTreeSet::new(),
                BTreeSet::new(),
            ),
            subscribe: true,
        }))
        .await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !node.get_subscribers(id).await.contains(&subscriber) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    while handle.outbound_rx.try_recv().is_ok() {}

    // Make the tree resident, so later reads are hits on an in-memory tree.
    let (root, first, second) = (make_head(1), make_head(2), make_head(3));
    node.add(
        id,
        commit_record(id, root, BTreeSet::new(), Blob::new(vec![1]))?,
        AddOptions::default(),
    )
    .await?;
    node.get_heads(id).await?;

    node.add(
        id,
        commit_record(id, first, BTreeSet::from([root]), Blob::new(vec![2]))?,
        FORWARD,
    )
    .await?;

    // If the first push still has to read the heads, hold it just after it has.
    gate.armed.store(true, Ordering::SeqCst);
    let held = tokio::time::timeout(Duration::from_millis(100), async {
        while !gate.parked.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .is_ok();
    gate.armed.store(false, Ordering::SeqCst);

    node.add(
        id,
        commit_record(id, second, BTreeSet::from([first]), Blob::new(vec![3]))?,
        FORWARD,
    )
    .await?;

    let mut stamped = Vec::new();
    while stamped.len() < 2 {
        let frame =
            tokio::time::timeout(Duration::from_millis(200), handle.outbound_rx.recv()).await;
        match frame {
            Ok(Ok(SyncMessage::LooseCommit { sender_heads, .. })) => {
                stamped.push((sender_heads.counter, sender_heads.heads));
            }
            Ok(_) => {}
            Err(_) if held => gate.released.store(true, Ordering::SeqCst),
            Err(elapsed) => Err(elapsed)?,
        }
    }
    gate.released.store(true, Ordering::SeqCst);

    stamped.sort_by_key(|(counter, _)| *counter);
    assert_eq!(
        stamped.last().map(|(_, heads)| heads.as_slice()),
        Some([second].as_slice()),
        "the highest counter must carry the newest heads: {stamped:?}"
    );
    Ok(())
}
