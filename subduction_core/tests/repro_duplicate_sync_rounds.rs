//! Repro: concurrent sync rounds for one sedimentree deliver, and the
//! receiver stores, one copy of each commit per round.
//!
//! Alice holds a tree of four commits that Bob lacks. Bob pulls the tree from
//! Alice while Alice pushes it to Bob, the way a joining host opens a document
//! at the moment its peer syncs it. Each round decides on its own what Bob
//! lacks, so both send all four commits, and Bob's storage is asked to write
//! each of them twice.

#![allow(clippy::expect_used)]

extern crate alloc;

use alloc::vec::Vec;
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use future_form::Sendable;
use futures::future::BoxFuture;
use sedimentree_core::{
    blob::Blob,
    collections::Set,
    depth::CountLeadingZeroBytes,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::test_utils::{ChannelTransport, InstantTimeout, TokioSpawn},
    effects::config::Config,
    handler::sync::SyncHandler,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::{memory::MemoryStorage, traits::Storage},
    subduction::{AddOptions, Subduction, WriteSync, builder::SubductionBuilder},
    test_utils::commit_record,
    timeout::call::CallTimeout,
    transport::message::MessageTransport,
};
use subduction_crypto::{signer::memory::MemorySigner, verified_meta::VerifiedMeta};
use testresult::TestResult;

type Conn = MessageTransport<ChannelTransport>;

const LOCAL: AddOptions = AddOptions {
    sync: WriteSync::LocalOnly,
    if_absent: false,
};

/// [`MemoryStorage`] that counts every loose commit it is asked to write,
/// whether one at a time or in a batch.
#[derive(Debug, Clone, Default)]
struct CountingStorage {
    inner: MemoryStorage,
    commit_writes: Arc<AtomicUsize>,
}

impl CountingStorage {
    fn commit_writes(&self) -> usize {
        self.commit_writes.load(Ordering::SeqCst)
    }
}

impl Storage<Sendable> for CountingStorage {
    type Error = <MemoryStorage as Storage<Sendable>>::Error;

    fn save_sedimentree_id(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::save_sedimentree_id(&self.inner, id)
    }

    fn delete_sedimentree_id(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::delete_sedimentree_id(&self.inner, id)
    }

    fn load_all_sedimentree_ids(&self) -> BoxFuture<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Storage::<Sendable>::load_all_sedimentree_ids(&self.inner)
    }

    fn contains_sedimentree_id(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<bool, Self::Error>> {
        Storage::<Sendable>::contains_sedimentree_id(&self.inner, id)
    }

    fn save_loose_commit(
        &self,
        id: SedimentreeId,
        verified: VerifiedMeta<LooseCommit>,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        self.commit_writes.fetch_add(1, Ordering::SeqCst);
        Storage::<Sendable>::save_loose_commit(&self.inner, id, verified)
    }

    fn list_commit_ids(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Set<CommitId>, Self::Error>> {
        Storage::<Sendable>::list_commit_ids(&self.inner, id)
    }

    fn load_loose_commits(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<VerifiedMeta<LooseCommit>>, Self::Error>> {
        Storage::<Sendable>::load_loose_commits(&self.inner, id)
    }

    fn load_loose_commit_metas(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<LooseCommit>, Self::Error>> {
        Storage::<Sendable>::load_loose_commit_metas(&self.inner, id)
    }

    fn load_loose_commit(
        &self,
        id: SedimentreeId,
        commit_id: CommitId,
    ) -> BoxFuture<'_, Result<Option<VerifiedMeta<LooseCommit>>, Self::Error>> {
        Storage::<Sendable>::load_loose_commit(&self.inner, id, commit_id)
    }

    fn delete_loose_commit(
        &self,
        id: SedimentreeId,
        commit_id: CommitId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::delete_loose_commit(&self.inner, id, commit_id)
    }

    fn delete_loose_commits(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::delete_loose_commits(&self.inner, id)
    }

    fn save_fragment(
        &self,
        id: SedimentreeId,
        verified: VerifiedMeta<Fragment>,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::save_fragment(&self.inner, id, verified)
    }

    fn load_fragment(
        &self,
        id: SedimentreeId,
        fragment_head: CommitId,
    ) -> BoxFuture<'_, Result<Option<VerifiedMeta<Fragment>>, Self::Error>> {
        Storage::<Sendable>::load_fragment(&self.inner, id, fragment_head)
    }

    fn list_fragment_ids(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Set<CommitId>, Self::Error>> {
        Storage::<Sendable>::list_fragment_ids(&self.inner, id)
    }

    fn load_fragments(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<VerifiedMeta<Fragment>>, Self::Error>> {
        Storage::<Sendable>::load_fragments(&self.inner, id)
    }

    fn load_fragment_metas(
        &self,
        id: SedimentreeId,
    ) -> BoxFuture<'_, Result<Vec<Fragment>, Self::Error>> {
        Storage::<Sendable>::load_fragment_metas(&self.inner, id)
    }

    fn delete_fragment(
        &self,
        id: SedimentreeId,
        fragment_head: CommitId,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::delete_fragment(&self.inner, id, fragment_head)
    }

    fn delete_fragments(&self, id: SedimentreeId) -> BoxFuture<'_, Result<(), Self::Error>> {
        Storage::<Sendable>::delete_fragments(&self.inner, id)
    }

    fn save_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> BoxFuture<'_, Result<usize, Self::Error>> {
        self.commit_writes
            .fetch_add(commits.len(), Ordering::SeqCst);
        Storage::<Sendable>::save_batch(&self.inner, id, commits, fragments)
    }
}

type Cfg = Config<CountingStorage, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn>;
type Node = Arc<
    Subduction<
        'static,
        Sendable,
        Cfg,
        Conn,
        SyncHandler<Sendable, Cfg, Conn, CountLeadingZeroBytes>,
    >,
>;

fn make_node(signer: MemorySigner, storage: CountingStorage) -> Node {
    let (node, _handler, listener, manager) = SubductionBuilder::new()
        .signer(signer)
        .storage(storage, Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, Conn>();
    tokio::spawn(listener);
    tokio::spawn(manager);
    node
}

const fn commit_id(seed: u8) -> CommitId {
    let mut bytes = [0u8; 32];
    bytes[0] = 0x0F;
    bytes[1] = seed;
    CommitId::new(bytes)
}

#[tokio::test]
async fn overlapping_rounds_store_each_commit_once() -> TestResult {
    const COMMITS: u8 = 4;
    let tree = SedimentreeId::new([0x42; 32]);

    let alice_signer = MemorySigner::from_bytes(&[1; 32]);
    let bob_signer = MemorySigner::from_bytes(&[2; 32]);
    let alice_peer = PeerId::from(alice_signer.verifying_key());
    let bob_peer = PeerId::from(bob_signer.verifying_key());
    let bob_storage = CountingStorage::default();
    let alice = make_node(alice_signer, CountingStorage::default());
    let bob = make_node(bob_signer, bob_storage.clone());

    // A chain of four commits on Alice only.
    let mut parents = BTreeSet::new();
    for seed in 0..COMMITS {
        let head = commit_id(seed);
        let payload = Blob::new(
            (0..64)
                .map(|byte| seed.wrapping_add(byte))
                .collect::<Vec<u8>>(),
        );
        alice
            .add(tree, commit_record(tree, head, parents, payload), LOCAL)
            .await?;
        parents = BTreeSet::from([head]);
    }

    let (to_bob, to_alice) = ChannelTransport::pair();
    alice
        .add_connection(Authenticated::new_for_test(
            MessageTransport::new(to_bob),
            bob_peer,
            Direction::Dialed,
        ))
        .await?;
    bob.add_connection(Authenticated::new_for_test(
        MessageTransport::new(to_alice),
        alice_peer,
        Direction::Accepted,
    ))
    .await?;

    // Bob pulls while Alice pushes: two rounds for the same tree at once.
    let timeout = CallTimeout::TimeoutMillis(5_000);
    let (pull, push) = tokio::join!(
        bob.sync_with_peer(&alice_peer, tree, true, timeout),
        alice.sync_with_peer(&bob_peer, tree, true, timeout),
    );
    pull?;
    push?;
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(
        bob.get_commits(tree).await.map(|commits| commits.len()),
        Some(usize::from(COMMITS))
    );
    assert_eq!(
        bob_storage.commit_writes(),
        usize::from(COMMITS),
        "Bob's storage should write each of the {COMMITS} commits once"
    );
    Ok(())
}
