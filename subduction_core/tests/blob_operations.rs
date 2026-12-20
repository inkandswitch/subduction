//! Tests for local blob reads (`get_blob`, `get_blobs`).
//!
//! With compound storage, blobs are stored together with their
//! commits/fragments and are read back locally via `get_blob` / `get_blobs`.

#![allow(clippy::expect_used, clippy::panic)]

use std::{collections::BTreeSet, sync::Arc};

use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    crypto::digest::Digest,
    depth::CountLeadingZeroBytes,
    id::SedimentreeId,
    loose_commit::id::CommitId,
    test_utils::commit_id_with_depth,
};
use subduction_core::{
    connection::test_utils::{MockConnection, TokioSpawn, TokioTimeout, new_test_subduction},
    effects::config::Config,
    handler::sync::SyncHandler,
    minimized_tree_store::memory::MemoryMinimizedTreeStore,
    policy::open::OpenPolicy,
    subduction::{Subduction, batch::AddOptions, builder::SubductionBuilder},
    test_utils::{commit_record, fragment_record, probe_storage::ProbeStorage},
};
use subduction_crypto::signer::memory::MemorySigner;
use testresult::TestResult;

const TEST_TREE: SedimentreeId = SedimentreeId::new([42u8; 32]);

#[tokio::test]
async fn test_get_blob_returns_none_for_missing() {
    let (subduction, _listener_fut, _actor_fut) = new_test_subduction();

    let digest = Digest::<Blob>::force_from_bytes([1u8; 32]);
    let blob = subduction
        .get_blob(TEST_TREE, digest)
        .await
        .expect("storage error");
    assert!(blob.is_none());
}

#[tokio::test]
async fn test_get_blobs_returns_none_for_missing_tree() {
    let (subduction, _listener_fut, _actor_fut) = new_test_subduction();

    let id = SedimentreeId::new([1u8; 32]);
    let blobs = subduction.get_blobs(id).await.expect("storage error");
    assert!(blobs.is_none());
}

type ProbeCfg = Config<ProbeStorage, OpenPolicy, MemorySigner, TokioTimeout, TokioSpawn>;

type Node = Arc<
    Subduction<
        'static,
        Sendable,
        ProbeCfg,
        MockConnection,
        SyncHandler<Sendable, ProbeCfg, MockConnection, CountLeadingZeroBytes>,
    >,
>;

/// A node over `storage` with nothing resident. Its loops are not spawned
/// since the tests only read and write locally.
fn node_for_storage(storage: ProbeStorage) -> Node {
    node_with_trees(storage, MemoryMinimizedTreeStore::new())
}

/// Like [`node_for_storage`], keeping its trees in `trees` so a test can see
/// which trees are resident.
fn node_with_trees(storage: ProbeStorage, trees: MemoryMinimizedTreeStore) -> Node {
    let (sd, _handler, _listener, _manager) = SubductionBuilder::new()
        .signer(MemorySigner::from_bytes(&[7u8; 32]))
        .storage(storage, Arc::new(OpenPolicy))
        .minimized_tree_store(trees)
        .spawner(TokioSpawn)
        .timer(TokioTimeout)
        .build::<Sendable, MockConnection>();
    sd
}

/// A leading `0xFF` keeps a commit at depth 0, so it is not a fragment boundary.
const fn commit_id(n: u8) -> CommitId {
    let mut bytes = [0u8; 32];
    bytes[0] = 0xFF;
    bytes[1] = n;
    CommitId::new(bytes)
}

fn blob(n: u8) -> Blob {
    Blob::new(vec![n; 4])
}

#[tokio::test]
async fn get_blob_does_not_make_the_tree_resident() -> TestResult {
    let storage = ProbeStorage::default();
    let writer = node_for_storage(storage.clone());
    writer
        .add(
            TEST_TREE,
            commit_record(TEST_TREE, commit_id(0), BTreeSet::new(), blob(0))?,
            AddOptions::default(),
        )
        .await?;

    let trees = MemoryMinimizedTreeStore::new();
    let reader = node_with_trees(storage, trees.clone());
    let digest = BlobMeta::new(&blob(0)).digest();
    assert_eq!(reader.get_blob(TEST_TREE, digest).await?, Some(blob(0)));
    assert!(trees.is_empty().await, "the tree should not be resident");
    Ok(())
}

#[tokio::test]
async fn get_blob_loads_one_record_when_the_tree_is_resident() -> TestResult {
    let storage = ProbeStorage::default();
    let writer = node_for_storage(storage.clone());
    for n in 0..8 {
        writer
            .add(
                TEST_TREE,
                commit_record(TEST_TREE, commit_id(n), BTreeSet::new(), blob(n))?,
                AddOptions::default(),
            )
            .await?;
    }
    writer
        .add(
            TEST_TREE,
            fragment_record(
                TEST_TREE,
                commit_id_with_depth(1, 1),
                BTreeSet::new(),
                &[],
                blob(100),
            )?,
            AddOptions::default(),
        )
        .await?;

    let reader = node_for_storage(storage.clone());
    reader.get_commits(TEST_TREE).await.expect("tree exists");
    for n in [3, 100] {
        let before = storage.blob_records();
        let digest = BlobMeta::new(&blob(n)).digest();
        assert_eq!(reader.get_blob(TEST_TREE, digest).await?, Some(blob(n)));
        assert_eq!(
            storage.blob_records() - before,
            1,
            "records loaded for blob {n}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn get_blob_finds_the_blob_of_a_commit_a_fragment_covers() -> TestResult {
    let storage = ProbeStorage::default();
    let node = node_for_storage(storage.clone());
    // A loose commit and a fragment with the same head. Minimization keeps
    // only the fragment, but storage keeps both.
    let head = commit_id_with_depth(1, 1);
    node.add(
        TEST_TREE,
        commit_record(TEST_TREE, head, BTreeSet::new(), blob(1))?,
        AddOptions::default(),
    )
    .await?;
    node.add(
        TEST_TREE,
        fragment_record(TEST_TREE, head, BTreeSet::new(), &[], blob(100))?,
        AddOptions::default(),
    )
    .await?;
    let loose = node.get_commits(TEST_TREE).await.expect("tree exists");
    assert!(
        loose.is_empty(),
        "the fragment should cover the commit in the minimized tree"
    );

    let digest = BlobMeta::new(&blob(1)).digest();
    assert_eq!(node.get_blob(TEST_TREE, digest).await?, Some(blob(1)));

    // A node with nothing resident searches storage directly.
    let reader = node_for_storage(storage);
    assert_eq!(reader.get_blob(TEST_TREE, digest).await?, Some(blob(1)));
    Ok(())
}

#[tokio::test]
async fn get_blob_serves_only_the_first_payload_of_a_head() -> TestResult {
    let storage = ProbeStorage::default();
    let writer = node_for_storage(storage.clone());
    // Two payloads with the same head but different blobs. Storage keeps
    // both, but loads return only the first one stored.
    for n in [1, 2] {
        writer
            .add(
                TEST_TREE,
                commit_record(TEST_TREE, commit_id(0), BTreeSet::new(), blob(n))?,
                AddOptions::default(),
            )
            .await?;
    }

    let trees = MemoryMinimizedTreeStore::new();
    let resident = node_with_trees(storage.clone(), trees.clone());
    resident.get_commits(TEST_TREE).await.expect("tree exists");
    assert!(!trees.is_empty().await, "the tree should be resident");
    let not_resident = node_for_storage(storage);
    for node in [&resident, &not_resident] {
        let first = BlobMeta::new(&blob(1)).digest();
        let later = BlobMeta::new(&blob(2)).digest();
        assert_eq!(node.get_blob(TEST_TREE, first).await?, Some(blob(1)));
        assert_eq!(node.get_blob(TEST_TREE, later).await?, None);
    }
    Ok(())
}

#[tokio::test]
async fn get_blob_returns_none_for_unknown_digest_in_existing_tree() -> TestResult {
    let node = node_for_storage(ProbeStorage::default());
    node.add(
        TEST_TREE,
        commit_record(TEST_TREE, commit_id(0), BTreeSet::new(), blob(0))?,
        AddOptions::default(),
    )
    .await?;

    let digest = BlobMeta::new(&blob(99)).digest();
    assert_eq!(node.get_blob(TEST_TREE, digest).await?, None);
    node.get_commits(TEST_TREE).await.expect("tree exists");
    assert_eq!(node.get_blob(TEST_TREE, digest).await?, None);
    Ok(())
}
