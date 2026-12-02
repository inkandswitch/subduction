//! Save/load roundtrip tests for `RedbStorage`, mirroring the
//! `sedimentree_fs_storage` suite: byte identity across save/load, multiple
//! commits per tree, Byzantine duplicates, batch saves, and reopen.

#![allow(clippy::indexing_slicing)]
#![allow(clippy::expect_used, reason = "bounded test fixtures")]

use std::collections::BTreeSet;

use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, verified::VerifiedBlobMeta},
    collections::Set,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::storage::traits::Storage;
use subduction_crypto::{signer::memory::MemorySigner, verified_meta::VerifiedMeta};
use subduction_redb_storage::{RedbStorage, RedbStorageError};

fn test_signer() -> MemorySigner {
    MemorySigner::from_bytes(&[42u8; 32])
}

async fn seal_commit(
    signer: &MemorySigner,
    id: SedimentreeId,
    head: CommitId,
    blob: Vec<u8>,
) -> VerifiedMeta<LooseCommit> {
    let verified_blob = VerifiedBlobMeta::new(Blob::new(blob));
    VerifiedMeta::seal::<Sendable, _>(signer, (id, head, BTreeSet::new()), verified_blob)
        .await
        .expect("valid metadata")
}

async fn seal_fragment(
    signer: &MemorySigner,
    id: SedimentreeId,
    head: CommitId,
    blob: Vec<u8>,
) -> VerifiedMeta<Fragment> {
    let verified_blob = VerifiedBlobMeta::new(Blob::new(blob));
    VerifiedMeta::seal::<Sendable, _>(
        signer,
        (
            id,
            head,
            BTreeSet::from([CommitId::new([0xF0; 32])]),
            vec![CommitId::new([0xF1; 32])],
        ),
        verified_blob,
    )
    .await
    .expect("valid metadata")
}

async fn save_commit(
    storage: &RedbStorage,
    id: SedimentreeId,
    commit: VerifiedMeta<LooseCommit>,
) -> Result<usize, RedbStorageError> {
    Storage::<Sendable>::save_records(storage, id, vec![commit], Vec::new()).await
}

async fn save_fragment(
    storage: &RedbStorage,
    id: SedimentreeId,
    fragment: VerifiedMeta<Fragment>,
) -> Result<usize, RedbStorageError> {
    Storage::<Sendable>::save_records(storage, id, Vec::new(), vec![fragment]).await
}

async fn load_commits(
    storage: &RedbStorage,
    id: SedimentreeId,
) -> Result<Vec<VerifiedMeta<LooseCommit>>, RedbStorageError> {
    Ok(Storage::<Sendable>::load_all_records(storage, id)
        .await?
        .into_parts()
        .0)
}

async fn load_commit(
    storage: &RedbStorage,
    id: SedimentreeId,
    head: CommitId,
) -> Result<Option<VerifiedMeta<LooseCommit>>, RedbStorageError> {
    let (commits, _) =
        Storage::<Sendable>::load_records(storage, id, Set::from_iter([head]), Set::new())
            .await?
            .into_parts();
    Ok(commits.into_iter().next())
}

async fn load_fragments(
    storage: &RedbStorage,
    id: SedimentreeId,
) -> Result<Vec<VerifiedMeta<Fragment>>, RedbStorageError> {
    Ok(Storage::<Sendable>::load_all_records(storage, id)
        .await?
        .into_parts()
        .1)
}

async fn load_fragment(
    storage: &RedbStorage,
    id: SedimentreeId,
    head: CommitId,
) -> Result<Option<VerifiedMeta<Fragment>>, RedbStorageError> {
    let (_, fragments) =
        Storage::<Sendable>::load_records(storage, id, Set::new(), Set::from_iter([head]))
            .await?
            .into_parts();
    Ok(fragments.into_iter().next())
}

/// Many concurrent writes are coalesced by the group-commit writer into shared
/// transactions, yet every one is durable and correctly attributed to its tree.
/// Exercises the writer's batching, per-tree id registration across a single
/// multi-tree transaction, the commit/fragment table split, and result fan-out
/// under contention.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_coalesce_and_stay_durable() -> testresult::TestResult {
    const TREES: u8 = 4;
    const COMMITS_PER_TREE: u8 = 10;
    const FRAGMENTS_PER_TREE: u8 = 3;

    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let ids: Vec<SedimentreeId> = (0..TREES)
        .map(|t| SedimentreeId::new([t + 1; 32]))
        .collect();

    // Pre-seal everything (signing is async), then fire all saves at once so
    // many land in each writer drain. No explicit empty registering save: the
    // coalesced writes must register every tree id themselves.
    let mut set = tokio::task::JoinSet::new();
    for (t, &id) in (0u8..).zip(&ids) {
        for c in 0..COMMITS_PER_TREE {
            let verified = seal_commit(
                &signer,
                id,
                CommitId::new([t * COMMITS_PER_TREE + c; 32]),
                vec![t, c],
            )
            .await;
            let storage = storage.clone();
            set.spawn(async move { save_commit(&storage, id, verified).await });
        }
        for f in 0..FRAGMENTS_PER_TREE {
            let verified = seal_fragment(
                &signer,
                id,
                CommitId::new([100 + t * FRAGMENTS_PER_TREE + f; 32]),
                vec![t, f],
            )
            .await;
            let storage = storage.clone();
            set.spawn(async move { save_fragment(&storage, id, verified).await });
        }
    }

    while let Some(joined) = set.join_next().await {
        joined??;
    }

    // Every item is durable, attributed to the right tree, and every tree id is
    // enumerable — proving the coalesced transactions registered ids correctly.
    let all_ids = Storage::<Sendable>::load_all_sedimentree_ids(&storage).await?;
    assert_eq!(
        all_ids.len(),
        usize::from(TREES),
        "every tree id must be registered"
    );
    for &id in &ids {
        assert!(all_ids.contains(&id), "missing tree {id:?}");
        let commits = load_commits(&storage, id).await?;
        assert_eq!(
            commits.len(),
            usize::from(COMMITS_PER_TREE),
            "tree {id:?} lost commits"
        );
        let fragments = load_fragments(&storage, id).await?;
        assert_eq!(
            fragments.len(),
            usize::from(FRAGMENTS_PER_TREE),
            "tree {id:?} lost fragments"
        );
    }

    Ok(())
}

/// Save a commit, reload via bulk + point lookups, verify byte identity.
#[tokio::test]
async fn save_load_roundtrip() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x01; 32]);
    let head = CommitId::new([0x42; 32]);

    let verified = seal_commit(&signer, id, head, vec![1, 2, 3, 4, 5]).await;
    let original_signed = verified.signed().as_bytes().to_vec();
    let original_blob = verified.blob().contents().clone();

    Storage::<Sendable>::save_records(&storage, id, Vec::new(), Vec::new()).await?;
    save_commit(&storage, id, verified).await?;

    let all = load_commits(&storage, id).await?;
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].signed().as_bytes(), &original_signed[..]);
    assert_eq!(all[0].blob().contents(), &original_blob);

    let one = load_commit(&storage, id, head)
        .await?
        .ok_or("commit must be loadable by id")?;
    assert_eq!(one.signed().as_bytes(), &original_signed[..]);

    Ok(())
}

/// Multiple commits round-trip; headers enumerate them; per-tree isolation
/// holds.
#[tokio::test]
async fn multiple_commits_and_isolation() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let tree_a = SedimentreeId::new([0xAA; 32]);
    let tree_b = SedimentreeId::new([0xBB; 32]);

    let mut expected = BTreeSet::new();
    for i in 0..5u8 {
        let head = CommitId::new([i; 32]);
        expected.insert(head);
        let verified = seal_commit(&signer, tree_a, head, vec![i; 64]).await;
        save_commit(&storage, tree_a, verified).await?;
    }

    // One commit in a different tree must not leak into tree_a's scans.
    let other = seal_commit(&signer, tree_b, CommitId::new([0xFE; 32]), vec![9; 16]).await;
    save_commit(&storage, tree_b, other).await?;

    let loaded: BTreeSet<_> = load_commits(&storage, tree_a)
        .await?
        .iter()
        .map(|v| v.payload().head())
        .collect();
    assert_eq!(
        loaded, expected,
        "tree_a scan must return exactly its own commits"
    );

    let headers = Storage::<Sendable>::load_all_record_headers(&storage, tree_a).await?;
    assert_eq!(headers.commits().len(), 5);
    assert!(headers.fragments().is_empty());

    Ok(())
}

/// A multi-record `save_records` registers the tree id and persists all
/// items atomically.
#[tokio::test]
async fn batch_save_registers_and_persists() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x33; 32]);

    let mut commits = Vec::new();
    let mut expected = BTreeSet::new();
    for i in 0..10u8 {
        let head = CommitId::new([i; 32]);
        expected.insert(head);
        commits.push(seal_commit(&signer, id, head, vec![i; 32]).await);
    }

    let saved = Storage::<Sendable>::save_records(&storage, id, commits, Vec::new()).await?;
    assert_eq!(saved, 10);

    assert!(
        Storage::<Sendable>::contains_sedimentree_id(&storage, id).await?,
        "save_records must register the sedimentree id"
    );

    let loaded: BTreeSet<_> = load_commits(&storage, id)
        .await?
        .iter()
        .map(|v| v.payload().head())
        .collect();
    assert_eq!(
        loaded, expected,
        "the loaded head-set must be exactly the saved batch"
    );

    Ok(())
}

/// Data survives close + reopen of the database file.
#[tokio::test]
async fn survives_reopen() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_path_buf();
    let signer = test_signer();
    let id = SedimentreeId::new([0x44; 32]);
    let head = CommitId::new([0x55; 32]);

    let original_signed;
    let original_blob;
    {
        let storage = RedbStorage::new(path.clone())?;
        let verified = seal_commit(&signer, id, head, vec![7; 32]).await;
        original_signed = verified.signed().as_bytes().to_vec();
        original_blob = verified.blob().contents().clone();
        Storage::<Sendable>::save_records(&storage, id, Vec::new(), Vec::new()).await?;
        save_commit(&storage, id, verified).await?;
    }

    let reopened = RedbStorage::new(path)?;
    let ids = Storage::<Sendable>::load_all_sedimentree_ids(&reopened).await?;
    assert!(ids.contains(&id), "tree id must survive reopen");

    let loaded = load_commit(&reopened, id, head)
        .await?
        .ok_or("commit must survive reopen")?;
    assert_eq!(
        loaded.signed().as_bytes(),
        &original_signed[..],
        "signed bytes must survive reopen identically"
    );
    assert_eq!(
        loaded.blob().contents(),
        &original_blob,
        "blob bytes must survive reopen identically"
    );

    Ok(())
}

/// Deletes: by id (with a missing id ignored), every record, and whole-tree
/// teardown.
#[tokio::test]
async fn delete_operations() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x66; 32]);

    for i in 0..3u8 {
        let verified = seal_commit(&signer, id, CommitId::new([i; 32]), vec![i; 16]).await;
        save_commit(&storage, id, verified).await?;
    }
    Storage::<Sendable>::save_records(&storage, id, Vec::new(), Vec::new()).await?;

    Storage::<Sendable>::delete_records(
        &storage,
        id,
        Set::from_iter([CommitId::new([0u8; 32]), CommitId::new([0xEE; 32])]),
        Set::new(),
    )
    .await?;
    let remaining: BTreeSet<_> = load_commits(&storage, id)
        .await?
        .iter()
        .map(|v| v.payload().head())
        .collect();
    assert_eq!(
        remaining,
        BTreeSet::from([CommitId::new([1u8; 32]), CommitId::new([2u8; 32])]),
        "delete must remove exactly the targeted commit"
    );

    Storage::<Sendable>::delete_records(
        &storage,
        id,
        Set::from_iter([CommitId::new([1u8; 32]), CommitId::new([2u8; 32])]),
        Set::new(),
    )
    .await?;
    assert!(load_commits(&storage, id).await?.is_empty());
    assert!(
        Storage::<Sendable>::contains_sedimentree_id(&storage, id).await?,
        "delete_records must leave the tree registered"
    );

    let commit = seal_commit(&signer, id, CommitId::new([3u8; 32]), vec![3; 16]).await;
    save_commit(&storage, id, commit).await?;
    Storage::<Sendable>::delete_sedimentree(&storage, id).await?;
    assert!(load_commits(&storage, id).await?.is_empty());
    assert!(!Storage::<Sendable>::contains_sedimentree_id(&storage, id).await?);

    Ok(())
}

/// Recursively collect every external blob file under the `blobs/` dir.
fn blob_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push(path);
            }
        }
    }

    let mut out = Vec::new();
    walk(
        &root.join(subduction_redb_storage::BLOBS_DIR_NAME),
        &mut out,
    );
    out
}

/// A blob over the inline threshold is stored as an external file and
/// round-trips byte-identically (including across reopen).
#[tokio::test]
async fn large_blob_externalized_and_roundtrips() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x88; 32]);
    let head = CommitId::new([0x99; 32]);

    // Threshold of 64 bytes so a 1 KiB blob goes external.
    let big_blob: Vec<u8> = (0..1024u32)
        .map(|i| u8::try_from(i % 256).unwrap_or(0))
        .collect();

    {
        let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
        let verified = seal_commit(&signer, id, head, big_blob.clone()).await;
        save_commit(&storage, id, verified).await?;
    }

    let files = blob_files(dir.path());
    assert_eq!(files.len(), 1, "expected exactly one external blob file");
    assert_eq!(
        std::fs::read(&files[0])?,
        big_blob,
        "external file must hold the raw blob bytes"
    );

    // Reload through a fresh handle (and the *default* threshold: reads
    // dispatch on the stored tag, not the configured threshold).
    let reopened = RedbStorage::new(dir.path())?;
    let loaded = load_commit(&reopened, id, head)
        .await?
        .ok_or("commit must be loadable")?;
    assert_eq!(
        loaded.blob().contents(),
        &big_blob,
        "blob must round-trip byte-identically through the external file"
    );

    let bulk = load_commits(&reopened, id).await?;
    assert_eq!(bulk.len(), 1);
    assert_eq!(bulk[0].blob().contents(), &big_blob);

    Ok(())
}

/// A blob at or under the threshold stays inline: no external files appear.
#[tokio::test]
async fn small_blob_stays_inline() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x8A; 32]);

    let verified = seal_commit(&signer, id, CommitId::new([0x01; 32]), vec![7; 256]).await;
    save_commit(&storage, id, verified).await?;

    assert!(
        blob_files(dir.path()).is_empty(),
        "small blobs must not create external files"
    );

    Ok(())
}

/// Two commits sharing identical blob contents share one external file
/// (content addressing deduplicates).
#[tokio::test]
async fn identical_large_blobs_deduplicate() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x8B; 32]);

    let shared_blob = vec![0xEE; 512];
    for i in 0..2u8 {
        let verified = seal_commit(&signer, id, CommitId::new([i; 32]), shared_blob.clone()).await;
        save_commit(&storage, id, verified).await?;
    }

    assert_eq!(
        blob_files(dir.path()).len(),
        1,
        "identical blobs must share one content-addressed file"
    );

    let loaded = load_commits(&storage, id).await?;
    assert_eq!(loaded.len(), 2, "both commits must load");
    for vm in &loaded {
        assert_eq!(vm.blob().contents(), &shared_blob);
    }

    Ok(())
}

/// Deleting a record does *not* remove its external blob file (the
/// documented GC leak: content-addressed files may be shared across
/// records) — and a later save of the same content *adopts* the orphan
/// instead of duplicating it. Pins both halves of the documented
/// behavior, and that adoption restores loadability.
#[tokio::test]
async fn deleted_record_orphans_blob_file_and_resave_adopts_it() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x8F; 32]);
    let head = CommitId::new([0x30; 32]);
    let blob = vec![0xDA; 512];

    let make = || seal_commit(&signer, id, head, blob.clone());

    save_commit(&storage, id, make().await).await?;
    assert_eq!(blob_files(dir.path()).len(), 1);

    // Delete the record: the external file becomes an orphan (kept — it
    // could be shared by other records).
    Storage::<Sendable>::delete_records(&storage, id, Set::from_iter([head]), Set::new()).await?;
    assert!(
        load_commit(&storage, id, head).await?.is_none(),
        "the record must be gone after delete"
    );
    assert_eq!(
        blob_files(dir.path()).len(),
        1,
        "deletes must not remove content-addressed blob files (documented leak)"
    );

    // A later save of the same content adopts the orphan: no second file.
    save_commit(&storage, id, make().await).await?;
    assert_eq!(
        blob_files(dir.path()).len(),
        1,
        "re-saving identical content must adopt the orphaned file, not duplicate it"
    );

    let restored = load_commit(&storage, id, head)
        .await?
        .ok_or("commit must be loadable after re-save")?;
    assert_eq!(
        restored.blob().contents(),
        &blob,
        "the adopted blob must hold the original bytes"
    );

    Ok(())
}

/// Large blobs flow through multi-record saves too: files written before the
/// transaction commits, and the batch loads back complete.
#[tokio::test]
async fn batch_with_large_blobs_roundtrips() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x8C; 32]);

    let mut commits = Vec::new();
    for i in 0..5u8 {
        // Mix of inline (32 B) and external (300 B) blobs.
        let size = if i % 2 == 0 { 32 } else { 300 };
        commits.push(seal_commit(&signer, id, CommitId::new([i; 32]), vec![i; size]).await);
    }

    let saved = Storage::<Sendable>::save_records(&storage, id, commits, Vec::new()).await?;
    assert_eq!(saved, 5);

    assert_eq!(
        blob_files(dir.path()).len(),
        2,
        "the two over-threshold blobs must be external"
    );

    let loaded = load_commits(&storage, id).await?;
    assert_eq!(loaded.len(), 5, "all batch items must load");

    Ok(())
}

/// Fragments round-trip with content through their own table: bulk load,
/// point read, and header load — byte-identical signed bytes and blob.
#[tokio::test]
async fn save_load_fragment_roundtrip() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x95; 32]);
    let head = CommitId::new([0x20; 32]);

    let verified = seal_fragment(&signer, id, head, vec![6; 48]).await;
    let original_signed = verified.signed().as_bytes().to_vec();
    let original_blob = verified.blob().contents().clone();

    save_fragment(&storage, id, verified).await?;

    let all = load_fragments(&storage, id).await?;
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].signed().as_bytes(), &original_signed[..]);
    assert_eq!(all[0].blob().contents(), &original_blob);

    let one = load_fragment(&storage, id, head)
        .await?
        .ok_or("fragment must be loadable by head")?;
    assert_eq!(one.signed().as_bytes(), &original_signed[..]);

    let headers = Storage::<Sendable>::load_all_record_headers(&storage, id).await?;
    assert!(headers.commits().is_empty());
    assert_eq!(headers.fragments().len(), 1);
    assert_eq!(
        headers.fragments()[0].head(),
        head,
        "headers must include the head"
    );

    Ok(())
}

/// Fragment deletes remove exactly their targets — and never touch the
/// commits table, which shares the key shape.
#[tokio::test]
async fn fragment_deletes_remove_exactly_targets() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x96; 32]);

    for i in 0..3u8 {
        let f = seal_fragment(&signer, id, CommitId::new([i; 32]), vec![i; 16]).await;
        save_fragment(&storage, id, f).await?;
    }
    // A commit under the same tree id must survive all fragment deletes.
    let commit_head = CommitId::new([0x0C; 32]);
    let commit = seal_commit(&signer, id, commit_head, vec![9; 16]).await;
    save_commit(&storage, id, commit).await?;

    Storage::<Sendable>::delete_records(
        &storage,
        id,
        Set::new(),
        Set::from_iter([CommitId::new([1u8; 32])]),
    )
    .await?;
    let remaining: BTreeSet<_> = load_fragments(&storage, id)
        .await?
        .iter()
        .map(|v| v.payload().head())
        .collect();
    assert_eq!(
        remaining,
        BTreeSet::from([CommitId::new([0u8; 32]), CommitId::new([2u8; 32])]),
        "delete_records must remove exactly the targeted fragment"
    );

    Storage::<Sendable>::delete_records(
        &storage,
        id,
        Set::new(),
        Set::from_iter([CommitId::new([0u8; 32]), CommitId::new([2u8; 32])]),
    )
    .await?;
    assert!(
        load_fragments(&storage, id).await?.is_empty(),
        "delete_records must clear the targeted fragments"
    );

    let commits = load_commits(&storage, id).await?;
    assert_eq!(
        commits.len(),
        1,
        "fragment deletes must not touch the commits table"
    );
    assert_eq!(commits[0].payload().head(), commit_head);

    Ok(())
}

/// Over-threshold fragment blobs take the external-file path too (the
/// hybrid dispatch is per-item, not per-table) and round-trip across a
/// reopen with a different threshold.
#[tokio::test]
async fn large_fragment_blob_externalized_and_roundtrips() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x97; 32]);
    let head = CommitId::new([0x21; 32]);
    let big_blob = vec![0xFA; 1024];

    {
        let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
        let verified = seal_fragment(&signer, id, head, big_blob.clone()).await;
        save_fragment(&storage, id, verified).await?;
    }

    let files = blob_files(dir.path());
    assert_eq!(files.len(), 1, "expected exactly one external blob file");
    assert_eq!(
        std::fs::read(&files[0])?,
        big_blob,
        "external file must hold the raw fragment blob bytes"
    );

    let reopened = RedbStorage::new(dir.path())?;
    let loaded = load_fragment(&reopened, id, head)
        .await?
        .ok_or("fragment must be loadable")?;
    assert_eq!(
        loaded.blob().contents(),
        &big_blob,
        "fragment blob must round-trip through the external file"
    );

    Ok(())
}

/// Concurrent saves through cloned handles all land: redb's MVCC
/// single-writer serializes the transactions, and concurrent saves of the
/// *same* item resolve via the key-level CAS instead of corrupting or
/// erroring. 16 tasks write 8 distinct items, each item twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_saves_through_cloned_handles_all_land() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x99; 32]);

    let mut handles = Vec::new();
    for task in 0..16u8 {
        let item = task % 8; // every item saved by two racing tasks
        let storage = storage.clone();
        let signer = signer.clone();
        handles.push(tokio::spawn(async move {
            let commit = seal_commit(&signer, id, CommitId::new([item; 32]), vec![item; 32]).await;
            save_commit(&storage, id, commit).await
        }));
    }
    for handle in handles {
        handle.await??;
    }

    let loaded = load_commits(&storage, id).await?;
    let heads: BTreeSet<_> = loaded.iter().map(|v| v.payload().head()).collect();
    let expected: BTreeSet<_> = (0..8u8).map(|i| CommitId::new([i; 32])).collect();
    assert_eq!(
        heads, expected,
        "every distinct item must land exactly once"
    );
    assert_eq!(
        loaded.len(),
        8,
        "racing duplicate saves must not duplicate records"
    );
    for vm in &loaded {
        let fill = vm.payload().head().as_bytes()[0];
        assert_eq!(vm.blob().contents(), &vec![fill; 32], "blob must be intact");
    }

    Ok(())
}

/// Per-tree range scans must not bleed into a tree whose 32-byte id is
/// *key-adjacent* (differs only in the last byte). The existing isolation
/// test (`0xAA…` vs `0xBB…`) cannot catch an off-by-one in the 96-byte
/// `tree_range` bounds; ids that sort immediately before and after can.
#[tokio::test]
async fn adjacent_tree_ids_do_not_leak() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();

    let mut below_bytes = [0x50u8; 32];
    below_bytes[31] = 0x00;
    let mut mid_bytes = [0x50u8; 32];
    mid_bytes[31] = 0x01;
    let mut above_bytes = [0x50u8; 32];
    above_bytes[31] = 0x02;

    let below = SedimentreeId::new(below_bytes);
    let mid = SedimentreeId::new(mid_bytes);
    let above = SedimentreeId::new(above_bytes);

    // Each tree gets a distinct commit (extreme item ids stress the range
    // ends: all-zero and all-0xFF sort first/last within a tree's range).
    for (tree, item, fill) in [
        (below, [0xFFu8; 32], 1u8), // last key of `below`'s range
        (mid, [0x00u8; 32], 2u8),   // first key of `mid`'s range
        (mid, [0xFFu8; 32], 3u8),   // last key of `mid`'s range
        (above, [0x00u8; 32], 4u8), // first key of `above`'s range
    ] {
        let commit = seal_commit(&signer, tree, CommitId::new(item), vec![fill; 8]).await;
        save_commit(&storage, tree, commit).await?;
    }

    let mid_loaded: BTreeSet<_> = load_commits(&storage, mid)
        .await?
        .iter()
        .map(|v| v.payload().head())
        .collect();
    assert_eq!(
        mid_loaded,
        BTreeSet::from([CommitId::new([0x00; 32]), CommitId::new([0xFF; 32])]),
        "mid tree must see exactly its own commits — no bleed from key-adjacent trees"
    );

    let below_loaded = load_commits(&storage, below).await?;
    assert_eq!(below_loaded.len(), 1);
    assert_eq!(below_loaded[0].blob().contents(), &vec![1u8; 8]);

    let above_loaded = load_commits(&storage, above).await?;
    assert_eq!(above_loaded.len(), 1);
    assert_eq!(above_loaded[0].blob().contents(), &vec![4u8; 8]);

    Ok(())
}

/// The inline/external dispatch boundary sits exactly at the configured
/// threshold: `blob.len() > inline_threshold` goes external. At the
/// production default (16 KiB), a 16,384-byte blob must stay inline and a
/// 16,385-byte blob must become an external file — both round-tripping
/// byte-identically.
#[tokio::test]
async fn default_threshold_boundary_dispatch() -> testresult::TestResult {
    use subduction_redb_storage::DEFAULT_INLINE_THRESHOLD;

    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x8D; 32]);

    let at_threshold = vec![0x41; DEFAULT_INLINE_THRESHOLD];
    let over_threshold = vec![0x42; DEFAULT_INLINE_THRESHOLD + 1];

    let inline_head = CommitId::new([0x01; 32]);
    let external_head = CommitId::new([0x02; 32]);

    let inline_commit = seal_commit(&signer, id, inline_head, at_threshold.clone()).await;
    save_commit(&storage, id, inline_commit).await?;
    assert!(
        blob_files(dir.path()).is_empty(),
        "a blob of exactly the threshold size must stay inline"
    );

    let external_commit = seal_commit(&signer, id, external_head, over_threshold.clone()).await;
    save_commit(&storage, id, external_commit).await?;
    assert_eq!(
        blob_files(dir.path()).len(),
        1,
        "a blob one byte over the threshold must go external"
    );

    // Both shapes round-trip byte-identically.
    let inline_loaded = load_commit(&storage, id, inline_head)
        .await?
        .ok_or("inline commit must load")?;
    assert_eq!(inline_loaded.blob().contents(), &at_threshold);

    let external_loaded = load_commit(&storage, id, external_head)
        .await?
        .ok_or("external commit must load")?;
    assert_eq!(external_loaded.blob().contents(), &over_threshold);

    Ok(())
}

/// Byzantine equivocation: two payloads sharing one `CommitId` (different
/// parents/blob ⇒ different content digest) coexist as distinct keys —
/// the digest suffix in the composite key keeps both. Bulk loads and
/// by-id loads return both.
///
/// Note this deliberately diverges from the filesystem backend, which
/// returns a single (readdir-order) pair per commit id — see
/// `sedimentree_fs_storage/tests/roundtrip.rs::equivocating_commits_resolve_to_one_item`.
#[tokio::test]
async fn equivocating_commits_coexist() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x8E; 32]);
    let head = CommitId::new([0x77; 32]);

    let blob_a = vec![0xAA; 16];
    let blob_b = vec![0xBB; 16];
    let first = seal_commit(&signer, id, head, blob_a.clone()).await;
    let second = seal_commit(&signer, id, head, blob_b.clone()).await;

    save_commit(&storage, id, first).await?;
    save_commit(&storage, id, second).await?;

    let loaded = load_commits(&storage, id).await?;
    assert_eq!(
        loaded.len(),
        2,
        "equivocating payloads must coexist under one commit id"
    );
    let blobs: BTreeSet<_> = loaded.iter().map(|v| v.blob().contents().clone()).collect();
    assert_eq!(
        blobs,
        BTreeSet::from([blob_a.clone(), blob_b.clone()]),
        "both equivocating payloads must be retrievable"
    );

    let (by_id, _) =
        Storage::<Sendable>::load_records(&storage, id, Set::from_iter([head]), Set::new())
            .await?
            .into_parts();
    let by_id_blobs: BTreeSet<_> = by_id.iter().map(|v| v.blob().contents().clone()).collect();
    assert_eq!(
        by_id_blobs,
        BTreeSet::from([blob_a, blob_b]),
        "a by-id load must return every equivocating payload stored under the id"
    );

    Ok(())
}

/// Cross-backend `Storage` contract: every `save_records` shape registers
/// its sedimentree id — including across a reopen (the registration is part
/// of the same transaction as the records). Covers both write paths: a lone
/// commit or fragment rides the group-commit writer; empty and multi-record
/// saves take their own transaction.
#[tokio::test]
async fn saves_register_tree_id_conformance() -> testresult::TestResult {
    use subduction_core::storage::conformance;

    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::new(dir.path())?;
    let signer = test_signer();

    let commit_tree = SedimentreeId::new([0x70; 32]);
    let commit = seal_commit(&signer, commit_tree, CommitId::new([0x10; 32]), vec![1; 16]).await;
    conformance::assert_save_registers_tree_id::<Sendable, _>(
        &storage,
        commit_tree,
        vec![commit],
        Vec::new(),
    )
    .await;

    let fragment_tree = SedimentreeId::new([0x71; 32]);
    let fragment: VerifiedMeta<Fragment> = VerifiedMeta::seal::<Sendable, _>(
        &signer,
        (
            fragment_tree,
            CommitId::new([0x11; 32]),
            BTreeSet::from([CommitId::new([0x12; 32])]),
            vec![CommitId::new([0x13; 32])],
        ),
        VerifiedBlobMeta::new(Blob::new(vec![2; 16])),
    )
    .await?;
    conformance::assert_save_registers_tree_id::<Sendable, _>(
        &storage,
        fragment_tree,
        Vec::new(),
        vec![fragment],
    )
    .await;

    let batch_tree = SedimentreeId::new([0x72; 32]);
    let batch_commits = vec![
        seal_commit(&signer, batch_tree, CommitId::new([0x14; 32]), vec![3; 16]).await,
        seal_commit(&signer, batch_tree, CommitId::new([0x15; 32]), vec![4; 16]).await,
    ];
    let batch_fragment =
        seal_fragment(&signer, batch_tree, CommitId::new([0x16; 32]), vec![5; 16]).await;
    conformance::assert_save_registers_tree_id::<Sendable, _>(
        &storage,
        batch_tree,
        batch_commits,
        vec![batch_fragment],
    )
    .await;

    let empty_tree = SedimentreeId::new([0x73; 32]);
    conformance::assert_save_registers_tree_id::<Sendable, _>(
        &storage,
        empty_tree,
        Vec::new(),
        Vec::new(),
    )
    .await;

    // Registration survives reopen.
    drop(storage);
    let reopened = RedbStorage::new(dir.path())?;
    assert!(Storage::<Sendable>::contains_sedimentree_id(&reopened, commit_tree).await?);
    assert!(Storage::<Sendable>::contains_sedimentree_id(&reopened, fragment_tree).await?);
    assert!(Storage::<Sendable>::contains_sedimentree_id(&reopened, batch_tree).await?);
    assert!(Storage::<Sendable>::contains_sedimentree_id(&reopened, empty_tree).await?);

    Ok(())
}

/// Property: inline/external dispatch is exactly `blob_len > threshold`,
/// and the blob round-trips byte-identically on both sides of the
/// boundary.
///
/// ```text
/// forall (threshold ∈ 1..=64, blob_len ∈ 0..=128).
///   external_file_count(save(blob)) == usize::from(blob_len > threshold)
///   ∧ load(save(blob)).blob == blob
/// ```
///
/// Small thresholds keep each iteration cheap; the production default
/// (16 KiB) is pinned separately by `default_threshold_boundary_dispatch`
/// since 16 KiB blobs are too heavy for a generator sweep.
#[test]
#[allow(clippy::expect_used)]
fn prop_inline_external_dispatch_at_threshold() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current-thread runtime");
    let signer = test_signer();

    bolero::check!()
        .with_generator((1usize..=64, 0usize..=128))
        .for_each(|&(threshold, blob_len)| {
            rt.block_on(async {
                let dir = tempfile::tempdir().expect("tempdir");
                let storage = RedbStorage::with_inline_threshold(dir.path(), threshold)
                    .expect("open storage");
                let id = SedimentreeId::new([0x98; 32]);
                let head = CommitId::new([0x01; 32]);
                let blob = vec![0xAB; blob_len];

                let verified = seal_commit(&signer, id, head, blob.clone()).await;
                save_commit(&storage, id, verified).await.expect("save");

                assert_eq!(
                    blob_files(dir.path()).len(),
                    usize::from(blob_len > threshold),
                    "external file iff blob_len ({blob_len}) > threshold ({threshold})"
                );

                let loaded = load_commit(&storage, id, head)
                    .await
                    .expect("load")
                    .expect("present");
                assert_eq!(
                    loaded.blob().contents(),
                    &blob,
                    "blob must round-trip on either side of the dispatch boundary"
                );
            });
        });
}

/// Header loads must return the same payload set as the full loads,
/// across a mix of inline (small) and external (large) blobs — the contract
/// the hydration path relies on.
#[tokio::test]
async fn headers_match_full_load() -> testresult::TestResult {
    use subduction_core::storage::conformance;

    let dir = tempfile::tempdir()?;
    // 64 B threshold so the large items spill to external files.
    let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x9A; 32]);

    // Mix of inline (32 B) and external (512 B) commits.
    for i in 0..6u8 {
        let size = if i % 2 == 0 { 32 } else { 512 };
        let commit = seal_commit(&signer, id, CommitId::new([i; 32]), vec![i; size]).await;
        save_commit(&storage, id, commit).await?;
    }
    // Mix of inline and external fragments.
    for i in 0..4u8 {
        let size = if i % 2 == 0 { 16 } else { 768 };
        let f = seal_fragment(&signer, id, CommitId::new([0xB0 + i; 32]), vec![i; size]).await;
        save_fragment(&storage, id, f).await?;
    }

    conformance::assert_headers_match_full_load::<Sendable, _>(&storage, id).await;

    Ok(())
}

/// Cross-backend `Storage` contract for by-id loads and deletes, over a mix
/// of inline and external commits and fragments plus an equivocating commit
/// id (so `delete_records` must remove every payload stored under it).
#[tokio::test]
async fn records_by_id_conformance() -> testresult::TestResult {
    use subduction_core::storage::conformance;

    let dir = tempfile::tempdir()?;
    // 64 B threshold so the large items spill to external files.
    let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
    let signer = test_signer();
    let id = SedimentreeId::new([0x9B; 32]);

    let mut commits = Vec::new();
    for i in 0..4u8 {
        let size = if i % 2 == 0 { 32 } else { 512 };
        commits.push(seal_commit(&signer, id, CommitId::new([i; 32]), vec![i; size]).await);
    }
    // Equivocation: a second payload under commit id 0.
    commits.push(seal_commit(&signer, id, CommitId::new([0; 32]), vec![0xEE; 300]).await);

    let mut fragments = Vec::new();
    for i in 0..2u8 {
        let size = if i % 2 == 0 { 16 } else { 768 };
        fragments
            .push(seal_fragment(&signer, id, CommitId::new([0xC0 + i; 32]), vec![i; size]).await);
    }

    Storage::<Sendable>::save_records(&storage, id, commits, fragments).await?;

    conformance::assert_records_by_id::<Sendable, _>(&storage, id, CommitId::new([0xDD; 32])).await;

    Ok(())
}

/// Representative parity for an equivocating id that *straddles* the inline
/// threshold: two payloads share one `CommitId`, one blob inline and one
/// external. The full load (`load_all_records`) and the header load
/// (`load_all_record_headers`) must resolve to the *same* first-wins
/// representative — both in content-digest (composite-key) order — so a
/// hydrating caller can't pick different winners from the two paths.
///
/// The shared head is chosen so the inline payload has the *higher* content
/// digest; an inline-before-external ordering in the full load would then
/// pick the inline payload while the key-ordered header load picks the
/// external one, diverging. Regression guard for that ordering bug (the full
/// load now also returns in composite-key order).
#[tokio::test]
async fn equivocating_straddle_resolves_same_representative() -> testresult::TestResult {
    use sedimentree_core::crypto::digest::Digest;
    use subduction_core::storage::conformance;

    let signer = test_signer();
    let id = SedimentreeId::new([0x5A; 32]);
    // 64 B threshold: `small` (16 B) stays inline, `large` (256 B) external.
    let small_blob = vec![0xAA; 16];
    let large_blob = vec![0xBB; 256];

    // Find a shared head where the inline (small-blob) payload sorts *after*
    // the external (large-blob) payload by content digest, so an inline-first
    // ordering would diverge from composite-key order. Digests are
    // effectively random per head, so this succeeds almost immediately.
    let mut chosen = None;
    for h in 0u8..=u8::MAX {
        let head = CommitId::new([h; 32]);
        let small = seal_commit(&signer, id, head, small_blob.clone()).await;
        let large = seal_commit(&signer, id, head, large_blob.clone()).await;
        if Digest::hash(small.payload()).as_bytes() > Digest::hash(large.payload()).as_bytes() {
            chosen = Some((small, large));
            break;
        }
    }
    let (small, large) =
        chosen.ok_or("a head with inline-digest > external-digest exists within 256 tries")?;

    let dir = tempfile::tempdir()?;
    let storage = RedbStorage::with_inline_threshold(dir.path(), 64)?;
    save_commit(&storage, id, small).await?;
    save_commit(&storage, id, large).await?;

    let full = load_commits(&storage, id).await?;
    assert_eq!(full.len(), 2, "equivocating payloads must coexist");

    // Strengthened conformance compares first-wins representatives, so this
    // fails if the two load paths disagree on the straddling id.
    conformance::assert_headers_match_full_load::<Sendable, _>(&storage, id).await;

    Ok(())
}
