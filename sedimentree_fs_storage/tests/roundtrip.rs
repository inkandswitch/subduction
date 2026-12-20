//! Save/load roundtrip tests for `FsStorage`.
//!
//! These catch storage corruption bugs where a `Signed<T>` written to disk
//! cannot be decoded on reload (e.g., truncation from `fields_size()`
//! disagreeing with actual encoded byte count).
#![allow(clippy::indexing_slicing)]
#![allow(clippy::expect_used, clippy::missing_const_for_fn)]

use std::collections::BTreeSet;

use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, verified::VerifiedBlobMeta},
    collections::Set,
    crypto::digest::Digest,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use sedimentree_fs_storage::{FsStorage, FsStorageError};
use subduction_core::storage::{
    conformance,
    traits::{MAX_PAYLOADS_PER_HEAD, Records, Storage},
};
use subduction_crypto::{signer::memory::MemorySigner, verified_meta::VerifiedMeta};

fn test_signer() -> MemorySigner {
    MemorySigner::from_bytes(&[42u8; 32])
}

fn make_sedimentree_id(seed: u8) -> SedimentreeId {
    SedimentreeId::new([seed; 32])
}

async fn save_commit(
    storage: &FsStorage,
    id: SedimentreeId,
    commit: VerifiedMeta<LooseCommit>,
) -> Result<(), FsStorageError> {
    Storage::<Sendable>::save_records(storage, id, Records::new(vec![commit], Vec::new())).await
}

async fn save_fragment(
    storage: &FsStorage,
    id: SedimentreeId,
    fragment: VerifiedMeta<Fragment>,
) -> Result<(), FsStorageError> {
    Storage::<Sendable>::save_records(storage, id, Records::new(Vec::new(), vec![fragment])).await
}

async fn load_commits(
    storage: &FsStorage,
    id: SedimentreeId,
) -> Result<Vec<VerifiedMeta<LooseCommit>>, FsStorageError> {
    Ok(Storage::<Sendable>::load_all_records(storage, id)
        .await?
        .into_parts()
        .0)
}

/// Load one commit by id through `load_records`.
async fn load_commit(
    storage: &FsStorage,
    id: SedimentreeId,
    head: CommitId,
) -> Result<Option<VerifiedMeta<LooseCommit>>, FsStorageError> {
    let records =
        Storage::<Sendable>::load_records(storage, id, Set::from([head]), Set::new()).await?;
    Ok(records.into_parts().0.into_iter().next())
}

/// Load one fragment by head through `load_records`.
async fn load_fragment(
    storage: &FsStorage,
    id: SedimentreeId,
    head: CommitId,
) -> Result<Option<VerifiedMeta<Fragment>>, FsStorageError> {
    let records =
        Storage::<Sendable>::load_records(storage, id, Set::new(), Set::from([head])).await?;
    Ok(records.into_parts().1.into_iter().next())
}

/// Save a `LooseCommit` via `FsStorage`, reload via `load_all_records`, and verify byte identity.
#[tokio::test]
async fn save_load_loose_commit_roundtrip() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x01);

    let head = CommitId::new([0x42; 32]);
    let blob = Blob::new(vec![1, 2, 3, 4, 5]);
    let verified_blob = VerifiedBlobMeta::new(blob);
    let verified: VerifiedMeta<LooseCommit> =
        VerifiedMeta::seal::<Sendable, _>(&signer, (id, head, BTreeSet::new()), verified_blob)
            .await?;

    let original_signed_bytes = verified.signed().as_bytes().to_vec();
    let original_blob_bytes = verified.blob().contents().clone();

    // Save
    save_commit(&storage, id, verified).await?;

    // Reload via bulk load
    let loaded_all = load_commits(&storage, id).await?;
    assert_eq!(loaded_all.len(), 1, "expected exactly one commit");
    let loaded = &loaded_all[0];

    // Verify byte identity
    assert_eq!(
        loaded.signed().as_bytes(),
        &original_signed_bytes[..],
        "signed bytes must survive save/load roundtrip"
    );
    assert_eq!(
        loaded.blob().contents(),
        &original_blob_bytes,
        "blob bytes must survive save/load roundtrip"
    );
    assert_eq!(
        loaded.payload(),
        &LooseCommit::new(
            id,
            head,
            BTreeSet::new(),
            sedimentree_core::blob::BlobMeta::new(&Blob::new(vec![1, 2, 3, 4, 5])),
        )?,
        "decoded payload must match original"
    );

    Ok(())
}

/// Save a `LooseCommit` with parents, reload, verify parents are preserved.
#[tokio::test]
async fn save_load_loose_commit_with_parents_roundtrip() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x02);

    let head = CommitId::new([0x50; 32]);
    let parents = BTreeSet::from([
        CommitId::new([0x10; 32]),
        CommitId::new([0x20; 32]),
        CommitId::new([0x30; 32]),
    ]);

    let blob = Blob::new(vec![10; 128]);
    let verified_blob = VerifiedBlobMeta::new(blob);
    let verified: VerifiedMeta<LooseCommit> =
        VerifiedMeta::seal::<Sendable, _>(&signer, (id, head, parents.clone()), verified_blob)
            .await?;

    let original_signed_bytes = verified.signed().as_bytes().to_vec();

    save_commit(&storage, id, verified).await?;

    let loaded_all = load_commits(&storage, id).await?;
    assert_eq!(loaded_all.len(), 1, "expected exactly one commit");
    let loaded = &loaded_all[0];

    assert_eq!(
        loaded.signed().as_bytes(),
        &original_signed_bytes[..],
        "signed bytes must survive roundtrip with parents"
    );
    assert_eq!(
        loaded.payload().parents(),
        &parents,
        "parents must be preserved through save/load"
    );

    Ok(())
}

/// Save a `Fragment` via `FsStorage`, reload it, and verify byte identity.
#[tokio::test]
async fn save_load_fragment_roundtrip() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x03);

    let head = CommitId::new([0x01; 32]);
    let boundary = BTreeSet::from([CommitId::new([0x02; 32])]);
    let checkpoints = vec![CommitId::new([0x03; 32])];

    let blob = Blob::new(vec![42; 256]);
    let verified_blob = VerifiedBlobMeta::new(blob);
    let verified: VerifiedMeta<Fragment> = VerifiedMeta::seal::<Sendable, _>(
        &signer,
        (id, head, boundary, checkpoints),
        verified_blob,
    )
    .await?;

    let original_signed_bytes = verified.signed().as_bytes().to_vec();
    let original_blob_bytes = verified.blob().contents().clone();
    let fragment_head = verified.payload().head();

    save_fragment(&storage, id, verified).await?;

    let loaded = load_fragment(&storage, id, fragment_head)
        .await?
        .expect("fragment should exist after save");

    assert_eq!(
        loaded.signed().as_bytes(),
        &original_signed_bytes[..],
        "signed bytes must survive save/load roundtrip"
    );
    assert_eq!(
        loaded.blob().contents(),
        &original_blob_bytes,
        "blob bytes must survive save/load roundtrip"
    );

    Ok(())
}

/// Verify that `Digest::hash` on a fragment matches the storage key.
#[tokio::test]
async fn fragment_digest_matches_storage_key() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x05);

    let head = CommitId::new([0xAA; 32]);
    let boundary = BTreeSet::from([CommitId::new([0xBB; 32]), CommitId::new([0xCC; 32])]);
    let checkpoints = vec![CommitId::new([0xDD; 32])];

    let blob = Blob::new(vec![99; 100]);
    let verified_blob = VerifiedBlobMeta::new(blob);
    let verified: VerifiedMeta<Fragment> = VerifiedMeta::seal::<Sendable, _>(
        &signer,
        (id, head, boundary, checkpoints),
        verified_blob,
    )
    .await?;

    let fragment_head = verified.payload().head();
    let digest_from_hash = Digest::hash(verified.payload());

    save_fragment(&storage, id, verified).await?;

    let loaded = load_fragment(&storage, id, fragment_head)
        .await?
        .expect("fragment must be loadable by head CommitId");

    assert_eq!(
        Digest::hash(loaded.payload()),
        digest_from_hash,
        "loaded fragment's digest must match"
    );

    Ok(())
}

/// Save multiple commits, `load_all_records` returns all of them.
#[tokio::test]
async fn save_load_multiple_commits_roundtrip() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x04);

    let mut expected_ids = BTreeSet::new();

    for i in 0..5u8 {
        let head = CommitId::new({
            let mut bytes = [0u8; 32];
            bytes[0] = i;
            bytes
        });
        let blob = Blob::new(vec![i; 64]);
        let verified_blob = VerifiedBlobMeta::new(blob);
        let verified: VerifiedMeta<LooseCommit> =
            VerifiedMeta::seal::<Sendable, _>(&signer, (id, head, BTreeSet::new()), verified_blob)
                .await?;
        expected_ids.insert(verified.payload().head());
        if let Err(e) = save_commit(&storage, id, verified).await {
            eprintln!("save_commit failed: {e:?}");
            return Err(e.into());
        }
    }

    let loaded = load_commits(&storage, id).await?;

    let loaded_ids: BTreeSet<_> = loaded.iter().map(|v| v.payload().head()).collect();

    assert_eq!(
        loaded_ids, expected_ids,
        "all saved commits must be loadable"
    );

    Ok(())
}

/// Sedimentree IDs are sharded on disk as `trees/{first-2-bytes}/{rest}`.
/// Reopening storage must reconstruct every id exactly by concatenating the
/// bucket and leaf directory names — including ids that share a bucket prefix
/// (same first two bytes, different remainder), which exercises the two-level
/// `load_tree_ids` walk rather than a flat single-level scan.
#[tokio::test]
async fn sedimentree_ids_roundtrip_through_sharded_layout() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;

    // Construct ids that deliberately collide on the first two bytes (the
    // bucket) but differ in the remainder (the leaf), plus an id in a
    // different bucket entirely.
    let mut share_a = [0u8; 32];
    share_a[0] = 0xAB;
    share_a[1] = 0xCD;
    share_a[31] = 0x01;

    let mut share_b = [0u8; 32];
    share_b[0] = 0xAB;
    share_b[1] = 0xCD;
    share_b[31] = 0x02;

    let mut other = [0u8; 32];
    other[0] = 0x12;
    other[1] = 0x34;
    other[15] = 0xFF;

    let expected: BTreeSet<SedimentreeId> = [share_a, share_b, other]
        .into_iter()
        .map(SedimentreeId::new)
        .collect();

    {
        let storage = FsStorage::new(dir.path().to_path_buf())?;
        for (seed, id) in (1u8..).zip(&expected) {
            save_commit(&storage, *id, commit(*id, seed).await?).await?;
        }
    }

    // Reopen: forces load_tree_ids to walk trees/{bucket}/{leaf} from disk and
    // rebuild the id set, rather than reading a warm in-memory cache.
    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    let loaded = Storage::<Sendable>::load_all_sedimentree_ids(&reopened).await?;

    let loaded_set: BTreeSet<SedimentreeId> = loaded.into_iter().collect();
    assert_eq!(
        loaded_set, expected,
        "every sedimentree id must round-trip through the sharded on-disk layout"
    );

    Ok(())
}

/// A tree written under the sharded layout must be fully readable after a
/// reopen — i.e. the bucket path used for writes matches the one used for
/// reads. Guards against a bucket/leaf split mismatch between `tree_path` on
/// the write and read sides.
#[tokio::test]
async fn commit_readable_after_reopen_under_sharding() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x7E);
    let head = CommitId::new([0x99; 32]);

    {
        let storage = FsStorage::new(dir.path().to_path_buf())?;
        let blob = Blob::new(vec![7; 32]);
        let verified_blob = VerifiedBlobMeta::new(blob);
        let verified: VerifiedMeta<LooseCommit> =
            VerifiedMeta::seal::<Sendable, _>(&signer, (id, head, BTreeSet::new()), verified_blob)
                .await?;
        save_commit(&storage, id, verified).await?;
    }

    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    let loaded = load_commit(&reopened, id, head)
        .await?
        .expect("commit must be loadable from the sharded path after reopen");

    assert_eq!(loaded.payload().head(), head);

    Ok(())
}

/// A sedimentree exists exactly when it has a record: an empty save leaves
/// nothing behind, before or after a reopen.
#[tokio::test]
async fn an_empty_save_creates_no_tree() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let id = make_sedimentree_id(0x5E);
    {
        let storage = FsStorage::new(dir.path().to_path_buf())?;
        Storage::<Sendable>::save_records(&storage, id, Records::default()).await?;
        assert!(!Storage::<Sendable>::contains_sedimentree_id(&storage, id).await?);
    }

    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    assert!(
        !Storage::<Sendable>::load_all_sedimentree_ids(&reopened)
            .await?
            .contains(&id)
    );
    Ok(())
}

/// Recursively collect every `.meta` file under `dir`.
fn find_meta_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(find_meta_files(&path));
        } else if path.extension().is_some_and(|ext| ext == "meta") {
            out.push(path);
        }
    }

    out
}

/// A truncated `.meta` (e.g. left visible-but-empty by a crash before its
/// data blocks reached disk) must be *rewritten* by the next save of the
/// same content — the CAS skip validates the existing file's size instead
/// of trusting bare existence. Guards against the corruption trap where a
/// crash artifact is preserved forever because re-saves no-op and loads
/// skip-and-warn.
#[tokio::test]
async fn corrupt_meta_self_heals_on_resave() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x6C);
    let head = CommitId::new([0x77; 32]);

    let make_verified = || async {
        let blob = Blob::new(vec![3; 64]);
        let verified_blob = VerifiedBlobMeta::new(blob);
        VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
            &signer,
            (id, head, BTreeSet::new()),
            verified_blob,
        )
        .await
        .expect("valid metadata")
    };

    let original = make_verified().await;
    let expected_signed_bytes = original.signed().as_bytes().to_vec();
    save_commit(&storage, id, original).await?;

    // Simulate the crash artifact: the `.meta` exists but is empty.
    let metas = find_meta_files(dir.path());
    assert_eq!(metas.len(), 1, "expected exactly one .meta on disk");
    std::fs::write(&metas[0], [])?;

    // The corrupt entry is skipped on load (not returned, not an error)...
    let loaded = load_commits(&storage, id).await?;
    assert!(
        loaded.is_empty(),
        "truncated .meta must be skipped on load, got {} items",
        loaded.len()
    );

    // ...and a re-save of the same content must rewrite it, not no-op.
    save_commit(&storage, id, make_verified().await).await?;

    let healed = load_commits(&storage, id).await?;
    assert_eq!(healed.len(), 1, "commit must be loadable after re-save");
    assert_eq!(
        healed[0].signed().as_bytes(),
        &expected_signed_bytes[..],
        "healed .meta must hold the original signed bytes"
    );

    Ok(())
}

/// Find the first directory named `name` under `dir` (recursive).
fn find_dir_named(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    let entries = std::fs::read_dir(dir).ok()?;

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n == name) {
                return Some(path);
            }
            if let Some(found) = find_dir_named(&path, name) {
                return Some(found);
            }
        }
    }

    None
}

/// Recursively collect every `.tmp` file under `dir`.
fn find_tmp_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(find_tmp_files(&path));
        } else if path.extension().is_some_and(|ext| ext == "tmp") {
            out.push(path);
        }
    }

    out
}

/// A batch save that fails partway must not strand `.tmp` files: staged
/// writes clean their temps on drop. (The realistic trigger is ENOSPC,
/// where stranded temps would worsen the disk-full condition on every
/// retry; here the failure is forced by pre-creating a regular FILE where
/// the second commit's directory must go.)
#[tokio::test]
async fn failed_batch_leaves_no_temp_files() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x6D);

    // Create the tree's commits/ dir on disk for the roadblock.
    std::fs::create_dir_all(tree_dir(dir.path(), id).join("commits"))?;

    let good_head = CommitId::new([0x01; 32]);
    let blocked_head = CommitId::new([0x02; 32]);

    // Block the second commit's id_dir with a regular file
    // (trees/{bucket}/{leaf}/commits/{commit_id_hex}).
    let commits_dir = find_dir_named(dir.path(), "commits").expect("commits dir must exist");
    let mut blocked_hex = String::with_capacity(64);
    for byte in blocked_head.as_bytes() {
        use std::fmt::Write as _;
        let _unused = write!(blocked_hex, "{byte:02x}");
    }
    std::fs::write(commits_dir.join(blocked_hex), b"roadblock")?;

    let make = |head: CommitId| {
        let signer = &signer;
        async move {
            let verified_blob = VerifiedBlobMeta::new(Blob::new(vec![9; 32]));
            VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
                signer,
                (id, head, BTreeSet::new()),
                verified_blob,
            )
            .await
            .expect("valid metadata")
        }
    };

    let commits = vec![make(good_head).await, make(blocked_head).await];
    let result =
        Storage::<Sendable>::save_records(&storage, id, Records::new(commits, Vec::new())).await;
    assert!(result.is_err(), "batch must fail on the blocked id_dir");

    assert_eq!(
        find_tmp_files(dir.path()),
        Vec::<std::path::PathBuf>::new(),
        "failed batch must not strand .tmp files"
    );

    Ok(())
}

/// Cross-backend `Storage` contract: every save, including an empty one,
/// registers its sedimentree id — also across a reopen (recovered from the
/// on-disk layout).
#[tokio::test]
async fn saved_trees_exist_conformance() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();

    let commit_tree = make_sedimentree_id(0x70);
    let commit: VerifiedMeta<LooseCommit> = VerifiedMeta::seal::<Sendable, _>(
        &signer,
        (commit_tree, CommitId::new([0x10; 32]), BTreeSet::new()),
        VerifiedBlobMeta::new(Blob::new(vec![1; 16])),
    )
    .await?;
    conformance::assert_save_creates_tree::<Sendable, _>(
        &storage,
        commit_tree,
        vec![commit],
        Vec::new(),
    )
    .await;

    let fragment_tree = make_sedimentree_id(0x71);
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
    conformance::assert_save_creates_tree::<Sendable, _>(
        &storage,
        fragment_tree,
        Vec::new(),
        vec![fragment],
    )
    .await;

    let batch_tree = make_sedimentree_id(0x72);
    let batch_commit: VerifiedMeta<LooseCommit> = VerifiedMeta::seal::<Sendable, _>(
        &signer,
        (batch_tree, CommitId::new([0x14; 32]), BTreeSet::new()),
        VerifiedBlobMeta::new(Blob::new(vec![3; 16])),
    )
    .await?;
    let batch_fragment: VerifiedMeta<Fragment> = VerifiedMeta::seal::<Sendable, _>(
        &signer,
        (
            batch_tree,
            CommitId::new([0x15; 32]),
            BTreeSet::from([CommitId::new([0x14; 32])]),
            Vec::new(),
        ),
        VerifiedBlobMeta::new(Blob::new(vec![4; 16])),
    )
    .await?;
    conformance::assert_save_creates_tree::<Sendable, _>(
        &storage,
        batch_tree,
        vec![batch_commit],
        vec![batch_fragment],
    )
    .await;

    // An empty save registers the tree too.
    let empty_tree = make_sedimentree_id(0x7A);
    conformance::assert_save_creates_tree::<Sendable, _>(
        &storage,
        empty_tree,
        Vec::new(),
        Vec::new(),
    )
    .await;

    // Survives reopen (rediscovered from the directory layout); the empty
    // save left nothing to rediscover.
    drop(storage);
    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    assert!(Storage::<Sendable>::contains_sedimentree_id(&reopened, commit_tree).await?);
    assert!(Storage::<Sendable>::contains_sedimentree_id(&reopened, fragment_tree).await?);
    assert!(Storage::<Sendable>::contains_sedimentree_id(&reopened, batch_tree).await?);
    assert!(!Storage::<Sendable>::contains_sedimentree_id(&reopened, empty_tree).await?);

    Ok(())
}

/// A missing `.blob` beside an intact `.meta` (e.g. a partially lost crash
/// state) must be healed by a re-save of the same content: the CAS check
/// validates the *pair*, not just the meta. A bare-meta check would skip
/// every re-save, leaving the item permanently unrestorable even when a
/// peer re-sends it.
#[tokio::test]
async fn missing_blob_self_heals_on_resave() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x6E);
    let head = CommitId::new([0x88; 32]);

    let make = || async {
        let verified_blob = VerifiedBlobMeta::new(Blob::new(vec![5; 64]));
        VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
            &signer,
            (id, head, BTreeSet::new()),
            verified_blob,
        )
        .await
        .expect("valid metadata")
    };

    let original = make().await;
    let expected_blob = original.blob().contents().clone();
    save_commit(&storage, id, original).await?;

    // Simulate the crash artifact: the `.blob` vanishes, the `.meta` stays.
    let commits_dir =
        find_dir_named(dir.path(), "commits").expect("commits dir must exist after save");
    let mut removed = 0;
    for entry in std::fs::read_dir(&commits_dir)?.flatten() {
        if entry.path().is_dir() {
            for file in std::fs::read_dir(entry.path())?.flatten() {
                if file.path().extension().is_some_and(|e| e == "blob") {
                    std::fs::remove_file(file.path())?;
                    removed += 1;
                }
            }
        }
    }
    assert_eq!(removed, 1, "expected exactly one .blob to remove");

    // The incomplete pair is skipped on load...
    let loaded = load_commits(&storage, id).await?;
    assert!(
        loaded.is_empty(),
        "meta-without-blob must be skipped on load"
    );

    // ...and a re-save of the same content must restore it, not no-op.
    save_commit(&storage, id, make().await).await?;

    let healed = load_commits(&storage, id).await?;
    assert_eq!(healed.len(), 1, "commit must be loadable after re-save");
    assert_eq!(
        healed[0].blob().contents(),
        &expected_blob,
        "healed pair must hold the original blob bytes"
    );

    Ok(())
}

/// Bulk loads beyond `READ_CHUNK_SIZE` (128) take the parallel fan-out
/// path (per-item reads spread across blocking tasks) instead of the
/// single-hop path. That path is otherwise exercised only by benches —
/// this pins its *correctness*: every item loads back byte-identically.
#[tokio::test]
async fn bulk_load_fans_out_beyond_chunk_size_correctly() -> testresult::TestResult {
    const N: usize = 150; // > READ_CHUNK_SIZE = 128

    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x73);

    let mut commits = Vec::with_capacity(N);
    let mut expected = std::collections::BTreeSet::new();
    for i in 0..N {
        let mut head = [0u8; 32];
        head[..8].copy_from_slice(&(i as u64).to_be_bytes());
        let verified = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
            &signer,
            (id, CommitId::new(head), BTreeSet::new()),
            VerifiedBlobMeta::new(Blob::new(i.to_le_bytes().to_vec())),
        )
        .await?;
        expected.insert((
            verified.signed().as_bytes().to_vec(),
            verified.blob().contents().clone(),
        ));
        commits.push(verified);
    }

    Storage::<Sendable>::save_records(&storage, id, Records::new(commits, Vec::new())).await?;

    let loaded: std::collections::BTreeSet<_> = load_commits(&storage, id)
        .await?
        .iter()
        .map(|v| (v.signed().as_bytes().to_vec(), v.blob().contents().clone()))
        .collect();
    assert_eq!(
        loaded, expected,
        "the fan-out path must return every item byte-identically"
    );

    Ok(())
}

/// Concurrent saves through cloned handles all land intact: the
/// `TMP_NONCE`-suffixed temp names keep racing writers of the *same* item
/// from clobbering each other's staging files, and the rename is atomic.
/// 16 tasks write 8 distinct items, each item twice; afterwards every
/// item loads byte-identically and no `.tmp` files remain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_saves_through_cloned_handles_all_land() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x76);

    let mut handles = Vec::new();
    for task in 0..16u8 {
        let item = task % 8; // every item saved by two racing tasks
        let storage = storage.clone();
        let signer = signer.clone();
        handles.push(tokio::spawn(async move {
            let verified = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
                &signer,
                (id, CommitId::new([item; 32]), BTreeSet::new()),
                VerifiedBlobMeta::new(Blob::new(vec![item; 32])),
            )
            .await
            .expect("valid metadata");
            save_commit(&storage, id, verified).await
        }));
    }
    for handle in handles {
        handle.await??;
    }

    let loaded = load_commits(&storage, id).await?;
    let heads: std::collections::BTreeSet<_> = loaded.iter().map(|v| v.payload().head()).collect();
    let expected: std::collections::BTreeSet<_> =
        (0..8u8).map(|i| CommitId::new([i; 32])).collect();
    assert_eq!(
        heads, expected,
        "every distinct item must land exactly once"
    );
    for vm in &loaded {
        let fill = vm.payload().head().as_bytes()[0];
        assert_eq!(vm.blob().contents(), &vec![fill; 32], "blob must be intact");
    }

    assert_eq!(
        find_tmp_files(dir.path()),
        Vec::<std::path::PathBuf>::new(),
        "racing saves must not strand .tmp files"
    );

    Ok(())
}

/// Loads return the first payload stored for a head, however many later
/// payloads arrive and in whatever order, the head keeps at most
/// `MAX_PAYLOADS_PER_HEAD`, and the choice survives a reopen.
#[tokio::test]
async fn first_payload_wins_conformance() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x74);
    let head = CommitId::new([0x77; 32]);

    let variants = u8::try_from(MAX_PAYLOADS_PER_HEAD + 2)?;
    let mut commits = Vec::new();
    let mut fragments = Vec::new();
    for n in 0..variants {
        commits.push(seal_commit(&signer, id, head, vec![n; 16]).await);
        fragments.push(seal_fragment(&signer, id, head, vec![n; 32]).await);
    }
    // Store a payload that sorts late first, so "first" can't be "lowest".
    commits.sort_by_key(|c| std::cmp::Reverse(c.digest()));
    fragments.sort_by_key(|f| std::cmp::Reverse(f.digest()));
    let first = commits[0].digest();

    conformance::assert_first_payload_wins::<Sendable, _>(&storage, id, commits, fragments).await;

    for kind in ["commits", "fragments"] {
        let head_dir = tree_dir(dir.path(), id)
            .join(kind)
            .join(hex::encode(head.as_bytes()));
        assert_eq!(
            find_meta_files(&head_dir).len(),
            MAX_PAYLOADS_PER_HEAD,
            "a head keeps at most MAX_PAYLOADS_PER_HEAD payloads"
        );
    }

    drop(storage);
    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    let loaded = load_commits(&reopened, id).await?;
    assert_eq!(
        loaded.iter().map(VerifiedMeta::digest).collect::<Vec<_>>(),
        vec![first],
        "the first payload must still win after a reopen"
    );

    Ok(())
}

/// A head holding two payloads but no `first` marker (written by a process
/// that crashed before it marked one) loads its lowest-digest payload. The
/// next payload to arrive marks that same payload, so loads don't change.
#[tokio::test]
async fn a_new_payload_marks_the_payload_loads_already_return() -> testresult::TestResult {
    let signer = test_signer();
    let id = make_sedimentree_id(0x75);
    let head = CommitId::new([0x78; 32]);
    let mut payloads = vec![
        seal_commit(&signer, id, head, vec![1; 16]).await,
        seal_commit(&signer, id, head, vec![2; 16]).await,
    ];
    payloads.sort_by_key(VerifiedMeta::digest);
    let lowest = payloads[0].digest();

    // Two stores with one payload each, merged by hand: no marker.
    let dir = tempfile::tempdir()?;
    let other = tempfile::tempdir()?;
    let [low, high] = <[_; 2]>::try_from(payloads).map_err(|_| "two payloads")?;
    save_commit(&FsStorage::new(other.path().to_path_buf())?, id, high).await?;
    save_commit(&FsStorage::new(dir.path().to_path_buf())?, id, low).await?;
    let head_dir = |root: &std::path::Path| {
        tree_dir(root, id)
            .join("commits")
            .join(hex::encode(head.as_bytes()))
    };
    for entry in std::fs::read_dir(head_dir(other.path()))? {
        let entry = entry?;
        std::fs::copy(entry.path(), head_dir(dir.path()).join(entry.file_name()))?;
    }
    assert!(
        !head_dir(dir.path()).join("first").exists(),
        "precondition: no marker"
    );

    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let digests = |records: Vec<VerifiedMeta<LooseCommit>>| {
        records.iter().map(VerifiedMeta::digest).collect::<Vec<_>>()
    };
    assert_eq!(digests(load_commits(&storage, id).await?), vec![lowest]);

    save_commit(
        &storage,
        id,
        seal_commit(&signer, id, head, vec![0; 16]).await,
    )
    .await?;
    assert!(
        head_dir(dir.path()).join("first").exists(),
        "a third payload writes the marker"
    );
    assert_eq!(
        digests(load_commits(&storage, id).await?),
        vec![lowest],
        "the marker must name the payload loads already returned"
    );
    conformance::assert_headers_match_full_load::<Sendable, _>(&storage, id).await;

    Ok(())
}

/// Via the shared conformance helper: a single-item save that fails must not
/// make the tree appear (the batch twin is `failed_batch_leaves_no_tree`).
#[tokio::test]
async fn failed_single_save_leaves_no_tree() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x75);

    // Same poison as the batch twin: create the tree's commits/ dir on disk
    // and plant a roadblock file at the commit's id_dir.
    std::fs::create_dir_all(tree_dir(dir.path(), id).join("commits"))?;

    let blocked_head = CommitId::new([0x04; 32]);
    let commits_dir = find_dir_named(dir.path(), "commits").expect("commits dir must exist");
    let mut blocked_hex = String::with_capacity(64);
    for byte in blocked_head.as_bytes() {
        use std::fmt::Write as _;
        let _unused = write!(blocked_hex, "{byte:02x}");
    }
    std::fs::write(commits_dir.join(blocked_hex), b"roadblock")?;

    let commit = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
        &signer,
        (id, blocked_head, BTreeSet::new()),
        VerifiedBlobMeta::new(Blob::new(vec![7; 16])),
    )
    .await?;

    conformance::assert_failed_save_leaves_no_tree::<Sendable, _>(
        &storage,
        id,
        vec![commit],
        Vec::new(),
    )
    .await;

    Ok(())
}

/// A batch that fails mid-write must not make the tree appear: `save_records`
/// caches the id only *after* the durable writes.
#[tokio::test]
async fn failed_batch_leaves_no_tree() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x6F);

    // Create the tree's commits/ dir on disk for the roadblock.
    std::fs::create_dir_all(tree_dir(dir.path(), id).join("commits"))?;

    let blocked_head = CommitId::new([0x03; 32]);

    // Block the commit's id_dir with a regular file
    // (trees/{bucket}/{leaf}/commits/{commit_id_hex}).
    let commits_dir = find_dir_named(dir.path(), "commits").expect("commits dir must exist");
    let mut blocked_hex = String::with_capacity(64);
    for byte in blocked_head.as_bytes() {
        use std::fmt::Write as _;
        let _unused = write!(blocked_hex, "{byte:02x}");
    }
    std::fs::write(commits_dir.join(blocked_hex), b"roadblock")?;

    let verified_blob = VerifiedBlobMeta::new(Blob::new(vec![7; 32]));
    let commit = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
        &signer,
        (id, blocked_head, BTreeSet::new()),
        verified_blob,
    )
    .await?;

    let result =
        Storage::<Sendable>::save_records(&storage, id, Records::new(vec![commit], Vec::new()))
            .await;
    assert!(result.is_err(), "batch must fail on the blocked id_dir");

    assert!(
        !Storage::<Sendable>::contains_sedimentree_id(&storage, id).await?,
        "a failed batch must not make the tree appear"
    );

    Ok(())
}

/// Zero-byte blobs are legal payloads: the pair-validating CAS, load
/// path, and byte-identity all hold at the empty boundary (a 0-byte
/// `.blob` file must not be confused with a missing or truncated one).
#[tokio::test]
async fn empty_blob_roundtrips() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x77);
    let head = CommitId::new([0xE0; 32]);

    let verified = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
        &signer,
        (id, head, BTreeSet::new()),
        VerifiedBlobMeta::new(Blob::new(Vec::new())),
    )
    .await?;
    let original_signed = verified.signed().as_bytes().to_vec();

    save_commit(&storage, id, verified).await?;

    let loaded = load_commits(&storage, id).await?;
    assert_eq!(loaded.len(), 1, "the empty-blob commit must load");
    assert_eq!(loaded[0].signed().as_bytes(), &original_signed[..]);
    assert!(
        loaded[0].blob().contents().is_empty(),
        "the empty blob must round-trip as empty"
    );

    // Idempotent re-save: the CAS must treat the intact 0-byte `.blob` as
    // present, not as a crash artifact to rewrite.
    let again = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
        &signer,
        (id, head, BTreeSet::new()),
        VerifiedBlobMeta::new(Blob::new(Vec::new())),
    )
    .await?;
    save_commit(&storage, id, again).await?;
    assert_eq!(load_commits(&storage, id).await?.len(), 1);

    Ok(())
}

/// Property (P1): batch save/load is a multiset roundtrip over signed
/// bytes and blob contents.
///
/// ```text
/// forall specs (deduped by head).
///   load_all_records(save_records(specs)) ≅ specs
///     as multisets of (signed_bytes, blob_bytes)
/// ```
///
/// Heads are deduplicated up front because loads return one payload per
/// head (the first stored) — see `first_payload_wins_conformance`.
#[test]
fn prop_batch_save_load_roundtrip() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current-thread runtime");
    let signer = test_signer();

    bolero::check!()
        .with_arbitrary::<Vec<([u8; 32], Vec<u8>)>>()
        .for_each(|specs| {
            rt.block_on(async {
                let dir = tempfile::tempdir().expect("tempdir");
                let storage = FsStorage::new(dir.path().to_path_buf()).expect("storage");
                let id = make_sedimentree_id(0xA1);

                let mut by_head = std::collections::BTreeMap::new();
                for (head, blob) in specs {
                    by_head.entry(*head).or_insert_with(|| blob.clone());
                }

                let mut commits = Vec::with_capacity(by_head.len());
                let mut expected = std::collections::BTreeSet::new();
                for (head, blob) in by_head {
                    let verified = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
                        &signer,
                        (id, CommitId::new(head), BTreeSet::new()),
                        VerifiedBlobMeta::new(Blob::new(blob)),
                    )
                    .await
                    .expect("valid metadata");
                    expected.insert((
                        verified.signed().as_bytes().to_vec(),
                        verified.blob().contents().clone(),
                    ));
                    commits.push(verified);
                }

                if commits.is_empty() {
                    return;
                }
                Storage::<Sendable>::save_records(&storage, id, Records::new(commits, Vec::new()))
                    .await
                    .expect("save_records");

                let loaded: std::collections::BTreeSet<_> = load_commits(&storage, id)
                    .await
                    .expect("load")
                    .iter()
                    .map(|v| (v.signed().as_bytes().to_vec(), v.blob().contents().clone()))
                    .collect();
                assert_eq!(
                    loaded, expected,
                    "batch save/load must be a multiset roundtrip"
                );
            });
        });
}

/// Metadata-only loads must return the same payload set as the full loads —
/// the contract the hydration path relies on. Includes an empty blob and a
/// large blob to exercise the size range.
#[tokio::test]
async fn metas_match_full_load() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x78);

    for (i, size) in [0usize, 32, 4096].into_iter().enumerate() {
        let head = CommitId::new([u8::try_from(i).unwrap_or(0) + 1; 32]);
        let verified = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
            &signer,
            (id, head, BTreeSet::new()),
            VerifiedBlobMeta::new(Blob::new(vec![7u8; size])),
        )
        .await?;
        save_commit(&storage, id, verified).await?;
    }

    let fragment = VerifiedMeta::<Fragment>::seal::<Sendable, _>(
        &signer,
        (
            id,
            CommitId::new([0xF7; 32]),
            BTreeSet::from([CommitId::new([0xF8; 32])]),
            vec![CommitId::new([0xF9; 32])],
        ),
        VerifiedBlobMeta::new(Blob::new(vec![3u8; 2048])),
    )
    .await?;
    save_fragment(&storage, id, fragment).await?;

    conformance::assert_headers_match_full_load::<Sendable, _>(&storage, id).await;

    Ok(())
}

async fn seal_commit(
    signer: &MemorySigner,
    id: SedimentreeId,
    head: CommitId,
    blob: Vec<u8>,
) -> VerifiedMeta<LooseCommit> {
    VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
        signer,
        (id, head, BTreeSet::new()),
        VerifiedBlobMeta::new(Blob::new(blob)),
    )
    .await
    .expect("valid metadata")
}

async fn seal_fragment(
    signer: &MemorySigner,
    id: SedimentreeId,
    head: CommitId,
    blob: Vec<u8>,
) -> VerifiedMeta<Fragment> {
    VerifiedMeta::<Fragment>::seal::<Sendable, _>(
        signer,
        (
            id,
            head,
            BTreeSet::from([CommitId::new([0xEE; 32])]),
            Vec::new(),
        ),
        VerifiedBlobMeta::new(Blob::new(blob)),
    )
    .await
    .expect("valid metadata")
}

/// By-id load and delete contracts via the shared conformance helper, over a
/// tree mixing commits, fragments, and an equivocating commit. After
/// `delete_sedimentree`, a reopen must not rediscover the tree from disk.
#[tokio::test]
async fn records_by_id_conformance() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x7B);

    let commits = vec![
        seal_commit(&signer, id, CommitId::new([0x01; 32]), vec![1; 16]).await,
        seal_commit(&signer, id, CommitId::new([0x02; 32]), vec![2; 4096]).await,
        // Equivocation: two payloads for one id.
        seal_commit(&signer, id, CommitId::new([0x03; 32]), vec![3; 16]).await,
        seal_commit(&signer, id, CommitId::new([0x03; 32]), vec![4; 16]).await,
    ];
    let fragments = vec![
        seal_fragment(&signer, id, CommitId::new([0x10; 32]), vec![5; 32]).await,
        seal_fragment(&signer, id, CommitId::new([0x11; 32]), vec![6; 2048]).await,
    ];
    Storage::<Sendable>::save_records(&storage, id, Records::new(commits, fragments)).await?;

    conformance::assert_headers_match_full_load::<Sendable, _>(&storage, id).await;
    conformance::assert_records_by_id::<Sendable, _>(&storage, id, CommitId::new([0xAB; 32])).await;

    drop(storage);
    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    assert!(
        !Storage::<Sendable>::contains_sedimentree_id(&reopened, id).await?,
        "a deleted sedimentree must not be rediscovered on reopen"
    );

    Ok(())
}

/// With several payloads for one head, `load_records` returns one record for
/// it, the same one `load_all_records` picks.
#[tokio::test]
async fn load_records_resolves_equivocation_like_full_load() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x7D);
    let head = CommitId::new([0x31; 32]);

    let equivocating = vec![
        seal_commit(&signer, id, head, vec![0xAA; 16]).await,
        seal_commit(&signer, id, head, vec![0xBB; 16]).await,
    ];
    Storage::<Sendable>::save_records(&storage, id, Records::new(equivocating, Vec::new())).await?;

    let by_id = Storage::<Sendable>::load_records(&storage, id, Set::from([head]), Set::new())
        .await?
        .into_parts()
        .0;
    let full = load_commits(&storage, id).await?;
    assert_eq!(by_id.len(), 1, "one representative per equivocating id");
    assert_eq!(full.len(), 1, "one representative per equivocating id");
    assert_eq!(
        by_id[0].signed().as_bytes(),
        full[0].signed().as_bytes(),
        "load_records and load_all_records must pick the same representative"
    );

    Ok(())
}

/// The `Local` impl delegates to the `Sendable` one: a save through `Local`
/// registers the tree and its records load back through `Local`.
#[tokio::test]
async fn local_impl_roundtrips() -> testresult::TestResult {
    use future_form::Local;

    let dir = tempfile::tempdir()?;
    let storage = FsStorage::new(dir.path().to_path_buf())?;
    let signer = test_signer();
    let id = make_sedimentree_id(0x7F);
    let head = CommitId::new([0x41; 32]);

    conformance::assert_save_creates_tree::<Local, _>(
        &storage,
        id,
        vec![seal_commit(&signer, id, head, vec![9; 8]).await],
        Vec::new(),
    )
    .await;
    conformance::assert_headers_match_full_load::<Local, _>(&storage, id).await;
    conformance::assert_records_by_id::<Local, _>(&storage, id, CommitId::new([0xCD; 32])).await;

    Ok(())
}

/// Path of `id`'s tree directory under the sharded layout: `trees/{bucket}/{leaf}`.
fn tree_dir(root: &std::path::Path, id: SedimentreeId) -> std::path::PathBuf {
    let hex = hex::encode(id.as_bytes());
    let (bucket, leaf) = hex.split_at(4);
    root.join("trees").join(bucket).join(leaf)
}

async fn commit(id: SedimentreeId, seed: u8) -> testresult::TestResult<VerifiedMeta<LooseCommit>> {
    let blob = VerifiedBlobMeta::new(Blob::new(vec![seed; 4]));
    Ok(VerifiedMeta::seal::<Sendable, _>(
        &test_signer(),
        (id, CommitId::new([seed; 32]), BTreeSet::new()),
        blob,
    )
    .await?)
}

fn trash_is_empty(root: &std::path::Path) -> testresult::TestResult<bool> {
    Ok(std::fs::read_dir(root.join("trash"))?.next().is_none())
}

#[tokio::test]
async fn a_deleted_tree_stays_deleted_after_reopen() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let id = make_sedimentree_id(0x7A);
    {
        let storage = FsStorage::new(dir.path().to_path_buf())?;
        save_commit(&storage, id, commit(id, 1).await?).await?;
        Storage::<Sendable>::delete_sedimentree(&storage, id).await?;
        assert!(!Storage::<Sendable>::contains_sedimentree_id(&storage, id).await?);
        // Deleting what's already gone is a no-op.
        Storage::<Sendable>::delete_sedimentree(&storage, id).await?;
    }

    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    assert!(
        !Storage::<Sendable>::load_all_sedimentree_ids(&reopened)
            .await?
            .contains(&id)
    );
    assert!(
        Storage::<Sendable>::load_all_records(&reopened, id)
            .await?
            .is_empty()
    );
    assert!(
        trash_is_empty(dir.path())?,
        "a finished delete leaves nothing in trash"
    );
    Ok(())
}

/// A crash after the rename into `trash/` but before removal must not bring
/// the tree back: reopening clears the leftover instead of rediscovering it.
#[tokio::test]
async fn an_interrupted_delete_is_finished_on_open() -> testresult::TestResult {
    let dir = tempfile::tempdir()?;
    let id = make_sedimentree_id(0x7B);
    {
        let storage = FsStorage::new(dir.path().to_path_buf())?;
        save_commit(&storage, id, commit(id, 2).await?).await?;
    }
    std::fs::rename(
        tree_dir(dir.path(), id),
        dir.path().join("trash").join("leftover"),
    )?;

    let reopened = FsStorage::new(dir.path().to_path_buf())?;
    assert!(!Storage::<Sendable>::contains_sedimentree_id(&reopened, id).await?);
    assert!(
        trash_is_empty(dir.path())?,
        "opening clears what an interrupted delete left"
    );
    Ok(())
}
