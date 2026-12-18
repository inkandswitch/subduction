//! Tests for adding batches of prebuilt records.
//!
//! Coverage:
//! - empty input is a true no-op (no sedimentree row, no panics)
//! - happy path with mixed commits + fragments stores everything
//! - blob-mismatch is rejected as `AddError::BlobMismatch(_)`, before any
//!   record is signed

#![allow(clippy::expect_used, reason = "bounded test fixtures")]

use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use ed25519_dalek::{Signature, VerifyingKey};
use future_form::Sendable;
use futures::future::BoxFuture;
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    connection::{
        message::SyncMessage,
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn, new_test_subduction},
    },
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{
        batch::{AddError, AddOptions, Batch},
        builder::SubductionBuilder,
    },
    timeout::call::CallTimeout,
};
use subduction_crypto::signer::{Signer, memory::MemorySigner};
use testresult::TestResult;

fn make_blob(seed: u8) -> Blob {
    let data: Vec<u8> = (0..64).map(|i| seed.wrapping_add(i)).collect();
    Blob::new(data)
}

/// Build a `(LooseCommit, Blob)` pair whose `BlobMeta` matches its blob.
fn make_commit(id: SedimentreeId, head: u8, blob_seed: u8) -> (LooseCommit, Blob) {
    let blob = make_blob(blob_seed);
    let blob_meta = BlobMeta::new(&blob);
    let commit = LooseCommit::new(id, CommitId::new([head; 32]), BTreeSet::new(), blob_meta)
        .expect("valid metadata");
    (commit, blob)
}

/// Build a `(Fragment, Blob)` pair whose `BlobMeta` matches its blob.
fn make_fragment(
    id: SedimentreeId,
    head: u8,
    boundary_byte: u8,
    blob_seed: u8,
) -> (Fragment, Blob) {
    let blob = make_blob(blob_seed);
    let blob_meta = BlobMeta::new(&blob);
    let head = CommitId::new([head; 32]);
    let boundary = BTreeSet::from([CommitId::new([boundary_byte; 32])]);
    let fragment = Fragment::new(id, head, boundary, &[], blob_meta).expect("valid metadata");
    (fragment, blob)
}

#[tokio::test]
async fn store_built_batch_empty_is_noop() -> TestResult {
    let (sd, _listener, _manager) = new_test_subduction();
    let sed_id = SedimentreeId::new([1u8; 32]);

    sd.add(sed_id, Batch::default(), AddOptions::default())
        .await?;

    assert!(
        sd.get_commits(sed_id).await.is_none(),
        "empty batch should not create a sedimentree"
    );

    Ok(())
}

#[tokio::test]
async fn add_built_batch_empty_is_noop_no_broadcast() -> TestResult {
    let (sd, _listener, _manager) = new_test_subduction();
    let sed_id = SedimentreeId::new([2u8; 32]);

    // No connected peers, no work to do — should be a clean no-op.
    sd.add(sed_id, Batch::default(), AddOptions::default())
        .await?;
    sd.sync_with_all_peers(sed_id, true, CallTimeout::Default)
        .await?;

    assert!(
        sd.get_commits(sed_id).await.is_none(),
        "empty batch should not create a sedimentree"
    );

    Ok(())
}

#[tokio::test]
async fn store_built_batch_stores_commits_and_fragments() -> TestResult {
    let (sd, _listener, _manager) = new_test_subduction();
    let sed_id = SedimentreeId::new([3u8; 32]);

    let commits: Vec<(LooseCommit, Blob)> =
        (0..5).map(|i| make_commit(sed_id, i + 100, i)).collect();
    let fragments: Vec<(Fragment, Blob)> = (0..3)
        .map(|i| make_fragment(sed_id, i + 200, i + 220, i + 240))
        .collect();

    sd.add(
        sed_id,
        Batch::new(commits, fragments),
        AddOptions::default(),
    )
    .await?;

    let stored_commits = sd.get_commits(sed_id).await;
    assert_eq!(
        stored_commits.as_ref().map(Vec::len),
        Some(5),
        "all commits should be stored"
    );

    let stored_fragments = sd.get_fragments(sed_id).await;
    assert_eq!(
        stored_fragments.as_ref().map(Vec::len),
        Some(3),
        "all fragments should be stored"
    );

    Ok(())
}

#[tokio::test]
async fn store_built_batch_rejects_mismatched_commit_blob() -> TestResult {
    let (sd, _listener, _manager) = new_test_subduction();
    let sed_id = SedimentreeId::new([4u8; 32]);

    // Commit's BlobMeta is for the "claimed" blob; we attach a different blob.
    let claimed = make_blob(0xAA);
    let blob_meta = BlobMeta::new(&claimed);
    let commit = LooseCommit::new(
        sed_id,
        CommitId::new([0xC1u8; 32]),
        BTreeSet::new(),
        blob_meta,
    )
    .expect("valid metadata");
    let actual = make_blob(0xBB); // different bytes -> different digest

    let result = sd
        .add(sed_id, (commit, actual), AddOptions::default())
        .await;

    assert!(
        matches!(result, Err(AddError::BlobMismatch(_))),
        "mismatched blob should produce BlobMismatch, got: {result:?}"
    );

    // Storage must remain untouched (no partial writes from a rejected batch).
    assert!(
        sd.get_commits(sed_id).await.is_none(),
        "rejected batch should not create a sedimentree"
    );

    Ok(())
}

#[tokio::test]
async fn store_built_batch_rejects_mismatched_fragment_blob() -> TestResult {
    let (sd, _listener, _manager) = new_test_subduction();
    let sed_id = SedimentreeId::new([5u8; 32]);

    let claimed = make_blob(0xCC);
    let blob_meta = BlobMeta::new(&claimed);
    let head = CommitId::new([0xF1u8; 32]);
    let boundary = BTreeSet::from([CommitId::new([0xF2u8; 32])]);
    let fragment = Fragment::new(sed_id, head, boundary, &[], blob_meta).expect("valid metadata");
    let actual = make_blob(0xDD);

    let result = sd
        .add(sed_id, (fragment, actual), AddOptions::default())
        .await;

    assert!(
        matches!(result, Err(AddError::BlobMismatch(_))),
        "mismatched blob should produce BlobMismatch, got: {result:?}"
    );

    Ok(())
}

/// Counts signatures, so a test can see whether a record was signed.
#[derive(Clone)]
struct CountingSigner {
    inner: MemorySigner,
    signed: Arc<AtomicUsize>,
}

impl Signer<Sendable> for CountingSigner {
    fn sign(&self, message: &[u8]) -> BoxFuture<'_, Signature> {
        self.signed.fetch_add(1, Ordering::SeqCst);
        Signer::<Sendable>::sign(&self.inner, message)
    }

    fn verifying_key(&self) -> VerifyingKey {
        Signer::<Sendable>::verifying_key(&self.inner)
    }
}

#[tokio::test]
async fn a_mismatched_blob_is_rejected_before_any_record_is_signed() -> TestResult {
    let signatures = Arc::new(AtomicUsize::new(0));
    let signer = CountingSigner {
        inner: MemorySigner::from_bytes(&[7; 32]),
        signed: Arc::clone(&signatures),
    };
    let (sd, _handler, _listener, _manager) = SubductionBuilder::new()
        .signer(signer)
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();
    let sed_id = SedimentreeId::new([9u8; 32]);

    let (last, _) = make_commit(sed_id, 3, 0x30);
    let batch = Batch::new(
        vec![
            make_commit(sed_id, 1, 0x10),
            make_commit(sed_id, 2, 0x20),
            (last, make_blob(0x31)),
        ],
        vec![make_fragment(sed_id, 4, 5, 0x40)],
    );
    let result = sd.add(sed_id, batch, AddOptions::default()).await;

    assert!(
        matches!(result, Err(AddError::BlobMismatch(_))),
        "got: {result:?}"
    );
    assert_eq!(
        signatures.load(Ordering::SeqCst),
        0,
        "nothing may be signed"
    );
    assert!(
        sd.get_commits(sed_id).await.is_none(),
        "nothing may be stored"
    );
    Ok(())
}
