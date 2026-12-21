//! Tests for [`MetricsStorage`], the metrics-recording storage wrapper.
//!
//! These tests verify that each [`Storage`] method on `MetricsStorage`
//! actually delegates to the inner storage, not just records timing
//! metrics. They guard against `cargo mutants` survivors that replace
//! wrapper bodies with `Future::from(Ok(()))`, `Future::from(Ok(vec![...]))`,
//! and similar fabricated-success returns.
//!
//! The pattern is identical for every test: wrap a [`MemoryStorage`] in
//! [`MetricsStorage`], invoke a method through the wrapper, then read
//! through the inner storage to confirm the operation actually happened.
//! A wholesale wrapper-body mutation breaks the post-condition because
//! the inner storage is unchanged (for writes) or returns its true state
//! instead of the fabricated value (for reads).
//!
//! Feature-gated on `metrics`; runs under `cargo test --all-features`
//! and (with `--features metrics`) under `cargo mutants`.

#![cfg(feature = "metrics")]
#![allow(clippy::expect_used, reason = "bounded test fixtures")]

use std::collections::BTreeSet;

use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    collections::Set,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    connection::test_utils::test_signer,
    storage::{
        memory::MemoryStorage,
        metrics::MetricsStorage,
        traits::{Records, Storage},
    },
};
use subduction_crypto::{signed::Signed, verified_meta::VerifiedMeta};
use testresult::TestResult;

// ============================================================================
// Helpers
// ============================================================================

/// Build a verified loose commit for the given sedimentree from a unique
/// data seed. Each call with a different `data` produces a distinct
/// commit identity (so callers can distinguish them after a round-trip).
async fn make_verified_commit(
    sed_id: SedimentreeId,
    data: &[u8],
) -> Result<VerifiedMeta<LooseCommit>, Box<dyn std::error::Error>> {
    let blob = Blob::new(data.to_vec());
    let blob_meta = BlobMeta::new(&blob);
    #[allow(clippy::indexing_slicing)]
    let head = CommitId::new({
        let mut bytes = [0u8; 32];
        let n = data.len().min(32);
        bytes[..n].copy_from_slice(&data[..n]);
        bytes
    });
    let commit =
        LooseCommit::new(sed_id, head, BTreeSet::new(), blob_meta).expect("valid metadata");
    let sealed = Signed::seal::<Sendable, _>(&test_signer(), commit).await;
    let verified_sig = sealed.into_signed().try_verify()?;
    Ok(VerifiedMeta::new(verified_sig, blob)?)
}

/// Build a verified fragment for the given sedimentree from a unique
/// data seed. See [`make_verified_commit`] for the identity convention.
async fn make_verified_fragment(
    sed_id: SedimentreeId,
    head_byte: u8,
    data: &[u8],
) -> Result<VerifiedMeta<Fragment>, Box<dyn std::error::Error>> {
    let blob = Blob::new(data.to_vec());
    let blob_meta = BlobMeta::new(&blob);
    let head = CommitId::new([head_byte; 32]);
    let fragment =
        Fragment::new(sed_id, head, BTreeSet::new(), &[], blob_meta).expect("valid metadata");
    let sealed = Signed::seal::<Sendable, _>(&test_signer(), fragment).await;
    let verified_sig = sealed.into_signed().try_verify()?;
    Ok(VerifiedMeta::new(verified_sig, blob)?)
}

/// The ids of the commits and fragments a load returned.
fn heads(records: &subduction_core::storage::traits::Records) -> (Vec<CommitId>, Vec<CommitId>) {
    (
        records
            .commits()
            .iter()
            .map(|v| v.payload().head())
            .collect(),
        records
            .fragments()
            .iter()
            .map(|v| v.payload().head())
            .collect(),
    )
}

// ============================================================================
// Writes
// ============================================================================

/// `save_records` must write every record through to the inner storage and
/// register the sedimentree id (per the trait contract).
///
/// The most pernicious mutants are `Future::from(Ok(0))` and
/// `Future::from(Ok(1))`: the wrapper returns a count without persisting
/// anything. Asserting on both the count and the inner post-state catches
/// either.
#[tokio::test]
async fn save_records_writes_through_to_inner() -> TestResult {
    let sed_id = SedimentreeId::new([8u8; 32]);
    let commit = make_verified_commit(sed_id, b"batch-commit").await?;
    let commit_head = commit.payload().head();
    let fragment = make_verified_fragment(sed_id, 0xEF, b"batch-fragment").await?;
    let fragment_head = fragment.payload().head();

    let ms = MetricsStorage::new(MemoryStorage::new());
    Storage::<Sendable>::save_records(&ms, sed_id, Records::new(vec![commit], vec![fragment]))
        .await?;

    let ids = Storage::<Sendable>::load_all_sedimentree_ids(ms.inner()).await?;
    assert!(
        ids.contains(&sed_id),
        "save_records should register the sedimentree id"
    );

    let stored = Storage::<Sendable>::load_all_records(ms.inner(), sed_id).await?;
    assert_eq!(
        heads(&stored),
        (vec![commit_head], vec![fragment_head]),
        "save_records should have persisted the commit and the fragment"
    );
    Ok(())
}

/// An empty `save_records` passes through as a no-op: no tree appears.
#[tokio::test]
async fn empty_save_records_creates_no_tree() -> TestResult {
    let ms = MetricsStorage::new(MemoryStorage::new());
    let id = SedimentreeId::new([1u8; 32]);

    Storage::<Sendable>::save_records(&ms, id, Records::default()).await?;

    assert!(
        !Storage::<Sendable>::contains_sedimentree_id(ms.inner(), id).await?,
        "an empty save must not create a tree"
    );
    Ok(())
}

/// `delete_sedimentree` must remove every record and the id from the inner
/// storage.
#[tokio::test]
async fn delete_sedimentree_clears_inner() -> TestResult {
    let inner = MemoryStorage::new();
    let sed_id = SedimentreeId::new([7u8; 32]);
    let commit = make_verified_commit(sed_id, b"tree-commit").await?;
    let fragment = make_verified_fragment(sed_id, 0x10, b"tree-fragment").await?;
    Storage::<Sendable>::save_records(&inner, sed_id, Records::new(vec![commit], vec![fragment]))
        .await?;

    let ms = MetricsStorage::new(inner);
    Storage::<Sendable>::delete_sedimentree(&ms, sed_id).await?;

    assert!(
        Storage::<Sendable>::load_all_records(ms.inner(), sed_id)
            .await?
            .is_empty(),
        "every record should be gone from inner storage"
    );
    assert!(
        !Storage::<Sendable>::contains_sedimentree_id(ms.inner(), sed_id).await?,
        "the id should be gone from inner storage"
    );
    Ok(())
}

// ============================================================================
// Reads
// ============================================================================

/// `load_all_sedimentree_ids` must reflect the inner storage's actual state,
/// not a fabricated `Set::new()` or `Set::from_iter([Default])`. Two non-zero
/// ids catch both.
#[tokio::test]
async fn load_all_sedimentree_ids_reflects_inner_state() -> TestResult {
    let inner = MemoryStorage::new();
    let id1 = SedimentreeId::new([3u8; 32]);
    let id2 = SedimentreeId::new([4u8; 32]);
    for id in [id1, id2] {
        let commit = make_verified_commit(id, b"present").await?;
        Storage::<Sendable>::save_records(&inner, id, Records::new(vec![commit], Vec::new()))
            .await?;
    }

    let ms = MetricsStorage::new(inner);
    let loaded = Storage::<Sendable>::load_all_sedimentree_ids(&ms).await?;

    let expected: Set<SedimentreeId> = [id1, id2].into_iter().collect();
    assert_eq!(
        loaded, expected,
        "wrapper should return exactly the inner's id set"
    );
    Ok(())
}

/// `contains_sedimentree_id` must reflect the inner storage, both ways.
#[tokio::test]
async fn contains_sedimentree_id_reflects_inner_state() -> TestResult {
    let inner = MemoryStorage::new();
    let present = SedimentreeId::new([9u8; 32]);
    let absent = SedimentreeId::new([10u8; 32]);
    let commit = make_verified_commit(present, b"present").await?;
    Storage::<Sendable>::save_records(&inner, present, Records::new(vec![commit], Vec::new()))
        .await?;

    let ms = MetricsStorage::new(inner);
    assert!(Storage::<Sendable>::contains_sedimentree_id(&ms, present).await?);
    assert!(!Storage::<Sendable>::contains_sedimentree_id(&ms, absent).await?);
    Ok(())
}

/// The three record loads must return what the inner storage holds, not a
/// fabricated empty or default-valued result. Non-zero heads catch the
/// `Default::default()` variants.
#[tokio::test]
async fn record_loads_return_inner_data() -> TestResult {
    let inner = MemoryStorage::new();
    let sed_id = SedimentreeId::new([5u8; 32]);
    let commit = make_verified_commit(sed_id, b"load-commit").await?;
    let commit_head = commit.payload().head();
    let fragment = make_verified_fragment(sed_id, 0xAB, b"load-fragment").await?;
    let fragment_head = CommitId::new([0xAB; 32]);
    Storage::<Sendable>::save_records(&inner, sed_id, Records::new(vec![commit], vec![fragment]))
        .await?;
    let ms = MetricsStorage::new(inner);

    let all = Storage::<Sendable>::load_all_records(&ms, sed_id).await?;
    assert_eq!(heads(&all), (vec![commit_head], vec![fragment_head]));

    let by_id = Storage::<Sendable>::load_records(
        &ms,
        sed_id,
        Set::from([commit_head]),
        Set::from([fragment_head]),
    )
    .await?;
    assert_eq!(heads(&by_id), (vec![commit_head], vec![fragment_head]));

    let headers = Storage::<Sendable>::load_all_record_headers(&ms, sed_id).await?;
    assert_eq!(
        headers
            .commits()
            .iter()
            .map(LooseCommit::head)
            .collect::<Vec<_>>(),
        vec![commit_head]
    );
    assert_eq!(
        headers
            .fragments()
            .iter()
            .map(Fragment::head)
            .collect::<Vec<_>>(),
        vec![fragment_head]
    );
    Ok(())
}
