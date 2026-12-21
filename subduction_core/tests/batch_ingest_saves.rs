//! Batch sync ingest stores a response in one save, whatever its authors.
//!
//! The storage policy is asked once per author. Records from allowed authors
//! go to storage together in a single `save_records`; a rejected author's
//! records are skipped without affecting the others.

#![cfg(feature = "test_utils")]

use core::convert::Infallible;
use std::{collections::BTreeSet, fmt, sync::Arc};

use ed25519_dalek::VerifyingKey;
use future_form::Sendable;
use futures::{FutureExt, future::BoxFuture};
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    connection::{
        message::{RequestedData, SyncDiff, SyncMessage},
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn},
    },
    peer::id::PeerId,
    policy::{connection::ConnectionPolicy, storage::StoragePolicy},
    subduction::builder::SubductionBuilder,
    test_utils::probe_storage::ProbeStorage,
};
use subduction_crypto::{
    signed::Signed, signer::memory::MemorySigner, verified_author::VerifiedAuthor,
};
use testresult::TestResult;

const TREE: SedimentreeId = SedimentreeId::new([7; 32]);

/// Allows puts only from the listed authors.
#[derive(Clone)]
struct AllowAuthors(Vec<VerifyingKey>);

#[derive(Debug)]
struct PutRejected;

impl fmt::Display for PutRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "put rejected by policy")
    }
}

impl core::error::Error for PutRejected {}

impl ConnectionPolicy<Sendable> for AllowAuthors {
    type ConnectionDisallowed = Infallible;

    fn authorize_connect(&self, _peer: PeerId) -> BoxFuture<'_, Result<(), Infallible>> {
        async { Ok(()) }.boxed()
    }
}

impl StoragePolicy<Sendable> for AllowAuthors {
    type FetchDisallowed = Infallible;
    type PutDisallowed = PutRejected;

    fn authorize_fetch(
        &self,
        _peer: PeerId,
        _sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), Infallible>> {
        async { Ok(()) }.boxed()
    }

    fn authorize_put(
        &self,
        _requestor: PeerId,
        author: VerifiedAuthor,
        _sedimentree_id: SedimentreeId,
    ) -> BoxFuture<'_, Result<(), PutRejected>> {
        let allowed = self.0.contains(author.verifying_key());
        async move { if allowed { Ok(()) } else { Err(PutRejected) } }.boxed()
    }

    fn filter_authorized_fetch(
        &self,
        _peer: PeerId,
        ids: Vec<SedimentreeId>,
    ) -> BoxFuture<'_, Vec<SedimentreeId>> {
        async move { ids }.boxed()
    }
}

fn author(n: u8) -> MemorySigner {
    MemorySigner::from_bytes(&[n; 32])
}

async fn commit(by: &MemorySigner, n: u8) -> TestResult<(Signed<LooseCommit>, Blob)> {
    let blob = Blob::new(vec![n; 8]);
    let head = CommitId::new([n; 32]);
    let commit = LooseCommit::new(TREE, head, BTreeSet::new(), BlobMeta::new(&blob))?;
    Ok((
        Signed::seal::<Sendable, _>(by, commit).await.into_signed(),
        blob,
    ))
}

async fn fragment(by: &MemorySigner, n: u8) -> TestResult<(Signed<Fragment>, Blob)> {
    let blob = Blob::new(vec![n; 16]);
    let head = CommitId::new([n; 32]);
    let fragment = Fragment::new(TREE, head, BTreeSet::new(), &[], BlobMeta::new(&blob))?;
    Ok((
        Signed::seal::<Sendable, _>(by, fragment)
            .await
            .into_signed(),
        blob,
    ))
}

/// A response with records from three authors, `rejected` among them
/// excluded by the policy. Returns how many saves it took, and the stored
/// commit and fragment heads.
async fn ingest(
    rejected: Option<u8>,
) -> TestResult<(usize, BTreeSet<CommitId>, BTreeSet<CommitId>)> {
    let authors = [author(1), author(2), author(3)];
    let allowed = (1..=3u8)
        .zip(&authors)
        .filter(|(n, _)| Some(*n) != rejected)
        .map(|(_, signer)| signer.verifying_key())
        .collect();
    let storage = ProbeStorage::default();
    let (sd, _handler, _listener, _manager) = SubductionBuilder::new()
        .signer(author(9))
        .storage(storage.clone(), Arc::new(AllowAuthors(allowed)))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    let mut missing_commits = Vec::new();
    let mut missing_fragments = Vec::new();
    for (by, signer) in (1..=3u8).zip(&authors) {
        missing_commits.push(commit(signer, 10 * by).await?);
        missing_commits.push(commit(signer, 10 * by + 1).await?);
        missing_fragments.push(fragment(signer, 10 * by + 5).await?);
    }
    let diff = SyncDiff {
        missing_commits,
        missing_fragments,
        requesting: RequestedData::default(),
    };

    let before = storage.saves();
    sd.recv_batch_sync_response(&PeerId::new([42; 32]), TREE, diff)
        .await?;
    let saves = storage.saves() - before;

    let commits = sd.get_commits(TREE).await.unwrap_or_default();
    let fragments = sd.get_fragments(TREE).await.unwrap_or_default();
    Ok((
        saves,
        commits.iter().map(LooseCommit::head).collect(),
        fragments.iter().map(Fragment::head).collect(),
    ))
}

fn heads(ns: &[u8]) -> BTreeSet<CommitId> {
    ns.iter().map(|n| CommitId::new([*n; 32])).collect()
}

#[tokio::test]
async fn several_authors_are_stored_in_one_save() -> TestResult {
    let (saves, commits, fragments) = ingest(None).await?;
    assert_eq!(saves, 1, "one response, one tree: one save");
    assert_eq!(commits, heads(&[10, 11, 20, 21, 30, 31]));
    assert_eq!(fragments, heads(&[15, 25, 35]));
    Ok(())
}

#[tokio::test]
async fn a_rejected_author_is_skipped_and_the_rest_saved_together() -> TestResult {
    let (saves, commits, fragments) = ingest(Some(2)).await?;
    assert_eq!(
        saves, 1,
        "the allowed authors' records still go in one save"
    );
    assert_eq!(commits, heads(&[10, 11, 30, 31]));
    assert_eq!(fragments, heads(&[15, 35]));
    Ok(())
}
