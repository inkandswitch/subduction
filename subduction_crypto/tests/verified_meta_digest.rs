//! A record's digest identifies its payload, not its signature.
//!
//! Storage keys records by [`VerifiedMeta::digest`], so this decides which
//! copies count as the same record: re-signing the same content must not
//! create a second one, while a different blob under the same head must.

use std::collections::BTreeSet;

use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, verified::VerifiedBlobMeta},
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_crypto::{signer::memory::MemorySigner, verified_meta::VerifiedMeta};
use testresult::TestResult;

async fn commit(signer: &MemorySigner, blob: &[u8]) -> TestResult<VerifiedMeta<LooseCommit>> {
    let id = SedimentreeId::new([1; 32]);
    Ok(VerifiedMeta::seal::<Sendable, _>(
        signer,
        (id, CommitId::new([2; 32]), BTreeSet::new()),
        VerifiedBlobMeta::new(Blob::new(blob.to_vec())),
    )
    .await?)
}

#[tokio::test]
async fn re_signing_the_same_content_keeps_the_digest() -> TestResult {
    let alice = commit(&MemorySigner::from_bytes(&[1; 32]), b"blob").await?;
    let bob = commit(&MemorySigner::from_bytes(&[2; 32]), b"blob").await?;
    assert_ne!(alice.signed().as_bytes(), bob.signed().as_bytes());
    assert_eq!(alice.digest(), bob.digest());
    Ok(())
}

#[tokio::test]
async fn a_different_blob_under_the_same_head_changes_the_digest() -> TestResult {
    let signer = MemorySigner::from_bytes(&[1; 32]);
    let good = commit(&signer, b"good").await?;
    let bad = commit(&signer, b"bad").await?;
    assert_eq!(good.payload().head(), bad.payload().head());
    assert_ne!(good.digest(), bad.digest());
    Ok(())
}
