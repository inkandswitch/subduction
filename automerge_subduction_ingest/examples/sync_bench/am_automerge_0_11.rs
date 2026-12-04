//! Automerge-specific half of `sync_bench` for the pre-hashless baseline:
//! released automerge 0.11.0, with the ingestion `automerge_subduction_ingest`
//! used before it moved to `automerge::next` (subduction commit 60ec719).
//!
//! Not compiled here. `run_sync_bench.sh` copies it over `am.rs` in a
//! baseline worktree.

use std::collections::BTreeSet;

use automerge::Automerge;
use eyre::{Result, WrapErr};
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::Sedimentree,
};

use crate::Prepared;

pub(crate) const LABEL: &str = "baseline";

pub(crate) fn prepare(bytes: &[u8], id: SedimentreeId) -> Result<Prepared> {
    let doc = Automerge::load(bytes).wrap_err("failed to parse automerge document")?;

    let cached = doc.fragments(1..);
    let loose = doc.fragments(0..=0);
    let cached_bytes = doc.bundle_fragments(cached.iter().cloned());
    let loose_bytes = doc.bundle_fragments(loose.iter().cloned());

    let mut fragments = Vec::with_capacity(cached.len());
    let mut blobs = Vec::with_capacity(cached.len() + loose.len());
    for (f, raw) in cached.iter().zip(cached_bytes) {
        let blob = Blob::new(raw);
        let boundary: BTreeSet<CommitId> = f.boundary.iter().map(|h| CommitId::new(h.0)).collect();
        let checkpoints: Vec<CommitId> = f.checkpoints.iter().map(|h| CommitId::new(h.0)).collect();
        let meta = BlobMeta::new(&blob);
        fragments.push(Fragment::new(
            id,
            CommitId::new(f.head.0),
            boundary,
            &checkpoints,
            meta,
        )?);
        blobs.push(blob);
    }

    let mut loose_commits = Vec::with_capacity(loose.len());
    for (f, raw) in loose.iter().zip(loose_bytes) {
        let parents: BTreeSet<CommitId> = f.boundary.iter().map(|p| CommitId::new(p.0)).collect();
        let blob = Blob::new(raw);
        let meta = BlobMeta::new(&blob);
        loose_commits.push(LooseCommit::new(id, CommitId::new(f.head.0), parents, meta)?);
        blobs.push(blob);
    }

    Ok(Prepared {
        fragments: fragments.len(),
        loose: loose_commits.len(),
        sedimentree: Sedimentree::new(fragments, loose_commits),
        blobs,
        changes: doc.get_changes_meta(&[]).len(),
    })
}

/// Rebuild the document from pulled blobs; returns its change count.
pub(crate) fn load_doc(blobs: &[Blob]) -> Result<usize> {
    let all: Vec<u8> = blobs.iter().flat_map(Blob::as_slice).copied().collect();
    let mut doc = Automerge::new();
    doc.load_incremental(&all)
        .wrap_err("loading the pulled blobs failed")?;
    Ok(doc.get_changes_meta(&[]).len())
}
