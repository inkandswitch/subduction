//! Automerge-specific half of `sync_bench`: `automerge::next` (hashless).

use automerge::next::Automerge;
use automerge_subduction_ingest::ingest_automerge;
use eyre::{Result, WrapErr};
use sedimentree_core::{blob::Blob, id::SedimentreeId};

use crate::Prepared;

pub(crate) const LABEL: &str = "hashless";

pub(crate) fn prepare(bytes: &[u8], id: SedimentreeId) -> Result<Prepared> {
    let doc = Automerge::load(bytes).wrap_err("failed to parse automerge document")?;
    let result = ingest_automerge(&doc, id)?;
    Ok(Prepared {
        sedimentree: result.sedimentree,
        blobs: result.blobs,
        fragments: result.fragment_count,
        loose: result.loose_count,
        changes: doc.num_changes(),
    })
}

/// Rebuild the document from pulled blobs; returns its change count.
pub(crate) fn load_doc(blobs: &[Blob]) -> Result<usize> {
    let all: Vec<u8> = blobs.iter().flat_map(Blob::as_slice).copied().collect();
    let doc = Automerge::load(&all).wrap_err("loading the pulled blobs failed")?;
    Ok(doc.num_changes())
}
