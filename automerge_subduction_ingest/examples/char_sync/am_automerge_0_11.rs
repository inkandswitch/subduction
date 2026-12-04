//! Automerge-specific half of `char_sync` for the pre-hashless baseline:
//! released automerge 0.11.0 (subduction commit 60ec719).
//!
//! Not compiled here. `run_char_sync.sh` copies it over `am.rs` in a baseline
//! worktree.
//!
//! One strategy, `levels`: what automerge-repo's `#saveNewCommits` does. After
//! each change, push every level-0 fragment and every level-1+ fragment whose
//! head has not been pushed before.

use std::collections::BTreeSet;

use automerge::{AutoCommit, ObjId, ObjType, ROOT, ReadDoc, transaction::Transactable};
use eyre::{Result, WrapErr, eyre};
use sedimentree_core::blob::Blob;

use crate::{Kind, Piece};

pub(crate) const LABEL: &str = "baseline";
pub(crate) const DEFAULT_STRATEGY: &str = "levels";

pub(crate) struct Writer {
    doc: AutoCommit,
    text: ObjId,
    known: BTreeSet<[u8; 32]>,
}

impl Writer {
    pub(crate) fn new(strategy: &str) -> Result<Self> {
        if strategy != "levels" {
            return Err(eyre!("unknown strategy {strategy}"));
        }
        let mut doc = AutoCommit::new();
        let text = doc.put_object(ROOT, "text", ObjType::Text)?;
        Ok(Self {
            doc,
            text,
            known: BTreeSet::new(),
        })
    }

    /// Pieces to push now, and pieces that arrive after that push has synced.
    pub(crate) fn type_char(&mut self, i: usize) -> Result<(Vec<Piece>, Vec<Piece>)> {
        self.doc.splice_text(&self.text, i, 0, "x")?;
        self.doc.commit();
        let mut out = Vec::new();
        for (kind_is_fragment, levels) in [(false, 0..1), (true, 1..usize::MAX)] {
            let new: Vec<_> = self
                .doc
                .fragments(levels)
                .into_iter()
                .filter(|f| !self.known.contains(&f.head.0))
                .collect();
            let bytes = self.doc.bundle_fragments(new.iter().cloned());
            for (f, bytes) in new.into_iter().zip(bytes) {
                self.known.insert(f.head.0);
                out.push(Piece {
                    kind: if kind_is_fragment {
                        Kind::Fragment
                    } else {
                        Kind::Loose
                    },
                    head: f.head.0,
                    boundary: f.boundary.iter().map(|h| h.0).collect(),
                    checkpoints: f.checkpoints.iter().map(|h| h.0).collect(),
                    bytes,
                });
            }
        }
        Ok((out, Vec::new()))
    }

    /// Changes covered by a level-1+ fragment in the writer's document.
    pub(crate) fn fragment_members(&self) -> usize {
        self.doc.fragments(1..).iter().map(|f| f.members.len()).sum()
    }
}

/// Rebuild the document from pulled blobs; returns the text length.
pub(crate) fn load_doc(blobs: &[Blob]) -> Result<usize> {
    let all: Vec<u8> = blobs.iter().flat_map(Blob::as_slice).copied().collect();
    let mut doc = AutoCommit::new();
    doc.load_incremental(&all)
        .wrap_err("loading the pulled blobs failed")?;
    let (_, text) = doc
        .get(ROOT, "text")?
        .ok_or_else(|| eyre!("rebuilt document has no text"))?;
    Ok(doc.text(&text)?.chars().count())
}
