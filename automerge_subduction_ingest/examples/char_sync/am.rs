//! Automerge-specific half of `char_sync`: `automerge::next` (hashless).
//!
//! Two strategies:
//!
//! * `levels`: what automerge-repo's `#saveNewCommits` does. After each
//!   change, push every level-0 fragment and every level-1+ fragment whose
//!   head has not been pushed before.
//! * `sync_fragments`: the writer pushes what `sync_fragments(&[])` returns
//!   (each change once; a partial fragment goes out as a loose commit), and a
//!   receiving peer's `sync_fragments` reply (the whole fragment for each
//!   partial one) is pushed as a fragment.

use std::collections::BTreeSet;

use automerge::{
    ObjId, ObjType, ROOT,
    next::{AutoCommit, Fragment, FragmentMeta, ReadDoc, transaction::Transactable},
};
use eyre::{Result, WrapErr, eyre};
use sedimentree_core::blob::Blob;

use crate::{Kind, Piece};

pub(crate) const LABEL: &str = "hashless";
pub(crate) const DEFAULT_STRATEGY: &str = "sync_fragments";

enum Strategy {
    Levels,
    SyncFragments,
}

pub(crate) struct Writer {
    strategy: Strategy,
    doc: AutoCommit,
    text: ObjId,
    known: BTreeSet<[u8; 32]>,
    /// The receiving client, for `sync_fragments`.
    peer: AutoCommit,
}

fn piece(kind: Kind, meta: &FragmentMeta, bytes: Vec<u8>) -> Piece {
    Piece {
        kind,
        head: meta.head.0,
        boundary: meta.boundary.iter().map(|h| h.0).collect(),
        checkpoints: meta.checkpoints.iter().map(|h| h.0).collect(),
        bytes,
    }
}

impl Writer {
    pub(crate) fn new(strategy: &str) -> Result<Self> {
        let strategy = match strategy {
            "levels" => Strategy::Levels,
            "sync_fragments" => Strategy::SyncFragments,
            other => return Err(eyre!("unknown strategy {other}")),
        };
        let mut doc = AutoCommit::new();
        let text = doc.put_object(ROOT, "text", ObjType::Text)?;
        Ok(Self {
            strategy,
            doc,
            text,
            known: BTreeSet::new(),
            peer: AutoCommit::new(),
        })
    }

    /// Pieces to push now, and pieces that arrive after that push has synced.
    pub(crate) fn type_char(&mut self, i: usize) -> Result<(Vec<Piece>, Vec<Piece>)> {
        self.doc.splice_text(&self.text, i, 0, "x")?;
        self.doc.commit();
        let mut out = Vec::new();
        let mut later = Vec::new();
        match self.strategy {
            Strategy::Levels => {
                let new: Vec<FragmentMeta> = self
                    .doc
                    .fragments_meta(0..)
                    .into_iter()
                    .filter(|m| !self.known.contains(&m.head.0))
                    .collect();
                for f in self.doc.fragments_from_meta(new)? {
                    self.known.insert(f.meta.head.0);
                    let kind = if f.meta.level > 0 {
                        Kind::Fragment
                    } else {
                        Kind::Loose
                    };
                    out.push(piece(kind, &f.meta, f.bytes));
                }
            }
            Strategy::SyncFragments => {
                let sent: Vec<Fragment> = self.doc.sync_fragments(&[])?;
                let reply = self.peer.sync_fragments(&sent)?;
                if std::env::var_os("CHAR_SYNC_TRACE").is_some() {
                    for (tag, fs) in [("sent", &sent), ("reply", &reply)] {
                        for f in fs.iter().filter(|f| tag == "reply" || !f.meta.is_whole()) {
                            eprintln!(
                                "{tag}: head={} level={} whole={} members={} boundary={:?}",
                                f.meta.head,
                                f.meta.level,
                                f.meta.is_whole(),
                                f.meta.len(),
                                f.meta
                                    .boundary
                                    .iter()
                                    .map(|b| (b.to_string(), b.fragment_level()))
                                    .collect::<Vec<_>>()
                            );
                        }
                    }
                }
                for f in sent {
                    let kind = if f.meta.level > 0 && f.meta.is_whole() {
                        Kind::Fragment
                    } else {
                        Kind::Loose
                    };
                    out.push(piece(kind, &f.meta, f.bytes));
                }
                for f in reply {
                    later.push(piece(Kind::Fragment, &f.meta, f.bytes));
                }
            }
        }
        Ok((out, later))
    }

    /// Changes covered by a level-1+ fragment in the writer's document.
    pub(crate) fn fragment_members(&self) -> usize {
        self.doc
            .fragments_meta(1..)
            .iter()
            .map(FragmentMeta::len)
            .sum()
    }
}

/// Rebuild the document from pulled blobs; returns the text length.
pub(crate) fn load_doc(blobs: &[Blob]) -> Result<usize> {
    let all: Vec<u8> = blobs.iter().flat_map(Blob::as_slice).copied().collect();
    let doc = AutoCommit::load(&all).wrap_err("loading the pulled blobs failed")?;
    let (_, text) = doc
        .get(ROOT, "text")?
        .ok_or_else(|| eyre!("rebuilt document has no text"))?;
    Ok(doc.text(&text)?.chars().count())
}
