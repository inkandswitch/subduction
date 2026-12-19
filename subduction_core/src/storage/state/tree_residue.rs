//! The set of records a watched tree has announced, not its minimized
//! history. Metadata includes the record kind and blob digest, so hydration
//! and full replay see the same identities without hashing blob bytes.
//!
//! A set rather than a running sum, so a scan that finds records the watches
//! haven't been told about can name them and deliver only those, instead of
//! asking every watch to replay the whole tree. It costs one digest (32
//! bytes) per record, per watched tree, while the tree is watched.

use alloc::collections::BTreeSet;

use sedimentree_core::{
    codec::encode::Encode,
    crypto::digest::Digest,
    fragment::Fragment,
    loose_commit::{LooseCommit, id::CommitId},
};

use crate::watch::StoredItem;

/// The digest that identifies one record's metadata.
pub(crate) type RecordDigest = [u8; 32];

pub(crate) fn record_digest(payload: &impl Encode) -> RecordDigest {
    Digest::hash(payload).into_bytes()
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct TreeResidue(BTreeSet<RecordDigest>);

impl TreeResidue {
    pub(crate) fn metadata<'a>(
        commits: impl IntoIterator<Item = &'a LooseCommit>,
        fragments: impl IntoIterator<Item = &'a Fragment>,
    ) -> Self {
        let commits = commits.into_iter().map(record_digest);
        let fragments = fragments.into_iter().map(record_digest);
        Self(commits.chain(fragments).collect())
    }

    pub(crate) fn items(items: &[StoredItem]) -> Self {
        Self(items.iter().map(StoredItem::digest).collect())
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    pub(crate) fn contains(&self, digest: &RecordDigest) -> bool {
        self.0.contains(digest)
    }

    pub(crate) fn is_subset(&self, other: &Self) -> bool {
        self.0.is_subset(&other.0)
    }
}

impl StoredItem {
    pub(crate) fn digest(&self) -> RecordDigest {
        match self {
            Self::Commit(commit) => record_digest(commit.payload()),
            Self::Fragment(fragment) => record_digest(fragment.payload()),
        }
    }
}

/// A record a metadata-only scan found but can't deliver: no blob was read.
/// The watch driver loads it by head and checks the digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RecordRef {
    pub(crate) kind: RecordKind,
    pub(crate) head: CommitId,
    pub(crate) digest: RecordDigest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordKind {
    Commit,
    Fragment,
}

impl RecordRef {
    pub(crate) fn commit(commit: &LooseCommit) -> Self {
        Self {
            kind: RecordKind::Commit,
            head: commit.head(),
            digest: record_digest(commit),
        }
    }

    pub(crate) fn fragment(fragment: &Fragment) -> Self {
        Self {
            kind: RecordKind::Fragment,
            head: fragment.head(),
            digest: record_digest(fragment),
        }
    }
}

/// What a watch has queued: an item to deliver, or a record to load first.
#[derive(Debug, Clone)]
pub(crate) enum Pending {
    Item(StoredItem),
    Load(RecordRef),
}

impl Pending {
    /// Budget charged against the watch's pending limit.
    pub(crate) fn byte_len(&self) -> usize {
        match self {
            Self::Item(item) => item.byte_len(),
            Self::Load(_) => core::mem::size_of::<RecordRef>(),
        }
    }
}

impl From<StoredItem> for Pending {
    fn from(item: StoredItem) -> Self {
        Self::Item(item)
    }
}
