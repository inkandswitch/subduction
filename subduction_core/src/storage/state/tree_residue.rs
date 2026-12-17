//! The multiset of records a watched tree has announced, not its minimized
//! history. Metadata includes the record kind and blob digest, so hydration
//! and full replay see the same identities without hashing blob bytes.

use crate::watch::StoredItem;
use sedimentree_core::{
    codec::encode::Encode, crypto::digest::Digest, fragment::Fragment, loose_commit::LooseCommit,
};

/// Sum the four words of each BLAKE3 digest independently, modulo 2^64.
/// Order doesn't matter and duplicate contributions don't cancel in pairs.
/// This is a change detector, not an authentication check.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TreeResidue([u64; 4]);

impl TreeResidue {
    pub(crate) fn metadata<'a>(
        commits: impl IntoIterator<Item = &'a LooseCommit>,
        fragments: impl IntoIterator<Item = &'a Fragment>,
    ) -> Self {
        let mut result = Self::default();
        for commit in commits {
            result.add(commit);
        }
        for fragment in fragments {
            result.add(fragment);
        }
        result
    }

    pub(crate) fn items(items: &[StoredItem]) -> Self {
        let mut result = Self::default();
        for item in items {
            match item {
                StoredItem::Commit(commit) => result.add(commit.payload()),
                StoredItem::Fragment(fragment) => result.add(fragment.payload()),
            }
        }
        result
    }

    pub(crate) fn merge(&mut self, other: Self) {
        for (sum, word) in self.0.iter_mut().zip(other.0) {
            *sum = sum.wrapping_add(word);
        }
    }

    fn add(&mut self, payload: &impl Encode) {
        let bytes = Digest::hash(payload).into_bytes();
        let (words, _) = bytes.as_chunks::<8>();
        for (sum, word) in self.0.iter_mut().zip(words) {
            *sum = sum.wrapping_add(u64::from_le_bytes(*word));
        }
    }
}
