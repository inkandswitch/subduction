//! Both forms of a full read cover the same payloads, including any records
//! that share a head. Only the second form loads signatures and blob bytes.

use alloc::sync::Arc;

use super::{Fragment, LooseCommit, Vec, VerifiedMeta};
use crate::{
    storage::state::{Inventory, Pending, RecordRef, TreeResidue, record_digest},
    watch::StoredItem,
};

pub(crate) struct Metadata {
    pub(crate) commits: Vec<LooseCommit>,
    pub(crate) fragments: Vec<Fragment>,
}

impl Inventory for Metadata {
    fn residue(&self) -> TreeResidue {
        TreeResidue::metadata(&self.commits, &self.fragments)
    }

    /// No blobs were read, so name the new records for the watch to load.
    fn added(&self, known: &TreeResidue) -> Option<Vec<Pending>> {
        let commits = self.commits.iter().map(RecordRef::commit);
        let fragments = self.fragments.iter().map(RecordRef::fragment);
        Some(
            commits
                .chain(fragments)
                .filter(|record| !known.contains(&record.digest))
                .map(Pending::Load)
                .collect(),
        )
    }
}

pub(crate) struct Records {
    pub(crate) commits: Vec<VerifiedMeta<LooseCommit>>,
    pub(crate) fragments: Vec<VerifiedMeta<Fragment>>,
}

impl Inventory for Records {
    fn residue(&self) -> TreeResidue {
        TreeResidue::metadata(
            self.commits.iter().map(VerifiedMeta::payload),
            self.fragments.iter().map(VerifiedMeta::payload),
        )
    }

    /// The scan read whole records, so deliver the new ones directly.
    fn added(&self, known: &TreeResidue) -> Option<Vec<Pending>> {
        let commits = self
            .commits
            .iter()
            .filter(|c| !known.contains(&record_digest(c.payload())))
            .map(|c| StoredItem::Commit(Arc::new(c.clone())));
        let fragments = self
            .fragments
            .iter()
            .filter(|f| !known.contains(&record_digest(f.payload())))
            .map(|f| StoredItem::Fragment(Arc::new(f.clone())));
        Some(commits.chain(fragments).map(Pending::Item).collect())
    }
}
