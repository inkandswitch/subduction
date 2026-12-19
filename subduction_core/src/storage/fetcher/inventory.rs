//! Both forms of a full read cover the same payloads, including any records
//! that share a head. Only the second form loads signatures and blob bytes.

use alloc::sync::Arc;

use super::{Fragment, LooseCommit, Vec, VerifiedMeta};
use crate::{
    storage::state::{Inventory, Pending, RecordDigest, RecordRef, record_digest},
    watch::StoredItem,
};

pub(crate) struct Metadata {
    pub(crate) commits: Vec<LooseCommit>,
    pub(crate) fragments: Vec<Fragment>,
}

impl Inventory for Metadata {
    fn digests(&self) -> Vec<RecordDigest> {
        let commits = self.commits.iter().map(record_digest);
        let fragments = self.fragments.iter().map(record_digest);
        commits.chain(fragments).collect()
    }

    /// No blobs were read, so name the record for the watch to load.
    fn pending(&self, index: usize, digest: RecordDigest) -> Option<Pending> {
        let record = match index.checked_sub(self.commits.len()) {
            None => RecordRef::commit(self.commits.get(index)?, digest),
            Some(index) => RecordRef::fragment(self.fragments.get(index)?, digest),
        };
        Some(Pending::Load(record))
    }
}

pub(crate) struct Records {
    pub(crate) commits: Vec<VerifiedMeta<LooseCommit>>,
    pub(crate) fragments: Vec<VerifiedMeta<Fragment>>,
}

impl Inventory for Records {
    fn digests(&self) -> Vec<RecordDigest> {
        let commits = self.commits.iter().map(|c| record_digest(c.payload()));
        let fragments = self.fragments.iter().map(|f| record_digest(f.payload()));
        commits.chain(fragments).collect()
    }

    /// The scan read whole records, so deliver the record itself. Called only
    /// for records the watches haven't seen, so cloning one is rare.
    fn pending(&self, index: usize, _digest: RecordDigest) -> Option<Pending> {
        let item = match index.checked_sub(self.commits.len()) {
            None => StoredItem::Commit(Arc::new(self.commits.get(index)?.clone())),
            Some(index) => StoredItem::Fragment(Arc::new(self.fragments.get(index)?.clone())),
        };
        Some(Pending::Item(item))
    }
}
