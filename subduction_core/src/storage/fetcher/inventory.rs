//! Both forms of a full read cover the same payloads, including any records
//! that share a head. Only the second form loads signatures and blob bytes.

use super::{Fragment, LooseCommit, Vec, VerifiedMeta};
use crate::storage::state::{Inventory, TreeResidue};

pub(crate) struct Metadata {
    pub(crate) commits: Vec<LooseCommit>,
    pub(crate) fragments: Vec<Fragment>,
}

impl Inventory for Metadata {
    fn residue(&self) -> TreeResidue {
        TreeResidue::metadata(&self.commits, &self.fragments)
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
}
