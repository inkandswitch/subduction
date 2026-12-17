//! Both forms of a full read cover the same payloads, including any records
//! that share a head. Only the second form loads signatures and blob bytes.

use super::{Fragment, LooseCommit, Vec, VerifiedMeta};

pub(crate) struct Metadata {
    pub(crate) commits: Vec<LooseCommit>,
    pub(crate) fragments: Vec<Fragment>,
}

pub(crate) struct Records {
    pub(crate) commits: Vec<VerifiedMeta<LooseCommit>>,
    pub(crate) fragments: Vec<VerifiedMeta<Fragment>>,
}
