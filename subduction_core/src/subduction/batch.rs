//! Inputs and completion errors for local record writes.

use alloc::{collections::BTreeMap, vec, vec::Vec};
use sedimentree_core::{
    blob::{Blob, BlobMeta, has_meta::HasBlobMeta, verified::VerifiedBlobMeta},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::LooseCommit,
    sedimentree::Sedimentree,
};

use super::forwarding::{Record, Records};
use crate::storage::mutation::MutationError;
use subduction_crypto::verified_meta::BlobMismatch;

/// A set of records and their blobs to write to one tree.
#[derive(Debug, Default)]
pub struct Batch {
    pub(super) commits: Vec<(LooseCommit, Blob)>,
    pub(super) fragments: Vec<(Fragment, Blob)>,
}

impl Batch {
    /// Assemble a batch. The node checks tree IDs before signing and verifies
    /// that all blobs match their metadata before persisting any records.
    #[must_use]
    pub const fn new(commits: Vec<(LooseCommit, Blob)>, fragments: Vec<(Fragment, Blob)>) -> Self {
        Self { commits, fragments }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.commits.is_empty() && self.fragments.is_empty()
    }

    pub(super) fn belongs_to(&self, id: SedimentreeId) -> bool {
        self.commits
            .iter()
            .all(|(commit, _)| commit.sedimentree_id() == id)
            && self
                .fragments
                .iter()
                .all(|(fragment, _)| fragment.sedimentree_id() == id)
    }

    /// Check every blob against its record's metadata, hashing each blob once,
    /// so a mismatch is found before any record is signed.
    #[allow(clippy::type_complexity)]
    pub(super) fn match_blobs(
        self,
    ) -> Result<
        (
            Vec<(LooseCommit, VerifiedBlobMeta)>,
            Vec<(Fragment, VerifiedBlobMeta)>,
        ),
        BlobMismatch,
    > {
        let commits = self
            .commits
            .into_iter()
            .map(|(commit, blob)| matched(commit, blob))
            .collect::<Result<_, _>>()?;
        let fragments = self
            .fragments
            .into_iter()
            .map(|(fragment, blob)| matched(fragment, blob))
            .collect::<Result<_, _>>()?;
        Ok((commits, fragments))
    }

    pub(super) fn forwarding_records(&self) -> Option<Records> {
        Records::new(
            self.commits
                .iter()
                .map(|(commit, _)| Record::Commit(commit.head()))
                .chain(
                    self.fragments
                        .iter()
                        .map(|(fragment, _)| Record::Fragment(fragment.head())),
                ),
        )
    }

    /// Match the records of a whole tree to their blobs by metadata.
    ///
    /// # Errors
    /// Returns [`MissingBlob`] if a record has no matching blob.
    pub fn from_tree(tree: &Sedimentree, blobs: Vec<Blob>) -> Result<Self, MissingBlob> {
        let blobs: BTreeMap<_, _> = blobs.into_iter().map(|blob| (blob.meta(), blob)).collect();
        let commits = tree
            .loose_commits()
            .map(|commit| {
                let meta = commit.blob_meta();
                blobs
                    .get(meta)
                    .cloned()
                    .map(|blob| (commit.clone(), blob))
                    .ok_or(MissingBlob(*meta))
            })
            .collect::<Result<_, _>>()?;
        let fragments = tree
            .fragments()
            .map(|fragment| {
                let meta = fragment.summary().blob_meta();
                blobs
                    .get(&meta)
                    .cloned()
                    .map(|blob| (fragment.clone(), blob))
                    .ok_or(MissingBlob(meta))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self::new(commits, fragments))
    }
}

impl From<(LooseCommit, Blob)> for Batch {
    fn from(commit: (LooseCommit, Blob)) -> Self {
        Self::new(vec![commit], Vec::new())
    }
}

impl From<(Fragment, Blob)> for Batch {
    fn from(fragment: (Fragment, Blob)) -> Self {
        Self::new(Vec::new(), vec![fragment])
    }
}

impl From<Vec<(LooseCommit, Blob)>> for Batch {
    fn from(commits: Vec<(LooseCommit, Blob)>) -> Self {
        Self::new(commits, Vec::new())
    }
}

impl From<Vec<(Fragment, Blob)>> for Batch {
    fn from(fragments: Vec<(Fragment, Blob)>) -> Self {
        Self::new(Vec::new(), fragments)
    }
}

/// Options for a local write.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AddOptions {
    /// Whether to push to existing subscribers after persistence.
    pub sync: WriteSync,
    /// Reject a locally registered ID.
    pub if_absent: bool,
}

/// Network work to start after a local write.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum WriteSync {
    /// Persist without initiating network work.
    #[default]
    LocalOnly,
    /// Schedule best-effort background forwarding without waiting for peers.
    Forward,
}

/// A tree record references a blob not supplied to [`Batch::from_tree`].
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("no matching blob for {0:?}")]
pub struct MissingBlob(BlobMeta);

impl MissingBlob {
    /// The metadata of the blob that was not supplied.
    #[must_use]
    pub const fn meta(&self) -> BlobMeta {
        self.0
    }
}

/// Why a local write could not be acknowledged.
#[derive(Debug, thiserror::Error)]
pub enum AddError<E> {
    /// The local ID is already registered.
    #[error("tree already exists")]
    AlreadyExists,

    /// A conditional add requires at least one record.
    #[error("conditional creation requires a nonempty batch")]
    EmptyBatch,

    /// At least one record belongs to a tree other than the target.
    #[error("record belongs to a different sedimentree")]
    WrongTree,

    /// A blob does not agree with its metadata.
    #[error(transparent)]
    BlobMismatch(#[from] BlobMismatch),

    /// Persistence failed or was interrupted.
    #[error(transparent)]
    Mutation(#[from] MutationError<E>),
}

fn matched<T: HasBlobMeta>(record: T, blob: Blob) -> Result<(T, VerifiedBlobMeta), BlobMismatch> {
    let blob = VerifiedBlobMeta::new(blob);
    let claimed = record.blob_meta();
    if blob.meta() == claimed {
        Ok((record, blob))
    } else {
        Err(BlobMismatch {
            claimed,
            actual: blob.meta(),
        })
    }
}
