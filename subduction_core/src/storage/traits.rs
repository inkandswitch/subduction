//! Storage trait definition.
//!
//! The unit of storage is a _record_: one signed loose commit or fragment,
//! stored together with its blob as a [`VerifiedMeta`]. A _record header_ is
//! the same commit or fragment without its blob or signature, which is all
//! hydration needs to rebuild a tree.
//!
//! # Compound Storage
//!
//! A record and its blob are stored as one unit. This ensures:
//!
//! - The blob is always available when loading a commit or fragment
//! - No orphaned blobs, and no commits or fragments without blobs
//! - Signature and blob integrity are verified before storage
//!
//! ```text
//! Save: VerifiedMeta<LooseCommit> → storage (signed bytes + blob)
//! Load: sedimentree_id → Records { commits, fragments }
//! ```
//!
//! # Content-Addressed Storage
//!
//! Records are stored under content-addressed keys (`Digest<T>`) derived from
//! their payload. This provides:
//!
//! - Idempotent writes (same content → same key → no-op)
//! - No interleaving or TOCTOU concerns
//! - Byzantine safety: conflicting payloads for the same [`CommitId`] produce
//!   different digests and coexist on disk
//!
//! The trait surface addresses records by causal identity: a commit's
//! [`CommitId`], or a fragment's head. The content hash is purely a storage
//! concern. On hydration, records are bulk-loaded and re-keyed by
//! [`CommitId`] (first-loaded-wins on duplicate identities).

use alloc::vec::Vec;

use future_form::FutureForm;
use sedimentree_core::{
    collections::Set,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_crypto::verified_meta::VerifiedMeta;

/// Abstraction over durable storage for sedimentree records.
///
/// Every record is a [`VerifiedMeta`], which bundles:
/// - The signed payload (cryptographic proof of authorship)
/// - The blob content (verified to match claimed metadata)
///
/// This provides:
/// - **Provenance**: every stored commit or fragment has a verified author
/// - **Integrity**: signatures and blob hashes prevent tampering
/// - **Atomicity**: a record and its blob are always stored together
/// - **Trust on load**: loaded records are trusted (they were verified before
///   they were stored)
///
/// Storage is the source of truth. Minimized trees are derived from it and
/// cached separately (see [`MinimizedTreeStore`]).
///
/// [`MinimizedTreeStore`]: crate::minimized_tree_store::MinimizedTreeStore
pub trait Storage<Async: FutureForm + ?Sized> {
    /// The error type for storage operations.
    ///
    /// [`HasStorage::StorageError`] mirrors these bounds; change both together.
    ///
    /// [`HasStorage::StorageError`]: crate::effects::storage::HasStorage::StorageError
    type Error: core::error::Error;

    /// Save commits and fragments, each with its blob.
    ///
    /// Returns the number of records saved (commits + fragments).
    ///
    /// # Contract
    ///
    /// - _Ordered._ Once this returns `Ok`, no later save, to any
    ///   sedimentree, is persisted without these records: a crash may lose a
    ///   tail of recent saves, never an earlier save while keeping a later
    ///   one. Callers order writes across sedimentrees on this (for example,
    ///   dependencies before the document that pins them). Backends should
    ///   also make the records durable before returning where the platform
    ///   allows (`FsStorage` and `RedbStorage` do; browsers do not promise it).
    /// - _Registration._ A successful save registers `sedimentree_id`, even
    ///   when both lists are empty: afterwards
    ///   [`contains_sedimentree_id`](Self::contains_sedimentree_id) and
    ///   [`load_all_sedimentree_ids`](Self::load_all_sedimentree_ids) reflect
    ///   it, including after a reopen. A failed save must not register the
    ///   id in the backend's observable view (the state queried immediately
    ///   afterwards): no registered-but-empty trees from failed writes.
    /// - _Per-record atomicity._ Each record and its blob are stored together
    ///   or not at all. Atomicity _across_ records is not guaranteed: a
    ///   failed save may persist some of them. Callers that need
    ///   all-or-nothing semantics treat an error as a signal to discard
    ///   in-memory state and rehydrate from storage.
    /// - _Idempotent._ Saving a record that is already stored is a no-op.
    ///
    /// Backends that derive registration from durable layout (e.g.
    /// `FsStorage` rediscovers ids by scanning directories on reopen) may,
    /// after a save interrupted between creating the tree's directory and
    /// writing its first record, rediscover an empty tree. This is benign:
    /// the sync handler never caches empty trees. Transactional backends
    /// (e.g. `RedbStorage`) have no such window.
    ///
    /// Backends can verify the observable contract with the conformance
    /// helpers in `storage::conformance` (behind the `test_utils` feature).
    fn save_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Async::Future<'_, Result<usize, Self::Error>>;

    /// Load the requested commits (by [`CommitId`]) and fragments (by head),
    /// with their blobs.
    ///
    /// Only the records found are returned; a missing id is not an error.
    /// Under Byzantine equivocation, at least one record is returned for each
    /// id found. Records come from trusted storage, so they are not
    /// re-verified.
    fn load_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<Records, Self::Error>>;

    /// Load every record in a sedimentree, with blobs.
    ///
    /// If several payloads share one [`CommitId`] (Byzantine equivocation), a
    /// backend returns _at least one_ of them. It may return all (e.g.
    /// `MemoryStorage`) or collapse to one deterministic representative (e.g.
    /// `FsStorage` keeps the lowest content digest). Either way the caller
    /// deduplicates.
    fn load_all_records(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<Records, Self::Error>>;

    /// Load every record header in a sedimentree: no blobs, no signatures.
    ///
    /// Hydration rebuilds the in-memory tree from headers alone, so loading
    /// blobs only to discard them is wasted I/O (on backends that store blobs
    /// separately, a file read per record). It must describe the same records
    /// as [`load_all_records`](Self::load_all_records), including the same
    /// representatives under equivocation; the conformance suite pins this
    /// with `assert_headers_match_full_load`. Backends without a cheaper path
    /// can delegate to [`load_all_record_headers_via_full`].
    fn load_all_record_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<RecordHeaders, Self::Error>>;

    /// Delete the given commits (by [`CommitId`]) and fragments (by head),
    /// with their blobs.
    ///
    /// Missing ids are ignored. Every stored payload for a given id is
    /// deleted. The sedimentree stays registered.
    fn delete_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<(), Self::Error>>;

    /// Delete every record in a sedimentree, and its registration.
    fn delete_sedimentree(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::Error>>;

    /// Every registered sedimentree, including those with no records.
    fn load_all_sedimentree_ids(
        &self,
    ) -> Async::Future<'_, Result<Set<SedimentreeId>, Self::Error>>;

    /// Whether a sedimentree is registered, including with no records.
    ///
    /// Backends must implement this as a single-key lookup, _not_ by
    /// enumerating [`load_all_sedimentree_ids`](Self::load_all_sedimentree_ids):
    /// it is on the hydration hot path (cache-miss existence checks), where an
    /// `O(total trees)` scan would be a latency and `DoS` hazard.
    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<bool, Self::Error>>;
}

/// Commits and fragments loaded together, with their blobs.
#[derive(Debug, Clone, Default)]
pub struct Records {
    commits: Vec<VerifiedMeta<LooseCommit>>,
    fragments: Vec<VerifiedMeta<Fragment>>,
}

impl Records {
    /// Bundle loaded commits and fragments.
    #[must_use]
    pub const fn new(
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Self {
        Self { commits, fragments }
    }

    /// The loaded commits.
    #[must_use]
    pub fn commits(&self) -> &[VerifiedMeta<LooseCommit>] {
        &self.commits
    }

    /// The loaded fragments.
    #[must_use]
    pub fn fragments(&self) -> &[VerifiedMeta<Fragment>] {
        &self.fragments
    }

    /// The number of records (commits + fragments).
    #[must_use]
    pub const fn len(&self) -> usize {
        self.commits.len().saturating_add(self.fragments.len())
    }

    /// Whether nothing was loaded.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.commits.is_empty() && self.fragments.is_empty()
    }

    /// Split into commits and fragments.
    #[must_use]
    pub fn into_parts(self) -> (Vec<VerifiedMeta<LooseCommit>>, Vec<VerifiedMeta<Fragment>>) {
        (self.commits, self.fragments)
    }
}

/// Commit and fragment headers loaded together: no blobs, no signatures.
#[derive(Debug, Clone, Default)]
pub struct RecordHeaders {
    commits: Vec<LooseCommit>,
    fragments: Vec<Fragment>,
}

impl RecordHeaders {
    /// Bundle loaded commit and fragment headers.
    #[must_use]
    pub const fn new(commits: Vec<LooseCommit>, fragments: Vec<Fragment>) -> Self {
        Self { commits, fragments }
    }

    /// The commit headers.
    #[must_use]
    pub fn commits(&self) -> &[LooseCommit] {
        &self.commits
    }

    /// The fragment headers.
    #[must_use]
    pub fn fragments(&self) -> &[Fragment] {
        &self.fragments
    }

    /// The number of headers (commits + fragments).
    #[must_use]
    pub const fn len(&self) -> usize {
        self.commits.len().saturating_add(self.fragments.len())
    }

    /// Whether nothing was loaded.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.commits.is_empty() && self.fragments.is_empty()
    }

    /// Split into commit and fragment headers.
    #[must_use]
    pub fn into_parts(self) -> (Vec<LooseCommit>, Vec<Fragment>) {
        (self.commits, self.fragments)
    }
}

impl From<Records> for RecordHeaders {
    fn from(records: Records) -> Self {
        Self {
            commits: records
                .commits
                .into_iter()
                .map(|vm| vm.into_full_parts().1)
                .collect(),
            fragments: records
                .fragments
                .into_iter()
                .map(|vm| vm.into_full_parts().1)
                .collect(),
        }
    }
}

/// Fallback for [`Storage::load_all_record_headers`]: load every record, then
/// drop the blobs and signatures.
///
/// Backends without a cheaper header-only read path (e.g. `JsStorage`, or
/// delegating wrappers) implement the trait method as a one-line call to
/// this. There is no I/O win, but it keeps the fallback in one place and
/// matches the optimized backends' set semantics.
///
/// # Errors
///
/// Propagates the backend's load error.
pub async fn load_all_record_headers_via_full<Async: FutureForm, S: Storage<Async>>(
    storage: &S,
    sedimentree_id: SedimentreeId,
) -> Result<RecordHeaders, S::Error> {
    Ok(storage.load_all_records(sedimentree_id).await?.into())
}
