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
//! Records are stored under content-addressed keys: each record's
//! [`VerifiedMeta::digest`], the hash of its payload. This provides:
//!
//! - Idempotent writes (same content → same key → no-op)
//! - No interleaving or TOCTOU concerns
//! - Byzantine safety: conflicting payloads for the same [`CommitId`] produce
//!   different digests and coexist on disk
//!
//! The trait surface addresses records by causal identity: a commit's
//! [`CommitId`], or a fragment's head. A head names the content, not its
//! exact bytes: several payloads for one head (a different blob, say, one of
//! them bad) are all kept, up to [`MAX_PAYLOADS_PER_HEAD`], so an operator
//! can recover a good one. Loads return one payload per head: the first one
//! stored, which a later arrival can't displace.
//!
//! # Required and optional methods
//!
//! Five methods are required. [`load_all_record_headers`] and
//! [`contains_sedimentree_id`] have a correct fallback that a backend can
//! delegate to in one line ([`load_all_record_headers_via_full`] and
//! [`contains_via_headers`]); backends with a cheaper path implement them
//! directly.
//!
//! [`load_all_record_headers`]: Storage::load_all_record_headers
//! [`contains_sedimentree_id`]: Storage::contains_sedimentree_id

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
/// cached separately (see [`MinimizedTreeStore`]). A sedimentree exists in
/// storage exactly when it has at least one record: there is no separate
/// registration.
///
/// # Contract for writes
///
/// These apply to [`save_records`](Self::save_records) and
/// [`delete_sedimentree`](Self::delete_sedimentree):
///
/// - _Durable on return_, where the platform allows. Browsers do not promise
///   durability, so there the remaining clauses are best-effort.
/// - _Ordered across awaited calls._ Once a write returns, no later write, to
///   any sedimentree, is persisted without it: a crash may lose a suffix of
///   recent writes, never an earlier write while keeping a later one.
///   Callers order writes across sedimentrees on this (for example,
///   dependencies before the document that pins them).
/// - _Failed and dropped calls are unordered._ A call that errored or whose
///   future was dropped may still land, partly or fully, after any later
///   call. Callers must not rely on it having had no effect.
/// - _Unordered within a call._ The records of one call may be persisted in
///   any order, in parallel.
/// - _Per-record atomic._ A record and its blob are stored together or not at
///   all. Nothing is promised across records: callers that need
///   all-or-nothing semantics treat an error as a signal to discard
///   in-memory state and rehydrate from storage.
/// - _Idempotent._ Saving a stored record, or deleting a missing sedimentree,
///   is a no-op. A save that finds a record already present returns only
///   once that record is durable.
/// - _Concurrent calls are allowed_, with no order between them.
/// - _No compare-and-swap needed._ Everything above works with blind writes
///   and reads. Two rules need more, and degrade without it: "first payload
///   stored" is exact within one process, and across processes only where
///   the backend has a conditional create (S3 and R2 `If-None-Match: *`, GCS
///   preconditions, `IndexedDB` `add`); otherwise best-effort. And
///   [`MAX_PAYLOADS_PER_HEAD`] may be briefly exceeded by concurrent
///   writers.
/// - _One process._ The ordering clauses hold for writes from one process.
///   Backends that can be shared across processes document what they
///   guarantee there.
///
/// Backends can verify the observable contract with the conformance helpers
/// in `storage::conformance` (behind the `test_utils` feature).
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
    /// Key each record by its [`VerifiedMeta::digest`]; never compute your
    /// own. Saving an empty `records` is a no-op: a sedimentree exists once
    /// it has a record.
    ///
    /// Every distinct payload for a head is kept, up to
    /// [`MAX_PAYLOADS_PER_HEAD`]; a payload beyond the cap is dropped and the
    /// save still succeeds. Record which payload for a head was stored first,
    /// because loads return that one. Which of several new payloads for one
    /// head in a single call counts as first is unspecified.
    fn save_records(
        &self,
        sedimentree_id: SedimentreeId,
        records: Records,
    ) -> Async::Future<'_, Result<(), Self::Error>>;

    /// Delete every record in a sedimentree, with its blobs. Afterwards the
    /// sedimentree no longer exists.
    fn delete_sedimentree(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::Error>>;

    /// Load the requested commits (by [`CommitId`]) and fragments (by head),
    /// with their blobs: point reads.
    ///
    /// Only the records found are returned; a missing id is not an error.
    /// Each head found returns exactly one record: the first one stored.
    /// Records come from trusted storage, so they are not re-verified.
    fn load_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<Records, Self::Error>>;

    /// Load every record in a sedimentree, with blobs: a bulk scan.
    ///
    /// Each head returns exactly one record: the first one stored. Backends
    /// without snapshot reads read commits before fragments, so a
    /// concurrent "write a fragment, then delete what it covers" is never
    /// seen as neither.
    fn load_all_records(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<Records, Self::Error>>;

    /// Every sedimentree with at least one record.
    fn load_all_sedimentree_ids(
        &self,
    ) -> Async::Future<'_, Result<Set<SedimentreeId>, Self::Error>>;

    /// Load every record header in a sedimentree: no blobs, no signatures.
    ///
    /// Hydration rebuilds the in-memory tree from headers alone, so loading
    /// blobs only to discard them is wasted I/O. Must describe the same
    /// records as [`load_all_records`](Self::load_all_records), with the same
    /// payload for each head; the conformance suite pins this with
    /// `assert_headers_match_full_load`.
    ///
    /// Optional: delegate to [`load_all_record_headers_via_full`] unless the
    /// backend can read headers without blobs.
    fn load_all_record_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<RecordHeaders, Self::Error>>;

    /// Whether a sedimentree has at least one record.
    ///
    /// On the hydration hot path. Optional: delegate to
    /// [`contains_via_headers`], which is correct but costs a full header
    /// load; production backends implement it as a single lookup.
    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<bool, Self::Error>>;
}

/// How many distinct payloads a backend keeps for one commit or fragment
/// head: enough for an operator to recover a good one when one is bad,
/// without letting a peer store unbounded variants.
pub const MAX_PAYLOADS_PER_HEAD: usize = 4;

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

/// Fallback for [`Storage::contains_sedimentree_id`]: load every record
/// header and check for any.
///
/// Correct for every backend, but it costs a full header load. Backends
/// that can answer with one lookup (an index, a prefix listing) implement
/// the trait method directly.
///
/// # Errors
///
/// Propagates the backend's load error.
pub async fn contains_via_headers<Async: FutureForm, S: Storage<Async>>(
    storage: &S,
    sedimentree_id: SedimentreeId,
) -> Result<bool, S::Error> {
    Ok(!storage
        .load_all_record_headers(sedimentree_id)
        .await?
        .is_empty())
}
