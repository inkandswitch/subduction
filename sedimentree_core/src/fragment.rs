//! Fragment types for Sedimentree data partitioning.

pub mod checkpoint;

use alloc::{collections::BTreeSet, vec::Vec};
use core::hash::Hasher;

use checkpoint::Checkpoint;

use crate::{
    blob::{Blob, BlobMeta, has_meta::HasBlobMeta},
    codec::{
        decode::{self, DecodeFields},
        encode::{self, EncodeFields},
        error::{Bijou64Error, BufferTooShort, DecodeError, ReadingType},
        schema::{self, Schema},
    },
    crypto::{
        digest::Digest,
        fingerprint::{Fingerprint, FingerprintSeed},
    },
    depth::{Depth, DepthMetric},
    id::SedimentreeId,
    loose_commit::id::CommitId,
};

/// A portion of a Sedimentree that includes a set of checkpoints.
///
/// This is created by breaking up (fragmenting) a larger document or log
/// into smaller pieces (a "fragment"). Since Sedimentree is not able to
/// read the content in a particular fragment (e.g. because it's in
/// an arbitrary format or is encrypted), it maintains some basic
/// metadata about the the content to aid in deduplication and synchronization.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Fragment {
    sedimentree_id: SedimentreeId,
    summary: FragmentSummary,
    checkpoints: BTreeSet<Checkpoint>,
}

/// Maximum number of unique boundary IDs representable by the wire format.
pub const MAX_BOUNDARIES: usize = u8::MAX as usize;
/// Maximum number of unique 12-byte checkpoints representable by the wire format.
pub const MAX_CHECKPOINTS: usize = u16::MAX as usize;

/// A fragment's metadata exceeds a wire-format count limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidFragment {
    /// The boundary count must fit in one byte.
    #[error("expected at most {MAX_BOUNDARIES} unique boundary IDs, got {actual}")]
    TooManyBoundaries {
        /// Number of unique boundary IDs supplied.
        actual: usize,
    },
    /// The checkpoint count must fit in two bytes.
    #[error("expected at most {MAX_CHECKPOINTS} unique checkpoints, got {actual}")]
    TooManyCheckpoints {
        /// Number of unique checkpoint prefixes supplied.
        actual: usize,
    },
}

impl Fragment {
    /// Constructor for a [`Fragment`].
    ///
    /// The `checkpoints` are raw commit identifiers that fall within the fragment's
    /// range. They are truncated to 12 bytes and deduplicated before validation.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidFragment`] if the normalized sets exceed
    /// [`MAX_BOUNDARIES`] or [`MAX_CHECKPOINTS`].
    pub fn new(
        sedimentree_id: SedimentreeId,
        head: CommitId,
        boundary: BTreeSet<CommitId>,
        checkpoints: &[CommitId],
        blob_meta: BlobMeta,
    ) -> Result<Self, InvalidFragment> {
        let truncated_checkpoints: BTreeSet<Checkpoint> =
            checkpoints.iter().map(|d| Checkpoint::new(*d)).collect();

        Self::from_parts(
            sedimentree_id,
            head,
            boundary,
            truncated_checkpoints,
            blob_meta,
        )
    }

    /// Constructor from pre-truncated checkpoints.
    ///
    /// Used by codec decoding where checkpoints are already in truncated form.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidFragment`] if the sets exceed [`MAX_BOUNDARIES`]
    /// or [`MAX_CHECKPOINTS`].
    pub fn from_parts(
        sedimentree_id: SedimentreeId,
        head: CommitId,
        boundary: BTreeSet<CommitId>,
        checkpoints: BTreeSet<Checkpoint>,
        blob_meta: BlobMeta,
    ) -> Result<Self, InvalidFragment> {
        if boundary.len() > MAX_BOUNDARIES {
            return Err(InvalidFragment::TooManyBoundaries {
                actual: boundary.len(),
            });
        }
        if checkpoints.len() > MAX_CHECKPOINTS {
            return Err(InvalidFragment::TooManyCheckpoints {
                actual: checkpoints.len(),
            });
        }
        Ok(Self {
            sedimentree_id,
            summary: FragmentSummary {
                head,
                boundary,
                blob_meta,
            },
            checkpoints,
        })
    }

    /// Returns true if this fragment supports the given fragment summary.
    ///
    /// A fragment supports another if:
    /// 1. They are identical, OR
    /// 2. This fragment is deeper (or equal depth) AND the other's entire
    ///    range falls within this fragment's range.
    ///
    /// Range containment is checked by verifying the other's head and boundary
    /// are all within this fragment (via `supports_block`), or the other's
    /// boundary is a subset of this fragment's boundary.
    #[must_use]
    pub fn supports<M: DepthMetric>(&self, other: &FragmentSummary, hash_metric: &M) -> bool {
        // Identical fragments
        if &self.summary == other {
            return true;
        }

        // Shallower can never support deeper
        if self.depth(hash_metric) < other.depth(hash_metric) {
            return false;
        }

        // Other's head must be within our range
        if !self.supports_block(other.head) {
            return false;
        }

        // Other's boundary must be within our range OR a subset of our boundary
        other.boundary.iter().all(|b| self.supports_block(*b))
            || self.summary.boundary.is_superset(&other.boundary)
    }

    /// Returns true if this [`Fragment`] supports the given commit identifier.
    ///
    /// A commit is supported if it falls within the fragment's range:
    /// - The head (top of range)
    /// - Any checkpoint (interior, truncated comparison)
    /// - Any boundary commit (bottom of range)
    #[must_use]
    pub fn supports_block(&self, id: CommitId) -> bool {
        self.summary.head == id
            || self.checkpoints.contains(&Checkpoint::new(id))
            || self.summary.boundary.contains(&id)
    }

    /// Convert to a [`FragmentSummary`].
    #[must_use]
    pub const fn summary(&self) -> &FragmentSummary {
        &self.summary
    }

    /// The depth of this stratum. See [`FragmentSummary::depth`].
    #[must_use]
    pub fn depth<M: DepthMetric>(&self, hash_metric: &M) -> Depth {
        self.summary.depth(hash_metric)
    }

    /// Whether this is a loose commit filed as a fragment. See
    /// [`FragmentSummary::is_loose`].
    #[must_use]
    pub fn is_loose<M: DepthMetric>(&self, hash_metric: &M) -> bool {
        self.summary.is_loose(hash_metric)
    }

    /// Fingerprint of this fragment's causal identity. See
    /// [`FragmentSummary::fingerprint`].
    #[must_use]
    pub fn fingerprint<M: DepthMetric>(
        &self,
        seed: &FingerprintSeed,
        hash_metric: &M,
    ) -> Fingerprint<CommitId> {
        self.summary.fingerprint(seed, hash_metric)
    }

    /// Whether this fragment's range takes in all of `other`'s, for two
    /// fragments with the same head.
    ///
    /// Both start at the head, so the one that runs further back holds
    /// everything the other does. A fragment with no boundary reaches the
    /// root. Otherwise this one runs at least as far as `other` when every
    /// commit `other` stops at is one this fragment contains or stops at.
    #[must_use]
    pub fn reaches_past(&self, other: &Fragment) -> bool {
        if self.summary.boundary.is_empty() {
            return true;
        }
        !other.summary.boundary.is_empty()
            && other
                .summary
                .boundary
                .iter()
                .all(|id| self.supports_block(*id))
    }

    /// Whether this fragment takes the place of `other`: they share a head
    /// and this one runs strictly further back, so it holds everything
    /// `other` does and `other` need not be kept.
    ///
    /// Storage uses this when a fragment is saved, to drop the records it
    /// replaces.
    #[must_use]
    pub fn supersedes(&self, other: &Fragment) -> bool {
        self.summary.head == other.summary.head
            && self != other
            && self.reaches_past(other)
            && !other.reaches_past(self)
    }

    /// The head of the fragment.
    #[must_use]
    pub const fn head(&self) -> CommitId {
        self.summary.head
    }

    /// The (possibly ragged) end(s) of the fragment.
    #[must_use]
    pub const fn boundary(&self) -> &BTreeSet<CommitId> {
        &self.summary.boundary
    }

    /// The checkpoint set for compact covering checks.
    #[must_use]
    pub const fn checkpoints(&self) -> &BTreeSet<Checkpoint> {
        &self.checkpoints
    }

    /// The [`SedimentreeId`] this fragment belongs to.
    #[must_use]
    pub const fn sedimentree_id(&self) -> SedimentreeId {
        self.sedimentree_id
    }
}

impl HasBlobMeta for Fragment {
    type Args = (SedimentreeId, CommitId, BTreeSet<CommitId>, Vec<CommitId>);
    type Error = InvalidFragment;

    fn blob_meta(&self) -> BlobMeta {
        self.summary().blob_meta()
    }

    fn from_args(
        (sedimentree_id, head, boundary, checkpoints): Self::Args,
        blob_meta: BlobMeta,
    ) -> Result<Self, Self::Error> {
        Self::new(sedimentree_id, head, boundary, &checkpoints, blob_meta)
    }
}

#[cfg(feature = "arbitrary")]
impl<'a> arbitrary::Arbitrary<'a> for Fragment {
    fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
        let sedimentree_id: SedimentreeId = u.arbitrary()?;
        let head: CommitId = u.arbitrary()?;
        let boundary: BTreeSet<CommitId> = u.arbitrary()?;
        let checkpoints: BTreeSet<Checkpoint> = u.arbitrary()?;
        let blob_meta: BlobMeta = u.arbitrary()?;
        Self::from_parts(sedimentree_id, head, boundary, checkpoints, blob_meta)
            .map_err(|_| arbitrary::Error::IncorrectFormat)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Fragment {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(rename = "Fragment")]
        struct Fields {
            sedimentree_id: SedimentreeId,
            summary: FragmentSummary,
            checkpoints: BTreeSet<Checkpoint>,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::from_parts(
            fields.sedimentree_id,
            fields.summary.head,
            fields.summary.boundary,
            fields.checkpoints,
            fields.summary.blob_meta,
        )
        .map_err(serde::de::Error::custom)
    }
}

/// The minimal data for a [`Fragment`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[cfg_attr(feature = "bolero", derive(bolero::generator::TypeGenerator))]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FragmentSummary {
    head: CommitId,
    boundary: BTreeSet<CommitId>,
    blob_meta: BlobMeta,
}

impl FragmentSummary {
    /// Constructor for a [`FragmentSummary`].
    #[must_use]
    pub const fn new(head: CommitId, boundary: BTreeSet<CommitId>, blob_meta: BlobMeta) -> Self {
        Self {
            head,
            boundary,
            blob_meta,
        }
    }

    /// The head of the fragment.
    #[must_use]
    pub const fn head(&self) -> CommitId {
        self.head
    }

    /// The (possibly ragged) end(s) of the fragment.
    #[must_use]
    pub const fn boundary(&self) -> &BTreeSet<CommitId> {
        &self.boundary
    }

    /// Basic information about the payload blob.
    #[must_use]
    pub const fn blob_meta(&self) -> BlobMeta {
        self.blob_meta
    }

    /// The depth of this stratum: the lowest depth among its head and its
    /// boundary commits.
    ///
    /// A fragment runs from its head down to the first commits at least as
    /// deep as the fragment itself, so a boundary commit shallower than the
    /// head marks a fragment that stops short of the range the head's hash
    /// alone would give. A head of depth 2 over a boundary of depth 1 is a
    /// depth-1 fragment; over a boundary of depth 0 it holds no more than a
    /// loose commit does. With no boundary the fragment reaches the root
    /// and its depth is its head's.
    #[must_use]
    pub fn depth<M: DepthMetric>(&self, hash_metric: &M) -> Depth {
        self.boundary
            .iter()
            .map(|id| hash_metric.to_depth(*id))
            .fold(hash_metric.to_depth(self.head), Ord::min)
    }

    /// Whether this is a loose commit filed as a fragment: its head could
    /// head a fragment, but its boundary holds an ordinary commit, so it
    /// stops before taking in any of the range below the head.
    ///
    /// Such a fragment must not be taken to cover that range. (A fragment
    /// whose head is itself an ordinary commit covers no range either way.)
    #[must_use]
    pub fn is_loose<M: DepthMetric>(&self, hash_metric: &M) -> bool {
        hash_metric.to_depth(self.head).is_boundary() && !self.depth(hash_metric).is_boundary()
    }

    /// Fingerprint of this fragment's causal identity.
    ///
    /// A fragment that runs the full range its head's depth gives is
    /// identified by its head alone. Fragments of lower depth can share that
    /// head, and the boundary is what tells them apart, so one that stops
    /// short is fingerprinted by its head and boundary together. Two peers
    /// holding different fragments under one head see different
    /// fingerprints.
    #[must_use]
    pub fn fingerprint<M: DepthMetric>(
        &self,
        seed: &FingerprintSeed,
        hash_metric: &M,
    ) -> Fingerprint<CommitId> {
        fingerprint(seed, self.head, &self.boundary, hash_metric)
    }
}

/// Of several stored items carrying fragments with one head, the one a
/// tree keeps: the fragment that runs furthest back, and otherwise the
/// lowest digest. `None` if `items` is empty.
///
/// This is the rule [`Sedimentree`](crate::sedimentree::Sedimentree) applies
/// when fragments share a head, so a store that finds more than one record
/// under a head returns the same one the tree holds.
pub fn representative<T>(
    items: impl IntoIterator<Item = T>,
    fragment: impl Fn(&T) -> &Fragment,
) -> Option<T> {
    items.into_iter().reduce(|held, item| {
        let (h, f) = (fragment(&held), fragment(&item));
        let replace = match (f.reaches_past(h), h.reaches_past(f)) {
            (true, false) => true,
            (false, true) => false,
            _ => Digest::hash(f) < Digest::hash(h),
        };
        if replace { item } else { held }
    })
}

/// Fingerprint of the fragment with the given head and boundary. See
/// [`FragmentSummary::fingerprint`].
#[must_use]
pub fn fingerprint<M: DepthMetric>(
    seed: &FingerprintSeed,
    head: CommitId,
    boundary: &BTreeSet<CommitId>,
    hash_metric: &M,
) -> Fingerprint<CommitId> {
    let head_depth = hash_metric.to_depth(head);
    if boundary
        .iter()
        .all(|id| hash_metric.to_depth(*id) >= head_depth)
    {
        return Fingerprint::new(seed, &head);
    }

    let mut hasher = seed.hasher();
    hasher.write(b"F");
    hasher.write(head.as_bytes());
    for id in boundary {
        hasher.write(id.as_bytes());
    }
    Fingerprint::from_u64(hasher.finish())
}

/// Fixed fields size _excluding_ the variable-length blob size:
/// SedimentreeId(32) + Head(32) + Digest<Blob>(32) + |Boundary|(1) + |Checkpoints|(2).
const CODEC_FIXED_FIELDS_SIZE: usize = 32 + 32 + 32 + 1 + 2;

/// Minimum fields size: fixed fields + smallest bijou64 (1 byte for values 0–247).
const CODEC_MIN_FIELDS_SIZE: usize = CODEC_FIXED_FIELDS_SIZE + 1;

/// Minimum signed message size: Schema(4) + IssuerVK(32) + MinFields(100) + Signature(64).
const CODEC_MIN_SIZE: usize = 4 + 32 + CODEC_MIN_FIELDS_SIZE + 64;

/// Checkpoint truncation size in bytes.
const CHECKPOINT_BYTES: usize = 12;

impl Schema for Fragment {
    const PREFIX: [u8; 2] = schema::SEDIMENTREE_PREFIX;
    const TYPE_BYTE: u8 = b'F';
    const VERSION: u8 = 0;
}

impl EncodeFields for Fragment {
    #[allow(
        clippy::expect_used,
        reason = "all construction paths validate wire counts"
    )]
    fn encode_fields(&self, buf: &mut Vec<u8>) {
        encode::array(self.sedimentree_id.as_bytes(), buf);
        encode::array(self.head().as_bytes(), buf);
        encode::array(self.summary().blob_meta().digest().as_bytes(), buf);

        encode::u8(
            u8::try_from(self.boundary().len()).expect("validated boundary count"),
            buf,
        );
        encode::u16(
            u16::try_from(self.checkpoints().len()).expect("validated checkpoint count"),
            buf,
        );

        bijoux::u64::encode(self.summary().blob_meta().size_bytes(), buf);

        for boundary in self.boundary() {
            encode::array(boundary.as_bytes(), buf);
        }

        for checkpoint in self.checkpoints() {
            encode::array(checkpoint.as_bytes(), buf);
        }
    }

    fn fields_size(&self) -> usize {
        CODEC_FIXED_FIELDS_SIZE
            + bijoux::u64::encoded_len(self.summary().blob_meta().size_bytes())
            + (self.boundary().len() * 32)
            + (self.checkpoints().len() * CHECKPOINT_BYTES)
    }
}

impl DecodeFields for Fragment {
    const MIN_SIGNED_SIZE: usize = CODEC_MIN_SIZE;

    #[allow(
        clippy::expect_used,
        reason = "decoded u8/u16 counts cannot exceed constructor limits"
    )]
    fn try_decode_fields(buf: &[u8]) -> Result<(Self, usize), DecodeError> {
        if buf.len() < CODEC_MIN_FIELDS_SIZE {
            return Err(DecodeError::MessageTooShort {
                type_name: "Fragment",
                need: CODEC_MIN_FIELDS_SIZE,
                have: buf.len(),
            });
        }

        let mut offset = 0;

        let sedimentree_id_bytes: [u8; 32] = decode::array(buf, offset)?;
        let sedimentree_id = SedimentreeId::new(sedimentree_id_bytes);
        offset += 32;

        let head_bytes: [u8; 32] = decode::array(buf, offset)?;
        let head = CommitId::new(head_bytes);
        offset += 32;

        let blob_digest_bytes: [u8; 32] = decode::array(buf, offset)?;
        let blob_digest = Digest::<Blob>::force_from_bytes(blob_digest_bytes);
        offset += 32;

        let boundary_count = decode::u8(buf, offset)? as usize;
        offset += 1;

        let checkpoint_count = decode::u16(buf, offset)? as usize;
        offset += 2;

        let (blob_size, consumed) = bijoux::u64::decode(buf.get(offset..).unwrap_or_default())
            .map_err(|kind| Bijou64Error { offset, kind })?;
        offset += consumed;

        let boundary_size = boundary_count * 32;
        let checkpoints_size = checkpoint_count * CHECKPOINT_BYTES;
        let total_variable_size = boundary_size + checkpoints_size;

        if buf.len() < offset + total_variable_size {
            return Err(BufferTooShort {
                reading: ReadingType::Slice {
                    len: total_variable_size,
                },
                offset,
                need: total_variable_size,
                have: buf.len().saturating_sub(offset),
            }
            .into());
        }

        let mut boundary_arrays: Vec<[u8; 32]> = Vec::with_capacity(boundary_count);
        for _ in 0..boundary_count {
            let boundary_bytes: [u8; 32] = decode::array(buf, offset)?;
            boundary_arrays.push(boundary_bytes);
            offset += 32;
        }

        decode::verify_sorted(&boundary_arrays)?;

        let boundary: BTreeSet<CommitId> = boundary_arrays.into_iter().map(CommitId::new).collect();

        let mut checkpoint_arrays: Vec<[u8; CHECKPOINT_BYTES]> =
            Vec::with_capacity(checkpoint_count);
        for _ in 0..checkpoint_count {
            let checkpoint_bytes: [u8; CHECKPOINT_BYTES] = decode::array(buf, offset)?;
            checkpoint_arrays.push(checkpoint_bytes);
            offset += CHECKPOINT_BYTES;
        }

        decode::verify_sorted(&checkpoint_arrays)?;

        let checkpoints: BTreeSet<Checkpoint> = checkpoint_arrays
            .into_iter()
            .map(Checkpoint::from_bytes)
            .collect();

        let blob_meta = BlobMeta::from_digest_size(blob_digest, blob_size);

        Ok((
            Fragment::from_parts(sedimentree_id, head, boundary, checkpoints, blob_meta)
                .expect("decoded counts fit u8/u16"),
            offset,
        ))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, reason = "bounded test fixtures")]
mod tests {
    mod digest_consistency {
        use super::super::*;
        use crate::{crypto::digest::Digest, sedimentree::Sedimentree};

        /// `Digest::hash(&fragment)` must be deterministic, and the
        /// `Sedimentree` map key must be the fragment's head [`CommitId`].
        #[test]
        fn digest_hash_is_deterministic() -> testresult::TestResult {
            let blob = Blob::new(alloc::vec![1, 2, 3, 4, 5]);
            let fragment = Fragment::from_parts(
                SedimentreeId::new([0x01; 32]),
                CommitId::new([0x10; 32]),
                alloc::collections::BTreeSet::from([
                    CommitId::new([0x20; 32]),
                    CommitId::new([0x30; 32]),
                ]),
                alloc::collections::BTreeSet::new(),
                BlobMeta::new(&blob),
            )?;

            // Determinism: same fragment hashes the same way twice.
            let d1: Digest<Fragment> = Digest::hash(&fragment);
            let d2: Digest<Fragment> = Digest::hash(&fragment);
            assert_eq!(d1, d2, "Digest::hash must be deterministic");

            // The Sedimentree map key must be the head CommitId.
            let tree = Sedimentree::new(alloc::vec![fragment.clone()], alloc::vec![]);
            let (map_key, _) = tree
                .fragment_entries()
                .next()
                .ok_or("tree should contain one fragment")?;
            assert_eq!(
                *map_key,
                fragment.head(),
                "Sedimentree map key must equal head()"
            );

            Ok(())
        }
    }

    mod codec {
        use super::super::*;
        use alloc::vec;

        fn make_sedimentree_id(byte: u8) -> SedimentreeId {
            SedimentreeId::new([byte; 32])
        }

        #[test]
        fn unsorted_boundary_rejected() {
            let sedimentree_id = make_sedimentree_id(0x01);

            let mut buf = Vec::new();
            encode::array(sedimentree_id.as_bytes(), &mut buf);
            encode::array(&[0x10; 32], &mut buf); // head
            encode::array(&[0x20; 32], &mut buf); // blob digest
            encode::u8(2, &mut buf); // boundary count
            encode::u16(0, &mut buf); // checkpoint count
            bijoux::u64::encode(1024, &mut buf); // blob size
            encode::array(&[0x50; 32], &mut buf); // boundary 1 (unsorted - bigger first)
            encode::array(&[0x30; 32], &mut buf); // boundary 2 (smaller second)

            let result = Fragment::try_decode_fields(&buf);
            assert!(matches!(result, Err(DecodeError::UnsortedArray(_))));
        }

        #[test]
        fn buffer_too_short_rejected() {
            let buf = vec![0u8; 50];

            let result = Fragment::try_decode_fields(&buf);
            assert!(matches!(result, Err(DecodeError::MessageTooShort { .. })));
        }

        #[test]
        fn schema_is_correct() {
            assert_eq!(Fragment::SCHEMA, *b"STF\x00");
        }

        #[test]
        fn min_size_is_correct() {
            // Schema(4) + IssuerVK(32) + SedimentreeId(32) + Head(32) + BlobDigest(32) + BndryCnt(1) + CkptCnt(2) + BlobSize(bijou64 min=1) + Signature(64)
            assert_eq!(Fragment::MIN_SIGNED_SIZE, 200);
        }
    }
    use alloc::collections::BTreeSet;

    use crate::{
        blob::{Blob, BlobMeta},
        depth::CountLeadingZeroBytes,
        fragment::{Fragment, FragmentSummary},
        id::SedimentreeId,
        loose_commit::id::CommitId,
        test_utils::commit_id_with_depth,
    };

    fn make_blob_meta(seed: u8) -> BlobMeta {
        let blob = Blob::new(alloc::vec![seed]);
        BlobMeta::new(&blob)
    }

    fn make_fragment(
        head: CommitId,
        boundary: BTreeSet<CommitId>,
        checkpoints: &[CommitId],
    ) -> Fragment {
        let sedimentree_id = SedimentreeId::new([0x42; 32]);
        let blob_meta = make_blob_meta(1);
        Fragment::new(sedimentree_id, head, boundary, checkpoints, blob_meta)
            .expect("valid metadata")
    }

    // ============================================================
    // supports_block() tests
    // ============================================================

    #[test]
    fn supports_block_head() {
        let head = commit_id_with_depth(2, 1);
        let boundary = commit_id_with_depth(1, 100);
        let fragment = make_fragment(head, BTreeSet::from([boundary]), &[]);

        // Head should be supported
        assert!(fragment.supports_block(head));
    }

    #[test]
    fn supports_block_boundary() {
        let head = commit_id_with_depth(2, 1);
        let boundary = commit_id_with_depth(1, 100);
        let fragment = make_fragment(head, BTreeSet::from([boundary]), &[]);

        // Boundary should be supported
        assert!(fragment.supports_block(boundary));
    }

    #[test]
    fn supports_block_checkpoint() {
        let head = commit_id_with_depth(2, 1);
        let boundary = commit_id_with_depth(1, 100);
        let checkpoint = commit_id_with_depth(1, 50);
        let fragment = make_fragment(head, BTreeSet::from([boundary]), &[checkpoint]);

        // Checkpoint should be supported (via truncated match)
        assert!(fragment.supports_block(checkpoint));
    }

    #[test]
    fn supports_block_unknown_digest() {
        let head = commit_id_with_depth(2, 1);
        let boundary = commit_id_with_depth(1, 100);
        let fragment = make_fragment(head, BTreeSet::from([boundary]), &[]);

        let unknown = commit_id_with_depth(1, 200);
        assert!(!fragment.supports_block(unknown));
    }

    // ============================================================
    // supports() tests
    // ============================================================

    #[test]
    fn deeper_supports_shallower_with_matching_range() {
        // Deep fragment (depth 3)
        let deep_head = commit_id_with_depth(3, 1);
        let deep_boundary = commit_id_with_depth(1, 100);
        let shallow_head = commit_id_with_depth(2, 1);
        let shallow_boundary = commit_id_with_depth(1, 101);

        // Deep fragment has shallow's head and boundary in checkpoints
        let deep = make_fragment(
            deep_head,
            BTreeSet::from([deep_boundary]),
            &[shallow_head, shallow_boundary],
        );

        // Shallow fragment (depth 2)
        let shallow_summary = FragmentSummary::new(
            shallow_head,
            BTreeSet::from([shallow_boundary]),
            make_blob_meta(2),
        );

        assert!(deep.supports(&shallow_summary, &CountLeadingZeroBytes));
    }

    #[test]
    fn shallower_never_supports_deeper() {
        // Shallow fragment (depth 2)
        let shallow_head = commit_id_with_depth(2, 1);
        let shallow_boundary = commit_id_with_depth(1, 100);
        let shallow = make_fragment(shallow_head, BTreeSet::from([shallow_boundary]), &[]);

        // Deep fragment summary (depth 3)
        let deep_head = commit_id_with_depth(3, 1);
        let deep_boundary = commit_id_with_depth(1, 101);
        let deep_summary = FragmentSummary::new(
            deep_head,
            BTreeSet::from([deep_boundary]),
            make_blob_meta(2),
        );

        // Shallow should never support deeper, regardless of range
        assert!(!shallow.supports(&deep_summary, &CountLeadingZeroBytes));
    }

    #[test]
    fn same_depth_partial_overlap_no_support() {
        // Two fragments at depth 2 with different heads
        let head1 = commit_id_with_depth(2, 1);
        let boundary1 = commit_id_with_depth(1, 100);
        let fragment1 = make_fragment(head1, BTreeSet::from([boundary1]), &[]);

        let head2 = commit_id_with_depth(2, 2);
        let boundary2 = commit_id_with_depth(1, 101);
        let summary2 = FragmentSummary::new(head2, BTreeSet::from([boundary2]), make_blob_meta(2));

        // Neither should support the other
        assert!(!fragment1.supports(&summary2, &CountLeadingZeroBytes));
    }

    #[test]
    fn supports_boundary_subset() {
        // Fragment with boundary {A, B}
        let head = commit_id_with_depth(2, 1);
        let boundary_a = commit_id_with_depth(1, 100);
        let boundary_b = commit_id_with_depth(1, 101);
        let fragment = make_fragment(head, BTreeSet::from([boundary_a, boundary_b]), &[]);

        // Summary with same head but boundary subset {A}
        let summary = FragmentSummary::new(head, BTreeSet::from([boundary_a]), make_blob_meta(2));

        // Should support (boundary is subset)
        assert!(fragment.supports(&summary, &CountLeadingZeroBytes));
    }

    #[test]
    fn supports_head_in_checkpoints_boundary_in_checkpoints() {
        // Deep fragment
        let deep_head = commit_id_with_depth(3, 1);
        let deep_boundary = commit_id_with_depth(1, 100);
        let checkpoint1 = commit_id_with_depth(2, 50);
        let checkpoint2 = commit_id_with_depth(1, 51);

        let deep = make_fragment(
            deep_head,
            BTreeSet::from([deep_boundary]),
            &[checkpoint1, checkpoint2],
        );

        // Shallow summary where head and boundary are both in deep's checkpoints
        let shallow_summary = FragmentSummary::new(
            checkpoint1,
            BTreeSet::from([checkpoint2]),
            make_blob_meta(2),
        );

        assert!(deep.supports(&shallow_summary, &CountLeadingZeroBytes));
    }

    #[test]
    fn no_support_when_head_not_in_range() {
        let deep_head = commit_id_with_depth(3, 1);
        let deep_boundary = commit_id_with_depth(1, 100);
        let deep = make_fragment(deep_head, BTreeSet::from([deep_boundary]), &[]);

        // Shallow with head not in deep's range
        let other_head = commit_id_with_depth(2, 99);
        let shallow_summary = FragmentSummary::new(
            other_head,
            BTreeSet::from([deep_boundary]), // boundary matches, but head doesn't
            make_blob_meta(2),
        );

        assert!(!deep.supports(&shallow_summary, &CountLeadingZeroBytes));
    }

    #[test]
    fn no_support_when_boundary_not_in_range() {
        let deep_head = commit_id_with_depth(3, 1);
        let deep_boundary = commit_id_with_depth(1, 100);
        let shallow_head = commit_id_with_depth(2, 50);

        // Deep has shallow's head in checkpoints
        let deep = make_fragment(deep_head, BTreeSet::from([deep_boundary]), &[shallow_head]);

        // Shallow boundary is NOT in deep's range
        let other_boundary = commit_id_with_depth(1, 200);
        let shallow_summary = FragmentSummary::new(
            shallow_head,
            BTreeSet::from([other_boundary]),
            make_blob_meta(2),
        );

        assert!(!deep.supports(&shallow_summary, &CountLeadingZeroBytes));
    }

    #[cfg(feature = "bolero")]
    mod proptests {
        use crate::{
            codec::{
                decode::DecodeFields,
                encode::{Encode, EncodeFields},
            },
            crypto::digest::Digest,
            depth::CountLeadingZeroBytes,
            fragment::Fragment,
        };

        /// Round-trip property: encode then decode yields the original value,
        /// and the decoded fragment's digest is consistent.
        #[test]
        #[allow(clippy::panic)]
        fn codec_round_trip() {
            bolero::check!()
                .with_arbitrary::<Fragment>()
                .for_each(|fragment| {
                    let mut buf = alloc::vec::Vec::new();
                    fragment.encode_fields(&mut buf);
                    match Fragment::try_decode_fields(&buf) {
                        Ok((decoded, consumed)) => {
                            assert_eq!(&decoded, fragment);
                            assert_eq!(consumed, buf.len());
                            assert_eq!(
                                Digest::hash(&decoded),
                                Digest::hash(fragment),
                                "digest must be consistent after decode"
                            );
                        }
                        Err(e) => panic!("decode should succeed for valid encoded data: {e}"),
                    }
                });
        }

        /// Fuzz the decoder with arbitrary bytes - should never panic.
        #[test]
        fn decode_does_not_panic() {
            bolero::check!()
                .with_arbitrary::<alloc::vec::Vec<u8>>()
                .for_each(|bytes| {
                    // We don't care about the result, just that it doesn't panic
                    let _result = Fragment::try_decode_fields(bytes);
                });
        }

        /// Encoded size matches actual encoded length.
        #[test]
        fn fields_size_matches_encoded_length() {
            bolero::check!()
                .with_arbitrary::<Fragment>()
                .for_each(|fragment| {
                    let mut buf = alloc::vec::Vec::new();
                    fragment.encode_fields(&mut buf);
                    assert_eq!(buf.len(), fragment.fields_size());
                });
        }

        /// Full encode (with schema) size matches `encoded_size()`.
        #[test]
        fn encoded_size_matches_actual() {
            bolero::check!()
                .with_arbitrary::<Fragment>()
                .for_each(|fragment| {
                    let encoded = fragment.encode();
                    assert_eq!(encoded.len(), fragment.encoded_size());
                });
        }

        /// Decoded struct's `fields_size()` matches the consumed byte count
        /// returned by `try_decode_fields`.
        #[test]
        #[allow(clippy::panic)]
        fn decoded_fields_size_matches_consumed() {
            bolero::check!()
                .with_arbitrary::<Fragment>()
                .for_each(|fragment| {
                    let mut buf = alloc::vec::Vec::new();
                    fragment.encode_fields(&mut buf);
                    match Fragment::try_decode_fields(&buf) {
                        Ok((decoded, consumed)) => {
                            assert_eq!(
                                consumed,
                                decoded.fields_size(),
                                "consumed byte count must equal decoded struct's fields_size()"
                            );
                        }
                        Err(e) => panic!("decode should succeed for valid encoded data: {e}"),
                    }
                });
        }

        #[test]
        fn supports_self() {
            bolero::check!()
                .with_arbitrary::<Fragment>()
                .for_each(|fragment| {
                    assert!(
                        fragment.supports(fragment.summary(), &CountLeadingZeroBytes),
                        "every fragment should support its own summary"
                    );
                });
        }

        #[test]
        fn shallower_never_supports_deeper() {
            #[derive(Debug)]
            struct DepthPair {
                shallow: Fragment,
                deep: Fragment,
            }

            impl<'a> arbitrary::Arbitrary<'a> for DepthPair {
                fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
                    let shallow: Fragment = u.arbitrary()?;
                    let deep: Fragment = u.arbitrary()?;
                    Ok(Self { shallow, deep })
                }
            }

            bolero::check!()
                .with_arbitrary::<DepthPair>()
                .for_each(|pair| {
                    let shallow_depth = pair.shallow.depth(&CountLeadingZeroBytes);
                    let deep_depth = pair.deep.depth(&CountLeadingZeroBytes);

                    if shallow_depth < deep_depth {
                        assert!(
                            !pair.shallow.supports(pair.deep.summary(), &CountLeadingZeroBytes),
                            "shallower fragment (depth {shallow_depth:?}) should never support deeper (depth {deep_depth:?})"
                        );
                    }
                });
        }

        #[test]
        fn supports_block_includes_head() {
            bolero::check!()
                .with_arbitrary::<Fragment>()
                .for_each(|fragment| {
                    assert!(
                        fragment.supports_block(fragment.head()),
                        "supports_block should always include the fragment's head"
                    );
                });
        }

        #[test]
        fn supports_block_includes_boundary() {
            bolero::check!()
                .with_arbitrary::<Fragment>()
                .for_each(|fragment| {
                    for boundary_commit in fragment.summary().boundary() {
                        assert!(
                            fragment.supports_block(*boundary_commit),
                            "supports_block should include all boundary commits"
                        );
                    }
                });
        }
    }
}
