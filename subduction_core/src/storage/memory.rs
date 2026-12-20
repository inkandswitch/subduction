//! In-memory storage backend.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::hash::{Hash, Hasher};

use async_lock::{Mutex, RwLock};
use future_form::{FutureForm, Local, Sendable, future_form};
use sedimentree_core::{
    blob::{Blob, has_meta::HasBlobMeta},
    codec::{decode::DecodeFields, encode::EncodeFields, schema::Schema},
    collections::{Map, Set},
    crypto::digest::Digest,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use siphasher::sip::SipHasher24;
use subduction_crypto::{signed::Signed, verified_meta::VerifiedMeta};
use thiserror::Error;

use super::traits::{MAX_PAYLOADS_PER_HEAD, RecordHeaders, Records, Storage};

/// Number of lock shards for the commit and fragment stores.
///
/// Each [`SedimentreeId`] maps to one shard, so operations on distinct
/// documents (the common case — a node holds many sedimentrees) do not
/// contend. Per shard the lock is an [`RwLock`], so concurrent *reads* of the
/// same document (the sync hot path is read-dominated) proceed in parallel
/// while writes stay exclusive.
const STORAGE_SHARDS: usize = 256;

/// A `SedimentreeId`-sharded store: `STORAGE_SHARDS` independent
/// [`RwLock`]-guarded maps. Each inner map is keyed by `SedimentreeId` (a
/// single shard can hold several ids that hash to it), then by head; each
/// head keeps its distinct payloads, by content [`Digest`], in the order they
/// were stored.
type ShardMap<D, T> = Map<SedimentreeId, Map<CommitId, Vec<(D, Signed<T>, Blob)>>>;

#[derive(Debug)]
struct Sharded<D, T: Schema + EncodeFields + DecodeFields> {
    shards: Box<[RwLock<ShardMap<D, T>>]>,
}

impl<D: Ord + Hash, T: Schema + EncodeFields + DecodeFields> Sharded<D, T> {
    fn new() -> Self {
        Self {
            shards: (0..STORAGE_SHARDS)
                .map(|_| RwLock::new(Map::new()))
                .collect(),
        }
    }

    /// Select the shard for `id` via SipHash-2-4 + Lemire fast-range (matching
    /// [`ShardedMap`](crate::collections::sharded_map::ShardedMap)). A fixed
    /// zero key is fine: this store is in-memory and ephemeral, so no
    /// cross-process determinism is required.
    fn shard(&self, id: &SedimentreeId) -> &RwLock<ShardMap<D, T>> {
        let mut hasher = SipHasher24::new_with_keys(0, 0);
        id.hash(&mut hasher);
        let hash = hasher.finish();
        #[allow(clippy::cast_possible_truncation)]
        let idx = ((u128::from(hash) * (STORAGE_SHARDS as u128)) >> 64) as usize;
        #[allow(
            clippy::indexing_slicing,
            reason = "idx < STORAGE_SHARDS by construction"
        )]
        &self.shards[idx]
    }
}

/// An in-memory storage backend.
///
/// Both commits and fragments are content-addressed internally,
/// keyed by [`Digest<LooseCommit>`] and [`Digest<Fragment>`] respectively.
/// Saving the same content twice is a no-op (CAS semantics).
///
/// Each entry caches the causal identity ([`CommitId`]) alongside the
/// signed payload and blob, so lookup/delete by identity is a simple
/// field comparison without re-decoding.
///
/// The commit and fragment stores are [`SedimentreeId`]-sharded behind
/// per-shard [`RwLock`]s so concurrent syncs of different documents don't
/// contend and concurrent reads of the same document run in parallel. Loads
/// snapshot the raw stored entries under the lock and decode *after* releasing
/// it, keeping the critical section short.
#[derive(Debug, Clone)]
pub struct MemoryStorage {
    ids: Arc<Mutex<Set<SedimentreeId>>>,
    commits: Arc<Sharded<Digest<LooseCommit>, LooseCommit>>,
    fragments: Arc<Sharded<Digest<Fragment>, Fragment>>,
    #[cfg(test)]
    commit_settlement: Arc<spin::Mutex<Option<TestGate>>>,
    #[cfg(test)]
    scan_settlement: Arc<spin::Mutex<Option<TestGate>>>,
}
#[cfg(test)]
type TestGate = (
    async_channel::Sender<()>,
    async_channel::Receiver<Result<(), MemoryStorageError>>,
);

#[cfg(test)]
type TestControl = (
    async_channel::Receiver<()>,
    async_channel::Sender<Result<(), MemoryStorageError>>,
);

impl Default for MemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStorage {
    /// Create a new in-memory storage backend.
    #[must_use]
    pub fn new() -> Self {
        tracing::debug!("creating new in-memory storage");
        Self {
            ids: Arc::new(Mutex::new(Set::new())),
            commits: Arc::new(Sharded::new()),
            fragments: Arc::new(Sharded::new()),
            #[cfg(test)]
            commit_settlement: Arc::new(spin::Mutex::new(None)),
            #[cfg(test)]
            scan_settlement: Arc::new(spin::Mutex::new(None)),
        }
    }
}

#[cfg(test)]
impl MemoryStorage {
    // Test the real capability/runner boundary without a second storage wrapper.
    pub(crate) fn gate_next_commit(&self) -> TestControl {
        Self::prepare_test_gate(&self.commit_settlement)
    }
    pub(crate) fn gate_next_scan(&self) -> TestControl {
        Self::prepare_test_gate(&self.scan_settlement)
    }
    fn prepare_test_gate(slot: &spin::Mutex<Option<TestGate>>) -> TestControl {
        let (started, receiver) = async_channel::bounded(1);
        let (release, released) = async_channel::bounded(1);
        *slot.lock() = Some((started, released));
        (receiver, release)
    }
    async fn settle_test_gate(
        slot: &spin::Mutex<Option<TestGate>>,
    ) -> Result<(), MemoryStorageError> {
        let gate = slot.lock().take();
        if let Some((started, released)) = gate {
            let _ = started.try_send(());
            if let Ok(result) = released.recv().await {
                return result;
            }
        }
        Ok(())
    }
}

/// Failed to decode payload from stored data.
#[derive(Debug, Clone, Copy, Error)]
#[error(transparent)]
pub struct MemoryStorageError(#[from] sedimentree_core::codec::error::DecodeError);

#[future_form(Sendable, Local)]
impl<Async: FutureForm> Storage<Async> for MemoryStorage {
    type Error = MemoryStorageError;

    fn save_records(
        &self,
        sedimentree_id: SedimentreeId,
        records: Records,
    ) -> Async::Future<'_, Result<(), Self::Error>> {
        Async::from_future(async move {
            if records.is_empty() {
                return Ok(());
            }
            let (commits, fragments) = records.into_parts();
            tracing::trace!(
                ?sedimentree_id,
                num_commits = commits.len(),
                num_fragments = fragments.len(),
                "MemoryStorage::save_records"
            );

            let has_commits = !commits.is_empty();
            self.commits.insert_all(sedimentree_id, commits).await;
            self.fragments.insert_all(sedimentree_id, fragments).await;
            // The tree exists once it has a record.
            self.ids.lock().await.insert(sedimentree_id);
            #[cfg(test)]
            if has_commits {
                Self::settle_test_gate(&self.commit_settlement).await?;
            }
            #[cfg(not(test))]
            let _ = has_commits;
            Ok(())
        })
    }

    fn load_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<Records, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(
                ?sedimentree_id,
                num_commits = commits.len(),
                num_fragments = fragments.len(),
                "MemoryStorage::load_records"
            );
            Ok(Records::new(
                self.commits.load(sedimentree_id, Some(&commits)).await?,
                self.fragments
                    .load(sedimentree_id, Some(&fragments))
                    .await?,
            ))
        })
    }

    fn load_all_records(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<Records, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "MemoryStorage::load_all_records");
            let commits = self.commits.load(sedimentree_id, None).await?;
            #[cfg(test)]
            Self::settle_test_gate(&self.scan_settlement).await?;
            Ok(Records::new(
                commits,
                self.fragments.load(sedimentree_id, None).await?,
            ))
        })
    }

    fn load_all_record_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<RecordHeaders, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "MemoryStorage::load_all_record_headers");
            Ok(RecordHeaders::new(
                self.commits.load_headers(sedimentree_id).await?,
                self.fragments.load_headers(sedimentree_id).await?,
            ))
        })
    }

    fn delete_sedimentree(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "MemoryStorage::delete_sedimentree");
            self.commits.remove(sedimentree_id).await;
            self.fragments.remove(sedimentree_id).await;
            self.ids.lock().await.remove(&sedimentree_id);
            Ok(())
        })
    }

    fn load_all_sedimentree_ids(
        &self,
    ) -> Async::Future<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!("MemoryStorage::load_all_sedimentree_ids");
            Ok(self.ids.lock().await.iter().copied().collect())
        })
    }

    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<bool, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "MemoryStorage::contains_sedimentree_id");
            Ok(self.ids.lock().await.contains(&sedimentree_id))
        })
    }
}

impl<T: Schema + EncodeFields + DecodeFields + HasBlobMeta + Headed> Sharded<Digest<T>, T> {
    /// Store each new payload after any already stored for its head, up to
    /// [`MAX_PAYLOADS_PER_HEAD`]; a payload already stored is a no-op.
    async fn insert_all(&self, sedimentree_id: SedimentreeId, records: Vec<VerifiedMeta<T>>) {
        if records.is_empty() {
            return;
        }
        // Lock the shard once for the whole batch, not per record.
        let mut shard = self.shard(&sedimentree_id).write().await;
        let tree = shard.entry(sedimentree_id).or_default();
        for verified in records {
            let digest = verified.digest();
            let payloads = tree.entry(verified.payload().head()).or_default();
            if payloads.len() >= MAX_PAYLOADS_PER_HEAD
                || payloads.iter().any(|(stored, _, _)| *stored == digest)
            {
                continue;
            }
            let (signed, _payload, blob) = verified.into_full_parts();
            payloads.push((digest, signed, blob));
        }
    }

    /// Load records, all of them or only those whose head is in `heads`.
    ///
    /// Snapshots the raw entries under the read lock, then decodes after
    /// releasing it, so decoding never serializes other readers.
    async fn load(
        &self,
        sedimentree_id: SedimentreeId,
        heads: Option<&Set<CommitId>>,
    ) -> Result<Vec<VerifiedMeta<T>>, MemoryStorageError> {
        if heads.is_some_and(Set::is_empty) {
            return Ok(Vec::new());
        }
        let raw: Vec<(Signed<T>, Blob)> = {
            let shard = self.shard(&sedimentree_id).read().await;
            shard.get(&sedimentree_id).map_or_else(Vec::new, |tree| {
                tree.iter()
                    .filter(|(head, _)| heads.is_none_or(|heads| heads.contains(head)))
                    .filter_map(|(_, payloads)| payloads.first())
                    .map(|(_, signed, blob)| (signed.clone(), blob.clone()))
                    .collect()
            })
        };
        raw.into_iter()
            .map(|(signed, blob)| VerifiedMeta::try_from_trusted(signed, blob))
            .collect::<Result<Vec<_>, _>>()
            .map_err(MemoryStorageError::from)
    }

    /// Load every header: clone only the signed bytes under the read lock,
    /// never the (potentially large) blobs, then decode after releasing it.
    async fn load_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Result<Vec<T>, MemoryStorageError> {
        let signed: Vec<Signed<T>> = {
            let shard = self.shard(&sedimentree_id).read().await;
            shard.get(&sedimentree_id).map_or_else(Vec::new, |tree| {
                tree.values()
                    .filter_map(|payloads| payloads.first())
                    .map(|(_, signed, _)| signed.clone())
                    .collect()
            })
        };
        signed
            .iter()
            .map(Signed::try_decode_trusted_payload)
            .collect::<Result<Vec<_>, _>>()
            .map_err(MemoryStorageError::from)
    }

    /// Delete every record of a sedimentree.
    async fn remove(&self, sedimentree_id: SedimentreeId) {
        self.shard(&sedimentree_id)
            .write()
            .await
            .remove(&sedimentree_id);
    }
}

/// A record's causal identity: a commit's id, or a fragment's head.
trait Headed {
    fn head(&self) -> CommitId;
}

impl Headed for LooseCommit {
    fn head(&self) -> CommitId {
        LooseCommit::head(self)
    }
}

impl Headed for Fragment {
    fn head(&self) -> CommitId {
        Fragment::head(self)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn sid(n: u8) -> SedimentreeId {
        SedimentreeId::new([n; 32])
    }

    /// `contains_sedimentree_id` tracks whether a tree has records: false
    /// before, still false after an empty `save_records`, true after a
    /// record, false again after `delete_sedimentree`, and always agrees with
    /// `load_all_sedimentree_ids` membership.
    #[tokio::test]
    async fn contains_tracks_records_and_agrees_with_load_all() {
        use alloc::{collections::BTreeSet, vec};

        use sedimentree_core::blob::{Blob, verified::VerifiedBlobMeta};
        use subduction_crypto::signer::memory::MemorySigner;

        let store = MemoryStorage::new();
        let id = sid(7);
        let other = sid(8);

        // Absent before any record.
        assert!(
            !Storage::<Sendable>::contains_sedimentree_id(&store, id)
                .await
                .expect("infallible"),
            "an id with no records must not be contained"
        );

        Storage::<Sendable>::save_records(&store, id, Records::default())
            .await
            .expect("save");
        assert!(
            !Storage::<Sendable>::contains_sedimentree_id(&store, id)
                .await
                .expect("infallible"),
            "an empty save must not create a tree"
        );

        let commit = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
            &MemorySigner::from_bytes(&[42u8; 32]),
            (id, CommitId::new([1; 32]), BTreeSet::new()),
            VerifiedBlobMeta::new(Blob::new(vec![1, 2, 3])),
        )
        .await
        .expect("valid metadata");
        Storage::<Sendable>::save_records(&store, id, Records::new(vec![commit], Vec::new()))
            .await
            .expect("save");
        assert!(
            Storage::<Sendable>::contains_sedimentree_id(&store, id)
                .await
                .expect("infallible"),
            "a tree with a record must be contained"
        );
        assert!(
            !Storage::<Sendable>::contains_sedimentree_id(&store, other)
                .await
                .expect("infallible"),
            "a different id with no records must not be contained"
        );

        // Agreement with the enumerating API.
        let all = Storage::<Sendable>::load_all_sedimentree_ids(&store)
            .await
            .expect("load all");
        assert!(all.contains(&id));
        assert!(!all.contains(&other));

        // Absent again after deletion.
        Storage::<Sendable>::delete_sedimentree(&store, id)
            .await
            .expect("delete");
        assert!(
            !Storage::<Sendable>::contains_sedimentree_id(&store, id)
                .await
                .expect("infallible"),
            "deleted id must no longer be contained"
        );
    }

    /// Cross-backend `Storage` contract: a sedimentree exists exactly when it
    /// has a record (see `storage::conformance`).
    #[cfg(feature = "test_utils")]
    #[tokio::test]
    async fn saved_trees_exist_conformance() {
        use alloc::{collections::BTreeSet, vec};

        use sedimentree_core::blob::{Blob, verified::VerifiedBlobMeta};
        use subduction_crypto::signer::memory::MemorySigner;

        use crate::storage::conformance;

        let signer = MemorySigner::from_bytes(&[42u8; 32]);
        let store = MemoryStorage::new();

        let commit = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
            &signer,
            (sid(0x21), CommitId::new([1; 32]), BTreeSet::new()),
            VerifiedBlobMeta::new(Blob::new(vec![1, 2, 3])),
        )
        .await
        .expect("valid metadata");
        conformance::assert_save_creates_tree::<Sendable, _>(
            &store,
            sid(0x21),
            vec![commit],
            Vec::new(),
        )
        .await;

        let fragment = VerifiedMeta::<Fragment>::seal::<Sendable, _>(
            &signer,
            (
                sid(0x22),
                CommitId::new([2; 32]),
                BTreeSet::from([CommitId::new([3; 32])]),
                vec![CommitId::new([4; 32])],
            ),
            VerifiedBlobMeta::new(Blob::new(vec![4, 5, 6])),
        )
        .await
        .expect("valid metadata");
        conformance::assert_save_creates_tree::<Sendable, _>(
            &store,
            sid(0x22),
            Vec::new(),
            vec![fragment],
        )
        .await;

        let batch_commit = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
            &signer,
            (sid(0x23), CommitId::new([5; 32]), BTreeSet::new()),
            VerifiedBlobMeta::new(Blob::new(vec![7, 8, 9])),
        )
        .await
        .expect("valid metadata");
        conformance::assert_save_creates_tree::<Sendable, _>(
            &store,
            sid(0x23),
            vec![batch_commit],
            Vec::new(),
        )
        .await;

        conformance::assert_save_creates_tree::<Sendable, _>(
            &store,
            sid(0x25),
            Vec::new(),
            Vec::new(),
        )
        .await;
    }

    /// Header loads describe the same records as full loads, and the by-id
    /// load and delete contracts hold.
    #[cfg(feature = "test_utils")]
    #[tokio::test]
    async fn records_conformance() {
        use alloc::{collections::BTreeSet, vec};

        use sedimentree_core::blob::{Blob, verified::VerifiedBlobMeta};
        use subduction_crypto::signer::memory::MemorySigner;

        use crate::storage::conformance;

        let signer = MemorySigner::from_bytes(&[42u8; 32]);
        let store = MemoryStorage::new();
        let id = sid(0x24);

        for i in 0..4u8 {
            let commit = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
                &signer,
                (id, CommitId::new([i; 32]), BTreeSet::new()),
                VerifiedBlobMeta::new(Blob::new(vec![i; 64])),
            )
            .await
            .expect("valid metadata");
            Storage::<Sendable>::save_records(&store, id, Records::new(vec![commit], Vec::new()))
                .await
                .expect("save commit");
        }
        let fragment = VerifiedMeta::<Fragment>::seal::<Sendable, _>(
            &signer,
            (
                id,
                CommitId::new([0xAA; 32]),
                BTreeSet::from([CommitId::new([0xBB; 32])]),
                vec![CommitId::new([0xCC; 32])],
            ),
            VerifiedBlobMeta::new(Blob::new(vec![9; 128])),
        )
        .await
        .expect("valid metadata");
        Storage::<Sendable>::save_records(&store, id, Records::new(Vec::new(), vec![fragment]))
            .await
            .expect("save fragment");

        conformance::assert_headers_match_full_load::<Sendable, _>(&store, id).await;
        conformance::assert_records_by_id::<Sendable, _>(&store, id, CommitId::new([0xEE; 32]))
            .await;
    }

    /// Loads return the first payload stored for a head; later payloads,
    /// past the cap too, never displace it, and the cap bounds what is kept.
    #[cfg(feature = "test_utils")]
    #[tokio::test]
    async fn first_payload_wins_and_the_cap_holds() {
        use alloc::{collections::BTreeSet, vec};

        use sedimentree_core::blob::{Blob, verified::VerifiedBlobMeta};
        use subduction_crypto::signer::memory::MemorySigner;

        use crate::storage::{conformance, traits::MAX_PAYLOADS_PER_HEAD};

        let signer = MemorySigner::from_bytes(&[42u8; 32]);
        let store = MemoryStorage::new();
        let id = sid(0x25);
        let head = CommitId::new([0x11; 32]);
        let variants = u8::try_from(MAX_PAYLOADS_PER_HEAD + 2).expect("small cap");

        let mut commits = Vec::new();
        let mut fragments = Vec::new();
        for n in 0..variants {
            commits.push(
                VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
                    &signer,
                    (id, head, BTreeSet::new()),
                    VerifiedBlobMeta::new(Blob::new(vec![n; 8])),
                )
                .await
                .expect("valid metadata"),
            );
            fragments.push(
                VerifiedMeta::<Fragment>::seal::<Sendable, _>(
                    &signer,
                    (
                        id,
                        head,
                        BTreeSet::from([CommitId::new([0x22; 32])]),
                        Vec::new(),
                    ),
                    VerifiedBlobMeta::new(Blob::new(vec![n; 16])),
                )
                .await
                .expect("valid metadata"),
            );
        }
        // Store a payload that sorts late first, so "first" can't be "lowest".
        commits.sort_by_key(|c| core::cmp::Reverse(c.digest()));
        fragments.sort_by_key(|f| core::cmp::Reverse(f.digest()));

        conformance::assert_first_payload_wins::<Sendable, _>(&store, id, commits, fragments).await;

        let commits = store.commits.shard(&id).read().await;
        let fragments = store.fragments.shard(&id).read().await;
        for kept in [
            commits.get(&id).and_then(|t| t.get(&head)).map(Vec::len),
            fragments.get(&id).and_then(|t| t.get(&head)).map(Vec::len),
        ] {
            assert_eq!(kept, Some(MAX_PAYLOADS_PER_HEAD));
        }
    }

    /// Property tests for the `SedimentreeId`-sharded commit/fragment stores.
    ///
    /// These exercise shard selection (`Sharded::shard`), the
    /// decode-outside-lock load path, and the single-lock `save_records`. The
    /// properties hold *regardless of how ids distribute across shards*, which
    /// is exactly the invariant a shard-keying or hashing bug would break.
    #[cfg(feature = "bolero")]
    mod proptests {
        use alloc::{
            collections::{BTreeMap, BTreeSet},
            vec,
        };

        use sedimentree_core::{blob::BlobMeta, collections::Set};
        use subduction_crypto::signer::memory::MemorySigner;

        use super::*;

        /// One commit to store, generated from arbitrary bytes. `id_seed`
        /// selects the document (and thus, via hashing, the shard); `data_seed`
        /// makes the commit content — and therefore its content-addressed digest
        /// and `CommitId` — distinct.
        #[derive(Debug, Clone, arbitrary::Arbitrary)]
        struct CommitSpec {
            id_seed: u16,
            data_seed: u16,
        }

        fn sed_id_from(seed: u16) -> SedimentreeId {
            let mut bytes = [0u8; 32];
            bytes[..2].copy_from_slice(&seed.to_le_bytes());
            SedimentreeId::new(bytes)
        }

        /// Build a verified commit whose identity is a function of `data_seed`
        /// alone, so two specs with the same `data_seed` produce byte-identical
        /// commits (exercising content-addressed deduplication).
        async fn make_commit(
            signer: &MemorySigner,
            sed_id: SedimentreeId,
            data_seed: u16,
        ) -> VerifiedMeta<LooseCommit> {
            let blob = Blob::new(data_seed.to_le_bytes().to_vec());
            let blob_meta = BlobMeta::new(&blob);
            let mut head_bytes = [0u8; 32];
            head_bytes[..2].copy_from_slice(&data_seed.to_le_bytes());
            let head = CommitId::new(head_bytes);
            let commit =
                LooseCommit::new(sed_id, head, BTreeSet::new(), blob_meta).expect("valid metadata");
            let sealed = Signed::seal::<Sendable, _>(signer, commit).await;
            let verified = sealed
                .into_signed()
                .try_verify()
                .expect("freshly sealed commit verifies");
            VerifiedMeta::new(verified, blob).expect("blob matches commit meta")
        }

        /// The set of commit identities currently stored under `sed_id`.
        async fn loaded_ids(store: &MemoryStorage, sed_id: SedimentreeId) -> Set<CommitId> {
            Storage::<Sendable>::load_all_records(store, sed_id)
                .await
                .expect("load")
                .commits()
                .iter()
                .map(|v| v.payload().head())
                .collect()
        }

        fn runtime() -> tokio::runtime::Runtime {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("current-thread runtime")
        }

        /// Roundtrip + grouping: after saving a batch of commits one-by-one,
        /// loading each document returns exactly the commits stored under it —
        /// no loss, no leakage between documents that hash to the same or
        /// different shards.
        #[test]
        fn prop_save_load_roundtrip_groups_by_document() {
            let rt = runtime();
            let signer = MemorySigner::from_bytes(&[7u8; 32]);

            bolero::check!()
                .with_arbitrary::<vec::Vec<CommitSpec>>()
                .for_each(|specs| {
                    rt.block_on(async {
                        let store = MemoryStorage::new();

                        // Expected: per-document set of commit identities. A
                        // document accumulates the distinct `data_seed`s saved
                        // under it (content-addressing dedups equal commits).
                        let mut expected: BTreeMap<SedimentreeId, Set<CommitId>> = BTreeMap::new();
                        for spec in specs {
                            let sed_id = sed_id_from(spec.id_seed);
                            let commit = make_commit(&signer, sed_id, spec.data_seed).await;
                            let head = commit.payload().head();
                            Storage::<Sendable>::save_records(
                                &store,
                                sed_id,
                                Records::new(vec![commit], Vec::new()),
                            )
                            .await
                            .expect("save");
                            expected.entry(sed_id).or_default().insert(head);
                        }

                        for (sed_id, want) in &expected {
                            assert_eq!(
                                &loaded_ids(&store, *sed_id).await,
                                want,
                                "loaded commits for {sed_id:?} must equal what was stored"
                            );
                        }
                    });
                });
        }

        /// Cross-document isolation: a commit stored under document A is never
        /// visible under a distinct document B, even when A and B land in the
        /// same shard.
        #[test]
        fn prop_documents_are_isolated() {
            let rt = runtime();
            let signer = MemorySigner::from_bytes(&[9u8; 32]);

            bolero::check!()
                .with_arbitrary::<(u16, u16, u16)>()
                .for_each(|(a_seed, b_seed, data_seed)| {
                    if a_seed == b_seed {
                        return;
                    }

                    rt.block_on(async {
                        let store = MemoryStorage::new();
                        let a = sed_id_from(*a_seed);
                        let b = sed_id_from(*b_seed);

                        let commit = make_commit(&signer, a, *data_seed).await;
                        Storage::<Sendable>::save_records(
                            &store,
                            a,
                            Records::new(vec![commit], Vec::new()),
                        )
                        .await
                        .expect("save");

                        assert!(
                            loaded_ids(&store, b).await.is_empty(),
                            "document {b:?} must not see commits saved under {a:?}"
                        );
                    });
                });
        }

        /// Oracle: one `save_records` call and a sequence of one-commit calls
        /// produce the same observable per-document load state. This pins the
        /// single-lock batch path to the per-record path.
        #[test]
        fn prop_save_batch_matches_sequential_saves() {
            let rt = runtime();
            let signer = MemorySigner::from_bytes(&[11u8; 32]);

            bolero::check!()
                .with_arbitrary::<(u16, vec::Vec<u16>)>()
                .for_each(|(id_seed, data_seeds)| {
                    rt.block_on(async {
                        let sed_id = sed_id_from(*id_seed);

                        let sequential = MemoryStorage::new();
                        for &data_seed in data_seeds {
                            let commit = make_commit(&signer, sed_id, data_seed).await;
                            Storage::<Sendable>::save_records(
                                &sequential,
                                sed_id,
                                Records::new(vec![commit], Vec::new()),
                            )
                            .await
                            .expect("save");
                        }

                        let batched = MemoryStorage::new();
                        let mut commits = vec::Vec::new();
                        for &data_seed in data_seeds {
                            commits.push(make_commit(&signer, sed_id, data_seed).await);
                        }
                        Storage::<Sendable>::save_records(
                            &batched,
                            sed_id,
                            Records::new(commits, vec::Vec::new()),
                        )
                        .await
                        .expect("batch");

                        assert_eq!(
                            loaded_ids(&sequential, sed_id).await,
                            loaded_ids(&batched, sed_id).await,
                            "one save_records must agree with sequential saves for {sed_id:?}"
                        );
                    });
                });
        }

        /// CAS idempotence: saving the same content-addressed commit twice
        /// leaves exactly one entry.
        #[test]
        fn prop_duplicate_save_is_idempotent() {
            let rt = runtime();
            let signer = MemorySigner::from_bytes(&[13u8; 32]);

            bolero::check!()
                .with_arbitrary::<(u16, u16)>()
                .for_each(|(id_seed, data_seed)| {
                    rt.block_on(async {
                        let store = MemoryStorage::new();
                        let sed_id = sed_id_from(*id_seed);

                        for _ in 0..2 {
                            let commit = make_commit(&signer, sed_id, *data_seed).await;
                            Storage::<Sendable>::save_records(
                                &store,
                                sed_id,
                                Records::new(vec![commit], Vec::new()),
                            )
                            .await
                            .expect("save");
                        }

                        assert_eq!(
                            loaded_ids(&store, sed_id).await.len(),
                            1,
                            "saving identical commit twice must not duplicate"
                        );
                    });
                });
        }
    }
}
