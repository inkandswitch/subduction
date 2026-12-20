//! Generic conformance checks for [`Storage`] implementations.
//!
//! The [`Storage`] trait carries cross-method contracts that the type system
//! cannot enforce: most importantly that _a sedimentree exists exactly when
//! it has a record_, and that header loads describe the same records as full
//! loads. A backend
//! that breaks one compiles fine, and may even work in-tree, but silently
//! breaks direct trait consumers.
//!
//! Every backend's test suite should call these helpers so the contracts
//! cannot be missed:
//!
//! ```ignore
//! let commit: VerifiedMeta<LooseCommit> = /* seal one for a fresh tree */;
//! conformance::assert_save_creates_tree(&storage, id, vec![commit], vec![]).await;
//! ```

use alloc::{collections::BTreeMap, vec, vec::Vec};

use future_form::FutureForm;
use sedimentree_core::{
    collections::Set,
    crypto::digest::Digest,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_crypto::verified_meta::VerifiedMeta;

use super::traits::{Records, Storage};

/// Assert that a sedimentree exists exactly when it has a record, as seen
/// through both [`contains_sedimentree_id`](Storage::contains_sedimentree_id)
/// and [`load_all_sedimentree_ids`](Storage::load_all_sedimentree_ids).
///
/// Every record must target `id`, which must _not_ exist on `storage` yet
/// (the check is vacuous otherwise). With records, the save must create the
/// tree; with empty lists, it must be a no-op that leaves the tree absent.
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors).
pub async fn assert_save_creates_tree<Async, Store>(
    storage: &Store,
    id: SedimentreeId,
    commits: Vec<VerifiedMeta<LooseCommit>>,
    fragments: Vec<VerifiedMeta<Fragment>>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let expected = !commits.is_empty() || !fragments.is_empty();
    #[allow(clippy::expect_used)]
    {
        assert!(
            !storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "precondition: tree must not exist before the save (the check is vacuous otherwise)"
        );

        storage
            .save_records(id, Records::new(commits, fragments))
            .await
            .expect("save_records failed");

        assert_eq!(
            storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            expected,
            "contract violation: a sedimentree exists exactly when it has a record"
        );
        assert_eq!(
            storage
                .load_all_sedimentree_ids()
                .await
                .expect("load_all_sedimentree_ids failed")
                .contains(&id),
            expected,
            "contract violation: load_all_sedimentree_ids lists exactly the trees with a record"
        );
    }
}

/// Assert that a _failing_ [`Storage::save_records`] does not make the
/// sedimentree appear in the backend's observable view. A failed write that
/// leaves an empty tree behind misleads every consumer of
/// [`load_all_sedimentree_ids`](Storage::load_all_sedimentree_ids).
///
/// This checks the observable view (queried immediately, no reopen); see
/// [`save_records`](Storage::save_records) for the across-reopen caveat that
/// applies to layout-derived backends.
///
/// The caller must hand over a `storage` that has been _poisoned_ so the save
/// is guaranteed to fail (e.g. a roadblock file where the backend needs a
/// directory). Backends with no reachable failure path (e.g. a pure in-memory
/// store) have nothing to check here.
///
/// # Panics
///
/// Panics when the save unexpectedly succeeds, or when the failed save left
/// the tree visible.
pub async fn assert_failed_save_leaves_no_tree<Async, Store>(
    storage: &Store,
    id: SedimentreeId,
    commits: Vec<VerifiedMeta<LooseCommit>>,
    fragments: Vec<VerifiedMeta<Fragment>>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    #[allow(clippy::expect_used)]
    {
        assert!(
            !storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "precondition: tree must not exist before the failed save"
        );

        assert!(
            storage
                .save_records(id, Records::new(commits, fragments))
                .await
                .is_err(),
            "precondition: the save must fail (storage was not poisoned correctly)"
        );

        assert!(
            !storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: a failed save must not make the sedimentree appear"
        );
    }
}

/// Assert that [`load_all_record_headers`](Storage::load_all_record_headers)
/// resolves to the same records as
/// [`load_all_records`](Storage::load_all_records): the contract the
/// hydration path relies on.
///
/// Comparison is by _first-wins representative per causal id_: a
/// `BTreeMap<CommitId, Digest>` built by folding each load in its own return
/// order, keeping the first payload seen per id. This pins both the set of
/// ids (the keys) and, under Byzantine equivocation (several payloads sharing
/// one [`CommitId`]), the representative each load resolves to (the values).
/// A backend whose two loads ordered an equivocating id's payloads differently
/// would pick different representatives and diverge here, even though the raw
/// payload sets are identical.
///
/// `id`'s records must already be stored; mix inline and external (large)
/// blobs, including an equivocating id whose payloads straddle the inline
/// threshold, to exercise both blob paths.
///
/// # Panics
///
/// Panics when the header load disagrees with the full load (or errors).
pub async fn assert_headers_match_full_load<Async, Store>(storage: &Store, id: SedimentreeId)
where
    Async: FutureForm,
    Store: Storage<Async>,
{
    #[allow(clippy::expect_used)]
    {
        let (commits, fragments) = storage
            .load_all_records(id)
            .await
            .expect("load_all_records failed")
            .into_parts();
        let (commit_headers, fragment_headers) = storage
            .load_all_record_headers(id)
            .await
            .expect("load_all_record_headers failed")
            .into_parts();

        assert_eq!(
            representatives(commit_headers.iter()),
            representatives(commits.iter().map(VerifiedMeta::payload)),
            "load_all_record_headers must resolve to the same commit per id as load_all_records"
        );
        assert_eq!(
            fragment_representatives(fragment_headers.iter()),
            fragment_representatives(fragments.iter().map(VerifiedMeta::payload)),
            "load_all_record_headers must resolve to the same fragment per head as load_all_records"
        );
    }
}

/// Assert the by-id and delete contracts over records already stored in `id`:
///
/// - [`load_records`](Storage::load_records) returns exactly the requested ids
///   that exist, and ignores an id that does not;
/// - [`delete_sedimentree`](Storage::delete_sedimentree) removes every record,
///   so the tree no longer exists.
///
/// `id` must hold at least one commit or fragment, and `absent` must be an id
/// with no record in `id`.
///
/// # Panics
///
/// Panics when the implementation violates a contract (or errors).
pub async fn assert_records_by_id<Async, Store>(
    storage: &Store,
    id: SedimentreeId,
    absent: CommitId,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let (commit_ids, fragment_ids) = stored_heads(storage, id).await;
    assert!(
        !commit_ids.is_empty() || !fragment_ids.is_empty(),
        "precondition: the tree must hold at least one record"
    );
    assert!(
        !commit_ids.contains(&absent) && !fragment_ids.contains(&absent),
        "precondition: `absent` must not be stored"
    );

    let with_absent = |ids: &Set<CommitId>| {
        let mut ids = ids.clone();
        ids.insert(absent);
        ids
    };
    #[allow(clippy::expect_used)]
    let loaded = storage
        .load_records(id, with_absent(&commit_ids), with_absent(&fragment_ids))
        .await
        .expect("load_records failed");
    assert_eq!(
        loaded
            .commits()
            .iter()
            .map(|vm| vm.payload().head())
            .collect::<Set<_>>(),
        commit_ids,
        "load_records must return every requested commit that exists, and nothing else"
    );
    assert_eq!(
        loaded
            .fragments()
            .iter()
            .map(|vm| vm.payload().head())
            .collect::<Set<_>>(),
        fragment_ids,
        "load_records must return every requested fragment that exists, and nothing else"
    );

    assert_deletes(storage, id).await;
}

/// Assert that loads return the first payload stored for a head, and that
/// later payloads for that head, however many, never displace it.
///
/// `commits` and `fragments` must each share one head and have distinct
/// digests; `id` must not exist yet. Each record is saved in its own call,
/// in order (commits before fragments), then all of them again in one call
/// in reverse order. Every load must then return only `commits[0]` and
/// `fragments[0]`. Pass more than [`MAX_PAYLOADS_PER_HEAD`] records to check
/// that payloads beyond the cap are dropped without an error.
///
/// [`MAX_PAYLOADS_PER_HEAD`]: super::traits::MAX_PAYLOADS_PER_HEAD
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors), or the
/// preconditions don't hold.
pub async fn assert_first_payload_wins<Async, Store>(
    storage: &Store,
    id: SedimentreeId,
    commits: Vec<VerifiedMeta<LooseCommit>>,
    fragments: Vec<VerifiedMeta<Fragment>>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let commit_head = commits.first().map(|c| c.payload().head());
    let fragment_head = fragments.first().map(|f| f.payload().head());
    assert!(
        commits
            .iter()
            .all(|c| Some(c.payload().head()) == commit_head)
            && fragments
                .iter()
                .all(|f| Some(f.payload().head()) == fragment_head),
        "precondition: the commits, and the fragments, must each share one head"
    );
    let expected = (
        commits.first().map(VerifiedMeta::digest),
        fragments.first().map(VerifiedMeta::digest),
    );

    #[allow(clippy::expect_used)]
    {
        save_one_by_one_then_reversed(storage, id, &commits, &fragments).await;

        let digests = |records: Records| {
            let (commits, fragments) = records.into_parts();
            (
                commits.iter().map(VerifiedMeta::digest).collect::<Vec<_>>(),
                fragments
                    .iter()
                    .map(VerifiedMeta::digest)
                    .collect::<Vec<_>>(),
            )
        };
        let one = (
            expected.0.into_iter().collect::<Vec<_>>(),
            expected.1.into_iter().collect::<Vec<_>>(),
        );
        let by_head = storage
            .load_records(
                id,
                commit_head.into_iter().collect(),
                fragment_head.into_iter().collect(),
            )
            .await
            .expect("load_records failed");
        assert_eq!(
            digests(by_head),
            one,
            "contract violation: load_records must return only the first payload stored per head"
        );
        let all = storage
            .load_all_records(id)
            .await
            .expect("load_all_records failed");
        assert_eq!(
            digests(all),
            one,
            "contract violation: load_all_records must return only the first payload stored per head"
        );
        let (commit_headers, fragment_headers) = storage
            .load_all_record_headers(id)
            .await
            .expect("load_all_record_headers failed")
            .into_parts();
        assert_eq!(
            (
                commit_headers.iter().map(Digest::hash).collect::<Vec<_>>(),
                fragment_headers
                    .iter()
                    .map(Digest::hash)
                    .collect::<Vec<_>>(),
            ),
            one,
            "contract violation: load_all_record_headers must return only the first payload stored per head"
        );
    }
}

/// The save half of [`assert_first_payload_wins`]: each record in its own
/// call, commits before fragments, then all of them in one call in reverse.
async fn save_one_by_one_then_reversed<Async: FutureForm, Store: Storage<Async>>(
    storage: &Store,
    id: SedimentreeId,
    commits: &[VerifiedMeta<LooseCommit>],
    fragments: &[VerifiedMeta<Fragment>],
) {
    #[allow(clippy::expect_used)]
    {
        assert!(
            !storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "precondition: tree must not exist before the saves"
        );
        for commit in commits {
            storage
                .save_records(id, Records::new(vec![commit.clone()], Vec::new()))
                .await
                .expect("save_records failed");
        }
        for fragment in fragments {
            storage
                .save_records(id, Records::new(Vec::new(), vec![fragment.clone()]))
                .await
                .expect("save_records failed");
        }
        storage
            .save_records(
                id,
                Records::new(
                    commits.iter().rev().cloned().collect(),
                    fragments.iter().rev().cloned().collect(),
                ),
            )
            .await
            .expect("save_records failed");
    }
}

/// The delete half of [`assert_records_by_id`]: delete the whole tree.
async fn assert_deletes<Async: FutureForm, Store: Storage<Async>>(
    storage: &Store,
    id: SedimentreeId,
) {
    #[allow(clippy::expect_used)]
    {
        storage
            .delete_sedimentree(id)
            .await
            .expect("delete_sedimentree failed");
        assert!(
            storage
                .load_all_records(id)
                .await
                .expect("load_all_records failed")
                .is_empty(),
            "contract violation: delete_sedimentree must remove every record"
        );
        assert!(
            !storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: a deleted tree must no longer exist"
        );
        storage
            .delete_sedimentree(id)
            .await
            .expect("deleting a missing tree must be a no-op");
    }
}

/// The commit ids and fragment heads stored in `id`, from its headers.
async fn stored_heads<Async: FutureForm, Store: Storage<Async>>(
    storage: &Store,
    id: SedimentreeId,
) -> (Set<CommitId>, Set<CommitId>) {
    #[allow(clippy::expect_used)]
    let headers = storage
        .load_all_record_headers(id)
        .await
        .expect("load_all_record_headers failed");
    (
        headers.commits().iter().map(LooseCommit::head).collect(),
        headers.fragments().iter().map(Fragment::head).collect(),
    )
}

fn representatives<'a, I: Iterator<Item = &'a LooseCommit>>(
    commits: I,
) -> BTreeMap<CommitId, Digest<LooseCommit>> {
    let mut first = BTreeMap::new();
    for commit in commits {
        first
            .entry(commit.head())
            .or_insert_with(|| Digest::hash(commit));
    }
    first
}

fn fragment_representatives<'a, I: Iterator<Item = &'a Fragment>>(
    fragments: I,
) -> BTreeMap<CommitId, Digest<Fragment>> {
    let mut first = BTreeMap::new();
    for fragment in fragments {
        first
            .entry(fragment.head())
            .or_insert_with(|| Digest::hash(fragment));
    }
    first
}
