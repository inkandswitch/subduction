//! Generic conformance checks for [`Storage`] implementations.
//!
//! The [`Storage`] trait carries cross-method contracts that the type system
//! cannot enforce: most importantly that _saving registers the sedimentree_,
//! and that header loads describe the same records as full loads. A backend
//! that breaks one compiles fine, and may even work in-tree, but silently
//! breaks direct trait consumers.
//!
//! Every backend's test suite should call these helpers so the contracts
//! cannot be missed:
//!
//! ```ignore
//! let commit: VerifiedMeta<LooseCommit> = /* seal one for a fresh tree */;
//! conformance::assert_save_registers_tree_id(&storage, id, vec![commit], vec![]).await;
//! ```

use alloc::{collections::BTreeMap, vec::Vec};

use future_form::FutureForm;
use sedimentree_core::{
    collections::Set,
    crypto::digest::Digest,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_crypto::verified_meta::VerifiedMeta;

use super::traits::Storage;

/// Assert that [`Storage::save_records`] registers the sedimentree, visible
/// through both [`contains_sedimentree_id`](Storage::contains_sedimentree_id)
/// and [`load_all_sedimentree_ids`](Storage::load_all_sedimentree_ids).
///
/// Every record must target `id`, which must _not_ be registered on `storage`
/// yet (the check is vacuous otherwise). Empty lists are allowed: the
/// contract requires an empty save to register the tree too.
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors).
pub async fn assert_save_registers_tree_id<Async, Store>(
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
            "precondition: tree must be unregistered before the save (the check is vacuous otherwise)"
        );

        storage
            .save_records(id, commits, fragments)
            .await
            .expect("save_records failed");

        assert!(
            storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: save_records must register the sedimentree id"
        );
        assert!(
            storage
                .load_all_sedimentree_ids()
                .await
                .expect("load_all_sedimentree_ids failed")
                .contains(&id),
            "contract violation: a saved tree's id must appear in load_all_sedimentree_ids"
        );
    }
}

/// Assert that a _failing_ [`Storage::save_records`] does not register the
/// sedimentree in the backend's observable view: the negative half of the
/// registration contract. A failed write that leaves a registered-but-empty
/// tree behind misleads every consumer of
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
/// Panics when the save unexpectedly succeeds, or when the failed save leaked
/// a registration.
pub async fn assert_failed_save_does_not_register_tree_id<Async, Store>(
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
            "precondition: tree must be unregistered before the failed save"
        );

        assert!(
            storage.save_records(id, commits, fragments).await.is_err(),
            "precondition: the save must fail (storage was not poisoned correctly)"
        );

        assert!(
            !storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: a failed save must not register the sedimentree id"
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
/// - [`delete_records`](Storage::delete_records) removes exactly the requested
///   ids and leaves the tree registered;
/// - [`delete_sedimentree`](Storage::delete_sedimentree) removes every record
///   and the registration.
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

    assert_deletes(storage, id, absent, commit_ids, fragment_ids).await;
}

/// The delete half of [`assert_records_by_id`]: delete one commit, one
/// fragment and `absent`, then the whole tree.
async fn assert_deletes<Async: FutureForm, Store: Storage<Async>>(
    storage: &Store,
    id: SedimentreeId,
    absent: CommitId,
    mut commit_ids: Set<CommitId>,
    mut fragment_ids: Set<CommitId>,
) {
    let first_commit = commit_ids.iter().next().copied();
    let first_fragment = fragment_ids.iter().next().copied();
    if let Some(head) = first_commit {
        commit_ids.remove(&head);
    }
    if let Some(head) = first_fragment {
        fragment_ids.remove(&head);
    }

    #[allow(clippy::expect_used)]
    {
        storage
            .delete_records(
                id,
                first_commit.into_iter().chain([absent]).collect(),
                first_fragment.into_iter().collect(),
            )
            .await
            .expect("delete_records failed");
        assert_eq!(
            stored_heads(storage, id).await,
            (commit_ids, fragment_ids),
            "delete_records must remove exactly the requested records"
        );
        assert!(
            storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: delete_records must leave the tree registered"
        );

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
            "contract violation: delete_sedimentree must remove the registration"
        );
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
