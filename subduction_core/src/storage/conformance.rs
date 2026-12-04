//! Generic conformance checks for [`Storage`] implementations.
//!
//! The [`Storage`] trait carries cross-method contracts that the type
//! system cannot enforce — most importantly that *persisting any item
//! registers its sedimentree id*. A backend that forgets this compiles
//! fine and works in-tree (the core write paths call
//! [`save_sedimentree_id`](Storage::save_sedimentree_id) explicitly) but
//! silently breaks direct trait consumers.
//!
//! Every backend's test suite should call these helpers so the contract
//! cannot be missed:
//!
//! ```ignore
//! let commit: VerifiedMeta<LooseCommit> = /* seal one for a fresh tree */;
//! conformance::assert_commit_save_registers_tree_id(&storage, commit).await;
//! ```

use alloc::{collections::BTreeMap, vec::Vec};

use future_form::FutureForm;
use sedimentree_core::{
    crypto::digest::Digest,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_crypto::verified_meta::VerifiedMeta;

use super::traits::Storage;

/// Assert that [`Storage::save_loose_commit`] registers the commit's
/// sedimentree id (visible via both
/// [`contains_sedimentree_id`](Storage::contains_sedimentree_id) and
/// [`load_all_sedimentree_ids`](Storage::load_all_sedimentree_ids)).
///
/// `commit` should target a tree id that has **not** been registered on
/// `storage` yet, otherwise the check is vacuous.
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors).
pub async fn assert_commit_save_registers_tree_id<Async, Store>(
    storage: &Store,
    commit: VerifiedMeta<LooseCommit>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let id = commit.payload().sedimentree_id();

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
            .save_loose_commit(id, commit)
            .await
            .expect("save_loose_commit failed");

        assert!(
            storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: save_loose_commit must register the sedimentree id"
        );
        assert!(
            storage
                .load_all_sedimentree_ids()
                .await
                .expect("load_all_sedimentree_ids failed")
                .contains(&id),
            "contract violation: a saved commit's tree id must appear in load_all_sedimentree_ids"
        );
    }
}

/// Assert that [`Storage::save_fragment`] registers the fragment's
/// sedimentree id — the fragment-side twin of
/// [`assert_commit_save_registers_tree_id`].
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors).
pub async fn assert_fragment_save_registers_tree_id<Async, Store>(
    storage: &Store,
    fragment: VerifiedMeta<Fragment>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let id = fragment.payload().sedimentree_id();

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
            .save_fragment(id, fragment)
            .await
            .expect("save_fragment failed");

        assert!(
            storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: save_fragment must register the sedimentree id"
        );
        assert!(
            storage
                .load_all_sedimentree_ids()
                .await
                .expect("load_all_sedimentree_ids failed")
                .contains(&id),
            "contract violation: a saved fragment's tree id must appear in load_all_sedimentree_ids"
        );
    }
}

/// Assert that saving a fragment drops the stored fragment it takes the
/// place of (see [`Fragment::supersedes`]), through both
/// [`Storage::save_fragment`] and [`Storage::save_batch`], leaving exactly
/// the saved one under that head on every read path.
///
/// `deep` must supersede both `shallow` and `shallower`, and all three must
/// belong to one tree.
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors).
pub async fn assert_deeper_fragment_replaces_shallower<Async, Store>(
    storage: &Store,
    shallower: VerifiedMeta<Fragment>,
    shallow: VerifiedMeta<Fragment>,
    deep: VerifiedMeta<Fragment>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let id = deep.payload().sedimentree_id();
    let head = deep.payload().head();
    assert!(
        deep.payload().supersedes(shallow.payload())
            && deep.payload().supersedes(shallower.payload()),
        "precondition: `deep` must supersede the other two"
    );

    #[allow(clippy::expect_used)]
    for (via_batch, held) in [(false, shallow), (true, shallower)] {
        storage
            .delete_fragment(id, head)
            .await
            .expect("delete_fragment failed");
        storage
            .save_fragment(id, held)
            .await
            .expect("save_fragment failed");
        if via_batch {
            storage
                .save_batch(id, Vec::new(), alloc::vec![deep.clone()])
                .await
                .expect("save_batch failed");
        } else {
            storage
                .save_fragment(id, deep.clone())
                .await
                .expect("save_fragment failed");
        }

        let full: Vec<Fragment> = storage
            .load_fragments(id)
            .await
            .expect("load_fragments failed")
            .into_iter()
            .map(|verified| verified.payload().clone())
            .collect();
        assert_eq!(
            full,
            [deep.payload().clone()],
            "contract violation: the superseded fragment must be gone (via_batch = {via_batch})"
        );
        assert_eq!(
            storage
                .load_fragment_metas(id)
                .await
                .expect("load_fragment_metas failed"),
            [deep.payload().clone()],
        );
        assert_eq!(
            storage
                .load_fragment(id, head)
                .await
                .expect("load_fragment failed")
                .map(|verified| verified.payload().clone()),
            Some(deep.payload().clone()),
        );
    }
}

/// Assert that [`Storage::load_fragment`] returns the fragment a tree keeps
/// when a shallower one sits under the same head, as in a store written
/// before saves replaced records, or after an interrupted save.
///
/// For backends that can hold more than one record under a head. `deep`
/// must supersede `shallow`.
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors).
pub async fn assert_load_fragment_prefers_the_deeper<Async, Store>(
    storage: &Store,
    shallow: VerifiedMeta<Fragment>,
    deep: VerifiedMeta<Fragment>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let id = deep.payload().sedimentree_id();
    let head = deep.payload().head();
    assert!(deep.payload().supersedes(shallow.payload()));

    #[allow(clippy::expect_used)]
    {
        storage
            .delete_fragment(id, head)
            .await
            .expect("delete_fragment failed");
        // Saved in this order nothing is replaced: both stay.
        storage
            .save_fragment(id, deep.clone())
            .await
            .expect("save_fragment failed");
        storage
            .save_fragment(id, shallow)
            .await
            .expect("save_fragment failed");

        assert_eq!(
            storage
                .load_fragment(id, head)
                .await
                .expect("load_fragment failed")
                .map(|verified| verified.payload().clone()),
            Some(deep.payload().clone()),
        );
    }
}

/// Assert that [`Storage::save_batch`] registers the batch's sedimentree
/// id — the batch-side counterpart of the single-item helpers.
///
/// Every item in `commits` / `fragments` must target `id`, which must
/// **not** be registered on `storage` yet (the check is vacuous
/// otherwise). At least one item must be supplied so the assertion is
/// non-vacuous: an empty batch could not distinguish "registered because
/// of the items" from a no-op. (The trait contract *does* require an
/// empty batch to register `id` too — that case is exercised separately,
/// not by this helper.)
///
/// # Panics
///
/// Panics when the implementation violates the contract (or errors).
pub async fn assert_batch_save_registers_tree_id<Async, Store>(
    storage: &Store,
    id: SedimentreeId,
    commits: Vec<VerifiedMeta<LooseCommit>>,
    fragments: Vec<VerifiedMeta<Fragment>>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    assert!(
        !commits.is_empty() || !fragments.is_empty(),
        "precondition: the batch must contain at least one item"
    );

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
            .save_batch(id, commits, fragments)
            .await
            .expect("save_batch failed");

        assert!(
            storage
                .contains_sedimentree_id(id)
                .await
                .expect("contains_sedimentree_id failed"),
            "contract violation: save_batch must register the sedimentree id"
        );
    }
}

/// Assert that a *failing* [`Storage::save_loose_commit`] does **not**
/// register the commit's sedimentree id in the backend's *observable* view
/// — the negative half of the registration contract. A failed write that
/// leaves a registered-but-empty tree behind misleads every consumer of
/// [`load_all_sedimentree_ids`](Storage::load_all_sedimentree_ids).
///
/// This checks the observable view (queried immediately, no reopen); see
/// [`save_loose_commit`](Storage::save_loose_commit) for the across-reopen
/// caveat that applies to layout-derived backends.
///
/// The caller must hand over a `storage` that has been *poisoned* so the
/// save is guaranteed to fail (e.g. a roadblock file where the backend
/// needs a directory, or a corrupted blob store). Backends with no
/// reachable failure path (e.g. a pure in-memory store) have nothing to
/// check here.
///
/// # Panics
///
/// Panics when the save unexpectedly succeeds, or when the failed save
/// leaked a registration.
pub async fn assert_failed_commit_save_does_not_register_tree_id<Async, Store>(
    storage: &Store,
    commit: VerifiedMeta<LooseCommit>,
) where
    Async: FutureForm,
    Store: Storage<Async>,
{
    let id = commit.payload().sedimentree_id();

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
            storage.save_loose_commit(id, commit).await.is_err(),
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

/// Assert that the metadata-only loads
/// ([`load_loose_commit_metas`](Storage::load_loose_commit_metas) /
/// [`load_fragment_metas`](Storage::load_fragment_metas)) resolve to the same
/// payloads as the full loads — the contract the hydration path relies on.
///
/// Comparison is by *first-wins representative per causal id*: a
/// `BTreeMap<CommitId, Digest>` built by folding each load in its own return
/// order, keeping the first payload seen per id. This pins both the payload
/// *set* (the keys) and, under Byzantine equivocation (several payloads
/// sharing one [`CommitId`]), the *representative* each load resolves to (the
/// values) — the property a first-wins-dedup caller depends on. A backend
/// whose full load and metadata-only load ordered an equivocating id's
/// payloads differently (e.g. inline-before-external in one, content-digest
/// order in the other) would pick different representatives and diverge here,
/// even though the raw payload sets are identical.
///
/// `id`'s commits and fragments must already be stored; mix inline and
/// external (large) blobs — including an equivocating id whose payloads
/// straddle the inline threshold — to exercise both blob paths.
///
/// # Panics
///
/// Panics when the metadata-only load disagrees with the full load (or errors).
pub async fn assert_metas_match_full_load<Async, Store>(storage: &Store, id: SedimentreeId)
where
    Async: FutureForm,
    Store: Storage<Async>,
{
    #[allow(clippy::expect_used)]
    {
        let mut full_commits: BTreeMap<CommitId, Digest<LooseCommit>> = BTreeMap::new();
        for vm in storage
            .load_loose_commits(id)
            .await
            .expect("load_loose_commits failed")
        {
            full_commits
                .entry(vm.payload().head())
                .or_insert_with(|| Digest::hash(vm.payload()));
        }
        let mut meta_commits: BTreeMap<CommitId, Digest<LooseCommit>> = BTreeMap::new();
        for payload in storage
            .load_loose_commit_metas(id)
            .await
            .expect("load_loose_commit_metas failed")
        {
            let digest = Digest::hash(&payload);
            meta_commits.entry(payload.head()).or_insert(digest);
        }
        assert_eq!(
            meta_commits, full_commits,
            "load_loose_commit_metas must resolve to the same representative per id as load_loose_commits"
        );

        let mut full_fragments: BTreeMap<CommitId, Digest<Fragment>> = BTreeMap::new();
        for vm in storage
            .load_fragments(id)
            .await
            .expect("load_fragments failed")
        {
            full_fragments
                .entry(vm.payload().head())
                .or_insert_with(|| Digest::hash(vm.payload()));
        }
        let mut meta_fragments: BTreeMap<CommitId, Digest<Fragment>> = BTreeMap::new();
        for payload in storage
            .load_fragment_metas(id)
            .await
            .expect("load_fragment_metas failed")
        {
            let digest = Digest::hash(&payload);
            meta_fragments.entry(payload.head()).or_insert(digest);
        }
        assert_eq!(
            meta_fragments, full_fragments,
            "load_fragment_metas must resolve to the same representative per id as load_fragments"
        );
    }
}
