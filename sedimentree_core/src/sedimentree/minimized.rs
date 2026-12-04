//! [`MinimizedSedimentree`]: a [`Sedimentree`] owner that tracks whether the
//! tree still needs minimizing.
//!
//! # Why the dirty flag lives here, not on `Sedimentree`
//!
//! [`Sedimentree`] is a pure data type: equality, ordering, and hashing are
//! defined solely by its contents, and it has no notion of "minimal vs. not".
//! The dirty bit that drives *lazy* minimization is a caching concern, so it
//! belongs on this wrapper rather than polluting the data type's identity.
//!
//! # Behavior
//!
//! - Mutations ([`add_commit`](Self::add_commit) /
//!   [`add_fragment`](Self::add_fragment) / [`merge`](Self::merge)) mark the
//!   tree dirty but do **not** minimize.
//! - [`ensure_minimized`](Self::ensure_minimized) minimizes **in place** (via
//!   [`Sedimentree::minimize_in_place`]) only if dirty, then clears the flag.
//!   A burst of writes followed by one `ensure_minimized` costs a single
//!   minimize instead of one per write, and re-calling it on a clean tree is
//!   free.
//!
//! # Subsumed commits
//!
//! Minimizing drops loose commits that a fragment covers. The wrapper keeps
//! an index of them: dropped commit → head of the covered range it sat in.
//! That is enough to recognise such a commit when a peer offers it again,
//! and to name the loose commit (the range head) the peer is missing: the
//! one that ties the offered commit to the fragment. Indexed commits are
//! never put back in the tree, and never appear in a fingerprint summary.
//!
//! The index, and the stored records behind it, are only useful until
//! every peer holds the fragment. [`compact`](MinimizedSedimentree::compact)
//! retires both once they have been dropped for a retention window.
//!
//! The wrapper [`Deref`]s to [`Sedimentree`] for read-only access. Callers that
//! depend on the minimal form (wire / sync paths) must call
//! [`minimized`](Self::minimized) (or [`ensure_minimized`](Self::ensure_minimized))
//! first.

use alloc::vec::Vec;
use core::ops::Deref;

use crate::{
    collections::{Map, Set},
    crypto::fingerprint::{Fingerprint, FingerprintSeed},
    depth::DepthMetric,
    fragment::Fragment,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::Sedimentree,
};

/// A dropped loose commit, as the index records it.
#[derive(Debug, Clone, Copy)]
struct Subsumed {
    /// Head of a covered range the commit belongs to.
    head: CommitId,
    mark: Mark,
}

/// Where a dropped record stands with [`MinimizedSedimentree::compact`].
#[derive(Debug, Clone, Copy)]
enum Mark {
    /// Dropped since the last call.
    Unseen,
    /// First seen dropped at this time, on the caller's clock.
    Seen(u64),
    /// Already covered when read from storage: due whatever the window.
    Due,
}

impl Mark {
    /// Whether the record has been dropped for at least `retain`. An
    /// unseen record starts its window at `now`.
    const fn expired(&mut self, now: u64, retain: u64) -> bool {
        match *self {
            Self::Due => true,
            Self::Seen(at) => now.saturating_sub(at) >= retain,
            Self::Unseen => {
                *self = Self::Seen(now);
                retain == 0
            }
        }
    }
}

/// Stored records [`MinimizedSedimentree::compact`] found old enough to
/// delete.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Compaction {
    /// Loose commits a fragment covers, range heads included.
    pub commits: Vec<CommitId>,
    /// Fragments a deeper fragment made redundant.
    pub fragments: Vec<CommitId>,
}

/// A [`Sedimentree`] plus an external "needs minimizing" flag.
///
/// See the [module docs](self) for why the flag is here rather than on
/// `Sedimentree`.
#[derive(Debug, Clone, Default)]
pub struct MinimizedSedimentree {
    tree: Sedimentree,
    /// `true` when `tree` may not be in minimal form (a mutation happened
    /// since the last [`ensure_minimized`](Self::ensure_minimized)).
    dirty: bool,
    /// Loose commits minimizing dropped, until
    /// [`compact`](Self::compact) retires them. See the [module docs](self).
    subsumed: Map<CommitId, Subsumed>,
    /// Fragments minimizing dropped, with when
    /// [`compact`](Self::compact) first saw each.
    dominated: Map<CommitId, Mark>,
    /// The tree was read from storage and has not been minimized since.
    /// What that first minimize drops was already covered when stored, for
    /// an unknown time, so it is due for [`compact`](Self::compact) at once.
    from_storage: bool,
}

impl MinimizedSedimentree {
    /// Wrap an existing tree. The tree is assumed to be in an unknown state,
    /// so it starts dirty (the next [`ensure_minimized`](Self::ensure_minimized)
    /// will minimize it).
    #[must_use]
    pub fn new(tree: Sedimentree) -> Self {
        Self {
            tree,
            dirty: true,
            ..Self::default()
        }
    }

    /// Wrap a tree as read from storage, not yet minimized.
    ///
    /// Whatever the first minimize drops was already covered in storage
    /// before this process saw it. Nothing records for how long, so it gets
    /// no retention window: the next [`compact`](Self::compact) lists it.
    #[must_use]
    pub fn loaded(tree: Sedimentree) -> Self {
        Self {
            tree,
            dirty: true,
            from_storage: true,
            ..Self::default()
        }
    }

    /// Wrap a tree that is already known to be minimal (e.g. freshly produced
    /// by [`Sedimentree::minimize`]). Starts clean.
    #[must_use]
    pub fn already_minimal(tree: Sedimentree) -> Self {
        Self {
            tree,
            dirty: false,
            ..Self::default()
        }
    }

    /// The head of a covered range `id` was dropped from, if minimizing
    /// dropped it.
    #[must_use]
    pub fn subsumed_by(&self, id: CommitId) -> Option<CommitId> {
        self.subsumed.get(&id).map(|entry| entry.head)
    }

    /// How many dropped commits the index holds.
    #[must_use]
    pub fn subsumed_len(&self) -> usize {
        self.subsumed.len()
    }

    /// Match fingerprints a peer offered against the dropped commits.
    ///
    /// Returns the fingerprints that name a dropped commit, and the range
    /// heads those commits sit under. A commit that is its own range head
    /// adds no head: offering the head alone says nothing about what the
    /// peer holds beneath it.
    #[must_use]
    pub fn match_subsumed(
        &self,
        seed: &FingerprintSeed,
        offered: &[Fingerprint<CommitId>],
    ) -> (Vec<Fingerprint<CommitId>>, Vec<CommitId>) {
        let mut matched = Vec::new();
        let mut heads: Vec<CommitId> = Vec::new();
        if offered.is_empty() || self.subsumed.is_empty() {
            return (matched, heads);
        }
        let offered: Set<Fingerprint<CommitId>> = offered.iter().copied().collect();
        for (commit, entry) in &self.subsumed {
            let fingerprint = Fingerprint::new(seed, commit);
            if offered.contains(&fingerprint) {
                matched.push(fingerprint);
                if *commit != entry.head {
                    heads.push(entry.head);
                }
            }
        }
        heads.sort_unstable();
        heads.dedup();
        (matched, heads)
    }

    /// Retire what has been dropped for at least `retain`, and list its
    /// stored records for deletion.
    ///
    /// The first call that finds a commit or fragment dropped records `now`
    /// against it. A later call that finds `now` at least `retain` past
    /// that mark forgets it and lists it. Until then the commit stays in
    /// the index and its record stays stored, so a peer offering it is
    /// recognised and can be sent the loose commit for its range head.
    ///
    /// Afterwards the commit is unknown here. A peer that still holds it
    /// loose will have it accepted as new, and without the range head's
    /// loose commit nothing ties it to the fragment again.
    ///
    /// `now` and `retain` are in the caller's units (milliseconds, say).
    pub fn compact<M: DepthMetric>(
        &mut self,
        depth_metric: &M,
        now: u64,
        retain: u64,
    ) -> Compaction {
        self.ensure_minimized(depth_metric);
        let mut commits = Vec::new();
        self.subsumed.retain(|commit, entry| {
            let gone = entry.mark.expired(now, retain);
            if gone {
                commits.push(*commit);
            }
            !gone
        });
        let mut fragments = Vec::new();
        self.dominated.retain(|fragment, mark| {
            let gone = mark.expired(now, retain);
            if gone {
                fragments.push(*fragment);
            }
            !gone
        });
        commits.sort_unstable();
        fragments.sort_unstable();
        Compaction { commits, fragments }
    }

    /// Borrow the underlying tree without minimizing. May be non-minimal if
    /// dirty; prefer [`minimized`](Self::minimized) when the minimal form is
    /// required.
    #[must_use]
    pub const fn tree(&self) -> &Sedimentree {
        &self.tree
    }

    /// Whether the tree may currently be non-minimal.
    #[must_use]
    pub const fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Add a loose commit, marking the tree dirty. Returns `true` if the
    /// commit was newly added (mirrors [`Sedimentree::add_commit`]).
    ///
    /// A commit minimizing already dropped is not added back (`false`).
    pub fn add_commit(&mut self, commit: LooseCommit) -> bool {
        let head = commit.head();
        if self.subsumed.contains_key(&head) {
            return false;
        }
        let added = self.tree.add_commit(commit);
        self.dirty = true;
        added
    }

    /// Add a fragment, marking the tree dirty. Returns `true` if the fragment
    /// was newly added (mirrors [`Sedimentree::add_fragment`]).
    pub fn add_fragment(&mut self, fragment: Fragment) -> bool {
        let added = self.tree.add_fragment(fragment);
        self.dirty = true;
        added
    }

    /// Merge another tree in, marking the tree dirty.
    pub fn merge(&mut self, other: Sedimentree) {
        self.tree.merge(other);
        let subsumed = &self.subsumed;
        self.tree.commits.retain(|id, _| !subsumed.contains_key(id));
        self.dirty = true;
    }

    /// Minimize the tree in place if it is dirty, then clear the flag.
    ///
    /// No-op (and no allocation / no traversal) when already clean.
    pub fn ensure_minimized<M: DepthMetric>(&mut self, depth_metric: &M) {
        if self.dirty {
            let dropped = self.tree.minimize_in_place_indexed(depth_metric);
            let mark = if core::mem::take(&mut self.from_storage) {
                Mark::Due
            } else {
                Mark::Unseen
            };
            for (commit, head) in dropped.subsumed {
                self.subsumed
                    .entry(commit)
                    .or_insert(Subsumed { head, mark });
            }
            for fragment in dropped.fragments {
                self.dominated.entry(fragment).or_insert(mark);
            }
            self.dirty = false;
        }
    }

    /// Ensure the tree is minimal, then borrow it. Use this on read paths that
    /// require the minimal form (heads / fingerprint summaries / wire diff).
    pub fn minimized<M: DepthMetric>(&mut self, depth_metric: &M) -> &Sedimentree {
        self.ensure_minimized(depth_metric);
        &self.tree
    }

    /// Compute the tree's heads, minimizing in place first only if dirty.
    ///
    /// Cheaper than `tree.minimized(m).clone().heads(m)`: it minimizes at most
    /// once (gated by the dirty flag), avoids cloning the tree out, and skips
    /// the redundant re-minimization inside [`Sedimentree::heads`] by calling
    /// [`Sedimentree::heads_assuming_minimal`] on the already-minimal tree.
    pub fn heads<M: DepthMetric>(&mut self, depth_metric: &M) -> Vec<CommitId> {
        self.ensure_minimized(depth_metric);
        self.tree.heads_assuming_minimal()
    }

    /// Consume the wrapper and return the inner tree (without minimizing).
    #[must_use]
    pub fn into_tree(self) -> Sedimentree {
        self.tree
    }
}

impl Deref for MinimizedSedimentree {
    type Target = Sedimentree;

    fn deref(&self) -> &Sedimentree {
        &self.tree
    }
}

impl From<Sedimentree> for MinimizedSedimentree {
    fn from(tree: Sedimentree) -> Self {
        Self::new(tree)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, reason = "bounded test fixtures")]
mod tests {
    use alloc::{collections::BTreeSet, vec};

    use crate::{
        blob::{Blob, BlobMeta},
        crypto::fingerprint::FingerprintSeed,
        depth::CountLeadingZeroBytes,
        id::SedimentreeId,
        loose_commit::{LooseCommit, id::CommitId},
        sedimentree::Sedimentree,
        test_utils::{commit_id_with_depth, make_fragment_at_depth},
    };

    use super::MinimizedSedimentree;

    fn loose_commit(seed: u8) -> LooseCommit {
        let blob_meta = BlobMeta::new(&Blob::new(vec![seed]));
        LooseCommit::new(
            SedimentreeId::new([seed; 32]),
            CommitId::new([seed; 32]),
            BTreeSet::new(),
            blob_meta,
        )
        .expect("valid metadata")
    }

    /// A tree whose `minimize` drops a fragment: a deep fragment dominates a
    /// shallower one (mirrors `minimize_multi_depth_deep_dominates_shallow`).
    fn dominating_tree() -> Sedimentree {
        let deep_boundary = commit_id_with_depth(3, 100);
        let shallow_head = commit_id_with_depth(2, 1);
        let shallow_boundary = commit_id_with_depth(2, 101);

        let deep = make_fragment_at_depth(
            3,
            1,
            BTreeSet::from([deep_boundary]),
            &[shallow_head, shallow_boundary],
        );
        let shallow = make_fragment_at_depth(2, 1, BTreeSet::from([shallow_boundary]), &[]);
        Sedimentree::new(vec![deep, shallow], vec![])
    }

    #[test]
    fn new_starts_dirty_already_minimal_starts_clean() {
        assert!(MinimizedSedimentree::new(dominating_tree()).is_dirty());
        assert!(!MinimizedSedimentree::already_minimal(dominating_tree()).is_dirty());
        assert!(!MinimizedSedimentree::default().is_dirty());
    }

    #[test]
    fn ensure_minimized_collapses_and_clears_dirty() {
        let full = dominating_tree();
        assert_eq!(full.fragments().count(), 2, "precondition: 2 fragments");

        let mut m = MinimizedSedimentree::new(full.clone());
        m.ensure_minimized(&CountLeadingZeroBytes);

        assert!(!m.is_dirty());
        // The dominated shallow fragment is gone.
        assert_eq!(m.tree().fragments().count(), 1);
        // Result matches the rebuild-based minimize.
        assert_eq!(*m.tree(), full.minimize(&CountLeadingZeroBytes));
    }

    #[test]
    fn ensure_minimized_is_noop_when_clean() {
        let minimal = dominating_tree().minimize(&CountLeadingZeroBytes);
        let mut m = MinimizedSedimentree::already_minimal(minimal.clone());
        m.ensure_minimized(&CountLeadingZeroBytes); // clean → no-op
        assert_eq!(*m.tree(), minimal);
        assert!(!m.is_dirty());
    }

    #[test]
    fn add_fragment_sets_dirty() {
        let mut m = MinimizedSedimentree::already_minimal(Sedimentree::default());
        assert!(!m.is_dirty());

        let frag = make_fragment_at_depth(2, 9, BTreeSet::from([commit_id_with_depth(1, 9)]), &[]);
        m.add_fragment(frag);
        assert!(m.is_dirty(), "add_fragment must mark dirty");
    }

    #[test]
    fn add_commit_sets_dirty() {
        let mut m = MinimizedSedimentree::already_minimal(Sedimentree::default());
        assert!(!m.is_dirty());

        m.add_commit(loose_commit(7));
        assert!(m.is_dirty(), "add_commit must mark dirty");
    }

    #[test]
    fn merge_sets_dirty() {
        let mut m = MinimizedSedimentree::already_minimal(Sedimentree::default());
        assert!(!m.is_dirty());

        let other = Sedimentree::new(vec![], vec![loose_commit(8)]);
        m.merge(other);
        assert!(m.is_dirty(), "merge must mark dirty");
    }

    /// A dirty tree read through `minimized(...)` produces the same
    /// `FingerprintSummary` as `tree.minimize(metric).fingerprint_summarize()`.
    /// The wire diff relies on the minimal form, so `minimized` must minimize
    /// before exposing the tree.
    #[test]
    fn dirty_tree_summary_matches_minimize() {
        let full = dominating_tree();
        let seed = FingerprintSeed::new(0x1234, 0x5678);

        let expected = full
            .clone()
            .minimize(&CountLeadingZeroBytes)
            .fingerprint_summarize(&seed, &CountLeadingZeroBytes);

        let mut m = MinimizedSedimentree::new(full);
        assert!(m.is_dirty());
        let actual = m
            .minimized(&CountLeadingZeroBytes)
            .fingerprint_summarize(&seed, &CountLeadingZeroBytes);

        assert_eq!(actual, expected, "minimized read must match minimize");
    }

    /// The same equivalence holds when the tree is mutated through the wrapper
    /// (the ingest pattern: add, then read).
    #[test]
    fn summary_after_wrapper_mutation_matches_minimize() {
        let seed = FingerprintSeed::new(7, 9);

        let deep_boundary = commit_id_with_depth(1, 100);
        let shallow_head = commit_id_with_depth(2, 1);
        let shallow_boundary = commit_id_with_depth(1, 101);
        let deep = make_fragment_at_depth(
            3,
            1,
            BTreeSet::from([deep_boundary]),
            &[shallow_head, shallow_boundary],
        );
        let shallow = make_fragment_at_depth(2, 1, BTreeSet::from([shallow_boundary]), &[]);

        let expected = Sedimentree::new(vec![deep.clone(), shallow.clone()], vec![])
            .minimize(&CountLeadingZeroBytes)
            .fingerprint_summarize(&seed, &CountLeadingZeroBytes);

        let mut m = MinimizedSedimentree::already_minimal(Sedimentree::default());
        m.add_fragment(shallow);
        m.add_fragment(deep);
        assert!(m.is_dirty());
        let actual = m
            .minimized(&CountLeadingZeroBytes)
            .fingerprint_summarize(&seed, &CountLeadingZeroBytes);

        assert_eq!(actual, expected);
    }

    #[test]
    fn minimized_returns_minimal_form() {
        let full = dominating_tree();
        let mut m = MinimizedSedimentree::new(full.clone());

        let minimal_ref = m.minimized(&CountLeadingZeroBytes);
        assert_eq!(*minimal_ref, full.minimize(&CountLeadingZeroBytes));
        assert!(!m.is_dirty());
    }

    #[test]
    fn deref_exposes_tree_reads() {
        let m = MinimizedSedimentree::already_minimal(dominating_tree());
        // `fragments()` reached through Deref<Target = Sedimentree>.
        assert_eq!(m.fragments().count(), 2);
    }

    /// The wrapper's `heads` (which minimizes once if dirty, then reads heads
    /// off the minimal tree) must agree with `Sedimentree::heads` regardless of
    /// the starting dirty/clean state — for a tree that minimization actually
    /// reshapes.
    #[test]
    fn wrapper_heads_match_sedimentree_heads() {
        let full = dominating_tree();
        let expected: BTreeSet<_> = full.heads(&CountLeadingZeroBytes).into_iter().collect();

        // From a dirty wrapper.
        let mut dirty = MinimizedSedimentree::new(full.clone());
        let from_dirty: BTreeSet<_> = dirty.heads(&CountLeadingZeroBytes).into_iter().collect();
        assert_eq!(from_dirty, expected);
        assert!(!dirty.is_dirty(), "heads must leave the wrapper minimized");

        // From a clean wrapper (already minimal).
        let mut clean =
            MinimizedSedimentree::already_minimal(full.minimize(&CountLeadingZeroBytes));
        let from_clean: BTreeSet<_> = clean.heads(&CountLeadingZeroBytes).into_iter().collect();
        assert_eq!(from_clean, expected);
    }
}
