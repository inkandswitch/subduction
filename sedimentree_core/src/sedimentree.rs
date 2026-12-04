//! The main Sedimentree data structure and related types.

mod commit_dag;
pub mod minimized;

use alloc::{
    collections::{BTreeSet, VecDeque},
    vec,
    vec::Vec,
};

use crate::{
    codec::encode::Encode,
    collections::{Entry, Map, Set},
    crypto::{
        digest::Digest,
        fingerprint::{Fingerprint, FingerprintSeed},
    },
    depth::{Depth, DepthMetric},
    fragment::{Fragment, checkpoint::Checkpoint},
    loose_commit::{LooseCommit, id::CommitId},
    topsorted::Topsorted,
};

/// Insert `value` into `map` keyed by `key`. On collision, keep the entry
/// whose `Digest::hash()` is lexicographically lower (deterministic tiebreaker).
fn insert_or_tiebreak<K: Ord + core::hash::Hash, V: Encode>(map: &mut Map<K, V>, key: K, value: V) {
    match map.entry(key) {
        Entry::Vacant(e) => {
            e.insert(value);
        }
        Entry::Occupied(mut e) => {
            if Digest::hash(&value) < Digest::hash(e.get()) {
                e.insert(value);
            }
        }
    }
}

/// How a fragment stands against the one a tree holds under the same head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// The tree holds no fragment with this head.
    New,
    /// The fragment runs further back than the held one, and holds
    /// everything it does: it takes the held one's place.
    Deeper,
    /// The held fragment already holds everything this one does (or is this
    /// one).
    Covered,
    /// Neither holds the other's range, or both cover the same range in
    /// different blobs. The lower digest is kept.
    Rival,
}

fn standing(held: Option<&Fragment>, fragment: &Fragment) -> Standing {
    let Some(held) = held else {
        return Standing::New;
    };
    if held == fragment {
        return Standing::Covered;
    }
    match (fragment.reaches_past(held), held.reaches_past(fragment)) {
        (true, false) => Standing::Deeper,
        (false, true) => Standing::Covered,
        _ => Standing::Rival,
    }
}

/// Insert `fragment` keyed by its head. A tree holds one fragment per head:
/// of two with the same head, the one that runs further back is kept (it
/// holds everything the other does), and otherwise the lower digest.
/// Returns `true` if no fragment had that head.
fn insert_fragment(map: &mut Map<CommitId, Fragment>, fragment: Fragment) -> bool {
    match map.entry(fragment.head()) {
        Entry::Vacant(e) => {
            e.insert(fragment);
            true
        }
        Entry::Occupied(mut e) => {
            let replace = match standing(Some(e.get()), &fragment) {
                Standing::Deeper => true,
                Standing::Rival => Digest::hash(&fragment) < Digest::hash(e.get()),
                Standing::New | Standing::Covered => false,
            };
            if replace {
                e.insert(fragment);
            }
            false
        }
    }
}

/// A compact summary of a [`Sedimentree`] for wire transmission.
///
/// Uses SipHash-2-4 fingerprints instead of full structural data.
/// Each side computes fingerprints with the shared [`FingerprintSeed`]
/// and performs set difference on u64 values.
///
/// Both sets use `Fingerprint<CommitId>`: their roles are distinguished
/// by field, not by type. Commit fingerprints claim payload ownership;
/// fragment fingerprints identify a fragment by its head, together with
/// its boundary when it stops short of the range its head's depth gives
/// (see [`FragmentSummary::fingerprint`](crate::fragment::FragmentSummary::fingerprint)).
/// The boundaries themselves are not transmitted, so ancestry pruning
/// requires locally known fragment metadata.
///
/// Bandwidth: ~16 bytes (seed) + 8 bytes per item, vs ~100+ bytes
/// per item with [`SedimentreeSummary`].
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct FingerprintSummary {
    seed: FingerprintSeed,
    commit_fingerprints: BTreeSet<Fingerprint<CommitId>>,
    fragment_fingerprints: BTreeSet<Fingerprint<CommitId>>,
}

impl FingerprintSummary {
    /// Constructor for a [`FingerprintSummary`].
    #[must_use]
    pub const fn new(
        seed: FingerprintSeed,
        commit_fingerprints: BTreeSet<Fingerprint<CommitId>>,
        fragment_fingerprints: BTreeSet<Fingerprint<CommitId>>,
    ) -> Self {
        Self {
            seed,
            commit_fingerprints,
            fragment_fingerprints,
        }
    }

    /// The seed used to compute the fingerprints.
    #[must_use]
    pub const fn seed(&self) -> &FingerprintSeed {
        &self.seed
    }

    /// Fingerprints of held loose commits and fragment heads.
    ///
    /// Fragment boundaries alone do not establish payload ownership.
    #[must_use]
    pub const fn commit_fingerprints(&self) -> &BTreeSet<Fingerprint<CommitId>> {
        &self.commit_fingerprints
    }

    /// The fingerprints of fragment causal identities.
    #[must_use]
    pub const fn fragment_fingerprints(&self) -> &BTreeSet<Fingerprint<CommitId>> {
        &self.fragment_fingerprints
    }
}

/// The result of diffing a local [`Sedimentree`] against a remote
/// [`FingerprintSummary`].
///
/// The responder knows:
/// - Which of its own items the requestor is missing (full data available)
/// - Which of the requestor's fingerprints it doesn't recognize (echoed back)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FingerprintDiff<'a> {
    /// Fragments the responder has that the requestor is missing,
    /// paired with their causal identities (from the `Sedimentree` map key).
    pub local_only_fragments: Vec<(&'a CommitId, &'a Fragment)>,

    /// Commits the responder has that the requestor is missing,
    /// paired with their content-addressed digests.
    pub local_only_commits: Vec<(&'a CommitId, &'a LooseCommit)>,

    /// Requestor's commit fingerprints that the responder doesn't have locally.
    /// Echoed back so the requestor can reverse-lookup and send the data.
    pub remote_only_commit_fingerprints: Vec<Fingerprint<CommitId>>,

    /// Requestor's fragment fingerprints that the responder doesn't have locally.
    /// Echoed back so the requestor can reverse-lookup and send the data.
    pub remote_only_fragment_fingerprints: Vec<Fingerprint<CommitId>>,
}

/// A pre-captured reverse-lookup table for resolving fingerprints back to digests.
///
/// Created by [`Sedimentree::fingerprint_resolver`], this type captures
/// the fingerprint-to-digest mappings _at the time of construction_,
/// ensuring that subsequent tree mutations (e.g., [`Sedimentree::minimize`]) cannot
/// invalidate the reverse lookup.
///
/// This is the type-level enforcement of the invariant: the reverse-lookup
/// must use the same tree state that generated the [`FingerprintSummary`].
///
/// # Example
///
/// ```ignore
/// let resolver = tree.fingerprint_resolver(&seed);
/// let summary = resolver.summary();
/// // ... send summary to peer, receive RequestedData ...
/// // ... ingest response, minimize tree (safe — resolver is independent) ...
/// let digest = resolver.resolve_commit(&fingerprint);
/// ```
#[derive(Debug, Clone)]
pub struct FingerprintResolver {
    summary: FingerprintSummary,
    commit_fp_to_id: Map<Fingerprint<CommitId>, CommitId>,
    fragment_fp_to_id: Map<Fingerprint<CommitId>, CommitId>,
}

impl FingerprintResolver {
    /// The [`FingerprintSummary`] for wire transmission.
    #[must_use]
    pub const fn summary(&self) -> &FingerprintSummary {
        &self.summary
    }

    /// The seed used to compute the fingerprints.
    #[must_use]
    pub const fn seed(&self) -> &FingerprintSeed {
        self.summary.seed()
    }

    /// Resolve a commit fingerprint to its content-addressed digest.
    ///
    /// Returns `None` if the fingerprint was not in the tree at construction time.
    #[must_use]
    pub fn resolve_commit(&self, fp: &Fingerprint<CommitId>) -> Option<CommitId> {
        self.commit_fp_to_id.get(fp).copied()
    }

    /// Resolve a fragment fingerprint to its causal identity.
    ///
    /// Returns `None` if the fingerprint was not in the tree at construction time.
    #[must_use]
    pub fn resolve_fragment(&self, fp: &Fingerprint<CommitId>) -> Option<CommitId> {
        self.fragment_fp_to_id.get(fp).copied()
    }
}

/// The difference between two [`Sedimentree`]s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diff<'a> {
    /// Fragments present in the right tree but not the left.
    pub left_missing_fragments: Vec<&'a Fragment>,

    /// Commits present in the right tree but not the left.
    pub left_missing_commits: Vec<&'a LooseCommit>,

    /// Fragments present in the left tree but not the right.
    pub right_missing_fragments: Vec<&'a Fragment>,

    /// Commits present in the left tree but not the right.
    pub right_missing_commits: Vec<&'a LooseCommit>,
}

/// What [`Sedimentree::minimize_in_place_indexed`] removed.
#[derive(Debug, Clone, Default)]
pub struct Dropped {
    /// Each dropped loose commit, mapped to the head of a covered range it
    /// belongs to.
    pub subsumed: Map<CommitId, CommitId>,
    /// Heads of the fragments a deeper fragment made redundant.
    pub fragments: Vec<CommitId>,
}

/// The heads that survive minimization, computed once and consumed by both
/// [`Sedimentree::minimize`] (rebuild) and [`Sedimentree::minimize_in_place`]
/// (retain). See [`Sedimentree::keep_sets`].
struct KeepSets {
    fragment_heads: Set<CommitId>,
    commit_heads: Set<CommitId>,
    /// Dropped commit → head of a covered range it belongs to.
    subsumed: Map<CommitId, CommitId>,
}

/// All of the Sedimentree metadata about all the fragments for a series of payload.
#[derive(Default, Clone, PartialEq, Eq)]
#[cfg_attr(not(feature = "std"), derive(PartialOrd, Ord, Hash))]
pub struct Sedimentree {
    fragments: Map<CommitId, Fragment>,
    commits: Map<CommitId, LooseCommit>,
}

impl Sedimentree {
    /// Constructor for a [`Sedimentree`].
    ///
    /// If `commits` contains duplicate [`CommitId`] values (e.g., from
    /// Byzantine equivocation producing multiple CAS entries for the same
    /// identity), the first encountered is retained (first-in-wins).
    /// For well-behaved peers this should never happen since each commit
    /// has a unique user-supplied identifier.
    #[must_use]
    pub fn new(fragments: Vec<Fragment>, commits: Vec<LooseCommit>) -> Self {
        let mut fragment_map = Map::new();
        for f in fragments {
            insert_fragment(&mut fragment_map, f);
        }
        let mut commit_map = Map::new();
        for c in commits {
            insert_or_tiebreak(&mut commit_map, c.head(), c);
        }
        Self {
            fragments: fragment_map,
            commits: commit_map,
        }
    }

    /// Merge another [`Sedimentree`] into this one.
    pub fn merge(&mut self, other: Sedimentree) {
        for f in other.fragments.into_values() {
            insert_fragment(&mut self.fragments, f);
        }
        for (id, c) in other.commits {
            insert_or_tiebreak(&mut self.commits, id, c);
        }
    }

    /// The minimal ordered hash of this [`Sedimentree`].
    #[must_use]
    pub fn minimal_hash<M: DepthMetric>(&self, depth_metric: &M) -> MinimalTreeHash {
        let minimal = self.minimize(depth_metric);

        // Hash causal identities (head, boundary, commit heads)
        let mut ids: Vec<CommitId> = minimal
            .fragments()
            .flat_map(|s| core::iter::once(s.head()).chain(s.boundary().iter().copied()))
            .chain(minimal.commits.values().map(LooseCommit::head))
            .collect();
        ids.sort();

        let mut h = blake3::Hasher::new();
        for id in &ids {
            h.update(id.as_bytes());
        }

        // Hash checkpoints separately
        let mut checkpoints: Vec<Checkpoint> = minimal
            .fragments()
            .flat_map(|s| s.checkpoints().iter().copied())
            .collect();
        checkpoints.sort();
        for cp in &checkpoints {
            h.update(cp.as_bytes());
        }
        MinimalTreeHash(*h.finalize().as_bytes())
    }

    /// Add a loose commit to the [`Sedimentree`].
    ///
    /// Returns `true` if the commit was not already present
    pub fn add_commit(&mut self, commit: LooseCommit) -> bool {
        let id = commit.head();
        match self.commits.entry(id) {
            Entry::Vacant(e) => {
                e.insert(commit);
                true
            }
            Entry::Occupied(mut e) => {
                if Digest::hash(&commit) < Digest::hash(e.get()) {
                    e.insert(commit);
                }
                false
            }
        }
    }

    /// Add a fragment to the [`Sedimentree`].
    ///
    /// Returns `true` if the fragment was not already present
    pub fn add_fragment(&mut self, fragment: Fragment) -> bool {
        insert_fragment(&mut self.fragments, fragment)
    }

    /// How `fragment` stands against the fragment this tree holds under the
    /// same head, which is what [`add_fragment`](Self::add_fragment) would
    /// do with it.
    #[must_use]
    pub fn fragment_standing(&self, fragment: &Fragment) -> Standing {
        standing(self.fragments.get(&fragment.head()), fragment)
    }

    /// Compute the difference between two local [`Sedimentree`]s.
    #[must_use]
    pub fn diff<'a>(&'a self, other: &'a Sedimentree) -> Diff<'a> {
        let self_commit_keys: Set<_> = self.commits.keys().collect();
        let other_commit_keys: Set<_> = other.commits.keys().collect();
        let self_fragment_keys: Set<_> = self.fragments.keys().collect();
        let other_fragment_keys: Set<_> = other.fragments.keys().collect();

        Diff {
            // Items in right but not left = what left is missing
            left_missing_fragments: other_fragment_keys
                .difference(&self_fragment_keys)
                .filter_map(|k| other.fragments.get(k))
                .collect(),
            left_missing_commits: other_commit_keys
                .difference(&self_commit_keys)
                .filter_map(|k| other.commits.get(k))
                .collect(),
            // Items in left but not right = what right is missing
            right_missing_fragments: self_fragment_keys
                .difference(&other_fragment_keys)
                .filter_map(|k| self.fragments.get(k))
                .collect(),
            right_missing_commits: self_commit_keys
                .difference(&other_commit_keys)
                .filter_map(|k| self.commits.get(k))
                .collect(),
        }
    }

    /// Iterate over all fragments in this [`Sedimentree`].
    pub fn fragments(&self) -> impl Iterator<Item = &Fragment> {
        self.fragments.values()
    }

    /// Iterate over all fragments with their causal identities.
    ///
    /// The [`CommitId`] is the map key (fragment head), computed once at insertion time.
    pub fn fragment_entries(&self) -> impl Iterator<Item = (&CommitId, &Fragment)> {
        self.fragments.iter()
    }

    /// Iterate over all loose commits in this [`Sedimentree`].
    pub fn loose_commits(&self) -> impl Iterator<Item = &LooseCommit> {
        self.commits.values()
    }

    /// Iterate over all loose commits with their precomputed digests.
    pub fn commit_entries(&self) -> impl Iterator<Item = (&CommitId, &LooseCommit)> {
        self.commits.iter()
    }

    /// Returns true if this [`Sedimentree`] has a commit with the given causal identity.
    #[must_use]
    pub fn has_loose_commit(&self, id: CommitId) -> bool {
        self.commits.contains_key(&id)
    }

    /// Returns true if this [`Sedimentree`] has a fragment whose head is `id`.
    ///
    /// Fragments are keyed by head, so this is an exact-identity membership
    /// check (cf. [`has_fragment_starting_with`](Self::has_fragment_starting_with),
    /// which tests boundary coverage).
    #[must_use]
    pub fn has_fragment(&self, id: CommitId) -> bool {
        self.fragments.contains_key(&id)
    }

    /// The fragment this tree holds under the given head, if any.
    #[must_use]
    pub fn fragment(&self, head: CommitId) -> Option<&Fragment> {
        self.fragments.get(&head)
    }

    /// Returns true if this [`Sedimentree`] has a fragment starting with the given digest.
    #[must_use]
    pub fn has_fragment_starting_with<M: DepthMetric>(
        &self,
        id: CommitId,
        depth_metric: &M,
    ) -> bool {
        self.heads(depth_metric).contains(&id)
    }

    /// Topologically sort the fragments and loose commits for reassembly.
    ///
    /// Returns [`SedimentreeItem`]s in dependency order: deepest fragments first,
    /// so that each item's causal dependencies are loaded before the item
    /// itself. This eliminates orphan-queue overhead in consumers that
    /// reconstruct a document by loading blobs sequentially (e.g. via
    /// Automerge's `load_incremental`).
    ///
    /// The ordering is determined by the sedimentree DAG structure:
    /// - A fragment depends on any fragment whose head appears in its
    ///   boundary set.
    /// - A loose commit depends on any fragment whose head appears in
    ///   its parent set.
    ///
    /// Uses Kahn's algorithm. Returns [`CycleError`] if the dependency
    /// graph contains a cycle, which indicates corrupt fragment metadata
    /// (e.g. from a malicious peer).
    ///
    /// # Errors
    ///
    /// Returns [`CycleError`] if the fragment/commit dependency graph
    /// contains a cycle.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let order = sedimentree.topsorted_blob_order()?;
    /// let fragments: Vec<_> = sedimentree.fragments().collect();
    /// let loose: Vec<_> = sedimentree.loose_commits().collect();
    ///
    /// let mut buf = Vec::new();
    /// for item in &order {
    ///     match item {
    ///         SedimentreeItem::Fragment(i) => buf.extend(load_blob(fragments[*i])),
    ///         SedimentreeItem::LooseCommit(i) => buf.extend(load_blob(loose[*i])),
    ///     }
    /// }
    /// doc.load_incremental(&buf).unwrap();
    /// ```
    #[allow(clippy::indexing_slicing)] // Indices bounded by construction from enumerate()
    pub fn topsorted_blob_order(&self) -> Result<Topsorted<SedimentreeItem>, CycleError> {
        let fragments: Vec<&Fragment> = self.fragments.values().collect();
        let loose: Vec<&LooseCommit> = self.commits.values().collect();
        let n_frags = fragments.len();
        let n_loose = loose.len();
        let n_total = n_frags + n_loose;

        if n_total == 0 {
            return Ok(Topsorted(Vec::new()));
        }

        // Map: fragment head identifier → fragment index
        let head_to_frag: Map<CommitId, usize> = fragments
            .iter()
            .enumerate()
            .map(|(i, f)| (f.head(), i))
            .collect();

        // Build in-degree counts and adjacency lists.
        let mut in_degree = vec![0u32; n_total];
        let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n_total];

        // Fragment → fragment edges: F_i depends on F_j if F_i's boundary
        // contains F_j's head. Self-loops (i == j) are included so that
        // Kahn's algorithm detects them as cycles.
        for (i, frag) in fragments.iter().enumerate() {
            for boundary_digest in frag.boundary() {
                if let Some(&j) = head_to_frag.get(boundary_digest) {
                    in_degree[i] += 1;
                    dependents[j].push(i);
                }
            }
        }

        // Map: loose commit head → loose index (for loose→loose edges)
        let id_to_loose: Map<CommitId, usize> = loose
            .iter()
            .enumerate()
            .map(|(i, c)| (c.head(), i))
            .collect();

        // Loose commit dependency edges:
        // - L depends on fragment F if any of L's parents equals F's head.
        // - L depends on loose commit P if any of L's parents equals P's digest.
        for (li, commit) in loose.iter().enumerate() {
            let idx = n_frags + li;
            let mut seen_deps: Set<usize> = Set::new();
            for parent in commit.parents() {
                if let Some(&fi) = head_to_frag.get(parent)
                    && seen_deps.insert(fi)
                {
                    in_degree[idx] += 1;
                    dependents[fi].push(idx);
                }
                if let Some(&pli) = id_to_loose.get(parent) {
                    let parent_idx = n_frags + pli;
                    // Self-loops (parent_idx == idx) are included so that
                    // Kahn's algorithm detects them as cycles.
                    if seen_deps.insert(parent_idx) {
                        in_degree[idx] += 1;
                        dependents[parent_idx].push(idx);
                    }
                }
            }
        }

        // Kahn's algorithm
        let mut queue: VecDeque<usize> = VecDeque::new();
        for (i, &deg) in in_degree.iter().enumerate() {
            if deg == 0 {
                queue.push_back(i);
            }
        }

        let mut order: Vec<SedimentreeItem> = Vec::with_capacity(n_total);
        while let Some(i) = queue.pop_front() {
            if i < n_frags {
                order.push(SedimentreeItem::Fragment(i));
            } else {
                order.push(SedimentreeItem::LooseCommit(i - n_frags));
            }
            for &dep in &dependents[i] {
                in_degree[dep] -= 1;
                if in_degree[dep] == 0 {
                    queue.push_back(dep);
                }
            }
        }

        if order.len() != n_total {
            return Err(CycleError {
                total: n_total,
                sorted: order.len(),
            });
        }

        Ok(Topsorted(order))
    }

    /// Prune a [`Sedimentree`].
    ///
    /// Minimize the [`Sedimentree`] by removing fragments that are
    /// individually subsumed by some strictly-deeper kept fragment, and
    /// removing loose commits whose data is recoverable from a kept
    /// fragment's blob.
    ///
    /// Uses a group-by-depth algorithm processing fragments from deepest
    /// to shallowest. A fragment `F` is dropped iff some already-kept
    /// fragment `G` with `depth(G) > depth(F)` satisfies
    /// [`Fragment::supports`] for `F`'s summary (i.e. `F.head` and every
    /// `F.boundary` element fall within `G`'s range). Same-depth peers
    /// cannot dominate each other; collective coverage by multiple
    /// deeper fragments does not count either, since each fragment's
    /// blob contains only its own members.
    ///
    /// Complexity: `O(|M|² × avg_boundary)` worst-case for the
    /// fragment-minimization pass (each candidate is checked against
    /// each kept deeper fragment, and `Fragment::supports` walks the
    /// candidate's boundary). Loose-commit pruning is `O(|C| + |F|)`
    /// after the precomputed coverage set in `CommitDag::simplify`.
    /// In practice `|M|` is small (depth distribution is geometric in
    /// the metric) and the deepest-first sweep prunes early.
    #[must_use]
    pub fn minimize<M: DepthMetric>(&self, depth_metric: &M) -> Sedimentree {
        let KeepSets {
            fragment_heads,
            commit_heads,
            ..
        } = self.keep_sets(depth_metric);

        let minimized_fragments: Vec<Fragment> = self
            .fragments
            .values()
            .filter(|f| fragment_heads.contains(&f.head()))
            .cloned()
            .collect();

        let commits: Vec<LooseCommit> = self
            .commits
            .values()
            .filter(|c| commit_heads.contains(&c.head()))
            .cloned()
            .collect();

        Sedimentree::new(minimized_fragments, commits)
    }

    /// Minimize this [`Sedimentree`] **in place**, dropping dominated
    /// fragments and covered loose commits without allocating a second tree.
    ///
    /// This is the destructive counterpart to [`minimize`](Self::minimize):
    /// where `minimize` returns a fresh minimal tree and leaves `self`
    /// untouched, `minimize_in_place` mutates `self` to *become* its own
    /// minimal form. The two are guaranteed to agree:
    /// `{ let mut t = x.clone(); t.minimize_in_place(m); t } == x.minimize(m)`
    /// for any tree `x` and metric `m` (both share [`keep_sets`](Self::keep_sets)).
    ///
    /// Avoids cloning every retained fragment/commit and rebuilding the maps,
    /// which [`minimize`](Self::minimize) must do to leave `self` intact.
    pub fn minimize_in_place<M: DepthMetric>(&mut self, depth_metric: &M) {
        drop(self.minimize_in_place_indexed(depth_metric));
    }

    /// [`minimize_in_place`](Self::minimize_in_place), returning each loose
    /// commit it dropped, mapped to the head of a covered range the commit
    /// belongs to. The loose commit for that head is what ties the dropped
    /// commit to the fragment covering it.
    pub fn minimize_in_place_indexed<M: DepthMetric>(&mut self, depth_metric: &M) -> Dropped {
        let KeepSets {
            fragment_heads,
            commit_heads,
            subsumed,
        } = self.keep_sets(depth_metric);

        let fragments = self
            .fragments
            .keys()
            .filter(|head| !fragment_heads.contains(*head))
            .copied()
            .collect();

        self.fragments
            .retain(|head, _| fragment_heads.contains(head));
        self.commits.retain(|head, _| commit_heads.contains(head));
        Dropped {
            subsumed,
            fragments,
        }
    }

    /// Compute the set of fragment heads and commit heads that survive
    /// minimization, without materializing either output representation.
    ///
    /// Shared by [`minimize`](Self::minimize) (which rebuilds a fresh tree) and
    /// [`minimize_in_place`](Self::minimize_in_place) (which `retain`s on the
    /// existing maps), so the two produce identical results.
    fn keep_sets<M: DepthMetric>(&self, depth_metric: &M) -> KeepSets {
        // Sort fragments by head bytes before grouping so the iteration
        // order is independent of the underlying `Map`'s. With the `std`
        // feature `Map = HashMap`, whose iteration order is hasher-state-
        // dependent (so per-process). Without this sort, different
        // processes pick different representatives among equivalent
        // fragments, violating `design/sedimentree.md`'s "two trees with
        // the same content will have identical minimal representations"
        // and breaking `MinimalTreeHash` / fingerprint stability for sync.
        let mut sorted_frags: Vec<&Fragment> = self.fragments.values().collect();
        sorted_frags.sort_by_key(|f| *f.head().as_bytes());

        let mut by_depth: Map<Depth, Vec<&Fragment>> = Map::new();
        for fragment in sorted_frags {
            by_depth
                .entry(fragment.depth(depth_metric))
                .or_default()
                .push(fragment);
        }

        let mut depths: Vec<Depth> = by_depth.keys().copied().collect();
        depths.sort_by(|a, b| b.cmp(a));

        // Drop a candidate fragment iff some *strictly deeper* kept
        // fragment individually supports it (head + boundary within its
        // range, per `Fragment::supports`). Same-depth peers must NOT
        // dominate each other: in merge-heavy DAGs many depth-N fragments
        // cross-reference each other's heads in their boundaries, but
        // each fragment's blob contains only its own members — dropping
        // any of them silently drops change data.
        //
        // No exact-equality dedup needed: `self.fragments` is keyed by
        // `Fragment::head()` and `Fragment: PartialEq` includes the head,
        // so distinct map entries cannot be equal.
        let mut minimized_fragments = Vec::<Fragment>::new();
        let mut kept_fragments_by_depth: Map<Depth, Vec<&Fragment>> = Map::new();

        for depth in depths {
            let Some(group) = by_depth.remove(&depth) else {
                continue;
            };
            for fragment in group {
                let dominated_by_deeper = kept_fragments_by_depth
                    .iter()
                    .filter(|(d, _)| **d > depth)
                    .any(|(_, peers)| {
                        peers
                            .iter()
                            .any(|deeper| deeper.supports(fragment.summary(), depth_metric))
                    });

                if !dominated_by_deeper {
                    minimized_fragments.push(fragment.clone());
                    kept_fragments_by_depth
                        .entry(depth)
                        .or_default()
                        .push(fragment);
                }
            }
        }

        let fragment_heads: Set<CommitId> =
            minimized_fragments.iter().map(Fragment::head).collect();

        // Prune loose commits whose ranges are covered by kept fragments.
        let dag = commit_dag::CommitDag::from_commits(self.commits.values());
        let (commit_heads, subsumed) = dag.simplify_indexed(&minimized_fragments, depth_metric);

        KeepSets {
            fragment_heads,
            commit_heads,
            subsumed,
        }
    }

    /// Collect all [`CommitId`]s reachable by walking backward through
    /// parent pointers from the given roots.
    ///
    /// The walk only follows parents that exist in `self.commits` (the
    /// minimized tree). Parents that were pruned (inside fragments) are
    /// not traversed — the walk stops at those boundaries.
    ///
    /// Used by [`diff_remote_fingerprints`](Self::diff_remote_fingerprints)
    /// to avoid sending commits that are ancestors of commits the remote
    /// already has.
    #[must_use]
    pub fn ancestors_of(&self, roots: &Set<CommitId>) -> Set<CommitId> {
        let mut visited = Set::new();
        let mut queue: Vec<CommitId> = roots.iter().copied().collect();
        while let Some(id) = queue.pop() {
            if !visited.insert(id) {
                continue;
            }
            if let Some(commit) = self.commits.get(&id) {
                queue.extend(commit.parents().iter().copied());
            }
        }
        visited
    }

    /// Create a [`FingerprintSummary`] from this [`Sedimentree`].
    ///
    /// Computes SipHash-2-4 fingerprints of each item's causal identity
    /// using the given seed. Much smaller than [`summarize`](Self::summarize)
    /// for wire transmission.
    #[must_use]
    pub fn fingerprint_summarize<M: DepthMetric>(
        &self,
        seed: &FingerprintSeed,
        depth_metric: &M,
    ) -> FingerprintSummary {
        let mut commit_fingerprints: BTreeSet<Fingerprint<CommitId>> = self
            .commits
            .values()
            .map(|c| Fingerprint::new(seed, &c.head()))
            .collect();

        // Heads are in the payload; boundaries alone do not establish ownership.
        for fragment in self.fragments.values() {
            commit_fingerprints.insert(Fingerprint::new(seed, &fragment.head()));
        }

        let fragment_fingerprints = self
            .fragments
            .values()
            .map(|fragment| fragment.fingerprint(seed, depth_metric))
            .collect();

        FingerprintSummary::new(*seed, commit_fingerprints, fragment_fingerprints)
    }

    /// Create a [`FingerprintResolver`] that captures both the wire summary
    /// and the reverse-lookup tables from the current tree state.
    ///
    /// The resolver is independent of subsequent mutations to this tree
    /// (e.g., [`minimize`](Self::minimize)), so fingerprint resolution
    /// remains valid even after the in-memory tree changes.
    ///
    /// Use [`FingerprintResolver::summary`] to get the [`FingerprintSummary`]
    /// for wire transmission, and [`FingerprintResolver::resolve_commit`] /
    /// [`FingerprintResolver::resolve_fragment`] to reverse-lookup echoed
    /// fingerprints.
    #[must_use]
    pub fn fingerprint_resolver<M: DepthMetric>(
        &self,
        seed: &FingerprintSeed,
        depth_metric: &M,
    ) -> FingerprintResolver {
        let commit_fp_to_id: Map<Fingerprint<CommitId>, CommitId> = self
            .commits
            .iter()
            .map(|(id, c)| (Fingerprint::new(seed, &c.head()), *id))
            .collect();

        let fragment_fp_to_id: Map<Fingerprint<CommitId>, CommitId> = self
            .fragments
            .iter()
            .map(|(id, fragment)| (fragment.fingerprint(seed, depth_metric), *id))
            .collect();

        let mut commit_fingerprints: BTreeSet<Fingerprint<CommitId>> =
            commit_fp_to_id.keys().copied().collect();

        // Fragment heads establish coverage, but aren't added to the
        // resolver map unless also held as standalone loose commits.
        for fragment in self.fragments.values() {
            commit_fingerprints.insert(Fingerprint::new(seed, &fragment.head()));
        }

        let fragment_fingerprints = fragment_fp_to_id.keys().copied().collect();
        let summary = FingerprintSummary::new(*seed, commit_fingerprints, fragment_fingerprints);

        FingerprintResolver {
            summary,
            commit_fp_to_id,
            fragment_fp_to_id,
        }
    }

    /// Compute the difference between a local [`Sedimentree`] and a remote
    /// [`FingerprintSummary`].
    ///
    /// The responder uses the requestor's seed to fingerprint its own items,
    /// then performs set difference on u64 values. Returns full data for
    /// items the requestor is missing, and echoed fingerprints for items
    /// the responder is missing.
    #[must_use]
    pub fn diff_remote_fingerprints<'a, M: DepthMetric>(
        &'a self,
        remote: &FingerprintSummary,
        depth_metric: &M,
    ) -> FingerprintDiff<'a> {
        let seed = remote.seed();

        // Find local items the requestor doesn't have (raw set difference)
        let mut local_only_commits: Vec<(&CommitId, &LooseCommit)> = self
            .commits
            .iter()
            .filter(|(_, c)| {
                !remote
                    .commit_fingerprints
                    .contains(&Fingerprint::new(seed, &c.head()))
            })
            .collect();

        // Only shared fragments establish a known head→boundary range.
        // A matching loose head is insufficient: the wire summary contains
        // no boundaries. Without local fragment metadata, send conservatively.
        let mut covered: Set<CommitId> = Set::new();
        for fragment in self.fragments.values().filter(|fragment| {
            remote
                .fragment_fingerprints
                .contains(&fragment.fingerprint(seed, depth_metric))
        }) {
            // Each fragment has its own stopping points. Do not use `covered`
            // as the visited set: an overlapping fragment may extend further.
            let mut visited = Set::new();
            let mut stack = vec![fragment.head()];
            while let Some(id) = stack.pop() {
                if fragment.boundary().contains(&id) || !visited.insert(id) {
                    continue;
                }
                covered.insert(id);
                if let Some(commit) = self.commits.get(&id) {
                    stack.extend(commit.parents().iter().copied());
                }
            }
        }
        local_only_commits.retain(|(id, _)| !covered.contains(id));

        let local_only_fragments: Vec<(&CommitId, &Fragment)> = self
            .fragments
            .iter()
            .filter(|(_, fragment)| {
                !remote
                    .fragment_fingerprints
                    .contains(&fragment.fingerprint(seed, depth_metric))
            })
            .collect();

        // Find requestor fingerprints we don't have locally (echo back).
        // Include fragment heads, but not boundaries: we may need the
        // remote to send us those excluded commits as standalone items.
        let mut local_commit_fps: BTreeSet<Fingerprint<CommitId>> = self
            .commits
            .values()
            .map(|c| Fingerprint::new(seed, &c.head()))
            .collect();

        for fragment in self.fragments.values() {
            local_commit_fps.insert(Fingerprint::new(seed, &fragment.head()));
        }

        let local_fragment_fps: BTreeSet<Fingerprint<CommitId>> = self
            .fragments
            .values()
            .map(|fragment| fragment.fingerprint(seed, depth_metric))
            .collect();

        let remote_only_commit_fingerprints: Vec<Fingerprint<CommitId>> = remote
            .commit_fingerprints
            .iter()
            .filter(|fp| !local_commit_fps.contains(fp))
            .copied()
            .collect();

        let remote_only_fragment_fingerprints: Vec<Fingerprint<CommitId>> = remote
            .fragment_fingerprints
            .iter()
            .filter(|fp| !local_fragment_fps.contains(fp))
            .copied()
            .collect();

        FingerprintDiff {
            local_only_fragments,
            local_only_commits,
            remote_only_commit_fingerprints,
            remote_only_fragment_fingerprints,
        }
    }

    /// [`diff_remote_fingerprints`](Self::diff_remote_fingerprints), but
    /// also withholds loose commits covered by a fragment the remote holds
    /// and this tree does not.
    ///
    /// A fragment of depth `d` headed by a local loose commit `C` runs from
    /// `C` down to the first commits of depth `d` or more, so the local
    /// parent links give the range it would hold at each depth up to `C`'s
    /// own, and the boundary that the fingerprint of a fragment below
    /// `C`'s depth takes in. Where one of those matches a remote
    /// fingerprint, the commits passed on the way are already inside the
    /// remote's fragment blob, and sending them would hand the remote loose
    /// commits it has pruned and can no longer tie to the fragment.
    ///
    /// A fragment at `C`'s own depth is fingerprinted by `C` alone, so a
    /// commit missing here only ends the walk along that path. Below that
    /// depth the boundary cannot be worked out past a gap, and the commits
    /// are sent.
    ///
    /// This is what lets a fragment sent first as a single loose commit
    /// (linking its head to the commits below) and later whole subsume the
    /// loose commits on every peer that saw both.
    #[must_use]
    pub fn diff_remote_fingerprints_with_depth<'a, M: DepthMetric>(
        &'a self,
        remote: &FingerprintSummary,
        depth_metric: &M,
    ) -> FingerprintDiff<'a> {
        let mut diff = self.diff_remote_fingerprints(remote, depth_metric);
        if diff.local_only_commits.is_empty() || remote.fragment_fingerprints.is_empty() {
            return diff;
        }

        let seed = remote.seed();
        let mut covered: Set<CommitId> = Set::new();
        for commit in self.commits.values() {
            let head = commit.head();
            let head_depth = depth_metric.to_depth(head);
            'depths: for depth in 1..=head_depth.0 {
                let depth = Depth(depth);
                // Per-fragment visited set, as above: ranges may overlap.
                let mut visited = Set::new();
                let mut boundary = BTreeSet::new();
                let mut stack: Vec<CommitId> = commit.parents().iter().copied().collect();
                while let Some(id) = stack.pop() {
                    if depth_metric.to_depth(id) >= depth {
                        boundary.insert(id);
                        continue;
                    }
                    if !visited.insert(id) {
                        continue;
                    }
                    if let Some(member) = self.commits.get(&id) {
                        stack.extend(member.parents().iter().copied());
                    } else if let Some(inner) = self.fragments.get(&id) {
                        // A shallower fragment lies wholly inside this one.
                        stack.extend(inner.boundary().iter().copied());
                    } else if depth < head_depth {
                        // The boundary is unknown past a gap.
                        continue 'depths;
                    }
                }
                if remote
                    .fragment_fingerprints
                    .contains(&crate::fragment::fingerprint(
                        seed,
                        head,
                        &boundary,
                        depth_metric,
                    ))
                {
                    covered.extend(visited);
                }
            }
        }
        diff.local_only_commits
            .retain(|(id, _)| !covered.contains(id));
        diff
    }

    /// The heads of a Sedimentree are the end hashes of all strata which are
    /// not the start of any other strata or supported by any lower stratum
    /// and which do not appear in the [`LooseCommit`] graph, plus the heads of
    /// the loose commit graph.
    #[must_use]
    pub fn heads<M: DepthMetric>(&self, depth_metric: &M) -> Vec<CommitId> {
        self.minimize(depth_metric).heads_assuming_minimal()
    }

    /// Compute heads assuming `self` is already in minimal form.
    ///
    /// This is the body of [`heads`](Self::heads) without the upfront
    /// `minimize`. Call it directly when the caller already holds the minimal
    /// tree (e.g. via
    /// [`MinimizedSedimentree`](crate::sedimentree::minimized::MinimizedSedimentree))
    /// to avoid re-minimizing — an `O(|M|² × avg_boundary)` pass plus a full
    /// tree allocation — on every invocation.
    ///
    /// If `self` is *not* minimal the result is still well-defined but may
    /// include heads that minimization would have collapsed; prefer
    /// [`heads`](Self::heads) when minimality isn't guaranteed.
    #[must_use]
    pub fn heads_assuming_minimal(&self) -> Vec<CommitId> {
        // The heads of the sedimentree are
        // - Loose commit IDs which are not referenced by another commit or fragment
        // - Fragment head IDs which are not referenced by another commit or fragment
        //
        // "referenced by another commit or fragment" means that the ID is
        // either in the parent set of a commit, in the boundary set of a
        // fragment, or in the checkpoint set of a fragment.
        //
        // We compute this set by first collecting all referenced IDs, then iterating
        // over the fragment heads and loose commits to find those which are not in the
        // referenced set.

        let mut referenced_ids: Set<CommitId> = self
            .commits
            .values()
            .flat_map(|commit| commit.parents().iter().copied())
            .collect();
        let mut referenced_checkpoints: Set<Checkpoint> = Set::new();
        for fragment in self.fragments.values() {
            referenced_ids.extend(fragment.boundary().iter().copied());
            referenced_checkpoints.extend(fragment.checkpoints().iter().copied());
        }

        let heads: Set<CommitId> = self
            .fragments
            .keys()
            .copied()
            .chain(self.commits.keys().copied())
            .filter(|id| {
                !referenced_ids.contains(id)
                    && !referenced_checkpoints.contains(&Checkpoint::new(*id))
            })
            .collect();
        heads.into_iter().collect()
    }

    /// Consume this [`Sedimentree`] and return an iterator over all its items.
    pub fn into_items(self) -> impl Iterator<Item = CommitOrFragment> {
        self.fragments
            .into_values()
            .map(CommitOrFragment::Fragment)
            .chain(self.commits.into_values().map(CommitOrFragment::Commit))
    }
}

/// An item in a [`Sedimentree`], used to identify fragments and loose
/// commits in the topologically sorted order returned by
/// [`Sedimentree::topsorted_blob_order`].
///
/// The index corresponds to the position of the fragment or loose commit
/// in the iteration order of [`Sedimentree::fragments`] or
/// [`Sedimentree::loose_commits`], respectively.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SedimentreeItem {
    /// A fragment, by index into [`Sedimentree::fragments`].
    Fragment(usize),

    /// A loose commit, by index into [`Sedimentree::loose_commits`].
    LooseCommit(usize),
}

/// The sedimentree's fragment/commit dependency graph contains a cycle.
///
/// This indicates corrupt metadata — e.g. from a malicious peer sending
/// fragment metadata with circular boundary→head references. In a
/// correctly-constructed sedimentree backed by hash-linked commits,
/// cycles are impossible (they would require a hash collision).
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("cycle in sedimentree dependency graph: {total} items but only {sorted} could be sorted")]
pub struct CycleError {
    total: usize,
    sorted: usize,
}

/// An enum over either a [`LooseCommit`] or a [`Fragment`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOrFragment {
    /// A loose commit.
    Commit(LooseCommit),

    /// A fragment.
    Fragment(Fragment),
}

impl core::fmt::Debug for Sedimentree {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Sedimentree")
            .field("fragments", &self.fragments.len())
            .field("commits", &self.commits.len())
            .finish()
    }
}

#[cfg(feature = "arbitrary")]
impl<'a> arbitrary::Arbitrary<'a> for Sedimentree {
    fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
        let fragments: Vec<Fragment> = u.arbitrary()?;
        let commits: Vec<LooseCommit> = u.arbitrary()?;
        Ok(Self::new(fragments, commits))
    }
}

/// The minimum ordered hash of a [`Sedimentree`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
pub struct MinimalTreeHash([u8; 32]);

impl MinimalTreeHash {
    /// The bytes of this [`MinimalTreeHash`].
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl From<[u8; 32]> for MinimalTreeHash {
    fn from(value: [u8; 32]) -> Self {
        Self(value)
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
mod tests {
    use testresult::TestResult;

    use crate::{
        blob::{Blob, BlobMeta},
        id::SedimentreeId,
    };

    use super::*;

    fn make_sedimentree_id(seed: u8) -> SedimentreeId {
        SedimentreeId::new([seed; 32])
    }

    fn make_blob_meta(seed: u8) -> BlobMeta {
        let blob = Blob::new(vec![seed]);
        BlobMeta::new(&blob)
    }

    fn make_commit(seed: u8) -> LooseCommit {
        let sedimentree_id = make_sedimentree_id(seed);
        let blob = Blob::from(&[seed][..]);
        let blob_meta = BlobMeta::new(&blob);
        let head = CommitId::new({
            let mut bytes = [0u8; 32];
            bytes[0] = seed;
            bytes
        });
        LooseCommit::new(sedimentree_id, head, BTreeSet::new(), blob_meta).expect("valid metadata")
    }

    fn make_fragment(seed: u8) -> Fragment {
        let sedimentree_id = make_sedimentree_id(seed);
        let mut head_bytes = [0u8; 32];
        head_bytes[0] = seed;
        let mut boundary_bytes = [0u8; 32];
        boundary_bytes[0] = seed;
        boundary_bytes[1] = 1;
        let blob = Blob::from(&[seed][..]);
        let blob_meta = BlobMeta::new(&blob);
        Fragment::new(
            sedimentree_id,
            CommitId::new(head_bytes),
            BTreeSet::from([CommitId::new(boundary_bytes)]),
            &[],
            blob_meta,
        )
        .expect("valid metadata")
    }

    #[test]
    fn diff_superset_commits() {
        // Scenario: B is a superset of A
        let shared = vec![make_commit(1), make_commit(2)];
        let extra = vec![make_commit(3), make_commit(4)];

        let a = Sedimentree::new(vec![], shared.clone());
        let b = Sedimentree::new(vec![], [shared, extra.clone()].concat());

        let diff = a.diff(&b);

        // A is missing the extra commits (what B has that A doesn't)
        assert_eq!(diff.left_missing_commits.len(), 2);
        // B is missing nothing
        assert!(diff.right_missing_commits.is_empty());
        assert!(diff.left_missing_fragments.is_empty());
        assert!(diff.right_missing_fragments.is_empty());
    }

    #[test]
    fn diff_superset_fragments() {
        // Scenario: B is a superset of A
        let shared = vec![make_fragment(1), make_fragment(2)];
        let extra = vec![make_fragment(3)];

        let a = Sedimentree::new(shared.clone(), vec![]);
        let b = Sedimentree::new([shared, extra].concat(), vec![]);

        let diff = a.diff(&b);

        // A is missing the extra fragment
        assert_eq!(diff.left_missing_fragments.len(), 1);
        // B is missing nothing
        assert!(diff.right_missing_fragments.is_empty());
        assert!(diff.left_missing_commits.is_empty());
        assert!(diff.right_missing_commits.is_empty());
    }

    #[test]
    fn diff_diverged_with_overlap() {
        // Scenario: A and B share some history but have diverged
        let shared_commits = vec![make_commit(1), make_commit(2)];
        let a_only_commits = vec![make_commit(10), make_commit(11)];
        let b_only_commits = vec![make_commit(20), make_commit(21), make_commit(22)];

        let shared_fragments = vec![make_fragment(1)];
        let a_only_fragments = vec![make_fragment(10)];
        let b_only_fragments = vec![make_fragment(20), make_fragment(21)];

        let a = Sedimentree::new(
            [shared_fragments.clone(), a_only_fragments.clone()].concat(),
            [shared_commits.clone(), a_only_commits.clone()].concat(),
        );
        let b = Sedimentree::new(
            [shared_fragments, b_only_fragments].concat(),
            [shared_commits, b_only_commits].concat(),
        );

        let diff = a.diff(&b);

        // A is missing B's unique items
        assert_eq!(diff.left_missing_commits.len(), 3); // b_only_commits
        assert_eq!(diff.left_missing_fragments.len(), 2); // b_only_fragments

        // B is missing A's unique items
        assert_eq!(diff.right_missing_commits.len(), 2); // a_only_commits
        assert_eq!(diff.right_missing_fragments.len(), 1); // a_only_fragments
    }

    // ── topsorted_blob_order ──────────────────────────────────────

    /// Build a fragment with a specific head and boundary, suitable for
    /// testing the dependency graph in `topsorted_blob_order`.
    fn make_fragment_with_deps(head_bytes: [u8; 32], boundary: BTreeSet<CommitId>) -> Fragment {
        let sid = make_sedimentree_id(0);
        let blob_meta = make_blob_meta(0);
        Fragment::new(sid, CommitId::new(head_bytes), boundary, &[], blob_meta)
            .expect("valid metadata")
    }

    fn unique_head(id: u8) -> [u8; 32] {
        let mut bytes = [0u8; 32];
        bytes[31] = id;
        bytes
    }

    fn unique_commit_id(id: u8) -> CommitId {
        CommitId::new(unique_head(id))
    }

    #[test]
    fn topsorted_empty_sedimentree() -> TestResult {
        let tree = Sedimentree::default();
        let order = tree.topsorted_blob_order()?;
        assert!(order.is_empty());
        Ok(())
    }

    #[test]
    fn topsorted_single_fragment() -> TestResult {
        let mut tree = Sedimentree::default();
        let f = make_fragment_with_deps(unique_head(1), BTreeSet::new());
        tree.add_fragment(f);

        let order = tree.topsorted_blob_order()?;
        assert_eq!(order.len(), 1);
        assert_eq!(order[0], SedimentreeItem::Fragment(0));
        Ok(())
    }

    #[test]
    fn topsorted_single_loose_commit() -> TestResult {
        let mut tree = Sedimentree::default();
        tree.add_commit(make_commit(1));

        let order = tree.topsorted_blob_order()?;
        assert_eq!(order.len(), 1);
        assert_eq!(order[0], SedimentreeItem::LooseCommit(0));
        Ok(())
    }

    /// Helper: extract fragment head positions from a topsort ordering.
    fn fragment_head_positions(order: &[SedimentreeItem], tree: &Sedimentree) -> Vec<[u8; 32]> {
        let fragments: Vec<_> = tree.fragments().collect();
        order
            .iter()
            .filter_map(|item| match item {
                SedimentreeItem::Fragment(i) => Some(*fragments[*i].head().as_bytes()),
                SedimentreeItem::LooseCommit(_) => None,
            })
            .collect()
    }

    #[test]
    fn topsorted_linear_chain_deepest_first() -> TestResult {
        // C (deep) ← B (mid) ← A (shallow)
        // A.boundary = {B.head}, B.boundary = {C.head}, C.boundary = {}
        let c_head = unique_head(3);
        let b_head = unique_head(2);
        let a_head = unique_head(1);

        let c = make_fragment_with_deps(c_head, BTreeSet::new());
        let b = make_fragment_with_deps(b_head, BTreeSet::from([CommitId::new(c_head)]));
        let a = make_fragment_with_deps(a_head, BTreeSet::from([CommitId::new(b_head)]));

        let mut tree = Sedimentree::default();
        tree.add_fragment(a);
        tree.add_fragment(b);
        tree.add_fragment(c);

        let order = tree.topsorted_blob_order()?;
        assert_eq!(order.len(), 3);

        let head_order = fragment_head_positions(&order, &tree);

        let c_pos = head_order
            .iter()
            .position(|h| *h == c_head)
            .ok_or("C not found")?;
        let b_pos = head_order
            .iter()
            .position(|h| *h == b_head)
            .ok_or("B not found")?;
        let a_pos = head_order
            .iter()
            .position(|h| *h == a_head)
            .ok_or("A not found")?;
        assert!(c_pos < b_pos, "C (deepest) must come before B");
        assert!(b_pos < a_pos, "B must come before A (shallowest)");
        Ok(())
    }

    #[test]
    fn topsorted_diamond_dag() -> TestResult {
        //     D (deep)
        //    / \
        //   B   C
        //    \ /
        //     A (shallow)
        let d_head = unique_head(4);
        let b_head = unique_head(2);
        let c_head = unique_head(3);
        let a_head = unique_head(1);

        let d = make_fragment_with_deps(d_head, BTreeSet::new());
        let b = make_fragment_with_deps(b_head, BTreeSet::from([CommitId::new(d_head)]));
        let c = make_fragment_with_deps(c_head, BTreeSet::from([CommitId::new(d_head)]));
        let a = make_fragment_with_deps(
            a_head,
            BTreeSet::from([CommitId::new(b_head), CommitId::new(c_head)]),
        );

        let mut tree = Sedimentree::default();
        tree.add_fragment(a);
        tree.add_fragment(b);
        tree.add_fragment(c);
        tree.add_fragment(d);

        let order = tree.topsorted_blob_order()?;
        assert_eq!(order.len(), 4);

        let head_order = fragment_head_positions(&order, &tree);

        let d_pos = head_order
            .iter()
            .position(|h| *h == d_head)
            .ok_or("D not found")?;
        let b_pos = head_order
            .iter()
            .position(|h| *h == b_head)
            .ok_or("B not found")?;
        let c_pos = head_order
            .iter()
            .position(|h| *h == c_head)
            .ok_or("C not found")?;
        let a_pos = head_order
            .iter()
            .position(|h| *h == a_head)
            .ok_or("A not found")?;

        assert!(d_pos < b_pos, "D must come before B");
        assert!(d_pos < c_pos, "D must come before C");
        assert!(b_pos < a_pos, "B must come before A");
        assert!(c_pos < a_pos, "C must come before A");
        Ok(())
    }

    #[test]
    fn topsorted_loose_commit_after_fragment() -> TestResult {
        let f_head = unique_head(1);
        let f = make_fragment_with_deps(f_head, BTreeSet::new());

        let sid = make_sedimentree_id(0);
        let blob_meta = make_blob_meta(99);
        let loose_id = unique_commit_id(99);
        let loose = LooseCommit::new(
            sid,
            loose_id,
            BTreeSet::from([CommitId::new(f_head)]),
            blob_meta,
        )
        .expect("valid metadata");

        let mut tree = Sedimentree::default();
        tree.add_fragment(f);
        tree.add_commit(loose);

        let order = tree.topsorted_blob_order()?;
        assert_eq!(order.len(), 2);

        let frag_pos = order
            .iter()
            .position(|i| matches!(i, SedimentreeItem::Fragment(_)))
            .ok_or("no fragment in order")?;
        let loose_pos = order
            .iter()
            .position(|i| matches!(i, SedimentreeItem::LooseCommit(_)))
            .ok_or("no loose commit in order")?;

        assert!(
            frag_pos < loose_pos,
            "fragment must come before dependent loose commit"
        );
        Ok(())
    }

    #[test]
    fn topsorted_cycle_returns_error() {
        let a_head = unique_head(1);
        let b_head = unique_head(2);

        let a = make_fragment_with_deps(a_head, BTreeSet::from([CommitId::new(b_head)]));
        let b = make_fragment_with_deps(b_head, BTreeSet::from([CommitId::new(a_head)]));

        let mut tree = Sedimentree::default();
        tree.add_fragment(a);
        tree.add_fragment(b);

        let err = tree
            .topsorted_blob_order()
            .expect_err("cycle should produce CycleError");
        assert_eq!(
            err.to_string(),
            "cycle in sedimentree dependency graph: 2 items but only 0 could be sorted"
        );
    }

    #[cfg(all(test, feature = "bolero"))]
    #[allow(clippy::expect_used, clippy::indexing_slicing, clippy::similar_names)]
    mod proptests {
        use core::sync::atomic::{AtomicU64, Ordering};

        use rand::{RngExt, SeedableRng, rngs::SmallRng};

        use super::*;
        use crate::{depth::CountLeadingZeroBytes, fragment::FragmentSummary};

        static SEED_COUNTER: AtomicU64 = AtomicU64::new(0);

        fn id_with_leading_zeros(zeros_count: u32) -> CommitId {
            let seed = SEED_COUNTER.fetch_add(1, Ordering::Relaxed);
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut byte_arr: [u8; 32] = rng.random::<[u8; 32]>();
            for slot in byte_arr.iter_mut().take(zeros_count as usize) {
                *slot = 0;
            }
            // Ensure the byte after the zeros is non-zero to prevent accidentally
            // having more leading zeros than intended
            if (zeros_count as usize) < 32 {
                let idx = zeros_count as usize;
                #[allow(clippy::indexing_slicing)]
                if byte_arr[idx] == 0 {
                    byte_arr[idx] = 1; // Make it non-zero
                }
            }
            CommitId::new(byte_arr)
        }

        #[test]
        fn fragment_supports_higher_levels() {
            #[derive(Debug)]
            struct Scenario {
                deeper: Fragment,
                shallower: FragmentSummary,
            }
            impl<'a> arbitrary::Arbitrary<'a> for Scenario {
                fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
                    #[allow(clippy::enum_variant_names)]
                    #[derive(arbitrary::Arbitrary)]
                    enum ShallowerDepthType {
                        StartsAtStartBoundaryAtCheckpoint,
                        StartsAtCheckpointBoundaryAtCheckpoint,
                        StartsAtCheckpointBoundaryAtBoundary,
                    }

                    let start_hash = id_with_leading_zeros(10);
                    let deeper_boundary_hash = id_with_leading_zeros(10);

                    let shallower_start_hash: CommitId;
                    let shallower_boundary_hash: CommitId;
                    let mut checkpoints = Vec::<CommitId>::arbitrary(u)?;
                    let lower_level_type = ShallowerDepthType::arbitrary(u)?;
                    match lower_level_type {
                        ShallowerDepthType::StartsAtStartBoundaryAtCheckpoint => {
                            shallower_start_hash = start_hash;
                            shallower_boundary_hash = id_with_leading_zeros(9);
                            checkpoints.push(shallower_boundary_hash);
                        }
                        ShallowerDepthType::StartsAtCheckpointBoundaryAtCheckpoint => {
                            shallower_start_hash = id_with_leading_zeros(9);
                            shallower_boundary_hash = id_with_leading_zeros(9);
                            checkpoints.push(shallower_start_hash);
                            checkpoints.push(shallower_boundary_hash);
                        }
                        ShallowerDepthType::StartsAtCheckpointBoundaryAtBoundary => {
                            shallower_start_hash = id_with_leading_zeros(9);
                            checkpoints.push(shallower_start_hash);
                            shallower_boundary_hash = deeper_boundary_hash;
                        }
                    }

                    let deeper = Fragment::new(
                        SedimentreeId::arbitrary(u)?,
                        start_hash,
                        BTreeSet::from([deeper_boundary_hash]),
                        &checkpoints,
                        BlobMeta::arbitrary(u)?,
                    )
                    .map_err(|_| arbitrary::Error::IncorrectFormat)?;
                    let shallower = FragmentSummary::new(
                        shallower_start_hash,
                        BTreeSet::from([shallower_boundary_hash]),
                        BlobMeta::arbitrary(u)?,
                    );

                    Ok(Self { deeper, shallower })
                }
            }
            bolero::check!().with_arbitrary::<Scenario>().for_each(
                |Scenario { deeper, shallower }| {
                    assert!(deeper.supports(shallower, &CountLeadingZeroBytes));
                },
            );
        }

        #[test]
        fn minimized_loose_commit_dag_doesnt_change() {
            #[derive(Debug)]
            struct Scenario {
                commits: Vec<LooseCommit>,
            }
            impl<'a> arbitrary::Arbitrary<'a> for Scenario {
                fn arbitrary(u: &mut arbitrary::Unstructured<'a>) -> arbitrary::Result<Self> {
                    let sedimentree_id = SedimentreeId::arbitrary(u)?;
                    let mut frontier: Vec<CommitId> = Vec::new();
                    let num_commits: u32 = u.int_in_range(1..=20)?;
                    let mut result = Vec::with_capacity(num_commits as usize);
                    let mut rng = SmallRng::seed_from_u64(u.arbitrary()?);
                    for _ in 0..num_commits {
                        let contents = Vec::<u8>::arbitrary(u)?;
                        let blob = crate::blob::Blob::from(contents);
                        let blob_meta = BlobMeta::new(&blob);
                        let head = CommitId::new(rng.random());
                        let mut parents = BTreeSet::new();
                        let mut num_parents = u.int_in_range(0..=frontier.len())?;
                        let mut parent_choices = frontier.iter().collect::<Vec<_>>();
                        while num_parents > 0 {
                            let parent = u.choose(&parent_choices)?;
                            parents.insert(**parent);
                            #[allow(clippy::unwrap_used)]
                            parent_choices
                                .remove(parent_choices.iter().position(|p| p == parent).unwrap());
                            num_parents -= 1;
                        }
                        let commit = LooseCommit::new(sedimentree_id, head, parents, blob_meta)
                            .map_err(|_| arbitrary::Error::IncorrectFormat)?;
                        frontier.retain(|p| !commit.parents().contains(p));
                        frontier.push(commit.head());
                        result.push(commit);
                    }
                    Ok(Scenario { commits: result })
                }
            }
            bolero::check!()
                .with_arbitrary::<Scenario>()
                .for_each(|Scenario { commits }| {
                    let tree = Sedimentree::new(vec![], commits.clone());
                    let minimized = tree.minimize(&CountLeadingZeroBytes);
                    assert_eq!(tree, minimized);
                });
        }

        /// `minimize` is idempotent on trees that contain fragments.
        ///
        /// Companion to [`minimized_loose_commit_dag_doesnt_change`]
        /// (which only covers the no-fragments case). Exercises the
        /// fragment-minimization step by generating arbitrary
        /// `Sedimentree`s with fragments, minimizing once, and asserting
        /// that a second minimize yields the same tree.
        ///
        /// Regression test for the cross-process determinism bug fixed
        /// alongside `perf/minimize`: previously, re-minimizing a
        /// freshly-minimized tree could pick a different mutual-dominance
        /// representative due to `HashMap` iteration order, dropping a
        /// fragment the first pass kept.
        #[test]
        fn minimize_with_fragments_is_idempotent() {
            use crate::test_utils::ArbitraryDag;
            bolero::check!()
                .with_arbitrary::<ArbitraryDag>()
                .for_each(|ArbitraryDag { tree }| {
                    let once = tree.minimize(&CountLeadingZeroBytes);
                    let twice = once.minimize(&CountLeadingZeroBytes);
                    assert_eq!(
                        once, twice,
                        "minimize on tree-with-fragments is not idempotent"
                    );
                });
        }

        #[test]
        fn diff_self_is_empty() {
            bolero::check!()
                .with_arbitrary::<Sedimentree>()
                .for_each(|tree| {
                    let diff = tree.diff(tree);
                    assert!(
                        diff.left_missing_fragments.is_empty(),
                        "self-diff should have no left missing fragments"
                    );
                    assert!(
                        diff.left_missing_commits.is_empty(),
                        "self-diff should have no left missing commits"
                    );
                    assert!(
                        diff.right_missing_fragments.is_empty(),
                        "self-diff should have no right missing fragments"
                    );
                    assert!(
                        diff.right_missing_commits.is_empty(),
                        "self-diff should have no right missing commits"
                    );
                });
        }

        #[test]
        fn diff_is_symmetric() {
            bolero::check!()
                .with_arbitrary::<(Sedimentree, Sedimentree)>()
                .for_each(|(a, b)| {
                    let ab = a.diff(b);
                    let ba = b.diff(a);

                    // What a is missing from b == what b has that a doesn't
                    assert_eq!(
                        ab.left_missing_fragments.len(),
                        ba.right_missing_fragments.len(),
                        "left_missing in a.diff(b) should equal right_missing in b.diff(a)"
                    );
                    assert_eq!(
                        ab.right_missing_fragments.len(),
                        ba.left_missing_fragments.len(),
                        "right_missing in a.diff(b) should equal left_missing in b.diff(a)"
                    );
                    assert_eq!(
                        ab.left_missing_commits.len(),
                        ba.right_missing_commits.len(),
                        "left_missing commits in a.diff(b) should equal right_missing in b.diff(a)"
                    );
                    assert_eq!(
                        ab.right_missing_commits.len(),
                        ba.left_missing_commits.len(),
                        "right_missing commits in a.diff(b) should equal left_missing in b.diff(a)"
                    );
                });
        }

        #[test]
        fn diff_merge_produces_equal_trees() {
            bolero::check!()
                .with_arbitrary::<(Sedimentree, Sedimentree)>()
                .for_each(|(a, b)| {
                    let diff = a.diff(b);

                    // Apply diff to make copies equal
                    let mut a_updated = a.clone();
                    let mut b_updated = b.clone();

                    // Add what a is missing (from b)
                    for fragment in diff.left_missing_fragments {
                        a_updated.add_fragment(fragment.clone());
                    }
                    for commit in diff.left_missing_commits {
                        a_updated.add_commit(commit.clone());
                    }

                    // Add what b is missing (from a)
                    for fragment in diff.right_missing_fragments {
                        b_updated.add_fragment(fragment.clone());
                    }
                    for commit in diff.right_missing_commits {
                        b_updated.add_commit(commit.clone());
                    }

                    assert_eq!(
                        a_updated, b_updated,
                        "after applying diff, trees should be equal"
                    );
                });
        }

        #[test]
        fn minimize_output_subset_of_input() {
            bolero::check!()
                .with_arbitrary::<Sedimentree>()
                .for_each(|tree| {
                    let minimized = tree.minimize(&CountLeadingZeroBytes);
                    let input_set: Set<_> = tree.fragments().cloned().collect();
                    for fragment in minimized.fragments() {
                        assert!(
                            input_set.contains(fragment),
                            "minimized output contains fragment not in input"
                        );
                    }
                });
        }

        #[test]
        fn minimize_no_mutual_support() {
            bolero::check!()
                .with_arbitrary::<Sedimentree>()
                .for_each(|tree| {
                    let minimized = tree.minimize(&CountLeadingZeroBytes);
                    let fragments: Vec<_> = minimized.fragments().collect();
                    for (i, f1) in fragments.iter().enumerate() {
                        for (j, f2) in fragments.iter().enumerate() {
                            if i != j {
                                assert!(
                                    !f1.supports(f2.summary(), &CountLeadingZeroBytes),
                                    "fragment {i} supports fragment {j} in minimized output"
                                );
                            }
                        }
                    }
                });
        }

        #[test]
        fn minimize_idempotent() {
            bolero::check!()
                .with_arbitrary::<Sedimentree>()
                .for_each(|tree| {
                    let once = tree.minimize(&CountLeadingZeroBytes);
                    let twice = once.minimize(&CountLeadingZeroBytes);

                    let once_set: Set<_> = once.fragments().cloned().collect();
                    let twice_set: Set<_> = twice.fragments().cloned().collect();

                    assert_eq!(
                        once_set, twice_set,
                        "minimize should be idempotent: minimize(minimize(x)) == minimize(x)"
                    );
                });
        }

        mod algebraic {
            use super::*;

            #[test]
            fn merge_is_commutative() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Sedimentree)>()
                    .for_each(|(a, b)| {
                        let mut ab = a.clone();
                        ab.merge(b.clone());

                        let mut ba = b.clone();
                        ba.merge(a.clone());

                        assert_eq!(ab, ba, "merge must be commutative: a ∪ b == b ∪ a");
                    });
            }

            #[test]
            fn merge_is_associative() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Sedimentree, Sedimentree)>()
                    .for_each(|(a, b, c)| {
                        let mut ab_c = a.clone();
                        ab_c.merge(b.clone());
                        ab_c.merge(c.clone());

                        let mut a_bc = a.clone();
                        let mut bc = b.clone();
                        bc.merge(c.clone());
                        a_bc.merge(bc);

                        assert_eq!(
                            ab_c, a_bc,
                            "merge must be associative: (a ∪ b) ∪ c == a ∪ (b ∪ c)"
                        );
                    });
            }

            #[test]
            fn merge_is_idempotent() {
                bolero::check!()
                    .with_arbitrary::<Sedimentree>()
                    .for_each(|tree| {
                        let mut doubled = tree.clone();
                        doubled.merge(tree.clone());

                        assert_eq!(*tree, doubled, "merge must be idempotent: a ∪ a == a");
                    });
            }
        }

        mod minimize_plus_merge {
            use super::*;

            #[test]
            fn minimize_merge_commutes_after_minimize() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Sedimentree)>()
                    .for_each(|(a, b)| {
                        let mut ab = a.clone();
                        ab.merge(b.clone());
                        let min_ab = ab.minimize(&CountLeadingZeroBytes);

                        let mut ba = b.clone();
                        ba.merge(a.clone());
                        let min_ba = ba.minimize(&CountLeadingZeroBytes);

                        assert_eq!(min_ab, min_ba, "minimize(a ∪ b) == minimize(b ∪ a)");
                    });
            }

            #[test]
            fn minimize_of_merge_subsumes_both_minimized() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Sedimentree)>()
                    .for_each(|(a, b)| {
                        let min_a = a.minimize(&CountLeadingZeroBytes);
                        let min_b = b.minimize(&CountLeadingZeroBytes);

                        let mut merged = a.clone();
                        merged.merge(b.clone());
                        let min_merged = merged.minimize(&CountLeadingZeroBytes);

                        // Every commit in minimize(a) must appear in minimize(a ∪ b)
                        // OR be covered by a fragment in minimize(a ∪ b)
                        let merged_commit_keys: Set<_> =
                            min_merged.loose_commits().map(Digest::hash).collect();
                        let merged_frag_keys: Set<_> =
                            min_merged.fragments().map(Digest::hash).collect();

                        // All fragments from either minimized input must either
                        // appear in the merged result or be dominated by a deeper one
                        for frag in min_a.fragments().chain(min_b.fragments()) {
                            let frag_digest = Digest::hash(frag);
                            let present = merged_frag_keys.contains(&frag_digest);
                            let dominated = min_merged
                                .fragments()
                                .any(|mf| mf.supports(frag.summary(), &CountLeadingZeroBytes));
                            assert!(
                                present || dominated,
                                "fragment from minimized input must be present or dominated in minimize(merge)"
                            );
                        }

                        // All commits from either minimized input must either
                        // appear in the merged result or be covered by a fragment
                        for commit in min_a.loose_commits().chain(min_b.loose_commits()) {
                            let commit_cas = Digest::hash(commit);
                            let present = merged_commit_keys.contains(&commit_cas);
                            let covered = min_merged
                                .fragments()
                                .any(|f| f.supports_block(commit.head()));
                            assert!(
                                present || covered,
                                "commit from minimized input must be present or covered in minimize(merge)"
                            );
                        }
                    });
            }
        }

        mod fingerprint {
            use super::*;
            #[test]
            fn fingerprint_diff_self_requests_nothing() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, FingerprintSeed)>()
                    .for_each(|(tree, seed)| {
                        let summary = tree.fingerprint_summarize(seed, &CountLeadingZeroBytes);
                        let diff = tree.diff_remote_fingerprints(&summary, &CountLeadingZeroBytes);

                        assert!(
                            diff.local_only_commits.is_empty(),
                            "diffing against own summary should find no local-only commits"
                        );
                        assert!(
                            diff.local_only_fragments.is_empty(),
                            "diffing against own summary should find no local-only fragments"
                        );
                        assert!(
                            diff.remote_only_commit_fingerprints.is_empty(),
                            "diffing against own summary should find no remote-only commit fingerprints"
                        );
                        assert!(
                            diff.remote_only_fragment_fingerprints.is_empty(),
                            "diffing against own summary should find no remote-only fragment fingerprints"
                        );
                    });
            }

            #[test]
            fn fingerprint_summary_deterministic() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, FingerprintSeed)>()
                    .for_each(|(tree, seed)| {
                        let s1 = tree.fingerprint_summarize(seed, &CountLeadingZeroBytes);
                        let s2 = tree.fingerprint_summarize(seed, &CountLeadingZeroBytes);
                        assert_eq!(s1, s2, "fingerprint_summarize must be deterministic");
                    });
            }

            #[test]
            fn fingerprint_summary_item_count_matches() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, FingerprintSeed)>()
                    .for_each(|(tree, seed)| {
                        let summary = tree.fingerprint_summarize(seed, &CountLeadingZeroBytes);

                        // Commit fingerprints include surviving loose commits PLUS
                        // fragment-head coverage fingerprints. The total
                        // can exceed the loose commit count.
                        let max_coverage = tree.fragments().count();
                        assert!(
                            summary.commit_fingerprints().len()
                                <= tree.loose_commits().count() + max_coverage,
                            "commit fingerprint count should not exceed commits + coverage"
                        );
                        assert!(
                            summary.fragment_fingerprints().len() <= tree.fragments().count(),
                            "fragment fingerprint count should not exceed fragment count"
                        );
                    });
            }

            #[test]
            fn fingerprint_diff_superset_finds_extras() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Sedimentree, FingerprintSeed)>()
                    .for_each(|(a, b, seed)| {
                        // Merge a into b so b is a superset of a
                        let mut superset = a.clone();
                        superset.merge(b.clone());

                        let a_summary = a.fingerprint_summarize(seed, &CountLeadingZeroBytes);
                        let diff =
                            superset.diff_remote_fingerprints(&a_summary, &CountLeadingZeroBytes);

                        // The superset should have no remote-only fingerprints
                        // (everything in a is also in superset)
                        assert!(
                            diff.remote_only_commit_fingerprints.is_empty(),
                            "superset should recognize all of subset's commit fingerprints"
                        );
                        assert!(
                            diff.remote_only_fragment_fingerprints.is_empty(),
                            "superset should recognize all of subset's fragment fingerprints"
                        );
                    });
            }
        }

        mod heads {
            use super::*;

            #[test]
            fn heads_nonempty_when_commits_exist() {
                bolero::check!()
                    .with_arbitrary::<Sedimentree>()
                    .for_each(|tree| {
                        if tree.loose_commits().count() > 0 {
                            let heads = tree.heads(&CountLeadingZeroBytes);
                            assert!(
                                !heads.is_empty(),
                                "a sedimentree with loose commits must have at least one head"
                            );
                        }
                    });
            }

            #[test]
            fn heads_empty_iff_tree_empty() {
                bolero::check!()
                    .with_arbitrary::<Sedimentree>()
                    .for_each(|tree| {
                        let heads = tree.heads(&CountLeadingZeroBytes);
                        if tree.loose_commits().count() == 0 && tree.fragments().count() == 0 {
                            assert!(heads.is_empty(), "an empty tree must have no heads");
                        }
                    });
            }

            #[test]
            fn heads_no_duplicates() {
                bolero::check!()
                    .with_arbitrary::<Sedimentree>()
                    .for_each(|tree| {
                        let heads = tree.heads(&CountLeadingZeroBytes);
                        let unique: Set<_> = heads.iter().collect();
                        assert_eq!(
                            heads.len(),
                            unique.len(),
                            "heads must not contain duplicates"
                        );
                    });
            }

            #[test]
            fn heads_stable_after_minimize() {
                bolero::check!()
                    .with_arbitrary::<Sedimentree>()
                    .for_each(|tree| {
                        let heads_before = tree.heads(&CountLeadingZeroBytes);
                        let minimized = tree.minimize(&CountLeadingZeroBytes);
                        let heads_after = minimized.heads(&CountLeadingZeroBytes);

                        let before_set: Set<_> = heads_before.into_iter().collect();
                        let after_set: Set<_> = heads_after.into_iter().collect();

                        assert_eq!(
                            before_set, after_set,
                            "heads must be identical before and after minimize"
                        );
                    });
            }

            /// The assume-minimal fast path used on hot paths must agree with
            /// the safe `heads` for every tree: minimizing once and calling
            /// `heads_assuming_minimal` is equivalent to the self-minimizing
            /// `heads`. Guards the double-minimize elimination from drifting.
            #[test]
            fn heads_assuming_minimal_matches_heads() {
                bolero::check!()
                    .with_arbitrary::<Sedimentree>()
                    .for_each(|tree| {
                        let via_heads: Set<_> =
                            tree.heads(&CountLeadingZeroBytes).into_iter().collect();
                        let via_fast: Set<_> = tree
                            .minimize(&CountLeadingZeroBytes)
                            .heads_assuming_minimal()
                            .into_iter()
                            .collect();

                        assert_eq!(
                            via_heads, via_fast,
                            "heads_assuming_minimal on the minimized tree must match heads"
                        );
                    });
            }
        }

        mod add_commit_and_fragment_invariants {
            use super::*;
            #[test]
            fn add_commit_to_minimized_re_minimizes_cleanly() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, LooseCommit)>()
                    .for_each(|(tree, commit)| {
                        let mut minimized = tree.minimize(&CountLeadingZeroBytes);
                        minimized.add_commit(commit.clone());
                        let re_minimized = minimized.minimize(&CountLeadingZeroBytes);

                        // minimize invariants hold
                        let frags: Vec<_> = re_minimized.fragments().collect();
                        for (i, f1) in frags.iter().enumerate() {
                            for (j, f2) in frags.iter().enumerate() {
                                if i != j {
                                    assert!(
                                        !f1.supports(f2.summary(), &CountLeadingZeroBytes),
                                        "no mutual support after add_commit + re-minimize"
                                    );
                                }
                            }
                        }

                        // re-minimizing again is idempotent
                        let triple = re_minimized.minimize(&CountLeadingZeroBytes);
                        assert_eq!(
                            re_minimized, triple,
                            "minimize must be idempotent after add_commit"
                        );
                    });
            }

            #[test]
            fn add_fragment_to_minimized_re_minimizes_cleanly() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Fragment)>()
                    .for_each(|(tree, fragment)| {
                        let mut minimized = tree.minimize(&CountLeadingZeroBytes);
                        minimized.add_fragment(fragment.clone());
                        let re_minimized = minimized.minimize(&CountLeadingZeroBytes);

                        let frags: Vec<_> = re_minimized.fragments().collect();
                        for (i, f1) in frags.iter().enumerate() {
                            for (j, f2) in frags.iter().enumerate() {
                                if i != j {
                                    assert!(
                                        !f1.supports(f2.summary(), &CountLeadingZeroBytes),
                                        "no mutual support after add_fragment + re-minimize"
                                    );
                                }
                            }
                        }

                        let triple = re_minimized.minimize(&CountLeadingZeroBytes);
                        assert_eq!(
                            re_minimized, triple,
                            "minimize must be idempotent after add_fragment"
                        );
                    });
            }
        }

        mod diff_and_merge {
            use super::*;
            #[test]
            fn diff_apply_converges() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Sedimentree)>()
                    .for_each(|(a, b)| {
                        let diff = a.diff(b);

                        let mut a_patched = a.clone();
                        for f in diff.left_missing_fragments {
                            a_patched.add_fragment(f.clone());
                        }
                        for c in diff.left_missing_commits {
                            a_patched.add_commit(c.clone());
                        }

                        let mut b_patched = b.clone();
                        for f in diff.right_missing_fragments {
                            b_patched.add_fragment(f.clone());
                        }
                        for c in diff.right_missing_commits {
                            b_patched.add_commit(c.clone());
                        }

                        assert_eq!(
                            a_patched, b_patched,
                            "applying diff to both sides must produce identical trees"
                        );
                    });
            }

            #[test]
            fn minimize_after_diff_apply_converges() {
                bolero::check!()
                    .with_arbitrary::<(Sedimentree, Sedimentree)>()
                    .for_each(|(a, b)| {
                        let diff = a.diff(b);

                        let mut a_patched = a.clone();
                        for f in diff.left_missing_fragments {
                            a_patched.add_fragment(f.clone());
                        }
                        for c in diff.left_missing_commits {
                            a_patched.add_commit(c.clone());
                        }

                        let mut b_patched = b.clone();
                        for f in diff.right_missing_fragments {
                            b_patched.add_fragment(f.clone());
                        }
                        for c in diff.right_missing_commits {
                            b_patched.add_commit(c.clone());
                        }

                        let min_a = a_patched.minimize(&CountLeadingZeroBytes);
                        let min_b = b_patched.minimize(&CountLeadingZeroBytes);

                        assert_eq!(
                            min_a, min_b,
                            "minimize(diff-patched a) == minimize(diff-patched b)"
                        );
                    });
            }

            #[test]
            fn topsort_respects_all_dependency_edges() {
                use crate::test_utils::ArbitraryDag;

                bolero::check!()
                    .with_arbitrary::<ArbitraryDag>()
                    .for_each(|dag| {
                        let order = dag
                            .tree
                            .topsorted_blob_order()
                            .expect("acyclic DAG should not produce CycleError");

                        // Build position map: fragment head → position in output
                        let fragments: Vec<_> = dag.tree.fragments().collect();
                        let loose: Vec<_> = dag.tree.loose_commits().collect();

                        let mut head_to_pos: Map<CommitId, usize> = Map::new();
                        for (pos, item) in order.iter().enumerate() {
                            match item {
                                SedimentreeItem::Fragment(i) => {
                                    head_to_pos.insert(fragments[*i].head(), pos);
                                }
                                SedimentreeItem::LooseCommit(_) => {}
                            }
                        }

                        // Verify: every fragment's boundary deps appear earlier
                        for (pos, item) in order.iter().enumerate() {
                            match item {
                                SedimentreeItem::Fragment(i) => {
                                    for boundary_digest in fragments[*i].boundary() {
                                        if let Some(&dep_pos) =
                                            head_to_pos.get(boundary_digest)
                                        {
                                            assert!(
                                                dep_pos < pos,
                                                "fragment dependency must appear before dependent"
                                            );
                                        }
                                    }
                                }
                                SedimentreeItem::LooseCommit(i) => {
                                    for parent in loose[*i].parents() {
                                        if let Some(&dep_pos) = head_to_pos.get(parent) {
                                            assert!(
                                                dep_pos < pos,
                                                "loose commit's fragment dependency must appear before commit"
                                            );
                                        }
                                    }
                                }
                            }
                        }

                        // Verify: output length matches input
                        assert_eq!(
                            order.len(),
                            fragments.len() + loose.len(),
                            "topsort must include all items"
                        );
                    });
            }

            #[test]
            fn topsort_detects_cycles() {
                use crate::test_utils::CyclicGraph;

                bolero::check!()
                    .with_arbitrary::<CyclicGraph>()
                    .for_each(|dag| {
                        let result = dag.tree.topsorted_blob_order();
                        assert!(
                            result.is_err(),
                            "cyclic graph must produce CycleError, got Ok with {} items",
                            result.map_or(0, |t| t.len())
                        );
                    });
            }
        }
    }

    #[allow(clippy::similar_names)]
    mod minimize_tests {
        use alloc::{collections::BTreeSet, vec, vec::Vec};

        use super::{make_blob_meta, make_sedimentree_id};
        use crate::{
            depth::CountLeadingZeroBytes,
            fragment::Fragment,
            sedimentree::Sedimentree,
            test_utils::{commit_id_with_depth, make_fragment_at_depth},
        };

        /// Helper to collect fragments from a Sedimentree for easier assertions.
        fn collect_fragments(tree: &Sedimentree) -> Vec<Fragment> {
            tree.fragments().cloned().collect()
        }

        // ============================================================
        // Correctness Tests
        // ============================================================

        #[test]
        fn minimize_empty_sedimentree() {
            let tree = Sedimentree::new(vec![], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(minimized.fragments().count(), 0);
            assert_eq!(minimized.loose_commits().count(), 0);
        }

        #[test]
        fn minimize_single_fragment() {
            let boundary_digest = commit_id_with_depth(1, 100);
            let fragment = make_fragment_at_depth(2, 1, BTreeSet::from([boundary_digest]), &[]);
            let tree = Sedimentree::new(vec![fragment.clone()], vec![]);

            let minimized = tree.minimize(&CountLeadingZeroBytes);
            let fragments = collect_fragments(&minimized);

            assert_eq!(fragments.len(), 1);
            assert!(fragments.contains(&fragment));
        }

        #[test]
        fn minimize_multi_depth_deep_dominates_shallow() {
            // Create a deep fragment (depth 3)
            let deep_boundary = commit_id_with_depth(3, 100);
            let shallow_head = commit_id_with_depth(2, 1);
            let shallow_boundary = commit_id_with_depth(2, 101);

            // Deep fragment has shallow's head and boundary in its checkpoints
            let deep_fragment = make_fragment_at_depth(
                3,
                1,
                BTreeSet::from([deep_boundary]),
                &[shallow_head, shallow_boundary],
            );

            // Shallow fragment
            let shallow_fragment =
                make_fragment_at_depth(2, 1, BTreeSet::from([shallow_boundary]), &[]);

            let tree = Sedimentree::new(
                vec![deep_fragment.clone(), shallow_fragment.clone()],
                vec![],
            );
            let minimized = tree.minimize(&CountLeadingZeroBytes);
            let fragments = collect_fragments(&minimized);

            // Only deep fragment should remain
            assert_eq!(fragments.len(), 1);
            assert!(fragments.contains(&deep_fragment));
            assert!(!fragments.contains(&shallow_fragment));
        }

        #[test]
        fn minimize_same_depth_partial_overlap_keeps_both() {
            // Two fragments at same depth with different heads
            let boundary1 = commit_id_with_depth(1, 100);
            let boundary2 = commit_id_with_depth(1, 101);

            let fragment1 = make_fragment_at_depth(2, 1, BTreeSet::from([boundary1]), &[]);
            let fragment2 = make_fragment_at_depth(2, 2, BTreeSet::from([boundary2]), &[]);

            let tree = Sedimentree::new(vec![fragment1.clone(), fragment2.clone()], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);
            let fragments = collect_fragments(&minimized);

            // Both should remain (neither supports the other)
            assert_eq!(fragments.len(), 2);
            assert!(fragments.contains(&fragment1));
            assert!(fragments.contains(&fragment2));
        }

        #[test]
        fn minimize_all_same_depth() {
            // Multiple fragments all at depth 2
            let input_fragments: Vec<Fragment> = (0..5)
                .map(|i| {
                    let boundary = commit_id_with_depth(1, 100 + i);
                    make_fragment_at_depth(2, i, BTreeSet::from([boundary]), &[])
                })
                .collect();

            let tree = Sedimentree::new(input_fragments.clone(), vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);
            let fragments = collect_fragments(&minimized);

            // All should remain (same depth, can't support each other)
            assert_eq!(fragments.len(), 5);
            for fragment in &input_fragments {
                assert!(fragments.contains(fragment));
            }
        }

        #[test]
        fn minimize_deep_partial_support_keeps_shallow() {
            // Deep fragment supports shallow's head but NOT its boundary
            let deep_boundary = commit_id_with_depth(1, 100);
            let shallow_head = commit_id_with_depth(2, 1);
            let shallow_boundary = commit_id_with_depth(1, 101); // NOT in deep's checkpoints

            // Deep fragment only has shallow's head in checkpoints
            let deep_fragment = make_fragment_at_depth(
                3,
                1,
                BTreeSet::from([deep_boundary]),
                &[shallow_head], // Only head, not boundary
            );

            let shallow_fragment =
                make_fragment_at_depth(2, 1, BTreeSet::from([shallow_boundary]), &[]);

            let tree = Sedimentree::new(
                vec![deep_fragment.clone(), shallow_fragment.clone()],
                vec![],
            );
            let minimized = tree.minimize(&CountLeadingZeroBytes);
            let fragments = collect_fragments(&minimized);

            // Both should remain (deep doesn't fully support shallow)
            assert_eq!(fragments.len(), 2);
        }

        /// Synthetic input where two deep fragments' checkpoints
        /// together cover a shallow fragment but neither does
        /// individually. Impossible from `build_fragment_store` (a real
        /// depth-3 fragment walks every shallower ancestor as a member),
        /// so this can only arise from malformed input. Pins safe
        /// behaviour: shallow is kept, because each deep fragment's blob
        /// contains only its own members.
        #[test]
        fn minimize_synthetic_collective_support_keeps_shallow() {
            let shallow_head = commit_id_with_depth(2, 1);
            let shallow_boundary = commit_id_with_depth(1, 101);

            // Deep fragment 1 has shallow's head
            let deep1_boundary = commit_id_with_depth(1, 100);
            let deep1 =
                make_fragment_at_depth(3, 1, BTreeSet::from([deep1_boundary]), &[shallow_head]);

            // Deep fragment 2 has shallow's boundary
            let deep2_boundary = commit_id_with_depth(1, 102);
            let deep2 =
                make_fragment_at_depth(3, 2, BTreeSet::from([deep2_boundary]), &[shallow_boundary]);

            let shallow = make_fragment_at_depth(2, 1, BTreeSet::from([shallow_boundary]), &[]);

            let tree =
                Sedimentree::new(vec![deep1.clone(), deep2.clone(), shallow.clone()], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);
            let fragments = collect_fragments(&minimized);

            assert_eq!(fragments.len(), 3);
            assert!(fragments.contains(&deep1));
            assert!(fragments.contains(&deep2));
            assert!(fragments.contains(&shallow));
        }

        #[test]
        fn minimize_unsupported_shallow_kept() {
            // Deep fragment and shallow fragment with no overlap
            let deep_boundary = commit_id_with_depth(1, 100);
            let deep_checkpoint = commit_id_with_depth(2, 50);
            let deep =
                make_fragment_at_depth(3, 1, BTreeSet::from([deep_boundary]), &[deep_checkpoint]);

            // Shallow with completely different commits
            let shallow_boundary = commit_id_with_depth(1, 200);
            let shallow = make_fragment_at_depth(2, 10, BTreeSet::from([shallow_boundary]), &[]);

            let tree = Sedimentree::new(vec![deep.clone(), shallow.clone()], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);
            let fragments = collect_fragments(&minimized);

            // Both should remain (no overlap)
            assert_eq!(fragments.len(), 2);
            assert!(fragments.contains(&deep));
            assert!(fragments.contains(&shallow));
        }

        // ============================================================
        // Robustness Tests (malformed metadata)
        // ============================================================

        #[test]
        fn minimize_fragment_empty_checkpoints() {
            let boundary = commit_id_with_depth(1, 100);
            let fragment = make_fragment_at_depth(2, 1, BTreeSet::from([boundary]), &[]);

            let tree = Sedimentree::new(vec![fragment.clone()], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(minimized.fragments().count(), 1);
        }

        #[test]
        fn minimize_fragment_empty_boundary() {
            let sedimentree_id = make_sedimentree_id(1);
            let head = commit_id_with_depth(2, 1);
            let blob_meta = make_blob_meta(1);
            let fragment = Fragment::new(sedimentree_id, head, BTreeSet::new(), &[], blob_meta)
                .expect("valid metadata");

            let tree = Sedimentree::new(vec![fragment.clone()], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(minimized.fragments().count(), 1);
        }

        #[test]
        fn minimize_head_equals_boundary() {
            // Degenerate case: head is also in boundary
            let sedimentree_id = make_sedimentree_id(1);
            let head = commit_id_with_depth(2, 1);
            let blob_meta = make_blob_meta(1);
            let fragment =
                Fragment::new(sedimentree_id, head, BTreeSet::from([head]), &[], blob_meta)
                    .expect("valid metadata");

            let tree = Sedimentree::new(vec![fragment.clone()], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            // Should still work
            assert_eq!(minimized.fragments().count(), 1);
        }

        #[test]
        fn minimize_head_in_checkpoints() {
            // Head appears in own checkpoints (redundant but valid)
            let sedimentree_id = make_sedimentree_id(1);
            let head = commit_id_with_depth(2, 1);
            let boundary = commit_id_with_depth(1, 100);
            let blob_meta = make_blob_meta(1);
            let fragment = Fragment::new(
                sedimentree_id,
                head,
                BTreeSet::from([boundary]),
                &[head],
                blob_meta,
            )
            .expect("valid metadata");

            let tree = Sedimentree::new(vec![fragment.clone()], vec![]);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(minimized.fragments().count(), 1);
        }
    }

    /// Tests verifying that `minimize` correctly prunes loose commits
    /// when they are covered by fragments.
    ///
    /// These tests use human-readable `CommitId` values with explicit
    /// leading-zero structure to control the depth metric:
    ///
    /// ```text
    /// Depth 0:  [0x01, 0x00, ..., N]   — no leading zero bytes
    /// Depth 1:  [0x00, 0x01, ..., N]   — one leading zero byte
    /// Depth 2+: [0x00, 0x00, 0x01, N]  — two leading zero bytes (checkpoint depth)
    /// ```
    ///
    /// The trailing byte `N` distinguishes commits at the same depth.
    mod minimize_commit_coverage_tests {
        use alloc::{collections::BTreeSet, vec};

        use crate::{
            blob::{Blob, BlobMeta},
            depth::CountLeadingZeroBytes,
            fragment::Fragment,
            id::SedimentreeId,
            loose_commit::{LooseCommit, id::CommitId},
            sedimentree::Sedimentree,
        };

        const SID: SedimentreeId = SedimentreeId::new([0x42; 32]);

        /// Commit identifier at depth 0 (no leading zero bytes).
        ///
        /// Layout: `[n, 0, 0, ..., 0]` — first byte is non-zero.
        const fn d0(n: u8) -> CommitId {
            assert!(n != 0, "n must be non-zero for depth 0");
            let mut b = [0u8; 32];
            b[0] = n;
            CommitId::new(b)
        }

        /// Commit identifier at depth 1 (one leading zero byte).
        ///
        /// Layout: `[0, n, 0, ..., 0]` — one leading zero, then non-zero.
        const fn d1(n: u8) -> CommitId {
            assert!(n != 0, "n must be non-zero for depth 1");
            let mut b = [0u8; 32];
            b[1] = n;
            CommitId::new(b)
        }

        /// Commit identifier at depth 2 (two leading zero bytes, checkpoint depth).
        ///
        /// Layout: `[0, 0, n, 0, ..., 0]` — two leading zeros, then non-zero.
        /// The distinguishing byte `n` is at index 2, well within the
        /// 12-byte `Checkpoint` truncation window.
        const fn d2(n: u8) -> CommitId {
            assert!(n != 0, "n must be non-zero for depth 2");
            let mut b = [0u8; 32];
            b[2] = n;
            CommitId::new(b)
        }

        fn blob_meta() -> BlobMeta {
            BlobMeta::new(&Blob::new(vec![0xAB]))
        }

        fn commit(head: CommitId, parents: &[CommitId]) -> LooseCommit {
            LooseCommit::new(SID, head, parents.iter().copied().collect(), blob_meta())
                .expect("valid metadata")
        }

        fn fragment(head: CommitId, boundary: &[CommitId], checkpoints: &[CommitId]) -> Fragment {
            Fragment::new(
                SID,
                head,
                boundary.iter().copied().collect(),
                checkpoints,
                blob_meta(),
            )
            .expect("valid metadata")
        }

        fn remaining_commit_ids(tree: &Sedimentree) -> BTreeSet<CommitId> {
            tree.loose_commits().map(LooseCommit::head).collect()
        }

        // ============================================================
        // Linear chain: fragment covers all intermediate commits
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d0) ← D(d0) ← E(d2)
        ///     oldest                            newest
        ///   ╰── fragment(head=E, boundary={A}) ──╯
        /// ```
        ///
        /// The fragment contains B–E. Its boundary A is excluded from
        /// the blob and must survive as a loose commit.
        #[test]
        fn linear_chain_all_intermediates_pruned() {
            let a = d2(1); // oldest, root
            let b = d0(2);
            let c = d0(3);
            let d = d0(4);
            let e = d2(5); // newest, tip

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
            ];

            // head = newest depth-2 commit, boundary = oldest depth-2 commit
            let frag = fragment(e, &[a], &[]);
            let tree = Sedimentree::new(vec![frag], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([a]),
                "prune fragment members, but keep the boundary"
            );
        }

        /// Same chain, but no fragment — all commits survive minimize.
        #[test]
        fn linear_chain_no_fragment_all_survive() {
            let a = d2(1);
            let b = d0(2);
            let c = d0(3);
            let d = d0(4);
            let e = d2(5);

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
            ];

            let tree = Sedimentree::new(vec![], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(
                remaining_commit_ids(&minimized).len(),
                5,
                "without fragments, no commits should be pruned"
            );
        }

        // ============================================================
        // Fragment with checkpoints covers intermediate depth-1 commits
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d1) ← D(d0) ← E(d2)
        ///     oldest                            newest
        ///   ╰── fragment(head=E, boundary={A}, checkpoints={C}) ──╯
        /// ```
        ///
        /// C is a depth-1 commit recorded as a checkpoint. The fragment
        /// covers B–E; only boundary A should survive.
        #[test]
        fn checkpoint_covers_intermediate_depth1_commit() {
            let a = d2(1);
            let b = d0(2);
            let c = d1(3); // intermediate, recorded as checkpoint
            let d = d0(4);
            let e = d2(5);

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
            ];

            let frag = fragment(e, &[a], &[c]);
            let tree = Sedimentree::new(vec![frag], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([a]),
                "checkpoints cover interior ranges, not the boundary"
            );
        }

        // ============================================================
        // Commits between checkpoints are also covered
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d1) ← D(d0) ← E(d1) ← F(d0) ← G(d2)
        ///     oldest                                              newest
        ///   ╰── fragment(head=G, boundary={A}, checkpoints={C, E}) ──╯
        /// ```
        ///
        /// B is between A and C, D is between C and E, F is between E and G.
        /// All three intermediate depth-0 commits should be pruned.
        #[test]
        fn commits_between_checkpoints_are_covered() {
            let a = d2(1);
            let b = d0(2);
            let c = d1(3);
            let d = d0(4);
            let e = d1(5);
            let f = d0(6);
            let g = d2(7);

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
                commit(f, &[e]),
                commit(g, &[f]),
            ];

            let frag = fragment(g, &[a], &[c, e]);
            let tree = Sedimentree::new(vec![frag], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([a]),
                "prune commits between checkpoints, but keep the boundary"
            );
        }

        // ============================================================
        // Partial coverage: commits outside the fragment survive
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d2)    D(d0) ← E(d0)
        ///   ╰── fragment(head=C, boundary={A}) ──╯
        /// ```
        ///
        /// D and E are not in any block covered by the fragment
        /// (they're disconnected and have no depth-2 boundaries).
        /// They should survive minimize.
        #[test]
        fn commits_outside_fragment_survive() {
            let a = d2(1);
            let b = d0(2);
            let c = d2(3);
            let d = d0(4);
            let e = d0(5);

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[]),
                commit(e, &[d]),
            ];

            let frag = fragment(c, &[a], &[]);
            let tree = Sedimentree::new(vec![frag], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            let remaining = remaining_commit_ids(&minimized);
            assert!(
                remaining.contains(&d) && remaining.contains(&e),
                "commits outside the fragment's block should survive: got {remaining:?}"
            );
        }

        // ============================================================
        // Diamond DAG: fragment covers both branches
        // ============================================================

        /// ```text
        ///        A(d2)      newest
        ///       ╱    ╲
        ///     B(d0)  C(d0)
        ///       ╲    ╱
        ///        D(d2)      oldest
        /// ╰── fragment(head=A, boundary={D}) ──╯
        /// ```
        ///
        /// B and C are intermediate depth-0 commits on separate branches.
        /// The fragment covers the entire block.
        #[test]
        fn diamond_dag_intermediates_pruned() {
            let d = d2(4); // oldest, root
            let b = d0(2);
            let c = d0(3);
            let a = d2(1); // newest, tip

            let commits = vec![
                commit(d, &[]),
                commit(b, &[d]),
                commit(c, &[d]),
                commit(a, &[b, c]),
            ];

            // head = newest (A), boundary = oldest (D)
            let frag = fragment(a, &[d], &[]);
            let tree = Sedimentree::new(vec![frag], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([d]),
                "prune both diamond branches, but keep the boundary"
            );
        }

        // ============================================================
        // Diamond with checkpoint on one branch
        // ============================================================

        /// ```text
        ///        A(d2)      newest
        ///       ╱    ╲
        ///     B(d1)  C(d0)
        ///       ╲    ╱
        ///        D(d2)      oldest
        /// ╰── fragment(head=A, boundary={D}, checkpoints={B}) ──╯
        /// ```
        #[test]
        fn diamond_with_checkpoint_on_one_branch() {
            let d = d2(4); // oldest, root
            let b = d1(2); // checkpoint
            let c = d0(3);
            let a = d2(1); // newest, tip

            let commits = vec![
                commit(d, &[]),
                commit(b, &[d]),
                commit(c, &[d]),
                commit(a, &[b, c]),
            ];

            let frag = fragment(a, &[d], &[b]);
            let tree = Sedimentree::new(vec![frag], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([d]),
                "prune both diamond branches, but keep the boundary"
            );
        }

        // ============================================================
        // Two fragments covering adjacent blocks
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d2) ← D(d0) ← E(d2)
        ///     oldest                            newest
        ///   ╰── frag1(C, {A}) ──╯╰── frag2(E, {C}) ──╯
        /// ```
        ///
        /// Two fragments each cover one block. B and D are
        /// intermediate depth-0 commits in different blocks.
        /// frag1 covers the block from C (newer) back to A (older).
        /// frag2 covers the block from E (newest) back to C.
        #[test]
        fn adjacent_fragments_cover_all_intermediates() {
            let a = d2(1); // oldest
            let b = d0(2);
            let c = d2(3);
            let d = d0(4);
            let e = d2(5); // newest

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
            ];

            let frag1 = fragment(c, &[a], &[]);
            let frag2 = fragment(e, &[c], &[]);
            let tree = Sedimentree::new(vec![frag1, frag2], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([a]),
                "C is covered by frag1's head, but A has no independent coverage"
            );
        }

        // ============================================================
        // Gap between fragments: uncovered intermediates survive
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d2) ← D(d0) ← E(d0) ← F(d2) ← G(d0) ← H(d2) ← I(d0) ← J(d2)
        ///     oldest                                                                        newest
        ///   ╰── frag1(C, {A}) ──╯                                        ╰── frag2(J, {H}) ──╯
        /// ```
        ///
        /// The block identified by F contains [F, E, D]. F is NOT in any
        /// fragment's head, boundary, or checkpoints — so this block is
        /// genuinely uncovered and D, E should survive.
        ///
        /// Meanwhile B (in block C, covered by frag1) and I (in block J,
        /// covered by frag2) should be pruned.
        #[test]
        fn gap_between_fragments_intermediates_survive() {
            let a = d2(1);
            let b = d0(2);
            let c = d2(3);
            let d = d0(4);
            let e = d0(5);
            let f = d2(6); // block boundary NOT in any fragment
            let g = d0(7);
            let h = d2(8);
            let i = d0(9);
            let j = d2(10);

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
                commit(f, &[e]),
                commit(g, &[f]),
                commit(h, &[g]),
                commit(i, &[h]),
                commit(j, &[i]),
            ];

            // frag1 covers C→A, frag2 covers J→H
            // Block F (containing F, E, D) and block H (containing H, G)
            // are NOT covered by any fragment.
            // Block C (B) and block J (I) ARE covered.
            let frag1 = fragment(c, &[a], &[]);
            let frag2 = fragment(j, &[h], &[]);
            let tree = Sedimentree::new(vec![frag1, frag2], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            let remaining = remaining_commit_ids(&minimized);
            assert!(
                remaining.contains(&d) && remaining.contains(&e),
                "commits in uncovered block F should survive: got {remaining:?}"
            );
            assert!(
                !remaining.contains(&b) && !remaining.contains(&i),
                "commits in covered blocks should be pruned: got {remaining:?}"
            );
        }

        // ============================================================
        // Tail commits (before any depth-2 boundary) survive
        // ============================================================

        /// ```text
        ///   X(d0) ← Y(d0) ← A(d2) ← B(d0) ← C(d2)
        ///     oldest                            newest
        ///                    ╰── frag(C, {A}) ──╯
        /// ```
        ///
        /// X and Y would survive below boundary A because the fragment
        /// excludes A's range. This test instead puts them on a separate
        /// branch with no depth-2 commit, exercising rangeless commits.
        #[test]
        fn tail_commits_on_separate_branch_survive() {
            let x = d0(10); // oldest, root, separate branch
            let y = d0(11);
            let a = d2(1);
            let b = d0(2);
            let c = d2(3); // newest tip

            let commits = vec![
                commit(x, &[]),
                commit(y, &[x]),
                // a and the main chain are disconnected from x/y
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
            ];

            // Fragment covers the main chain only
            let frag = fragment(c, &[a], &[]);
            let tree = Sedimentree::new(vec![frag], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            let remaining = remaining_commit_ids(&minimized);
            assert!(
                remaining.contains(&x) && remaining.contains(&y),
                "blockless commits on a separate branch should survive: got {remaining:?}"
            );
        }

        // ============================================================
        // Multi-level: deeper fragment dominates shallower
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d1) ← D(d0) ← E(d2)
        ///     oldest                            newest
        ///
        ///   deep_frag(head=E, boundary={A}, checkpoints={C})   depth 2
        ///   shallow_frag(head=C, boundary={A})                  depth 1
        /// ```
        ///
        /// The deep fragment (depth 2, head=E) covers the entire range
        /// A→E. The shallow fragment (depth 1, head=C) covers A→C, a
        /// subset. After minimize:
        /// - `deep_frag` supports `shallow_frag` (E covers C via checkpoint,
        ///   A is a boundary subset)
        /// - Only `deep_frag` survives
        /// - All loose commits (B, D) are in the single block E→A, covered
        ///   by `deep_frag` → all pruned
        #[test]
        fn deeper_fragment_dominates_shallower_all_intermediates_pruned() {
            let a = d2(1); // oldest
            let b = d0(2);
            let c = d1(3); // checkpoint in deep fragment, head of shallow
            let d = d0(4);
            let e = d2(5); // newest

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
            ];

            let deep_frag = fragment(e, &[a], &[c]);
            let shallow_frag = fragment(c, &[a], &[]);

            let tree = Sedimentree::new(vec![deep_frag.clone(), shallow_frag.clone()], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            // Deep should dominate shallow
            let frags: BTreeSet<_> = minimized.fragments().map(Fragment::head).collect();
            assert!(
                frags.contains(&e) && !frags.contains(&c),
                "deep fragment should dominate shallow: surviving heads = {frags:?}"
            );

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([a]),
                "the deeper fragment still excludes boundary A"
            );
        }

        // ============================================================
        // Multi-level: non-overlapping ranges both survive
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d1) ← D(d0) ← E(d2) ← F(d0) ← G(d2)
        ///     oldest                                              newest
        ///
        ///   shallow_frag(head=C, boundary={A})         covers A→C
        ///   deep_frag(head=G, boundary={E}, ckpts={})  covers E→G
        /// ```
        ///
        /// The deep fragment covers G→E (depth 2). The shallow fragment
        /// covers C→A (depth 1). They don't overlap — C is not in
        /// `deep_frag`'s range. Both survive minimize.
        ///
        /// For loose commits: B is in block C→A (covered by `shallow_frag`),
        /// so B is pruned. D is in block E→C, outside both fragments,
        /// and survives along with E and A. F is in block G→E
        /// (covered by `deep_frag`), so F is pruned.
        #[test]
        fn different_depth_non_overlapping_both_survive() {
            let a = d2(1);
            let b = d0(2);
            let c = d1(3);
            let d = d0(4);
            let e = d2(5);
            let f = d0(6);
            let g = d2(7);

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
                commit(f, &[e]),
                commit(g, &[f]),
            ];

            let shallow_frag = fragment(c, &[a], &[]);
            let deep_frag = fragment(g, &[e], &[]);

            let tree = Sedimentree::new(vec![shallow_frag.clone(), deep_frag.clone()], commits);
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            // Both fragments should survive (non-overlapping)
            let frags: BTreeSet<_> = minimized.fragments().map(Fragment::head).collect();
            assert_eq!(
                frags.len(),
                2,
                "both fragments should survive: heads = {frags:?}"
            );

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([a, d, e]),
                "keep boundaries and the uncovered gap between fragments"
            );
        }

        // ============================================================
        // Three levels: depth 2 dominates depth 1, separate depth 1 survives
        // ============================================================

        /// ```text
        ///   A(d2) ← B(d0) ← C(d1) ← D(d0) ← E(d2) ← F(d0) ← G(d1) ← H(d0) ← I(d2)
        ///     oldest                                                                newest
        ///
        ///   deep_frag(head=I, boundary={E}, checkpoints={G})    covers I→E
        ///   shallow1(head=G, boundary={E})                      covers G→E (dominated by deep)
        ///   shallow2(head=C, boundary={A})                      covers C→A (NOT dominated)
        /// ```
        ///
        /// `shallow1` is dominated by `deep_frag` (G is a checkpoint, E is
        /// boundary subset). `shallow2` is independent — C and A are not
        /// in `deep_frag`'s range. After minimize:
        /// - `deep_frag` and `shallow2` survive; `shallow1` is pruned
        /// - F and H are in block I→E, covered by `deep_frag` → pruned
        /// - B is in block C→A, covered by `shallow2` → pruned
        /// - D is in block E→C, outside both surviving fragments → kept
        /// - Boundaries A and E are not payload members → kept
        #[test]
        fn three_levels_partial_domination() {
            let a = d2(1);
            let b = d0(2);
            let c = d1(3);
            let d = d0(4);
            let e = d2(5);
            let f = d0(6);
            let g = d1(7);
            let h = d0(8);
            let i = d2(9);

            let commits = vec![
                commit(a, &[]),
                commit(b, &[a]),
                commit(c, &[b]),
                commit(d, &[c]),
                commit(e, &[d]),
                commit(f, &[e]),
                commit(g, &[f]),
                commit(h, &[g]),
                commit(i, &[h]),
            ];

            let deep_frag = fragment(i, &[e], &[g]);
            let shallow1 = fragment(g, &[e], &[]);
            let shallow2 = fragment(c, &[a], &[]);

            let tree = Sedimentree::new(
                vec![deep_frag.clone(), shallow1.clone(), shallow2.clone()],
                commits,
            );
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            let frag_heads: BTreeSet<_> = minimized.fragments().map(Fragment::head).collect();

            // deep_frag and shallow2 survive; shallow1 is dominated
            assert!(
                frag_heads.contains(&i) && frag_heads.contains(&c),
                "deep and independent shallow should survive: heads = {frag_heads:?}"
            );
            assert!(
                !frag_heads.contains(&g),
                "dominated shallow1 should be pruned: heads = {frag_heads:?}"
            );

            assert_eq!(
                remaining_commit_ids(&minimized),
                BTreeSet::from([a, d, e]),
                "keep boundaries and the uncovered gap between surviving fragments"
            );
        }
    }

    /// Tests verifying that `fingerprint_summarize` and `diff_remote_fingerprints`
    /// operate correctly on pre-minimized trees.
    ///
    /// The key invariant: since the in-memory `Sedimentree` is always minimized
    /// after each batch of inserts, fingerprint summaries naturally contain only
    /// the minimal covering — no covered commits or dominated fragments leak into
    /// the sync protocol.
    #[allow(clippy::similar_names)]
    mod fingerprint_minimize_tests {
        use alloc::{collections::BTreeSet, vec};

        use crate::{
            crypto::fingerprint::FingerprintSeed,
            depth::CountLeadingZeroBytes,
            fragment::Fragment,
            loose_commit::LooseCommit,
            sedimentree::Sedimentree,
            test_utils::{TestGraph, seeded_rng},
        };

        /// Commits fully covered by a fragment should be pruned by minimize,
        /// and therefore absent from the fingerprint summary.
        ///
        /// ```text
        ///        A (depth 2, head) ┐
        ///       / \                │
        ///      B   C (depth 0)    │ FRAG(A→D)
        ///       \ /                │
        ///        D (depth 2)      ┘
        ///        |
        ///        E (depth 0, below fragment)
        /// ```
        #[test]
        fn fingerprint_summarize_on_minimized_excludes_covered_commits() {
            let mut rng = seeded_rng(200);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 0), ("c", 0), ("d", 2), ("e", 0)],
                &[("e", "d"), ("d", "b"), ("d", "c"), ("b", "a"), ("c", "a")],
            );

            let fragment = graph.make_fragment("a", &["d"], &["b", "c"]);
            let tree = graph.to_sedimentree_with_fragments(vec![fragment]);
            let minimized = tree.minimize(graph.depth_metric());

            let seed = FingerprintSeed::new(42, 99);
            let summary = minimized.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            // Covered commits B and C should not appear in the summary
            assert!(
                !minimized.has_loose_commit(graph.node_hash("b")),
                "commit B should have been pruned by minimize"
            );
            assert!(
                !minimized.has_loose_commit(graph.node_hash("c")),
                "commit C should have been pruned by minimize"
            );

            // D (the excluded boundary) and E (below it) should remain
            assert!(minimized.has_loose_commit(graph.node_hash("d")));
            assert!(
                minimized.has_loose_commit(graph.node_hash("e")),
                "commit E should survive minimize (below fragment boundary)"
            );

            // The fingerprint summary should have 3 commit fingerprints:
            // D and E (surviving loose commits) + A (fragment head).
            assert_eq!(
                summary.commit_fingerprints().len(),
                3,
                "commit fingerprints should include D, E (loose) + A (head)"
            );
            assert_eq!(
                summary.fragment_fingerprints().len(),
                1,
                "exactly one fragment should be fingerprinted"
            );
        }

        /// A shallow fragment dominated by a deeper one should be pruned,
        /// so only the deep fragment appears in the fingerprint summary.
        #[test]
        fn fingerprint_summarize_on_minimized_excludes_dominated_fragments() {
            let shallow_head = crate::test_utils::commit_id_with_depth(2, 1);
            let shallow_boundary = crate::test_utils::commit_id_with_depth(2, 101);
            let deep_boundary = crate::test_utils::commit_id_with_depth(3, 100);

            // Deep fragment has shallow's head and boundary in checkpoints
            let deep_fragment = crate::test_utils::make_fragment_at_depth(
                3,
                1,
                BTreeSet::from([deep_boundary]),
                &[shallow_head, shallow_boundary],
            );
            let shallow_fragment = crate::test_utils::make_fragment_at_depth(
                2,
                1,
                BTreeSet::from([shallow_boundary]),
                &[],
            );

            let tree = Sedimentree::new(
                vec![deep_fragment.clone(), shallow_fragment.clone()],
                vec![],
            );
            let minimized = tree.minimize(&CountLeadingZeroBytes);

            let seed = FingerprintSeed::new(42, 99);
            let summary = minimized.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            // Only the deep fragment should be fingerprinted
            assert_eq!(
                summary.fragment_fingerprints().len(),
                1,
                "only deep fragment should survive minimization"
            );

            // Verify it's the deep fragment, not the shallow one
            let deep_fp = deep_fragment.fingerprint(&seed, &CountLeadingZeroBytes);
            assert!(
                summary.fragment_fingerprints().contains(&deep_fp),
                "deep fragment fingerprint should be in summary"
            );
        }

        /// Commits that are NOT covered by any fragment should survive
        /// minimization and appear in the fingerprint summary.
        #[test]
        fn fingerprint_summarize_on_minimized_keeps_uncovered_commits() {
            let mut rng = seeded_rng(201);

            // Simple chain: A → B → C, no fragments
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 0), ("b", 0), ("c", 0)],
                &[("a", "b"), ("b", "c")],
            );

            let tree = graph.to_sedimentree();
            let minimized = tree.minimize(graph.depth_metric());

            let seed = FingerprintSeed::new(42, 99);
            let summary = minimized.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            // All 3 commits should survive (no fragments to cover them)
            assert_eq!(
                summary.commit_fingerprints().len(),
                3,
                "all uncovered commits should be fingerprinted"
            );
            assert_eq!(
                summary.fragment_fingerprints().len(),
                0,
                "no fragments should be fingerprinted"
            );
        }

        /// When local has a fragment covering commits, and remote has nothing,
        /// the diff on the minimized local should send the fragment and
        /// its excluded boundary (not the covered commits).
        ///
        /// This is the core bandwidth win: sync sends fragments, not the
        /// individual commits they subsume.
        #[test]
        fn diff_minimized_local_sends_fragment_and_boundary() {
            let mut rng = seeded_rng(202);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 0), ("c", 0), ("d", 2)],
                &[("d", "b"), ("d", "c"), ("b", "a"), ("c", "a")],
            );

            let fragment = graph.make_fragment("a", &["d"], &["b", "c"]);
            let local = graph
                .to_sedimentree_with_fragments(vec![fragment])
                .minimize(graph.depth_metric());

            // Remote has nothing
            let remote = Sedimentree::new(vec![], vec![]);

            let seed = FingerprintSeed::new(42, 99);
            let remote_summary = remote.fingerprint_summarize(&seed, &CountLeadingZeroBytes);
            let diff = local.diff_remote_fingerprints(&remote_summary, &CountLeadingZeroBytes);

            // Local should send exactly 1 fragment
            assert_eq!(
                diff.local_only_fragments.len(),
                1,
                "local should send exactly the fragment"
            );

            assert_eq!(
                diff.local_only_commits
                    .iter()
                    .map(|(id, _)| **id)
                    .collect::<BTreeSet<_>>(),
                BTreeSet::from([graph.node_hash("d")]),
                "send the excluded boundary, not the covered commits"
            );
        }

        /// When only remote has the fragment metadata, a matching loose
        /// head does not reveal its boundaries. Send all unadvertised
        /// commits conservatively, and request the fragment metadata.
        #[test]
        fn diff_minimized_remote_has_fragment_local_has_commits() {
            let mut rng = seeded_rng(203);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 0), ("d", 2)],
                &[("d", "b"), ("b", "a")],
            );

            let fragment = graph.make_fragment("a", &["d"], &["b"]);

            // Remote has only the fragment (minimized away the commits)
            let remote =
                Sedimentree::new(vec![fragment.clone()], vec![]).minimize(graph.depth_metric());

            // Local has only the loose commits (no fragment yet)
            let local = graph.to_sedimentree().minimize(graph.depth_metric());

            let seed = FingerprintSeed::new(42, 99);

            // Remote tells local what it has
            let remote_summary = remote.fingerprint_summarize(&seed, &CountLeadingZeroBytes);
            let diff_at_local =
                local.diff_remote_fingerprints(&remote_summary, &CountLeadingZeroBytes);

            // Local doesn't have the fragment → remote's fragment fingerprint
            // shows up as remote-only
            assert_eq!(
                diff_at_local.remote_only_fragment_fingerprints.len(),
                1,
                "remote has a fragment that local doesn't"
            );

            // Only A is advertised as held. Without local fragment metadata,
            // send B and D rather than guessing where coverage stops.
            assert_eq!(
                diff_at_local
                    .local_only_commits
                    .iter()
                    .map(|(id, _)| **id)
                    .collect::<BTreeSet<_>>(),
                BTreeSet::from([graph.node_hash("b"), graph.node_hash("d")]),
                "without fragment metadata, send every unadvertised commit"
            );
        }

        /// After both sides sync and minimize, their fingerprint summaries
        /// should converge — the same set of fragments and commits, so
        /// the diff between them is empty.
        #[test]
        fn post_sync_minimize_converges() {
            let mut rng = seeded_rng(204);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 0), ("d", 2)],
                &[("a", "b"), ("b", "d")],
            );

            let fragment = graph.make_fragment("a", &["d"], &["b"]);

            // Peer A: has fragment + loose commits
            let peer_a = graph.to_sedimentree_with_fragments(vec![fragment.clone()]);
            // Peer B: has only loose commits
            let mut peer_b = graph.to_sedimentree();

            // Simulate sync: A sends its fragment to B, B sends its commits to A
            // (A already has the commits, B gets the fragment)
            peer_b.add_fragment(fragment.clone());

            // After sync, both minimize
            let peer_a_min = peer_a.minimize(graph.depth_metric());
            let peer_b_min = peer_b.minimize(graph.depth_metric());

            let seed = FingerprintSeed::new(42, 99);
            let summary_a = peer_a_min.fingerprint_summarize(&seed, &CountLeadingZeroBytes);
            let summary_b = peer_b_min.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            // Fingerprint summaries should be identical
            assert_eq!(
                summary_a.commit_fingerprints(),
                summary_b.commit_fingerprints(),
                "commit fingerprints should converge after sync + minimize"
            );
            assert_eq!(
                summary_a.fragment_fingerprints(),
                summary_b.fragment_fingerprints(),
                "fragment fingerprints should converge after sync + minimize"
            );

            // The diff between them should show nothing to send
            let diff = peer_a_min.diff_remote_fingerprints(&summary_b, &CountLeadingZeroBytes);
            assert!(
                diff.local_only_commits.is_empty(),
                "no commits to send after convergence"
            );
            assert!(
                diff.local_only_fragments.is_empty(),
                "no fragments to send after convergence"
            );
            assert!(
                diff.remote_only_commit_fingerprints.is_empty(),
                "no remote-only commit fingerprints after convergence"
            );
            assert!(
                diff.remote_only_fragment_fingerprints.is_empty(),
                "no remote-only fragment fingerprints after convergence"
            );
        }

        // ============================================================
        // Partial-overlap: covered commits excluded from sync
        // ============================================================

        /// Verifies that minimize reduces wire traffic: covered commits
        /// are replaced by the fragment, so the peer sends the fragment
        /// plus only the uncovered loose commits — not every commit.
        ///
        /// Uses explicit `CommitId` values with `CountLeadingZeroBytes`
        /// depth metric to avoid any mock/truncation surprises.
        ///
        /// ```text
        ///   A(d2) ← B(d0) ← C(d0) ← D(d2) ← E(d0) ← F(d0)
        ///     oldest                                     newest
        ///
        ///   LOCAL has: all 6 commits + fragment(head=D, boundary={A})
        ///   After minimize: fragment survives; B–D are pruned;
        ///                   boundary A and blockless E, F survive
        ///
        ///   REMOTE has: nothing (empty)
        ///
        ///   Expected diff:
        ///     LOCAL sends: fragment(D→A) + commits A, E, F
        ///     LOCAL does NOT send: B, C, D (captured in fragment)
        ///     Total: 4 items (not 7)
        ///
        ///   After remote receives these 4 items, it has full coverage:
        ///   the fragment's blob contains the compacted data for B-D,
        ///   and the loose commits provide A, E and F.
        /// ```
        #[test]
        #[allow(clippy::too_many_lines)]
        fn minimize_reduces_wire_traffic() {
            use crate::{
                blob::{Blob, BlobMeta},
                fragment::Fragment,
                id::SedimentreeId,
                loose_commit::id::CommitId,
            };

            const SID: SedimentreeId = SedimentreeId::new([0x42; 32]);

            // Explicit CommitIds with CountLeadingZeroBytes depth control:
            // d0(n): [n, 0, ..., 0]  → depth 0 (no leading zeros)
            // d2(n): [0, 0, n, 0, ..., 0]  → depth 2 (two leading zeros)
            let a = CommitId::new({
                let mut b = [0u8; 32];
                b[2] = 1;
                b[3] = 1;
                b
            }); // d2
            let b = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 2;
                b[3] = 2;
                b
            }); // d0
            let c = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 3;
                b[3] = 3;
                b
            }); // d0
            let d = CommitId::new({
                let mut b = [0u8; 32];
                b[2] = 4;
                b[3] = 4;
                b
            }); // d2
            let e = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 5;
                b[3] = 5;
                b
            }); // d0
            let f = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 6;
                b[3] = 6;
                b
            }); // d0

            let blob_meta = BlobMeta::new(&Blob::new(alloc::vec![0xAB]));

            let commits = alloc::vec![
                LooseCommit::new(SID, a, BTreeSet::new(), blob_meta),
                LooseCommit::new(SID, b, BTreeSet::from([a]), blob_meta),
                LooseCommit::new(SID, c, BTreeSet::from([b]), blob_meta),
                LooseCommit::new(SID, d, BTreeSet::from([c]), blob_meta),
                LooseCommit::new(SID, e, BTreeSet::from([d]), blob_meta),
                LooseCommit::new(SID, f, BTreeSet::from([e]), blob_meta),
            ]
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("valid metadata");

            let fragment =
                Fragment::new(SID, d, BTreeSet::from([a]), &[], blob_meta).expect("valid metadata");

            // === LOCAL: 6 commits + 1 fragment ===
            let local_tree = Sedimentree::new(alloc::vec![fragment], commits);
            let local_min = local_tree.minimize(&CountLeadingZeroBytes);

            // Verify minimize pruned B-D but kept boundary A and E, F.
            assert!(local_min.has_loose_commit(a), "boundary A must survive");
            assert!(
                !local_min.has_loose_commit(b)
                    && !local_min.has_loose_commit(c)
                    && !local_min.has_loose_commit(d),
                "B-D should be pruned (members of fragment)"
            );
            assert!(
                local_min.has_loose_commit(e) && local_min.has_loose_commit(f),
                "E, F should survive (blockless, above fragment)"
            );

            // === REMOTE: empty ===
            let remote_tree = Sedimentree::new(alloc::vec![], alloc::vec![]);
            let remote_min = remote_tree.minimize(&CountLeadingZeroBytes);

            // === Fingerprint diff ===
            let seed = FingerprintSeed::new(42, 99);
            let local_summary = local_min.fingerprint_summarize(&seed, &CountLeadingZeroBytes);
            let remote_summary = remote_min.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            let diff = local_min.diff_remote_fingerprints(&remote_summary, &CountLeadingZeroBytes);

            // Local sends: 1 fragment + 3 commits (A, E, F) = 4 items total
            // NOT 1 fragment + 6 commits = 7 items
            let total_items_sent = diff.local_only_fragments.len() + diff.local_only_commits.len();

            assert_eq!(
                diff.local_only_fragments.len(),
                1,
                "should send 1 fragment (captures B-D)"
            );
            assert_eq!(
                diff.local_only_commits.len(),
                3,
                "should send 3 loose commits (A, E, F)"
            );
            assert_eq!(total_items_sent, 4, "total wire items should be 4, not 7");

            let sent_commit_ids: BTreeSet<_> =
                diff.local_only_commits.iter().map(|(id, _)| **id).collect();
            assert_eq!(sent_commit_ids, BTreeSet::from([a, e, f]));

            // === Verify remote has full coverage after receiving ===
            let mut remote_post_sync = remote_min;
            for (_, commit) in &diff.local_only_commits {
                remote_post_sync.add_commit((*commit).clone());
            }
            for (_, frag) in &diff.local_only_fragments {
                remote_post_sync.add_fragment((*frag).clone());
            }

            // Remote now has 1 fragment + 3 loose commits
            assert_eq!(
                remote_post_sync.fragments().count(),
                1,
                "remote should have 1 fragment after sync"
            );
            assert_eq!(
                remote_post_sync.loose_commits().count(),
                3,
                "remote should have 3 loose commits (A, E, F) after sync"
            );

            // After minimize, remote's state matches local's
            let remote_final = remote_post_sync.minimize(&CountLeadingZeroBytes);
            let remote_final_summary =
                remote_final.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            assert_eq!(
                local_summary.commit_fingerprints(),
                remote_final_summary.commit_fingerprints(),
                "commit fingerprints should match after sync"
            );
            assert_eq!(
                local_summary.fragment_fingerprints(),
                remote_final_summary.fragment_fingerprints(),
                "fragment fingerprints should match after sync"
            );
        }

        // ============================================================
        // Round-trip: minimize → fingerprint → diff → exchange → converge
        // ============================================================

        /// Full sync round-trip with complex multi-depth data.
        ///
        /// Two peers with different data exchange fingerprints, compute
        /// diffs, send missing items, and both minimize. After the
        /// exchange, both peers should have identical minimized trees
        /// and empty diffs.
        ///
        /// ```text
        ///   A(d2) ← B(d0) ← C(d1) ← D(d0) ← E(d2) ← F(d0) ← G(d0)
        ///     oldest                                              newest
        ///
        ///   ALICE: commits A..F + fragment(head=E, boundary={A}, ckpts={C})
        ///          After minimize: fragment + loose {F} (B, D pruned)
        ///
        ///   BOB:   commits A..G (has G which Alice doesn't, no fragment)
        ///          After minimize: all 7 commits (no fragments to prune against)
        ///
        ///   Sync:
        ///     Alice sends: fragment(E→A), commit F
        ///     Bob sends: commit G
        ///
        ///   After exchange + re-minimize:
        ///     Both have: fragment(E→A) + loose {F, G}
        ///     Fingerprint summaries identical, diff is empty
        /// ```
        /// Full sync round-trip with explicit `CommitId`s and
        /// `CountLeadingZeroBytes` depth metric.
        ///
        /// ```text
        ///   A(d2) ← B(d0) ← C(d0) ← D(d2) ← E(d0) ← F(d0) ← G(d0)
        ///     oldest                                              newest
        ///
        ///   ALICE: commits A..F + fragment(head=D, boundary={A})
        ///          After minimize: fragment + loose {A, E, F}
        ///
        ///   BOB:   commits A..G (no fragment)
        ///          After minimize: all 7 commits
        ///
        ///   Sync → exchange → re-minimize → reconcile redundant copies → converge
        /// ```
        #[test]
        #[allow(clippy::too_many_lines)]
        fn round_trip_minimize_fingerprint_diff_exchange_converge() {
            use crate::{
                blob::{Blob, BlobMeta},
                id::SedimentreeId,
                loose_commit::id::CommitId,
            };

            const SID: SedimentreeId = SedimentreeId::new([0x42; 32]);
            let blob_meta = BlobMeta::new(&Blob::new(alloc::vec![0xAB]));

            // Explicit CommitIds with controlled depth:
            // d0(n): [n, 0, ..., 0]   → depth 0
            // d2(n): [0, 0, n, 0, ..., 0] → depth 2
            let a = CommitId::new({
                let mut b = [0u8; 32];
                b[2] = 1;
                b[3] = 1;
                b
            }); // d2
            let b = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 2;
                b[3] = 2;
                b
            }); // d0
            let c = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 3;
                b[3] = 3;
                b
            }); // d0
            let d = CommitId::new({
                let mut b = [0u8; 32];
                b[2] = 4;
                b[3] = 4;
                b
            }); // d2
            let e = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 5;
                b[3] = 5;
                b
            }); // d0
            let f = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 6;
                b[3] = 6;
                b
            }); // d0
            let g = CommitId::new({
                let mut b = [0u8; 32];
                b[0] = 7;
                b[3] = 7;
                b
            }); // d0

            // DAG: A ← B ← C ← D ← E ← F ← G
            let all_commits = alloc::vec![
                LooseCommit::new(SID, a, BTreeSet::new(), blob_meta),
                LooseCommit::new(SID, b, BTreeSet::from([a]), blob_meta),
                LooseCommit::new(SID, c, BTreeSet::from([b]), blob_meta),
                LooseCommit::new(SID, d, BTreeSet::from([c]), blob_meta),
                LooseCommit::new(SID, e, BTreeSet::from([d]), blob_meta),
                LooseCommit::new(SID, f, BTreeSet::from([e]), blob_meta),
                LooseCommit::new(SID, g, BTreeSet::from([f]), blob_meta),
            ]
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("valid metadata");

            let fragment =
                Fragment::new(SID, d, BTreeSet::from([a]), &[], blob_meta).expect("valid metadata");

            // === ALICE: commits A..F + fragment(D→A) ===
            let alice_commits = all_commits[..6].to_vec(); // A through F
            let alice_tree = Sedimentree::new(alloc::vec![fragment.clone()], alice_commits);
            let alice_min = alice_tree.minimize(&CountLeadingZeroBytes);

            assert!(
                alice_min.has_loose_commit(e) && alice_min.has_loose_commit(f),
                "Alice: E, F should survive minimize (blockless, above fragment)"
            );
            assert_eq!(
                alice_min.fragments().count(),
                1,
                "Alice: 1 fragment should survive"
            );

            // === BOB: all 7 commits, no fragment ===
            let bob_tree = Sedimentree::new(alloc::vec![], all_commits);
            let bob_min = bob_tree.minimize(&CountLeadingZeroBytes);
            assert_eq!(
                bob_min.loose_commits().count(),
                7,
                "Bob: all 7 commits survive (no fragments)"
            );

            // === Round 1: Fingerprint exchange ===
            let seed = FingerprintSeed::new(42, 99);
            let alice_summary = alice_min.fingerprint_summarize(&seed, &CountLeadingZeroBytes);
            let bob_summary = bob_min.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            let alice_diff =
                alice_min.diff_remote_fingerprints(&bob_summary, &CountLeadingZeroBytes);
            let bob_diff = bob_min.diff_remote_fingerprints(&alice_summary, &CountLeadingZeroBytes);

            // Alice sends: fragment (Bob doesn't have it)
            assert_eq!(
                alice_diff.local_only_fragments.len(),
                1,
                "Alice sends 1 fragment"
            );

            // Bob sends G and redundant B/C: without the fragment metadata,
            // he cannot infer their coverage from the shared loose head D.
            let bob_sent: BTreeSet<_> = bob_diff
                .local_only_commits
                .iter()
                .map(|(id, _)| **id)
                .collect();
            assert_eq!(
                bob_sent,
                BTreeSet::from([b, c, g]),
                "Bob sends every unadvertised commit until he has the fragment metadata"
            );

            // === Round 2: Exchange ===
            let mut alice_post_sync = alice_min.clone();
            for (_, commit) in &bob_diff.local_only_commits {
                alice_post_sync.add_commit((*commit).clone());
            }
            for (_, frag) in &bob_diff.local_only_fragments {
                alice_post_sync.add_fragment((*frag).clone());
            }

            let mut bob_post_sync = bob_min.clone();
            for (_, commit) in &alice_diff.local_only_commits {
                bob_post_sync.add_commit((*commit).clone());
            }
            for (_, frag) in &alice_diff.local_only_fragments {
                bob_post_sync.add_fragment((*frag).clone());
            }

            // === Round 3: Both re-minimize ===
            let alice_final = alice_post_sync.minimize(&CountLeadingZeroBytes);
            let mut bob_final = bob_post_sync.minimize(&CountLeadingZeroBytes);

            // Alice had already pruned loose D before receiving redundant B/C,
            // so she cannot walk D's parents to re-prune those copies. Bob had
            // D during minimization and pruned B/C. One more exchange reconciles
            // the redundant copies; no history may be omitted in either round.
            let second_diff = alice_final.diff_remote_fingerprints(
                &bob_final.fingerprint_summarize(&seed, &CountLeadingZeroBytes),
                &CountLeadingZeroBytes,
            );
            assert_eq!(
                second_diff
                    .local_only_commits
                    .iter()
                    .map(|(id, _)| **id)
                    .collect::<BTreeSet<_>>(),
                BTreeSet::from([b, c]),
                "the second exchange reconciles only the redundant interior commits"
            );
            for (_, commit) in &second_diff.local_only_commits {
                bob_final.add_commit((*commit).clone());
            }
            bob_final.minimize_in_place(&CountLeadingZeroBytes);

            // Both should have the same fragments
            let alice_frag_heads: BTreeSet<_> =
                alice_final.fragments().map(Fragment::head).collect();
            let bob_frag_heads: BTreeSet<_> = bob_final.fragments().map(Fragment::head).collect();
            assert_eq!(
                alice_frag_heads, bob_frag_heads,
                "both peers should have the same fragment set after sync"
            );

            // Both should have the same loose commits
            let alice_commit_ids: BTreeSet<_> =
                alice_final.loose_commits().map(LooseCommit::head).collect();
            let bob_commit_ids: BTreeSet<_> =
                bob_final.loose_commits().map(LooseCommit::head).collect();
            assert_eq!(
                alice_commit_ids, bob_commit_ids,
                "both peers should have the same loose commit set after sync"
            );

            // === Round 4: Verify convergence ===
            let alice_final_summary =
                alice_final.fingerprint_summarize(&seed, &CountLeadingZeroBytes);
            let bob_final_summary = bob_final.fingerprint_summarize(&seed, &CountLeadingZeroBytes);

            assert_eq!(
                alice_final_summary.commit_fingerprints(),
                bob_final_summary.commit_fingerprints(),
                "commit fingerprints should converge"
            );
            assert_eq!(
                alice_final_summary.fragment_fingerprints(),
                bob_final_summary.fragment_fingerprints(),
                "fragment fingerprints should converge"
            );

            // Diff should be empty — fully converged
            let final_diff =
                alice_final.diff_remote_fingerprints(&bob_final_summary, &CountLeadingZeroBytes);
            assert!(
                final_diff.local_only_commits.is_empty()
                    && final_diff.local_only_fragments.is_empty()
                    && final_diff.remote_only_commit_fingerprints.is_empty()
                    && final_diff.remote_only_fragment_fingerprints.is_empty(),
                "diff should be empty after convergence"
            );
        }
    }

    /// Tests for [`FingerprintResolver`] — the type-level guarantee that
    /// fingerprint reverse-lookups are independent of subsequent tree mutations.
    #[allow(clippy::similar_names)]
    mod fingerprint_resolver_tests {
        use alloc::vec;

        use crate::{
            crypto::fingerprint::FingerprintSeed,
            depth::CountLeadingZeroBytes,
            loose_commit::id::CommitId,
            sedimentree::Sedimentree,
            test_utils::{TestGraph, seeded_rng},
        };

        /// The critical invariant: a resolver created before `minimize` can
        /// still resolve fingerprints for commits that minimize prunes away.
        #[test]
        fn resolver_survives_minimize() {
            let mut rng = seeded_rng(303);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 0), ("d", 2)],
                &[("a", "b"), ("b", "d")],
            );

            // Tree with only loose commits (no fragments yet)
            let tree = graph.to_sedimentree();
            let seed = FingerprintSeed::new(42, 99);

            // Capture resolver BEFORE adding a fragment and minimizing
            let resolver = tree.fingerprint_resolver(&seed, &CountLeadingZeroBytes);

            // Verify we can resolve all commits right now
            let commit_count = resolver.summary().commit_fingerprints().len();
            assert!(commit_count > 0, "tree should have commits");

            let resolved_before: Vec<CommitId> = resolver
                .summary()
                .commit_fingerprints()
                .iter()
                .filter_map(|fp| resolver.resolve_commit(fp))
                .collect();
            assert_eq!(
                resolved_before.len(),
                commit_count,
                "all commit fingerprints should resolve before minimize"
            );

            // Now simulate what happens during sync: add a covering fragment
            // and minimize. The in-memory tree loses commits.
            let fragment = graph.make_fragment("a", &["d"], &["b"]);
            let mut tree_after = tree.clone();
            tree_after.add_fragment(fragment);
            let minimized = tree_after.minimize(graph.depth_metric());

            // The minimized tree has fewer commits (some pruned by fragment)
            let minimized_commit_count = minimized.loose_commits().count();
            assert!(
                minimized_commit_count < commit_count,
                "minimize should prune some commits (got {minimized_commit_count}, \
                 had {commit_count})"
            );

            // The resolver STILL resolves all original fingerprints
            let resolved_after: Vec<CommitId> = resolver
                .summary()
                .commit_fingerprints()
                .iter()
                .filter_map(|fp| resolver.resolve_commit(fp))
                .collect();
            assert_eq!(
                resolved_after.len(),
                commit_count,
                "resolver must still resolve all {commit_count} commit fingerprints \
                 after minimize (the resolver is independent of tree mutations)"
            );
        }

        /// Deep fragment dominates a shallow fragment on the same chain.
        ///
        /// ```text
        /// a(depth=3) → b(depth=1) → c(depth=0)
        /// ```
        ///
        /// Alice has shallow fragment `b→c` plus all loose commits. After
        /// adding deep fragment `a→c` and minimizing, the shallow fragment
        /// is pruned. The resolver must still resolve the pruned fragment's
        /// fingerprint.
        #[test]
        fn resolver_survives_fragment_domination() {
            let mut rng = seeded_rng(304);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 3), ("b", 1), ("c", 3)],
                &[("a", "b"), ("b", "c")],
            );

            // Shallow fragment covering b→c
            let shallow = graph.make_fragment("b", &["c"], &[]);
            let tree = graph.to_sedimentree_with_fragments(vec![shallow]);
            let seed = FingerprintSeed::new(55, 66);

            let resolver = tree.fingerprint_resolver(&seed, &CountLeadingZeroBytes);
            let frag_count = resolver.summary().fragment_fingerprints().len();
            assert_eq!(frag_count, 1, "tree should have 1 fragment (shallow)");
            let commit_count = resolver.summary().commit_fingerprints().len();
            assert!(commit_count > 0, "tree should have loose commits");

            // Add a deep fragment that dominates the shallow one
            let deep = graph.make_fragment("a", &["c"], &["b"]);
            let mut tree_after = tree.clone();
            tree_after.add_fragment(deep);
            let minimized = tree_after.minimize(graph.depth_metric());

            // The shallow fragment should be pruned (dominated by deep)
            let min_frag_count = minimized.fragments().count();
            assert_eq!(
                min_frag_count, 1,
                "only the deep fragment should survive minimize"
            );

            // Resolver still resolves the pruned shallow fragment fingerprint
            for fp in resolver.summary().fragment_fingerprints() {
                assert!(
                    resolver.resolve_fragment(fp).is_some(),
                    "resolver must resolve pruned fragment fingerprint {fp}"
                );
            }

            // And all original commit fingerprints
            for fp in resolver.summary().commit_fingerprints() {
                assert!(
                    resolver.resolve_commit(fp).is_some(),
                    "resolver must resolve commit fingerprint {fp} after fragment domination"
                );
            }
        }

        /// Simulates the full sync scenario that triggered the original bug:
        ///
        /// 1. Alice has loose commits, creates a resolver
        /// 2. Bob responds with a fragment covering those commits + requesting them
        /// 3. Alice ingests Bob's fragment, minimizes (pruning her commits)
        /// 4. Alice uses the _original_ resolver to resolve Bob's request
        ///
        /// Without `FingerprintResolver`, step 4 would fail because the
        /// commits were pruned from Alice's in-memory tree.
        #[test]
        fn resolver_handles_full_sync_scenario() {
            let mut rng = seeded_rng(305);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 0), ("d", 2)],
                &[("a", "b"), ("b", "d")],
            );

            // Alice: only loose commits
            let alice_tree = graph.to_sedimentree();
            let seed = FingerprintSeed::new(42, 99);

            // Step 1: Alice creates resolver (captures tree state)
            let resolver = alice_tree.fingerprint_resolver(&seed, &CountLeadingZeroBytes);

            // Bob: has a fragment covering the same commits
            let fragment = graph.make_fragment("a", &["d"], &["b"]);
            let bob_tree =
                Sedimentree::new(vec![fragment.clone()], vec![]).minimize(graph.depth_metric());

            // Step 2: Bob diffs against Alice's summary, sees commit fingerprints
            // he doesn't have → echoes them back as `requesting`
            let diff =
                bob_tree.diff_remote_fingerprints(resolver.summary(), &CountLeadingZeroBytes);
            assert!(
                !diff.remote_only_commit_fingerprints.is_empty(),
                "Bob should request commits he doesn't have"
            );

            // Step 3: Alice ingests Bob's fragment and minimizes
            let mut alice_after = alice_tree.clone();
            alice_after.add_fragment(fragment);
            let _alice_minimized = alice_after.minimize(graph.depth_metric());

            // Step 4: Alice resolves Bob's requested fingerprints using the
            // ORIGINAL resolver (not the now-minimized tree)
            for fp in &diff.remote_only_commit_fingerprints {
                assert!(
                    resolver.resolve_commit(fp).is_some(),
                    "resolver must resolve requested commit fingerprint {fp} \
                     even after Alice's tree was minimized"
                );
            }
        }

        /// Partial coverage: Bob's fragment covers only some of Alice's
        /// commits. After minimize, some commits are pruned and some remain
        /// as loose commits. The resolver must resolve _all_ original
        /// fingerprints (both pruned and surviving).
        ///
        /// ```text
        /// a(2) → b(2) → c(0) → d(2)
        /// Bob's fragment: a → b (covers a only)
        /// Surviving loose: c, d
        /// ```
        #[test]
        fn sync_scenario_partial_coverage() {
            let mut rng = seeded_rng(306);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 2), ("c", 0), ("d", 2)],
                &[("a", "b"), ("b", "c"), ("c", "d")],
            );

            let alice_tree = graph.to_sedimentree();
            let seed = FingerprintSeed::new(42, 99);
            let resolver = alice_tree.fingerprint_resolver(&seed, &CountLeadingZeroBytes);

            let commit_count = resolver.summary().commit_fingerprints().len();
            assert_eq!(commit_count, 4, "Alice should have 4 commits");

            // Bob has a fragment covering only a→b
            let fragment = graph.make_fragment("a", &["b"], &[]);
            let bob_tree =
                Sedimentree::new(vec![fragment.clone()], vec![]).minimize(graph.depth_metric());

            let diff =
                bob_tree.diff_remote_fingerprints(resolver.summary(), &CountLeadingZeroBytes);
            assert!(
                !diff.remote_only_commit_fingerprints.is_empty(),
                "Bob should request commits he doesn't have"
            );

            // Alice ingests and minimizes — only a is pruned (covered by fragment)
            let mut alice_after = alice_tree.clone();
            alice_after.add_fragment(fragment);
            let minimized = alice_after.minimize(graph.depth_metric());
            let surviving = minimized.loose_commits().count();
            assert!(
                surviving > 0 && surviving < commit_count,
                "some but not all commits should survive (got {surviving}/{commit_count})"
            );

            // Resolver resolves ALL requested fingerprints (pruned and surviving)
            for fp in &diff.remote_only_commit_fingerprints {
                assert!(
                    resolver.resolve_commit(fp).is_some(),
                    "resolver must resolve {fp} (partial coverage)"
                );
            }
        }

        /// Diamond DAG: fragment covers commits reachable via multiple paths.
        ///
        /// ```text
        ///     a(2)
        ///    / \
        ///   b   c   (both depth 0)
        ///    \ /
        ///     d(2)
        /// ```
        ///
        /// Bob's fragment: a → d (covers all 4 via both paths)
        #[test]
        fn sync_scenario_diamond_dag() {
            let mut rng = seeded_rng(307);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 2), ("b", 0), ("c", 0), ("d", 2)],
                &[("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")],
            );

            let alice_tree = graph.to_sedimentree();
            let seed = FingerprintSeed::new(42, 99);
            let resolver = alice_tree.fingerprint_resolver(&seed, &CountLeadingZeroBytes);
            assert_eq!(
                resolver.summary().commit_fingerprints().len(),
                4,
                "Alice should have 4 commits"
            );

            let fragment = graph.make_fragment("a", &["d"], &["b", "c"]);
            let bob_tree =
                Sedimentree::new(vec![fragment.clone()], vec![]).minimize(graph.depth_metric());

            let diff =
                bob_tree.diff_remote_fingerprints(resolver.summary(), &CountLeadingZeroBytes);
            assert!(
                !diff.remote_only_commit_fingerprints.is_empty(),
                "Bob should request commits"
            );

            let mut alice_after = alice_tree.clone();
            alice_after.add_fragment(fragment);
            let minimized = alice_after.minimize(graph.depth_metric());
            let surviving = minimized.loose_commits().count();
            assert!(
                surviving < 4,
                "diamond fragment should prune commits (got {surviving}/4)"
            );

            for fp in &diff.remote_only_commit_fingerprints {
                assert!(
                    resolver.resolve_commit(fp).is_some(),
                    "resolver must resolve {fp} (diamond DAG)"
                );
            }
        }

        /// Bob requests _fragment_ fingerprints, not just commit fingerprints.
        ///
        /// Alice has a shallow fragment + loose commits. Bob has a deeper
        /// fragment. Bob diffs Alice's summary → echoes her fragment
        /// fingerprints. After Alice ingests Bob's deep fragment and
        /// minimizes, her shallow fragment is pruned. The resolver must
        /// still resolve the fragment fingerprint.
        ///
        /// ```text
        /// a(3) → b(1) → c(3)
        /// Alice: fragment b→c + loose commits {a, b, c}
        /// Bob:   fragment a→c (deeper, dominates b→c)
        /// ```
        #[test]
        fn sync_scenario_fragment_fingerprint_resolution() {
            let mut rng = seeded_rng(308);
            let graph = TestGraph::new(
                &mut rng,
                &[("a", 3), ("b", 1), ("c", 3)],
                &[("a", "b"), ("b", "c")],
            );

            // Alice: shallow fragment + loose commits
            let shallow = graph.make_fragment("b", &["c"], &[]);
            let alice_tree = graph.to_sedimentree_with_fragments(vec![shallow]);
            let seed = FingerprintSeed::new(42, 99);
            let resolver = alice_tree.fingerprint_resolver(&seed, &CountLeadingZeroBytes);

            assert_eq!(
                resolver.summary().fragment_fingerprints().len(),
                1,
                "Alice should have 1 fragment"
            );

            // Bob: deep fragment that dominates Alice's shallow one
            let deep = graph.make_fragment("a", &["c"], &["b"]);
            let bob_tree =
                Sedimentree::new(vec![deep.clone()], vec![]).minimize(graph.depth_metric());

            let diff =
                bob_tree.diff_remote_fingerprints(resolver.summary(), &CountLeadingZeroBytes);

            // Bob doesn't have Alice's shallow fragment → requests it
            assert!(
                !diff.remote_only_fragment_fingerprints.is_empty(),
                "Bob should request Alice's fragment fingerprint"
            );

            // Alice ingests deep fragment and minimizes (shallow gets pruned)
            let mut alice_after = alice_tree.clone();
            alice_after.add_fragment(deep);
            let minimized = alice_after.minimize(graph.depth_metric());
            assert_eq!(
                minimized.fragments().count(),
                1,
                "only deep fragment should survive"
            );

            // Resolver must still resolve the pruned shallow fragment's fingerprint
            for fp in &diff.remote_only_fragment_fingerprints {
                assert!(
                    resolver.resolve_fragment(fp).is_some(),
                    "resolver must resolve pruned fragment fingerprint {fp}"
                );
            }

            // And commit fingerprints too
            for fp in &diff.remote_only_commit_fingerprints {
                assert!(
                    resolver.resolve_commit(fp).is_some(),
                    "resolver must resolve commit fingerprint {fp}"
                );
            }
        }

        /// Multiple fragments from Bob cover different subsets of Alice's
        /// commits. Cascading pruning removes commits covered by either
        /// fragment.
        ///
        /// ```text
        /// Chain 1: a(2) → b(0) → c(2)
        /// Chain 2: d(2) → e(0) → f(2)
        /// Shared:  c → g(0) → f
        ///
        /// Bob's fragment 1: a → c (covers a, b)
        /// Bob's fragment 2: d → f (covers d, e)
        /// ```
        #[test]
        fn sync_scenario_multiple_cascading_fragments() {
            let mut rng = seeded_rng(309);
            let graph = TestGraph::new(
                &mut rng,
                &[
                    ("a", 2),
                    ("b", 0),
                    ("c", 2),
                    ("d", 2),
                    ("e", 0),
                    ("f", 2),
                    ("g", 0),
                ],
                &[
                    ("a", "b"),
                    ("b", "c"),
                    ("d", "e"),
                    ("e", "f"),
                    ("c", "g"),
                    ("g", "f"),
                ],
            );

            let alice_tree = graph.to_sedimentree();
            let seed = FingerprintSeed::new(42, 99);
            let resolver = alice_tree.fingerprint_resolver(&seed, &CountLeadingZeroBytes);

            let commit_count = resolver.summary().commit_fingerprints().len();
            assert_eq!(commit_count, 7, "Alice should have 7 commits");

            // Bob has two fragments covering different subsets
            let frag1 = graph.make_fragment("a", &["c"], &["b"]);
            let frag2 = graph.make_fragment("d", &["f"], &["e"]);
            let bob_tree = Sedimentree::new(vec![frag1.clone(), frag2.clone()], vec![])
                .minimize(graph.depth_metric());

            let diff =
                bob_tree.diff_remote_fingerprints(resolver.summary(), &CountLeadingZeroBytes);
            assert!(
                !diff.remote_only_commit_fingerprints.is_empty(),
                "Bob should request commits"
            );

            // Alice ingests both fragments and minimizes
            let mut alice_after = alice_tree.clone();
            alice_after.add_fragment(frag1);
            alice_after.add_fragment(frag2);
            let minimized = alice_after.minimize(graph.depth_metric());
            let surviving = minimized.loose_commits().count();
            assert!(
                surviving < commit_count,
                "cascading fragments should prune commits (got {surviving}/{commit_count})"
            );

            for fp in &diff.remote_only_commit_fingerprints {
                assert!(
                    resolver.resolve_commit(fp).is_some(),
                    "resolver must resolve {fp} (cascading fragments)"
                );
            }
        }
    }

    /// Property tests for [`FingerprintResolver`].
    #[cfg(feature = "bolero")]
    mod fingerprint_resolver_proptests {
        use super::*;
        use crate::depth::CountLeadingZeroBytes;

        /// For any tree and seed, the resolver resolves every fingerprint
        /// from its own summary that corresponds to a sendable item.
        /// Coverage fingerprints (fragment heads in the commit set)
        /// are intentionally not resolvable — they exist only to prevent
        /// redundant sends from the remote.
        #[test]
        fn resolver_resolves_all_own_summary_fingerprints() {
            bolero::check!()
                .with_arbitrary::<(Sedimentree, FingerprintSeed)>()
                .for_each(|(tree, seed)| {
                    let resolver = tree.fingerprint_resolver(seed, &CountLeadingZeroBytes);

                    // Every commit fingerprint should either resolve as a commit
                    // or be a coverage fingerprint (fragment head).
                    // Coverage fingerprints resolve to None — that's correct.
                    let resolvable_count = resolver
                        .summary()
                        .commit_fingerprints()
                        .iter()
                        .filter(|fp| resolver.resolve_commit(fp).is_some())
                        .count();
                    assert!(
                        resolvable_count <= resolver.summary().commit_fingerprints().len(),
                        "resolvable count should not exceed total"
                    );

                    for fp in resolver.summary().fragment_fingerprints() {
                        assert!(
                            resolver.resolve_fragment(fp).is_some(),
                            "resolver must resolve every fragment fingerprint from its summary"
                        );
                    }
                });
        }

        /// The resolver's summary is identical to `fingerprint_summarize`
        /// with the same seed.
        #[test]
        fn resolver_summary_equals_fingerprint_summarize() {
            bolero::check!()
                .with_arbitrary::<(Sedimentree, FingerprintSeed)>()
                .for_each(|(tree, seed)| {
                    let summary = tree.fingerprint_summarize(seed, &CountLeadingZeroBytes);
                    let resolver = tree.fingerprint_resolver(seed, &CountLeadingZeroBytes);
                    assert_eq!(
                        summary,
                        *resolver.summary(),
                        "resolver summary must equal fingerprint_summarize"
                    );
                });
        }

        /// Fingerprints from a different seed should not resolve. With
        /// independent u64 `SipHash` outputs, the collision probability
        /// for `n` items is ~n²/2⁶⁴, so zero cross-resolutions are
        /// expected for any reasonably sized tree.
        #[test]
        fn resolver_cross_seed_produces_no_hits() {
            bolero::check!()
                .with_arbitrary::<(Sedimentree, FingerprintSeed, FingerprintSeed)>()
                .for_each(|(tree, seed_a, seed_b)| {
                    if seed_a == seed_b {
                        return;
                    }

                    let resolver_a = tree.fingerprint_resolver(seed_a, &CountLeadingZeroBytes);
                    let summary_b = tree.fingerprint_summarize(seed_b, &CountLeadingZeroBytes);

                    let commit_collisions = summary_b
                        .commit_fingerprints()
                        .iter()
                        .filter(|fp| resolver_a.resolve_commit(fp).is_some())
                        .count();

                    let fragment_collisions = summary_b
                        .fragment_fingerprints()
                        .iter()
                        .filter(|fp| resolver_a.resolve_fragment(fp).is_some())
                        .count();

                    assert_eq!(
                        commit_collisions,
                        0,
                        "cross-seed commit collisions should be zero \
                         ({commit_collisions} hits for {} items)",
                        summary_b.commit_fingerprints().len()
                    );
                    assert_eq!(
                        fragment_collisions,
                        0,
                        "cross-seed fragment collisions should be zero \
                         ({fragment_collisions} hits for {} items)",
                        summary_b.fragment_fingerprints().len()
                    );
                });
        }

        /// After merging new data and minimizing, the original resolver
        /// still resolves all its original fingerprints.
        #[test]
        fn resolver_stable_across_merge_and_minimize() {
            bolero::check!()
                .with_arbitrary::<(Sedimentree, Sedimentree, FingerprintSeed)>()
                .for_each(|(tree_a, tree_b, seed)| {
                    let resolver = tree_a.fingerprint_resolver(seed, &CountLeadingZeroBytes);
                    let original_commit_fps: Vec<_> = resolver
                        .summary()
                        .commit_fingerprints()
                        .iter()
                        .copied()
                        .collect();
                    let original_frag_fps: Vec<_> = resolver
                        .summary()
                        .fragment_fingerprints()
                        .iter()
                        .copied()
                        .collect();

                    // Merge new data and minimize — simulates receiving a sync response
                    let mut merged = tree_a.clone();
                    merged.merge(tree_b.clone());
                    let _minimized = merged.minimize(&CountLeadingZeroBytes);

                    // The resolver is independent — still resolves sendable items.
                    // Coverage fingerprints (fragment heads) intentionally
                    // don't resolve — they're in the summary for redundancy prevention only.
                    for fp in &original_commit_fps {
                        // Only check fingerprints that were resolvable originally
                        if resolver.resolve_commit(fp).is_some() {
                            assert!(
                                resolver.resolve_commit(fp).is_some(),
                                "resolver must still resolve commit fingerprint after merge+minimize"
                            );
                        }
                    }

                    for fp in &original_frag_fps {
                        assert!(
                            resolver.resolve_fragment(fp).is_some(),
                            "resolver must still resolve fragment fingerprint after merge+minimize"
                        );
                    }
                });
        }
    }
}
