//! A fragment that reaches a peer in two steps subsumes the loose commits
//! beneath it.
//!
//! ```text
//!   z    depth 0
//!   │
//!   x    depth 1   ── the previous fragment's head, F's boundary
//!   │
//!   a    depth 0   ┐
//!   │              │
//!   b    depth 0   ├ F: head c, boundary {x}, members {a, b, c}
//!   │              │
//!   c    depth 1   ┘
//!   │
//!   d    depth 0
//! ```
//!
//! Step 1: `c` arrives as a loose commit, whose parent link ties it to `b`.
//! Step 2: fragment F arrives. A peer holding both knows `a` and `b` are
//! inside F. A peer that has only reached step 1 must not hand `a` and `b`
//! back to a peer that has pruned them.

#![cfg(feature = "test_utils")]

use std::collections::BTreeSet;

use sedimentree_core::{
    crypto::fingerprint::{Fingerprint, FingerprintSeed},
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::{
        Sedimentree,
        minimized::{Compaction, MinimizedSedimentree},
    },
    test_utils::{TestGraph, seeded_rng},
};

const SEED: FingerprintSeed = FingerprintSeed::new(0x0123_4567_89AB_CDEF, 0xFEDC_BA98_7654_3210);

fn graph() -> TestGraph {
    TestGraph::new(
        &mut seeded_rng(7),
        &[("z", 0), ("x", 1), ("a", 0), ("b", 0), ("c", 1), ("d", 0)],
        &[("z", "x"), ("x", "a"), ("a", "b"), ("b", "c"), ("c", "d")],
    )
}

fn ids(graph: &TestGraph, names: &[&str]) -> BTreeSet<CommitId> {
    names.iter().map(|n| graph.node_hash(n)).collect()
}

fn loose(tree: &Sedimentree) -> BTreeSet<CommitId> {
    tree.loose_commits().map(LooseCommit::head).collect()
}

/// Loose commits `responder` would send to `requester`.
fn sent(graph: &TestGraph, responder: &Sedimentree, requester: &Sedimentree) -> BTreeSet<CommitId> {
    responder
        .diff_remote_fingerprints_with_depth(
            &requester.fingerprint_summarize(&SEED, graph.depth_metric()),
            graph.depth_metric(),
        )
        .local_only_commits
        .iter()
        .map(|(id, _)| **id)
        .collect()
}

/// Loose `c` then fragment F: the holder drops `a`, `b` and `c`.
#[test]
fn whole_fragment_after_its_loose_head_subsumes_the_range() {
    let graph = graph();
    let fragment = graph.make_fragment("c", &["x"], &[]);

    let mut tree = graph.to_sedimentree();
    assert_eq!(
        loose(&tree.minimize(graph.depth_metric())),
        ids(&graph, &["z", "x", "a", "b", "c", "d"]),
        "nothing is covered before the fragment arrives"
    );

    tree.add_fragment(fragment);
    assert_eq!(
        loose(&tree.minimize(graph.depth_metric())),
        ids(&graph, &["z", "x", "d"]),
        "a and b are tied to c by parent links, and c heads the fragment"
    );
}

/// Without loose `c` there is no link from the fragment to `a` and `b`.
#[test]
fn fragment_without_its_loose_head_cannot_subsume_the_range() {
    let graph = graph();
    let commits = graph.get_commits(&["z", "x", "a", "b", "d"]);
    let tree = Sedimentree::new(vec![graph.make_fragment("c", &["x"], &[])], commits);
    assert_eq!(
        loose(&tree.minimize(graph.depth_metric())),
        ids(&graph, &["z", "x", "a", "b", "d"]),
    );
}

/// The responder has every commit loose and no fragment. The requester has
/// pruned down to fragment F. The responder must not send `a` and `b` back.
#[test]
fn responder_withholds_commits_under_a_fragment_only_the_requester_holds() {
    let graph = graph();
    let responder = graph.to_sedimentree();
    let requester = Sedimentree::new(vec![graph.make_fragment("c", &["x"], &[])], vec![]);

    assert_eq!(
        sent(&graph, &responder, &requester),
        ids(&graph, &["z", "x", "d"]),
        "a and b are inside the requester's fragment; x is its boundary"
    );

    let summary = requester.fingerprint_summarize(&SEED, graph.depth_metric());
    let diff = responder.diff_remote_fingerprints_with_depth(&summary, graph.depth_metric());
    assert_eq!(
        diff.remote_only_fragment_fingerprints.len(),
        1,
        "the responder asks for the fragment it lacks"
    );

    // The depth-unaware diff is what used to run: it re-sends a and b.
    let old: BTreeSet<CommitId> = responder
        .diff_remote_fingerprints(&summary, graph.depth_metric())
        .local_only_commits
        .iter()
        .map(|(id, _)| **id)
        .collect();
    assert_eq!(old, ids(&graph, &["z", "x", "a", "b", "d"]));
}

/// A requester without the fragment still gets everything.
#[test]
fn responder_sends_everything_when_the_requester_has_no_fragment() {
    let graph = graph();
    let responder = graph.to_sedimentree();
    let requester = Sedimentree::new(vec![], graph.get_commits(&["c"]));
    assert_eq!(
        sent(&graph, &responder, &requester),
        ids(&graph, &["z", "x", "a", "b", "d"]),
        "a loose c says nothing about what lies beneath it"
    );
}

/// A deeper fragment runs through shallower boundaries (its checkpoints)
/// and stops at the first commit at least as deep as its head.
#[test]
fn coverage_passes_checkpoints_and_stops_at_an_equal_depth_boundary() {
    let graph = TestGraph::new(
        &mut seeded_rng(11),
        &[("w", 0), ("x", 2), ("p", 0), ("q", 1), ("r", 0), ("h", 2)],
        &[("w", "x"), ("x", "p"), ("p", "q"), ("q", "r"), ("r", "h")],
    );
    let responder = graph.to_sedimentree();
    let requester = Sedimentree::new(vec![graph.make_fragment("h", &["x"], &["q"])], vec![]);
    assert_eq!(
        sent(&graph, &responder, &requester),
        ids(&graph, &["w", "x"]),
        "p, q and r are members; x is the boundary and w lies beyond it"
    );
}

/// A pruned tree with its index: every commit loose, plus fragment F.
fn pruned(graph: &TestGraph) -> MinimizedSedimentree {
    let mut full = graph.to_sedimentree();
    full.add_fragment(graph.make_fragment("c", &["x"], &[]));
    let mut tree = MinimizedSedimentree::new(full);
    tree.ensure_minimized(graph.depth_metric());
    tree
}

/// Minimizing records what it dropped and the head of the range it sat in.
/// Building from the full contents is what a load from storage does.
#[test]
fn dropped_commits_are_indexed_by_their_range_head() {
    let graph = graph();
    let tree = pruned(&graph);
    let c = graph.node_hash("c");

    assert_eq!(loose(tree.tree()), ids(&graph, &["z", "x", "d"]));
    for name in ["a", "b", "c"] {
        assert_eq!(tree.subsumed_by(graph.node_hash(name)), Some(c), "{name}");
    }
    for name in ["z", "x", "d"] {
        assert_eq!(tree.subsumed_by(graph.node_hash(name)), None, "{name}");
    }
    assert_eq!(tree.subsumed_len(), 3);
}

/// A dropped commit offered again is refused, so the tree stays pruned.
#[test]
fn dropped_commits_are_not_added_back() {
    let graph = graph();
    let mut tree = pruned(&graph);

    for commit in graph.get_commits(&["a", "b"]) {
        assert!(!tree.add_commit(commit));
    }
    tree.merge(Sedimentree::new(vec![], graph.get_commits(&["a", "b"])));
    tree.ensure_minimized(graph.depth_metric());

    assert_eq!(loose(tree.tree()), ids(&graph, &["z", "x", "d"]));
    let summary = tree
        .tree()
        .fingerprint_summarize(&SEED, graph.depth_metric());
    for name in ["a", "b"] {
        assert!(
            !summary
                .commit_fingerprints()
                .contains(&Fingerprint::new(&SEED, &graph.node_hash(name))),
            "{name} must not be offered to a peer"
        );
    }
}

/// A peer offering `a` and `b` lacks loose `c`. A peer offering only `c`
/// tells us nothing about what it holds beneath it.
#[test]
fn offered_dropped_commits_name_the_missing_range_head() {
    let graph = graph();
    let tree = pruned(&graph);
    let fp = |name: &str| Fingerprint::new(&SEED, &graph.node_hash(name));

    let (matched, heads) = tree.match_subsumed(&SEED, &[fp("a"), fp("b"), fp("d")]);
    assert_eq!(
        matched.into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([fp("a"), fp("b")]),
        "d is not dropped, so it is not matched"
    );
    assert_eq!(heads, vec![graph.node_hash("c")]);

    let (matched, heads) = tree.match_subsumed(&SEED, &[fp("c")]);
    assert_eq!(matched, vec![fp("c")]);
    assert!(heads.is_empty());
}

/// Compacting leaves dropped commits alone until they have been dropped
/// for the retention window, then lists all of them, range head included,
/// and forgets them.
#[test]
fn compact_retires_dropped_commits_after_the_window() {
    let graph = graph();
    let mut tree = pruned(&graph);
    let metric = graph.depth_metric();
    let (a, b, c) = (
        graph.node_hash("a"),
        graph.node_hash("b"),
        graph.node_hash("c"),
    );

    let first = tree.compact(metric, 1_000, 500);
    assert_eq!(first, Compaction::default(), "the window starts now");

    let inside = tree.compact(metric, 1_499, 500);
    assert_eq!(inside, Compaction::default());
    assert_eq!(tree.subsumed_by(a), Some(c), "still recognised");

    let after = tree.compact(metric, 1_500, 500);
    assert_eq!(
        after.commits.iter().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([a, b, c]),
    );
    assert!(after.fragments.is_empty());
    assert_eq!(tree.subsumed_len(), 0, "forgotten");
    assert_eq!(tree.compact(metric, 9_000, 500), Compaction::default());
}

/// Once forgotten, a returning commit is taken as new and stays loose:
/// nothing ties it to the fragment any more.
#[test]
fn a_commit_returning_after_the_window_stays_loose() {
    let graph = graph();
    let mut tree = pruned(&graph);
    let metric = graph.depth_metric();
    tree.compact(metric, 0, 0);

    for commit in graph.get_commits(&["a", "b"]) {
        assert!(tree.add_commit(commit), "taken as new");
    }
    tree.ensure_minimized(metric);
    assert_eq!(loose(tree.tree()), ids(&graph, &["z", "x", "a", "b", "d"]));
}

/// A fragment a deeper one covers is retired on the same schedule.
#[test]
fn compact_retires_a_fragment_a_deeper_one_covers() {
    let graph = TestGraph::new(
        &mut seeded_rng(11),
        &[("y", 2), ("a", 0), ("c", 1), ("b", 0), ("e", 2)],
        &[("y", "a"), ("a", "c"), ("c", "b"), ("b", "e")],
    );
    let metric = graph.depth_metric();
    let shallow = graph.make_fragment("c", &["y"], &[]);
    let deep = graph.make_fragment("e", &["y"], &["c"]);
    let mut tree = MinimizedSedimentree::new(Sedimentree::new(vec![shallow, deep], vec![]));

    assert_eq!(tree.compact(metric, 0, 10), Compaction::default());
    let after = tree.compact(metric, 10, 10);
    assert_eq!(after.fragments, vec![graph.node_hash("c")]);
    assert_eq!(tree.tree().fragments().count(), 1);
}

/// Records already covered when the tree is read from storage get no
/// retention window: the first compact lists them.
#[test]
fn compact_retires_at_once_what_was_covered_when_loaded() {
    let graph = graph();
    let mut full = graph.to_sedimentree();
    full.add_fragment(graph.make_fragment("c", &["x"], &[]));
    let mut tree = MinimizedSedimentree::loaded(full);

    let first = tree.compact(graph.depth_metric(), 1_000, 1_000_000);
    assert_eq!(
        first.commits.iter().copied().collect::<BTreeSet<_>>(),
        ids(&graph, &["a", "b", "c"]),
    );

    // What is covered from here on gets the window as usual.
    let z = graph.node_hash("z");
    assert_eq!(tree.subsumed_by(z), None);
}
