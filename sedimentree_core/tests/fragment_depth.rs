//! A fragment's depth is the lowest among its head and its boundary, and a
//! tree holds one fragment per head.
//!
//! ```text
//!   r    depth 2   ── F2's boundary
//!   │
//!   p    depth 0   ┐
//!   │              │
//!   m    depth 1   │  ── P1's boundary, F2's checkpoint
//!   │              ├ F2: head h, boundary {r}
//!   a    depth 0   │  ┐
//!   │              │  │
//!   b    depth 0   │  ├ P1: head h, boundary {m}
//!   │              │  │
//!   h    depth 2   ┘  ┘
//!   │
//!   t    depth 0
//! ```
//!
//! Three things can be stored under head `h`: a loose commit filed as a
//! fragment (boundary `{b}`), the depth-1 piece P1, and the whole depth-2
//! fragment F2. Each holds everything the one before it does.

#![cfg(feature = "test_utils")]

use std::collections::BTreeSet;

use sedimentree_core::{
    crypto::fingerprint::{Fingerprint, FingerprintSeed},
    depth::Depth,
    fragment::Fragment,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::{Sedimentree, Standing},
    test_utils::{TestGraph, seeded_rng},
};

const SEED: FingerprintSeed = FingerprintSeed::new(0x0123_4567_89AB_CDEF, 0xFEDC_BA98_7654_3210);

fn graph() -> TestGraph {
    TestGraph::new(
        &mut seeded_rng(11),
        &[
            ("r", 2),
            ("p", 0),
            ("m", 1),
            ("a", 0),
            ("b", 0),
            ("h", 2),
            ("t", 0),
        ],
        &[
            ("r", "p"),
            ("p", "m"),
            ("m", "a"),
            ("a", "b"),
            ("b", "h"),
            ("h", "t"),
        ],
    )
}

fn filed_loose(graph: &TestGraph) -> Fragment {
    graph.make_fragment("h", &["b"], &[])
}

fn piece(graph: &TestGraph) -> Fragment {
    graph.make_fragment("h", &["m"], &[])
}

fn whole(graph: &TestGraph) -> Fragment {
    graph.make_fragment("h", &["r"], &["m"])
}

fn ids(graph: &TestGraph, names: &[&str]) -> BTreeSet<CommitId> {
    names.iter().map(|n| graph.node_hash(n)).collect()
}

fn loose(tree: &Sedimentree) -> BTreeSet<CommitId> {
    tree.loose_commits().map(LooseCommit::head).collect()
}

fn held(tree: &Sedimentree) -> Vec<Fragment> {
    tree.fragments().cloned().collect()
}

/// Every commit loose, plus `fragment`, minimized.
fn pruned_with(graph: &TestGraph, fragment: Fragment) -> BTreeSet<CommitId> {
    let tree = graph.to_sedimentree_with_fragments(vec![fragment]);
    loose(&tree.minimize(graph.depth_metric()))
}

/// Loose commits a responder holding everything loose sends to a requester
/// holding only `fragment`.
fn sent_to_holder_of(graph: &TestGraph, fragment: Fragment) -> BTreeSet<CommitId> {
    let requester = Sedimentree::new(vec![fragment], vec![]);
    graph
        .to_sedimentree()
        .diff_remote_fingerprints_with_depth(
            &requester.fingerprint_summarize(&SEED, graph.depth_metric()),
            graph.depth_metric(),
        )
        .local_only_commits
        .iter()
        .map(|(id, _)| **id)
        .collect()
}

#[test]
fn depth_is_the_lowest_of_head_and_boundary() {
    let graph = graph();
    let metric = graph.depth_metric();

    assert_eq!(filed_loose(&graph).depth(metric), Depth(0));
    assert_eq!(piece(&graph).depth(metric), Depth(1));
    assert_eq!(whole(&graph).depth(metric), Depth(2));
    assert_eq!(
        graph.make_fragment("h", &[], &["m", "r"]).depth(metric),
        Depth(2),
        "with no boundary the fragment reaches the root at its head's depth"
    );

    assert!(filed_loose(&graph).is_loose(metric));
    assert!(!piece(&graph).is_loose(metric));
    assert!(!whole(&graph).is_loose(metric));
    assert!(
        !graph.make_fragment("a", &["m"], &[]).is_loose(metric),
        "an ordinary head covers no range, whatever its boundary"
    );
}

#[test]
fn the_deeper_fragment_holds_the_head_whatever_the_order() {
    let graph = graph();
    let (piece, whole) = (piece(&graph), whole(&graph));

    for fragments in [
        vec![piece.clone(), whole.clone()],
        vec![whole.clone(), piece.clone()],
    ] {
        assert_eq!(
            held(&Sedimentree::new(fragments, vec![])),
            std::slice::from_ref(&whole)
        );
    }

    let mut tree = Sedimentree::new(vec![piece.clone()], vec![]);
    assert_eq!(tree.fragment_standing(&whole), Standing::Deeper);
    assert_eq!(tree.fragment_standing(&piece), Standing::Covered);
    assert!(
        !tree.add_fragment(whole.clone()),
        "the head was already held"
    );
    assert_eq!(held(&tree), std::slice::from_ref(&whole));

    assert_eq!(tree.fragment_standing(&piece), Standing::Covered);
    tree.add_fragment(piece.clone());
    assert_eq!(
        held(&tree),
        std::slice::from_ref(&whole),
        "a shallower fragment arriving later changes nothing"
    );

    let mut merged = Sedimentree::new(vec![piece], vec![]);
    merged.merge(Sedimentree::new(vec![whole.clone()], vec![]));
    assert_eq!(held(&merged), std::slice::from_ref(&whole));

    assert_eq!(
        Sedimentree::default().fragment_standing(&whole),
        Standing::New
    );
}

#[test]
fn fragments_under_one_head_have_different_fingerprints() {
    let graph = graph();
    let metric = graph.depth_metric();
    let (piece, whole) = (piece(&graph), whole(&graph));
    assert_ne!(
        piece.fingerprint(&SEED, metric),
        whole.fingerprint(&SEED, metric)
    );
    assert_ne!(
        filed_loose(&graph).fingerprint(&SEED, metric),
        piece.fingerprint(&SEED, metric)
    );

    // A fragment running its head's full range is identified by the head
    // alone, as every fragment was before fragments could share a head.
    let head_only = Fingerprint::new(&SEED, &whole.head());
    assert_eq!(whole.fingerprint(&SEED, metric), head_only);
    assert_eq!(
        graph
            .make_fragment("h", &[], &["m", "r"])
            .fingerprint(&SEED, metric),
        head_only
    );
    assert_ne!(piece.fingerprint(&SEED, metric), head_only);

    // A peer holding the piece and a peer holding the whole fragment see
    // the difference, and the whole one is offered.
    let shallow = Sedimentree::new(vec![piece], vec![]);
    let deep = Sedimentree::new(vec![whole.clone()], vec![]);
    let diff = deep.diff_remote_fingerprints(
        &shallow.fingerprint_summarize(&SEED, graph.depth_metric()),
        graph.depth_metric(),
    );
    assert_eq!(
        diff.local_only_fragments
            .iter()
            .map(|(_, fragment)| (*fragment).clone())
            .collect::<Vec<_>>(),
        [whole]
    );
    assert_eq!(diff.remote_only_fragment_fingerprints.len(), 1);
}

#[test]
fn a_loose_commit_filed_as_a_fragment_covers_nothing() {
    let graph = graph();
    assert_eq!(
        pruned_with(&graph, filed_loose(&graph)),
        ids(&graph, &["r", "p", "m", "a", "b", "h", "t"]),
    );
}

#[test]
fn a_fragment_prunes_the_range_of_its_own_depth() {
    let graph = graph();
    assert_eq!(
        pruned_with(&graph, piece(&graph)),
        ids(&graph, &["r", "p", "m", "t"]),
        "the depth-1 piece holds h, b and a; m is its boundary"
    );
    assert_eq!(
        pruned_with(&graph, whole(&graph)),
        ids(&graph, &["r", "t"]),
        "the whole fragment also holds m and p"
    );
}

#[test]
fn a_responder_withholds_only_what_the_requesters_fragment_holds() {
    let graph = graph();
    assert_eq!(
        sent_to_holder_of(&graph, piece(&graph)),
        ids(&graph, &["r", "p", "m", "t"]),
    );
    assert_eq!(
        sent_to_holder_of(&graph, whole(&graph)),
        ids(&graph, &["r", "t"]),
    );
    assert_eq!(
        sent_to_holder_of(&graph, filed_loose(&graph)),
        ids(&graph, &["r", "p", "m", "a", "b", "t"]),
        "only the head itself is known to be held"
    );
}

/// Commit `a` is missing locally. A fragment at the head's own depth is
/// recognised by its head, so what can still be reached is withheld. A
/// shallower one is recognised by its boundary, which cannot be worked out
/// past the gap, so nothing below the head is withheld.
#[test]
fn a_gap_in_local_history_limits_what_is_withheld() {
    let graph = graph();
    let responder = Sedimentree::new(vec![], graph.get_commits(&["r", "p", "m", "b", "h", "t"]));
    let sent = |fragment: Fragment| -> BTreeSet<CommitId> {
        let requester = Sedimentree::new(vec![fragment], vec![]);
        responder
            .diff_remote_fingerprints_with_depth(
                &requester.fingerprint_summarize(&SEED, graph.depth_metric()),
                graph.depth_metric(),
            )
            .local_only_commits
            .iter()
            .map(|(id, _)| **id)
            .collect()
    };
    assert_eq!(sent(whole(&graph)), ids(&graph, &["r", "p", "m", "t"]));
    assert_eq!(sent(piece(&graph)), ids(&graph, &["r", "p", "m", "b", "t"]));
}
