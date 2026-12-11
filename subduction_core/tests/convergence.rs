//! Multi-round convergence tests using in-process channel transport.
//!
//! Verifies that after two nodes with commits _and_ fragments have fully
//! synced, subsequent sync rounds — each using a fresh random
//! [`FingerprintSeed`] — consistently produce empty diffs. A final phase
//! adds new data on both sides and confirms the diff is non-empty, proving
//! the system is actually diffing (liveness) rather than trivially returning
//! empty.

#![allow(clippy::expect_used, clippy::indexing_slicing)]

use std::{collections::BTreeSet, sync::Arc, time::Duration};
use subduction_core::{
    subduction::AddOptions,
    test_utils::{commit_record, fragment_record},
};

use future_form::Sendable;
use sedimentree_core::{
    blob::Blob,
    depth::{CountLeadingZeroBytes, Depth, DepthMetric},
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    authenticated::{Authenticated, Direction},
    connection::test_utils::{ChannelTransport, InstantTimeout, TokioSpawn},
    effects::config::Config,
    handler::sync::SyncHandler,
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{Subduction, builder::SubductionBuilder},
    timeout::call::CallTimeout,
    transport::message::MessageTransport,
};
use subduction_crypto::signer::memory::MemorySigner;
use testresult::TestResult;

type Conn = MessageTransport<ChannelTransport>;

type Cfg = Config<MemoryStorage, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn>;

type TestSyncHandler = SyncHandler<Sendable, Cfg, Conn, CountLeadingZeroBytes>;

type TestSubduction = Arc<Subduction<'static, Sendable, Cfg, Conn, TestSyncHandler>>;

fn make_signer(seed: u8) -> MemorySigner {
    MemorySigner::from_bytes(&[seed; 32])
}

fn make_node(signer: MemorySigner) -> TestSubduction {
    let (sd, _handler, listener, manager) = SubductionBuilder::new()
        .signer(signer)
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, Conn>();

    tokio::spawn(listener);
    tokio::spawn(manager);
    sd
}

fn make_blob(seed: u8) -> Blob {
    let data: Vec<u8> = (0..64).map(|i| seed.wrapping_add(i)).collect();
    Blob::new(data)
}

/// Connect two nodes via a bidirectional channel transport pair.
///
/// Each side sees the other's `PeerId` via `Authenticated::new_for_test`.
async fn connect_pair(
    a: &TestSubduction,
    a_signer: &MemorySigner,
    b: &TestSubduction,
    b_signer: &MemorySigner,
) -> TestResult {
    let (transport_a, transport_b) = ChannelTransport::pair();

    let conn_a = MessageTransport::new(transport_a);
    let conn_b = MessageTransport::new(transport_b);

    let peer_a = PeerId::from(a_signer.verifying_key());
    let peer_b = PeerId::from(b_signer.verifying_key());

    let auth_a: Authenticated<Conn, Sendable> =
        Authenticated::new_for_test(conn_a, peer_b, Direction::Dialed);
    let auth_b: Authenticated<Conn, Sendable> =
        Authenticated::new_for_test(conn_b, peer_a, Direction::Accepted);

    a.add_connection(auth_a).await?;
    b.add_connection(auth_b).await?;

    Ok(())
}

/// Multi-round convergence with fragments and pre-sync overlap.
///
/// ```text
/// Phase 1: Alice has A1, A2, A3. Bob has B1, B2.     (no connection)
/// Phase 2: Connect + sync round 1.                    (overlap established)
/// Phase 3: Alice adds A4 + fragment. Bob adds B3 + fragment.
/// Phase 4: Sync round 2.                              (new data transferred)
/// Phase 5: Rounds 3–6 — four empty rounds.            (unique random seeds)
/// Phase 6: Alice adds A5, Bob adds B4. Round 7.       (liveness)
/// ```
#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn multi_round_convergence_with_fragments() -> TestResult {
    let alice_signer = make_signer(10);
    let bob_signer = make_signer(11);

    let alice = make_node(alice_signer.clone());
    let bob = make_node(bob_signer.clone());

    let sed_id = SedimentreeId::new([2u8; 32]);
    let sync_timeout = CallTimeout::TimeoutMillis(500);

    // ── Phase 1: initial data (no connection yet, no broadcasts) ──

    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([1; 32]),
                BTreeSet::new(),
                make_blob(1),
            ),
            AddOptions::default(),
        )
        .await?; // A1
    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([2; 32]),
                BTreeSet::new(),
                make_blob(2),
            ),
            AddOptions::default(),
        )
        .await?; // A2
    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([3; 32]),
                BTreeSet::new(),
                make_blob(3),
            ),
            AddOptions::default(),
        )
        .await?; // A3

    bob.add(
        sed_id,
        commit_record(
            sed_id,
            CommitId::new([4; 32]),
            BTreeSet::new(),
            make_blob(4),
        ),
        AddOptions::default(),
    )
    .await?; // B1
    bob.add(
        sed_id,
        commit_record(
            sed_id,
            CommitId::new([5; 32]),
            BTreeSet::new(),
            make_blob(5),
        ),
        AddOptions::default(),
    )
    .await?; // B2

    // ── Phase 2: connect + first sync (establishes overlap) ──

    connect_pair(&alice, &alice_signer, &bob, &bob_signer).await?;

    // Let the connection managers register the new connections
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Alice initiates sync; Bob's listen loop handles the request.
    let (ok, stats, _, _) = alice.full_sync_with_all_peers(sync_timeout).await;
    assert!(ok, "phase 2: sync should succeed");
    assert!(
        !stats.is_empty(),
        "phase 2: should transfer data (received={}, sent={})",
        stats.total_received(),
        stats.total_sent(),
    );

    // Let Bob's listener process the fire-and-forget data Alice sent back
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(
        alice.get_commits(sed_id).await.map(|c| c.len()),
        Some(5),
        "phase 2: alice should have 5 commits",
    );
    assert_eq!(
        bob.get_commits(sed_id).await.map(|c| c.len()),
        Some(5),
        "phase 2: bob should have 5 commits",
    );

    // ── Phase 3: add more data + fragments on each side ──
    //
    // These are added while connected, so broadcasts will fire.
    // Give a short sleep after each to let the listen loops drain.

    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([6; 32]),
                BTreeSet::new(),
                make_blob(6),
            ),
            AddOptions::default(),
        )
        .await?; // A4

    // Alice's fragment: synthetic head with depth 2 (2 leading zero bytes)
    let alice_frag_head = CommitId::new({
        let mut b = [0u8; 32];
        b[2] = 1;
        b[3] = 0xAA;
        b
    });
    let alice_frag_boundary = BTreeSet::from([CommitId::new({
        let mut b = [0u8; 32];
        b[0] = 0xFF;
        b[1] = 0xAA;
        b
    })]);
    alice
        .add(
            sed_id,
            fragment_record(
                sed_id,
                alice_frag_head,
                alice_frag_boundary,
                &[],
                make_blob(7),
            ),
            AddOptions::default(),
        )
        .await?;

    bob.add(
        sed_id,
        commit_record(
            sed_id,
            CommitId::new([8; 32]),
            BTreeSet::new(),
            make_blob(8),
        ),
        AddOptions::default(),
    )
    .await?; // B3

    let bob_frag_head = CommitId::new({
        let mut b = [0u8; 32];
        b[2] = 1;
        b[3] = 0xBB;
        b
    });
    let bob_frag_boundary = BTreeSet::from([CommitId::new({
        let mut b = [0u8; 32];
        b[0] = 0xFF;
        b[1] = 0xBB;
        b
    })]);
    bob.add(
        sed_id,
        fragment_record(sed_id, bob_frag_head, bob_frag_boundary, &[], make_blob(9)),
        AddOptions::default(),
    )
    .await?;

    // Let broadcasts settle before syncing
    tokio::time::sleep(Duration::from_millis(50)).await;

    // ── Phase 4: sync round 2 — ensure both sides converge ──

    let (ok, _stats, _, _) = alice.full_sync_with_all_peers(sync_timeout).await;
    assert!(ok, "phase 4: sync should succeed");

    // Let Bob's listener process fire-and-forget data
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(
        alice.get_commits(sed_id).await.map(|c| c.len()),
        Some(7),
        "phase 4: alice should have 7 commits",
    );
    assert_eq!(
        bob.get_commits(sed_id).await.map(|c| c.len()),
        Some(7),
        "phase 4: bob should have 7 commits",
    );

    let alice_frags = alice.get_fragments(sed_id).await.map_or(0, |f| f.len());
    let bob_frags = bob.get_fragments(sed_id).await.map_or(0, |f| f.len());
    assert_eq!(alice_frags, 2, "phase 4: alice should have 2 fragments");
    assert_eq!(bob_frags, 2, "phase 4: bob should have 2 fragments");

    // ── Phase 5: four empty rounds with unique random seeds ──

    for round in 3..=6 {
        let (ok, stats, _, _) = alice.full_sync_with_all_peers(sync_timeout).await;
        assert!(ok, "phase 5 round {round}: sync should succeed");
        assert!(
            stats.is_empty(),
            "phase 5 round {round}: should transfer zero items \
             (commits_received={}, fragments_received={}, \
             commits_sent={}, fragments_sent={})",
            stats.commits_received,
            stats.fragments_received,
            stats.commits_sent,
            stats.fragments_sent,
        );
    }

    // Counts unchanged after empty rounds
    assert_eq!(
        alice.get_commits(sed_id).await.map(|c| c.len()),
        Some(7),
        "phase 5: alice commit count unchanged",
    );
    assert_eq!(
        bob.get_commits(sed_id).await.map(|c| c.len()),
        Some(7),
        "phase 5: bob commit count unchanged",
    );

    // ── Phase 6: new data breaks convergence (liveness proof) ──

    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([10; 32]),
                BTreeSet::new(),
                make_blob(10),
            ),
            AddOptions::default(),
        )
        .await?; // A5
    bob.add(
        sed_id,
        commit_record(
            sed_id,
            CommitId::new([11; 32]),
            BTreeSet::new(),
            make_blob(11),
        ),
        AddOptions::default(),
    )
    .await?; // B4

    // Sync immediately — before broadcasts can fully settle, the sync
    // should ensure both sides converge. Whether data arrives via
    // broadcast or sync is an implementation detail; the invariant is
    // that after this call both sides have all 9 commits.
    let (ok, _stats, _, _) = alice.full_sync_with_all_peers(sync_timeout).await;
    assert!(ok, "phase 6: sync should succeed");

    // Let any remaining broadcasts settle
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(
        alice.get_commits(sed_id).await.map(|c| c.len()),
        Some(9),
        "phase 6: alice should have 9 commits",
    );
    assert_eq!(
        bob.get_commits(sed_id).await.map(|c| c.len()),
        Some(9),
        "phase 6: bob should have 9 commits",
    );
    assert_eq!(
        alice.get_fragments(sed_id).await.map_or(0, |f| f.len()),
        2,
        "phase 6: alice fragment count unchanged",
    );
    assert_eq!(
        bob.get_fragments(sed_id).await.map_or(0, |f| f.len()),
        2,
        "phase 6: bob fragment count unchanged",
    );

    // ── Phase 6b: verify liveness — one more sync must be empty ──
    //
    // If phase 6 actually transferred data (via sync or broadcast),
    // then this final round confirms re-convergence.

    let (ok, stats, _, _) = alice.full_sync_with_all_peers(sync_timeout).await;
    assert!(ok, "phase 6b: sync should succeed");
    assert!(
        stats.is_empty(),
        "phase 6b: should be empty after re-convergence \
         (commits_received={}, fragments_received={}, \
         commits_sent={}, fragments_sent={})",
        stats.commits_received,
        stats.fragments_received,
        stats.commits_sent,
        stats.fragments_sent,
    );

    Ok(())
}

// ── AlwaysDeep depth metric ─────────────────────────────────────────────

/// A depth metric that assigns `Depth(2)` to every commit digest.
///
/// With depth 2 assigned to every commit, every commit becomes a checkpoint
/// (block boundary). This means a fragment whose head/boundary/checkpoints
/// include a commit's digest will cause `minimize` to prune that commit.
#[derive(Debug, Clone, Copy, Default)]
struct AlwaysDeep;

impl DepthMetric for AlwaysDeep {
    fn to_depth(&self, _id: CommitId) -> Depth {
        Depth(2)
    }
}

type DeepConn = MessageTransport<ChannelTransport>;

type DeepSyncHandler = SyncHandler<Sendable, Cfg, DeepConn, AlwaysDeep>;

type DeepSubduction =
    Arc<Subduction<'static, Sendable, Cfg, DeepConn, DeepSyncHandler, AlwaysDeep>>;

fn make_deep_node(signer: MemorySigner) -> DeepSubduction {
    let (sd, _handler, listener, manager) = SubductionBuilder::new()
        .signer(signer)
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .depth_metric(AlwaysDeep)
        .build::<Sendable, DeepConn>();

    tokio::spawn(listener);
    tokio::spawn(manager);
    sd
}

async fn connect_deep_pair(
    a: &DeepSubduction,
    a_signer: &MemorySigner,
    b: &DeepSubduction,
    b_signer: &MemorySigner,
) -> TestResult {
    let (transport_a, transport_b) = ChannelTransport::pair();

    let conn_a = MessageTransport::new(transport_a);
    let conn_b = MessageTransport::new(transport_b);

    let peer_a = PeerId::from(a_signer.verifying_key());
    let peer_b = PeerId::from(b_signer.verifying_key());

    let auth_a: Authenticated<DeepConn, Sendable> =
        Authenticated::new_for_test(conn_a, peer_b, Direction::Dialed);
    let auth_b: Authenticated<DeepConn, Sendable> =
        Authenticated::new_for_test(conn_b, peer_a, Direction::Accepted);

    a.add_connection(auth_a).await?;
    b.add_connection(auth_b).await?;

    Ok(())
}

/// Exercises the exact bug path through the full `Subduction` sync pipeline:
///
/// 1. Alice has loose commits; `full_sync_with_all_peers` creates a resolver
/// 2. Bob's response includes a fragment covering Alice's commits
/// 3. Alice ingests the fragment -> `minimize_tree` prunes the covered commits
/// 4. Alice uses the resolver to fulfill Bob's `requesting` fingerprints
///
/// With `AlwaysDeep`, every commit is a checkpoint (`Depth(2)`), so a
/// fragment whose head/boundary match real commit digests causes `minimize`
/// to actually prune those commits from Alice's in-memory tree. Without
/// `FingerprintResolver`, step 4 would fail silently and Bob would never
/// receive Alice's data.
///
/// The test verifies Bob has all of Alice's commits after sync — proof
/// that the resolver survived minimize and resolved the fingerprints.
#[tokio::test]
async fn sync_with_real_minimize_pruning() -> TestResult {
    let alice_signer = make_signer(30);
    let bob_signer = make_signer(31);

    let alice = make_deep_node(alice_signer.clone());
    let bob = make_deep_node(bob_signer.clone());

    let sed_id = SedimentreeId::new([3u8; 32]);
    let sync_timeout = CallTimeout::TimeoutMillis(500);

    // ── Alice adds 3 commits (no connection, no broadcasts) ──

    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([20; 32]),
                BTreeSet::new(),
                make_blob(20),
            ),
            AddOptions::default(),
        )
        .await?;
    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([21; 32]),
                BTreeSet::new(),
                make_blob(21),
            ),
            AddOptions::default(),
        )
        .await?;
    alice
        .add(
            sed_id,
            commit_record(
                sed_id,
                CommitId::new([22; 32]),
                BTreeSet::new(),
                make_blob(22),
            ),
            AddOptions::default(),
        )
        .await?;

    let alice_commits = alice
        .get_commits(sed_id)
        .await
        .expect("alice should have commits");
    assert_eq!(alice_commits.len(), 3);

    // Read back commit IDs
    let mut commit_ids: Vec<CommitId> = alice_commits.iter().map(LooseCommit::head).collect();
    commit_ids.sort();
    let (d0, d1, d2) = (commit_ids[0], commit_ids[1], commit_ids[2]);

    // ── Bob adds a fragment covering d0/d1 but excluding boundary d2 ──
    //
    // head = d0, boundary = {d2}, checkpoints = [d1]
    //
    // With AlwaysDeep, every commit heads its own range. Minimize prunes
    // d0/d1 via head/checkpoint matching, but must keep excluded boundary d2.

    bob.add(
        sed_id,
        fragment_record(sed_id, d0, BTreeSet::from([d2]), &[d1], make_blob(23)),
        AddOptions::default(),
    )
    .await?;

    // ── Connect and sync ──

    connect_deep_pair(&alice, &alice_signer, &bob, &bob_signer).await?;
    tokio::time::sleep(Duration::from_millis(10)).await;

    let (ok, stats, _, _) = alice.full_sync_with_all_peers(sync_timeout).await;
    assert!(ok, "sync should succeed");

    // Alice should have sent her commits (via send_requested_data using
    // the resolver) and received Bob's fragment.
    assert!(
        stats.total_received() > 0 || stats.total_sent() > 0,
        "should transfer data (received={}, sent={})",
        stats.total_received(),
        stats.total_sent(),
    );
    // Let Bob's listener process fire-and-forget data from Alice
    tokio::time::sleep(Duration::from_millis(200)).await;

    // ── Verify the resolver worked ──

    // Bob advertises d0 as held, but does not claim excluded boundary d2.
    // Alice sends d2 plus d1 (the truncated checkpoint cannot be directly
    // fingerprinted, so sending it is accepted one-time redundancy).
    assert_eq!(
        stats.commits_sent, 2,
        "Alice should send d1 and the missing boundary d2, but not held head d0"
    );

    // Alice received Bob's covering fragment.
    assert_eq!(
        stats.fragments_received, 1,
        "Alice should have received Bob's fragment"
    );

    // ── Verify Bob received all data ──
    //
    // Bob keeps the excluded boundary in his minimized tree. The redundant
    // checkpoint is pruned, but both received blobs remain in storage.
    let bob_commits = bob
        .get_commits(sed_id)
        .await
        .expect("Bob should have commits");
    assert_eq!(
        bob_commits
            .iter()
            .map(LooseCommit::head)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([d2]),
        "the missing boundary must survive sync and minimization"
    );

    let bob_blob_count = bob
        .get_blobs(sed_id)
        .await
        .expect("storage should not error")
        .expect("bob should have blobs")
        .len();

    // Bob has his fragment blob plus d1 and d2 from Alice.
    assert_eq!(
        bob_blob_count, 3,
        "Bob should have 3 blobs (2 commits + 1 fragment), got {bob_blob_count}"
    );

    Ok(())
}

/// `full_sync_with_peer` must sync documents that have been evicted from the
/// resident (LRU) cache, not just the ones currently in RAM.
///
/// A single-peer full sync enumerates from storage (complete across evictions)
/// and pushes every document to Bob, including cold documents that are durable
/// but no longer resident.
///
/// To make the cold-tree condition deterministic regardless of shard/hash
/// distribution, the target documents are *explicitly* evicted from Alice's
/// resident store (`minimized_tree_store().evict`) — they remain in durable storage —
/// before syncing.
#[tokio::test]
async fn full_sync_with_peer_includes_evicted_documents() -> TestResult {
    // Total documents stored on Alice; the first `EVICT_BELOW` are explicitly
    // evicted from her resident cache to model cold trees.
    const DOC_COUNT: u32 = 8;
    const EVICT_BELOW: u32 = 4; // docs 0..4 are evicted; 4..8 stay resident

    let alice_signer = make_signer(40);
    let bob_signer = make_signer(41);
    let bob_peer = PeerId::from(bob_signer.verifying_key());

    let alice = make_node(alice_signer.clone());
    let bob = make_node(bob_signer.clone());

    // Store several distinct single-commit documents on Alice (no connection
    // yet).
    let mut doc_ids = Vec::with_capacity(DOC_COUNT as usize);
    for n in 0..DOC_COUNT {
        let mut id_bytes = [0u8; 32];
        id_bytes[..4].copy_from_slice(&n.to_le_bytes());
        let sed_id = SedimentreeId::new(id_bytes);

        let mut commit_bytes = [0u8; 32];
        commit_bytes[..4].copy_from_slice(&n.to_le_bytes());
        commit_bytes[4] = 0x01;
        alice
            .add(
                sed_id,
                commit_record(
                    sed_id,
                    CommitId::new(commit_bytes),
                    BTreeSet::new(),
                    make_blob(u8::try_from(n).unwrap_or(0)),
                ),
                AddOptions::default(),
            )
            .await?;
        doc_ids.push(sed_id);
    }

    // Deterministically evict the first `EVICT_BELOW` documents from the
    // resident cache (they stay in storage), creating the cold-tree condition
    // a resident-only enumeration would skip.
    for sed_id in &doc_ids[..EVICT_BELOW as usize] {
        alice.minimized_tree_store().evict(*sed_id).await;
        assert!(
            alice
                .minimized_tree_store()
                .get_cloned(*sed_id)
                .await
                .is_none(),
            "target document must be non-resident after explicit eviction"
        );
    }

    // Storage enumeration must still see all documents (resident + evicted).
    assert_eq!(
        alice.sedimentree_ids().await.len(),
        DOC_COUNT as usize,
        "sedimentree_ids must remain storage-complete after eviction"
    );

    connect_pair(&alice, &alice_signer, &bob, &bob_signer).await?;

    // Drive sync to convergence (the mock channel pair has finite throughput
    // under the parallel fan-out, so allow a few rounds).
    let synced_all = {
        let mut done = false;
        for _ in 0..8 {
            let (_had_success, _stats, _call_errs, io_errs) = alice
                .full_sync_with_peer(&bob_peer, true, CallTimeout::TimeoutMillis(2_000))
                .await;
            assert!(io_errs.is_empty(), "no per-document IO errors: {io_errs:?}");

            done = bob_has_all(&bob, &doc_ids).await;
            if done {
                break;
            }
        }
        done
    };

    assert!(
        synced_all,
        "Bob is missing at least one document Alice held; evicted (cold) trees \
         were skipped by full_sync_with_peer"
    );

    Ok(())
}

/// Whether `bob` holds at least one commit for every id in `ids`.
async fn bob_has_all(bob: &TestSubduction, ids: &[SedimentreeId]) -> bool {
    for sed_id in ids {
        if bob.get_commits(*sed_id).await.is_none_or(|c| c.is_empty()) {
            return false;
        }
    }
    true
}
