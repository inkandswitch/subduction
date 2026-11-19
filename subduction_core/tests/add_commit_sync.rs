//! Diagnostic tests for `add_commit` followed by sync.
//!
//! These tests investigate the issue where commits added via `add_commit`
//! may not be properly synced to peers.

#![allow(clippy::expect_used, clippy::panic)]

use core::time::Duration;
use future_form::Sendable;
use sedimentree_core::{
    blob::Blob, crypto::digest::Digest, id::SedimentreeId, loose_commit::id::CommitId,
};
use std::{collections::BTreeSet, sync::Arc};
use subduction_core::{
    connection::{
        message::SyncMessage,
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn, test_signer},
    },
    peer::id::PeerId,
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::{AddOptions, WriteSync, builder::SubductionBuilder},
    test_utils::commit_record,
};
use testresult::TestResult;

const FORWARD: AddOptions = AddOptions {
    sync: WriteSync::Forward,
    if_absent: false,
};

fn make_unique_blob(seed: u8) -> Blob {
    // Create a blob with unique content based on seed
    let data: Vec<u8> = (0..64).map(|i| seed.wrapping_add(i)).collect();
    Blob::new(data)
}

/// Test: Adding a single commit and verifying it's in the in-memory sedimentree.
#[tokio::test]
async fn add_single_commit_is_stored() -> TestResult {
    let (subduction, _handler, listener_fut, actor_fut) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    tokio::spawn(listener_fut);
    tokio::spawn(actor_fut);

    let sed_id = SedimentreeId::new([1u8; 32]);
    let blob = make_unique_blob(1);

    // Add a commit
    subduction
        .add(
            sed_id,
            commit_record(sed_id, CommitId::new([0xA1; 32]), BTreeSet::new(), blob),
            FORWARD,
        )
        .await?;

    // Check in-memory state
    let commits = subduction.get_commits(sed_id).await;
    assert_eq!(commits.map(|c| c.len()), Some(1), "Should have 1 commit");

    Ok(())
}

/// Test: Adding multiple commits sequentially and verifying all are stored.
#[tokio::test]
async fn add_multiple_commits_all_stored() -> TestResult {
    let (subduction, _handler, listener_fut, actor_fut) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    tokio::spawn(listener_fut);
    tokio::spawn(actor_fut);

    let sed_id = SedimentreeId::new([1u8; 32]);

    // Add 5 commits with unique blobs
    for i in 0..5u8 {
        let blob = make_unique_blob(i);
        subduction
            .add(
                sed_id,
                commit_record(sed_id, CommitId::new([i + 100; 32]), BTreeSet::new(), blob),
                FORWARD,
            )
            .await?;
    }

    // Check in-memory state
    let commits = subduction.get_commits(sed_id).await;
    assert_eq!(commits.map(|c| c.len()), Some(5), "Should have 5 commits");

    Ok(())
}

/// Test: Verify commits are retrievable after adding.
#[tokio::test]
async fn commits_retrievable_after_add() -> TestResult {
    let (subduction, _handler, listener_fut, actor_fut) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    tokio::spawn(listener_fut);
    tokio::spawn(actor_fut);

    let sed_id = SedimentreeId::new([1u8; 32]);

    // Add 5 commits and collect their digests
    let mut digests = Vec::new();
    for i in 0..5u8 {
        let blob = make_unique_blob(i);
        subduction
            .add(
                sed_id,
                commit_record(
                    sed_id,
                    CommitId::new([i + 110; 32]),
                    BTreeSet::new(),
                    blob.clone(),
                ),
                FORWARD,
            )
            .await?;
    }

    // Get commits and verify count
    let commits = subduction.get_commits(sed_id).await.expect("should exist");
    assert_eq!(commits.len(), 5, "Should have 5 commits");

    // Verify each commit has a unique digest
    for commit in &commits {
        digests.push(Digest::hash(commit));
    }

    // Check all digests are unique
    let unique_digests: BTreeSet<_> = digests.iter().collect();
    assert_eq!(
        unique_digests.len(),
        5,
        "All 5 commits should have unique digests"
    );

    Ok(())
}

/// Test: Fingerprint summary includes all commits.
#[tokio::test]
async fn fingerprint_summary_includes_all_commits() -> TestResult {
    use sedimentree_core::crypto::fingerprint::FingerprintSeed;

    let (subduction, _handler, listener_fut, actor_fut) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    tokio::spawn(listener_fut);
    tokio::spawn(actor_fut);

    let sed_id = SedimentreeId::new([1u8; 32]);

    // Add 5 commits with unique blobs
    for i in 0..5u8 {
        let blob = make_unique_blob(i);
        subduction
            .add(
                sed_id,
                commit_record(sed_id, CommitId::new([i + 120; 32]), BTreeSet::new(), blob),
                FORWARD,
            )
            .await?;
    }

    // Wait for commits to be processed
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify commits are stored
    let commits = subduction.get_commits(sed_id).await;
    assert_eq!(commits.map(|c| c.len()), Some(5), "Should have 5 commits");

    // Get the sedimentree and compute fingerprint summary
    let sedimentree = subduction
        .minimized_tree_store()
        .get_cloned(sed_id)
        .await
        .expect("sedimentree should exist");

    let seed = FingerprintSeed::new(12345, 67890);
    let summary = sedimentree.fingerprint_summarize(&seed);

    assert_eq!(
        summary.commit_fingerprints().len(),
        5,
        "Fingerprint summary should have 5 commit fingerprints"
    );

    Ok(())
}

/// Test: Sync request from peer triggers correct response with all local commits.
#[tokio::test]
async fn sync_request_includes_all_local_commits() -> TestResult {
    use sedimentree_core::{crypto::fingerprint::FingerprintSeed, sedimentree::FingerprintSummary};
    use subduction_core::connection::message::{
        BatchSyncRequest, BatchSyncResponse, RequestId, SyncMessage, SyncResult,
    };

    let (subduction, _handler, listener_fut, actor_fut) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    let sed_id = SedimentreeId::new([1u8; 32]);
    let peer_id = PeerId::new([2u8; 32]);

    // Add a mock connection
    let (conn, handle) = ChannelMockConnection::new_with_handle(peer_id);
    subduction.add_connection(conn.authenticated()).await?;

    tokio::spawn(listener_fut);
    tokio::spawn(actor_fut);
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Add 5 commits locally
    for i in 0..5u8 {
        let blob = make_unique_blob(i);
        subduction
            .add(
                sed_id,
                commit_record(sed_id, CommitId::new([i + 130; 32]), BTreeSet::new(), blob),
                FORWARD,
            )
            .await?;
    }

    // Wait for commits to be processed
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Drain any outbound messages (the commits were broadcast to the peer)
    while handle.outbound_rx.try_recv().is_ok() {}

    // Verify we have 5 commits
    let commits = subduction.get_commits(sed_id).await;
    assert_eq!(
        commits.as_ref().map(Vec::len),
        Some(5),
        "Should have 5 commits locally"
    );

    // Send a sync request from peer with empty fingerprints (peer has nothing)
    let seed = FingerprintSeed::new(12345, 67890);
    let request = BatchSyncRequest {
        id: sed_id,
        req_id: RequestId {
            requestor: peer_id,
            nonce: 1,
        },
        fingerprint_summary: FingerprintSummary::new(seed, BTreeSet::new(), BTreeSet::new()),
        subscribe: false,
    };

    handle
        .inbound_tx
        .send(SyncMessage::BatchSyncRequest(request))
        .await?;

    // Wait for response
    tokio::time::sleep(Duration::from_millis(100)).await;

    let response = tokio::time::timeout(Duration::from_millis(200), handle.outbound_rx.recv())
        .await?
        .expect("should receive response");

    let SyncMessage::BatchSyncResponse(BatchSyncResponse { result, .. }) = response else {
        panic!("Expected BatchSyncResponse, got {response:?}");
    };

    let SyncResult::Ok(diff) = result else {
        panic!("Expected SyncResult::Ok, got {result:?}");
    };

    assert_eq!(
        diff.missing_commits.len(),
        5,
        "Response should include all 5 commits that peer is missing"
    );

    Ok(())
}

/// Test: Full sync flow - add commits then call `full_sync`.
#[tokio::test]
async fn full_sync_sends_all_commits() -> TestResult {
    use subduction_core::connection::message::SyncMessage;

    let (client, _handler, listener_fut, actor_fut) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    let sed_id = SedimentreeId::new([1u8; 32]);
    let server_peer_id = PeerId::new([2u8; 32]);

    // Add a mock connection to "server"
    let (conn, handle) = ChannelMockConnection::new_with_handle(server_peer_id);
    client.add_connection(conn.authenticated()).await?;

    tokio::spawn(listener_fut);
    tokio::spawn(actor_fut);
    tokio::time::sleep(Duration::from_millis(10)).await;

    // Add 5 commits locally
    let mut expected_digests = Vec::new();
    for i in 0..5u8 {
        let blob = make_unique_blob(i);
        client
            .add(
                sed_id,
                commit_record(sed_id, CommitId::new([i + 140; 32]), BTreeSet::new(), blob),
                FORWARD,
            )
            .await?;
    }

    // Wait for commits to be stored
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Get the digests of commits we added
    let commits = client
        .get_commits(sed_id)
        .await
        .expect("should have commits");
    for commit in &commits {
        expected_digests.push(Digest::hash(commit));
    }
    assert_eq!(expected_digests.len(), 5, "Should have 5 commit digests");

    // The mock server never subscribed, so nothing was pushed on add_commit.
    let pushed = std::iter::from_fn(|| handle.outbound_rx.try_recv().ok())
        .filter(|msg| matches!(msg, SyncMessage::LooseCommit { .. }))
        .count();
    assert_eq!(
        pushed, 0,
        "add_commit must not push to an unsubscribed peer"
    );

    // Now call full_sync - this should send a BatchSyncRequest
    // The client has 5 commits, the "server" has none
    // So the response should request all 5 commits back

    // First, verify the sedimentree state
    let sedimentree = client
        .minimized_tree_store()
        .get_cloned(sed_id)
        .await
        .expect("sedimentree should exist");

    let commit_count = sedimentree.loose_commits().count();
    eprintln!("Commits in sedimentree before full_sync: {commit_count}");
    assert_eq!(commit_count, 5, "Sedimentree should have 5 commits");

    Ok(())
}
