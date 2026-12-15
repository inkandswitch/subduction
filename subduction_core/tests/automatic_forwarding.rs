//! Background publication needs neither a host round nor a watch.
#![allow(clippy::expect_used)]

use std::{collections::BTreeSet, time::Duration};

use future_form::Sendable;
use sedimentree_core::{fragment::Fragment, id::SedimentreeId, loose_commit::LooseCommit};
use subduction_core::{
    authenticated::Direction,
    connection::message::{BatchSyncResponse, RequestedData, SyncDiff, SyncMessage, SyncResult},
    peer::id::PeerId,
    remote_heads::RemoteHeads,
    subduction::WriteSync,
    test_utils::{
        attach_mock, dial, make_blob, make_head, make_signer, spawn_channel_node, spawn_mock_node,
        wait_until,
    },
    timeout::call::CallTimeout,
};
use testresult::TestResult;

const TREE: SedimentreeId = SedimentreeId::new([53; 32]);
const WAIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn batch_written_offline_reaches_a_new_upstream() -> TestResult {
    let (local, local_peer) = spawn_channel_node(1);
    let (upstream, upstream_peer) = spawn_channel_node(2);
    let blob = make_blob(1);
    let commit = LooseCommit::new(TREE, make_head(1), BTreeSet::new(), blob.meta())?;
    local
        .add(
            TREE,
            subduction_core::subduction::Batch::new(vec![(commit, blob)], vec![]),
            subduction_core::subduction::AddOptions {
                sync: WriteSync::Forward,
                ..Default::default()
            },
        )
        .await?;
    dial(&local, local_peer, &upstream, upstream_peer).await;
    assert!(
        wait_until(|| async {
            upstream
                .get_commits(TREE)
                .await
                .is_some_and(|commits| commits.len() == 1)
        })
        .await
    );
    local.shutdown();
    upstream.shutdown();
    Ok(())
}

#[tokio::test]
async fn downstream_subscriber_receives_fragment_batch_without_upstream_status() -> TestResult {
    let (local, local_peer) = spawn_channel_node(1);
    let (downstream, downstream_peer) = spawn_channel_node(2);
    dial(&downstream, downstream_peer, &local, local_peer).await;
    downstream
        .sync_with_peer(&local_peer, TREE, true, CallTimeout::Default)
        .await?;
    assert!(local.get_subscribers(TREE).await.contains(&downstream_peer));
    let blob = make_blob(1);
    let fragment = Fragment::new(TREE, make_head(1), BTreeSet::new(), &[], blob.meta())?;
    local
        .add(
            TREE,
            subduction_core::subduction::Batch::new(vec![], vec![(fragment, blob)]),
            subduction_core::subduction::AddOptions {
                sync: WriteSync::Forward,
                ..Default::default()
            },
        )
        .await?;
    assert!(
        wait_until(|| async {
            downstream
                .get_fragments(TREE)
                .await
                .is_some_and(|fragments| fragments.len() == 1)
        })
        .await
    );
    local.shutdown();
    downstream.shutdown();
    Ok(())
}

#[tokio::test]
async fn write_between_request_and_subscription_stays_pending() -> TestResult {
    let (node, _) = spawn_mock_node(1);
    let peer = PeerId::new([2; 32]);
    let remote = attach_mock(&node, peer, Direction::Dialed).await;
    let blob1 = make_blob(1);
    let commit1 = LooseCommit::new(TREE, make_head(1), BTreeSet::new(), blob1.meta())?;
    node.add(
        TREE,
        subduction_core::subduction::Batch::new(vec![(commit1, blob1)], vec![]),
        subduction_core::subduction::AddOptions {
            sync: WriteSync::Forward,
            ..Default::default()
        },
    )
    .await?;
    let message = tokio::time::timeout(WAIT, remote.outbound_rx.recv()).await??;
    let SyncMessage::BatchSyncRequest(request) = message else {
        return Err(format!("expected a subscribing request, got {message:?}").into());
    };
    assert!(request.subscribe);
    // The reply is withheld, so persistence and registration cannot depend on it.
    let blob2 = make_blob(2);
    let commit2 = LooseCommit::new(TREE, make_head(2), BTreeSet::new(), blob2.meta())?;
    tokio::time::timeout(
        WAIT,
        node.add(
            TREE,
            subduction_core::subduction::Batch::new(vec![(commit2, blob2)], vec![]),
            subduction_core::subduction::AddOptions {
                sync: WriteSync::Forward,
                ..Default::default()
            },
        ),
    )
    .await??;
    remote
        .inbound_tx
        .send(SyncMessage::BatchSyncResponse(BatchSyncResponse {
            id: TREE,
            req_id: request.req_id,
            responder_heads: RemoteHeads::default(),
            result: SyncResult::Ok(SyncDiff {
                missing_commits: vec![],
                missing_fragments: vec![],
                requesting: RequestedData::default(),
            }),
        }))
        .await?;
    let pushed = tokio::time::timeout(WAIT, remote.outbound_rx.recv()).await??;
    assert!(
        matches!(pushed, SyncMessage::LooseCommit { commit, .. } if commit.try_verify().expect("signed").payload().head() == make_head(2))
    );
    node.shutdown();
    Ok(())
}

#[tokio::test]
async fn a_response_to_a_predelete_round_cannot_revive_a_tree() -> TestResult {
    let (node, _) = spawn_mock_node(1);
    let peer = PeerId::new([2; 32]);
    let remote = attach_mock(&node, peer, Direction::Dialed).await;
    let mut round = Box::pin(node.sync_with_peer(&peer, TREE, true, CallTimeout::Uncapped));
    let request = tokio::time::timeout(WAIT, async {
        tokio::select! {
            request = remote.outbound_rx.recv() => request.map_err(testresult::TestError::from),
            result = &mut round => Err(format!("round finished without a response: {result:?}").into()),
        }
    })
    .await??;
    let SyncMessage::BatchSyncRequest(request) = request else {
        return Err(format!("expected a sync request, got {request:?}").into());
    };
    node.remove_sedimentree(TREE).await?;
    let blob = make_blob(1);
    let commit = LooseCommit::new(TREE, make_head(1), BTreeSet::new(), blob.meta())?;
    let signed =
        subduction_crypto::signed::Signed::seal::<Sendable, _>(&make_signer(2), commit).await;
    remote
        .inbound_tx
        .send(SyncMessage::BatchSyncResponse(BatchSyncResponse {
            id: TREE,
            req_id: request.req_id,
            responder_heads: RemoteHeads::default(),
            result: SyncResult::Ok(SyncDiff {
                missing_commits: vec![(signed.into_signed(), blob)],
                missing_fragments: vec![],
                requesting: RequestedData::default(),
            }),
        }))
        .await?;
    let (success, _, _) = tokio::time::timeout(WAIT, round).await??;
    assert!(!success);
    assert_eq!(node.get_heads(TREE).await?, None);
    node.shutdown();
    Ok(())
}
