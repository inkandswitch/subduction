//! Finite loading must not queue responsive peers behind stalled requests.
use super::{connect, node};
use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, verified::VerifiedBlobMeta},
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use subduction_core::{
    connection::{
        message::{BatchSyncResponse, RequestedData, SyncDiff, SyncMessage, SyncResult},
        test_utils::{ChannelMockConnection, TokioSpawn, TokioTimeout},
    },
    peer::id::PeerId,
    policy::open::OpenPolicy,
    remote_heads::RemoteHeads,
    storage::memory::MemoryStorage,
    subduction::{batch::AddOptions, builder::SubductionBuilder, error::IoError},
    timeout::call::CallTimeout,
    watch::LoadError,
};
use subduction_crypto::{signer::memory::MemorySigner, verified_meta::VerifiedMeta};

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn finite_fetch_reaches_supplier_despite_four_stalled_candidates() {
    for timeout in [CallTimeout::Uncapped, CallTimeout::TimeoutMillis(1_000)] {
        let (a, _, listener, manager) = SubductionBuilder::new()
            .signer(MemorySigner::from_bytes(&[110; 32]))
            .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
            .spawner(TokioSpawn)
            .timer(TokioTimeout)
            .build::<Sendable, ChannelMockConnection<SyncMessage>>();
        tokio::spawn(listener);
        tokio::spawn(manager);
        let mut handles = Vec::new();
        for seed in 111..116 {
            let peer_id = PeerId::new([seed; 32]);
            let (connection, handle) = ChannelMockConnection::new_with_handle(peer_id);
            a.add_connection(connection.authenticated())
                .await
                .expect("register candidate");
            handles.push((peer_id, handle));
        }
        let id = SedimentreeId::new([110; 32]);
        let fetching = {
            let a = a.clone();
            tokio::spawn(async move { a.fetch_blobs(id, timeout).await })
        };
        let mut requests = Vec::new();
        // Require all five requests before any response. This detects a cap of
        // four regardless of the candidate hash set's iteration order.
        tokio::time::timeout(Duration::from_secs(3), async {
            for (_, handle) in &handles {
                let SyncMessage::BatchSyncRequest(request) =
                    handle.outbound_rx.recv().await.expect("request")
                else {
                    panic!("expected sync request");
                };
                assert!(!request.subscribe, "finite fetching must not subscribe");
                requests.push(request);
            }
        })
        .await
        .expect("every candidate must be queried without waiting for another to respond");

        // Only one peer responds; the other four stay connected and stalled.
        let (supplier_id, supplier) = handles.last().expect("supplier");
        let request = requests.last().expect("supplier request");
        let mut commits = Vec::new();
        for seed in 1..=3 {
            let verified = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
                &MemorySigner::from_bytes(&[115; 32]),
                (id, CommitId::new([seed; 32]), BTreeSet::new()),
                VerifiedBlobMeta::new(Blob::new(vec![seed])),
            )
            .await
            .expect("signed data");
            commits.push((verified.signed().clone(), verified.blob().clone()));
        }
        supplier
            .inbound_tx
            .send(SyncMessage::BatchSyncResponse(BatchSyncResponse {
                id,
                req_id: request.req_id,
                responder_heads: RemoteHeads::default(),
                result: SyncResult::Ok(SyncDiff {
                    missing_commits: commits,
                    missing_fragments: vec![],
                    requesting: RequestedData::default(),
                }),
            }))
            .await
            .expect("supplier response");
        let fetched = tokio::time::timeout(Duration::from_secs(3), fetching)
            .await
            .expect("supplier must complete while the other four candidates remain stalled")
            .expect("fetch task")
            .expect("fetch")
            .expect("supplier data");
        let mut blobs: Vec<_> = fetched
            .into_iter()
            .map(|blob| blob.as_slice().to_vec())
            .collect();
        blobs.sort();
        assert_eq!(blobs, vec![vec![1], vec![2], vec![3]]);
        assert!(a.get_peer_subscriptions(*supplier_id).await.is_empty());
        a.shutdown();
    }
}

#[tokio::test]
async fn unrelated_write_after_local_miss_does_not_turn_an_empty_round_into_a_supplier() {
    let (node, _, listener, manager) = SubductionBuilder::new()
        .signer(MemorySigner::from_bytes(&[118; 32]))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(TokioTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();
    tokio::spawn(listener);
    tokio::spawn(manager);
    let (connection, remote) = ChannelMockConnection::new_with_handle(PeerId::new([119; 32]));
    node.add_connection(connection.authenticated())
        .await
        .expect("register peer");
    let id = SedimentreeId::new([118; 32]);
    let fetching = {
        let node = node.clone();
        tokio::spawn(async move {
            node.fetch_blobs(id, CallTimeout::TimeoutMillis(3_000))
                .await
        })
    };
    let SyncMessage::BatchSyncRequest(request) =
        tokio::time::timeout(Duration::from_secs(3), remote.outbound_rx.recv())
            .await
            .expect("request deadline")
            .expect("request")
    else {
        panic!("expected sync request")
    };
    // Seeing the request proves the initial validated read was empty.
    node.add(
        id,
        subduction_core::test_utils::commit_record(
            id,
            CommitId::new([1; 32]),
            BTreeSet::new(),
            Blob::new(vec![1]),
        )
        .expect("valid record fixture"),
        AddOptions::default(),
    )
    .await
    .expect("concurrent write");
    remote
        .inbound_tx
        .send(SyncMessage::BatchSyncResponse(BatchSyncResponse {
            id,
            req_id: request.req_id,
            responder_heads: RemoteHeads::default(),
            result: SyncResult::Ok(SyncDiff {
                missing_commits: vec![],
                missing_fragments: vec![],
                requesting: RequestedData::default(),
            }),
        }))
        .await
        .expect("empty response");
    assert!(fetching.await.expect("task").expect("fetch").is_none());
    node.shutdown();
}

#[tokio::test]
async fn finite_fetch_still_obeys_its_overall_deadline() {
    let a = node(116, MemoryStorage::new());
    let b = node(117, MemoryStorage::new());
    connect(&a, &b).await.pause();
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        a.fetch_blobs(
            SedimentreeId::new([116; 32]),
            CallTimeout::TimeoutMillis(100),
        ),
    )
    .await
    .expect("overall deadline must interrupt stalled rounds");
    assert!(matches!(result, Err(IoError::Load(LoadError::TimedOut))));
    a.shutdown();
    b.shutdown();
}
