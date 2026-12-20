//! Local-first loading and scoped peer barriers on the shared stored stream.
#![allow(clippy::expect_used, clippy::panic)]
mod load_and_watch_support;
use futures::StreamExt;
use sedimentree_core::{blob::Blob, id::SedimentreeId, loose_commit::id::CommitId};
use std::{collections::BTreeSet, time::Duration};
use subduction_core::{
    connection::test_utils::new_test_subduction,
    peer::id::PeerId,
    subduction::batch::AddOptions,
    timeout::call::CallTimeout,
    watch::{LoadError, PeerState, PeerSyncState, StoredItem, WatchEvent, WatchStream},
};
// Ignore peer snapshots in legacy data-delivery assertions. Dedicated peer-state
// tests consume the unfiltered stream and check snapshot ordering explicitly.
async fn next_data(stream: &mut WatchStream) -> Option<Result<WatchEvent, LoadError>> {
    loop {
        match stream.next().await {
            Some(Ok(WatchEvent::PeerStates { .. })) => {}
            event => return event,
        }
    }
}
fn is_synced(peers: &[PeerState], peer: PeerId) -> bool {
    peers
        .iter()
        .any(|p| p.peer_id == peer && p.status == PeerSyncState::Synced)
}
// Data/round-order assertions ignore snapshots that only announce pending work.
async fn next_progress(stream: &mut WatchStream) -> Option<Result<WatchEvent, LoadError>> {
    loop {
        match stream.next().await {
            Some(Ok(WatchEvent::PeerStates { peers }))
                if !peers.iter().any(|p| p.status == PeerSyncState::Synced) => {}
            event => return event,
        }
    }
}
async fn next(stream: &mut WatchStream) -> WatchEvent {
    tokio::time::timeout(Duration::from_secs(3), next_progress(stream))
        .await
        .expect("event deadline")
        .expect("ongoing stream")
        .expect("event")
}
#[tokio::test]
async fn cached_loading_uses_local_contents_without_peer_markers() {
    let (node, _listener, _manager) = new_test_subduction();
    let id = SedimentreeId::new([20; 32]);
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
    .expect("seed");
    let mut stream = node.load_and_watch(id);
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::Item(StoredItem::Commit(_))
    ));
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::StorageChecked
    ));
    node.add(
        id,
        subduction_core::test_utils::fragment_record(
            id,
            CommitId::new([2; 32]),
            BTreeSet::new(),
            &[],
            Blob::new(vec![2]),
        )
        .expect("valid record fixture"),
        AddOptions::default(),
    )
    .await
    .expect("ongoing write");
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::Item(StoredItem::Fragment(_))
    ));
    node.shutdown();
    assert!(matches!(
        next_data(&mut stream).await,
        Some(Err(LoadError::Closed))
    ));
}
#[tokio::test]
async fn collecting_fetch_serves_each_heads_first_payload_per_kind() {
    let (node, _listener, _manager) = new_test_subduction();
    let id = SedimentreeId::new([22; 32]);
    for bytes in [vec![1], vec![2]] {
        node.add(
            id,
            subduction_core::test_utils::commit_record(
                id,
                CommitId::new([1; 32]),
                BTreeSet::new(),
                Blob::new(bytes),
            )
            .expect("valid record fixture"),
            AddOptions::default(),
        )
        .await
        .expect("a second payload for the head");
    }
    node.add(
        id,
        subduction_core::test_utils::fragment_record(
            id,
            CommitId::new([1; 32]),
            BTreeSet::new(),
            &[],
            Blob::new(vec![1]),
        )
        .expect("valid record fixture"),
        AddOptions::default(),
    )
    .await
    .expect("other item kind");
    let blobs = node
        .fetch_blobs(id, CallTimeout::Default)
        .await
        .expect("collect")
        .expect("available");
    let mut contents: Vec<_> = blobs
        .into_iter()
        .map(|blob| blob.as_slice().to_vec())
        .collect();
    contents.sort();
    // The commit and the fragment share a head and blob bytes, and both are
    // served. The commit head's second payload is kept but not served.
    assert_eq!(contents, vec![vec![1], vec![1]]);
}
#[tokio::test]
async fn collecting_unavailable_tree_returns_none() {
    let (node, _listener, _manager) = new_test_subduction();
    assert!(
        node.fetch_blobs(SedimentreeId::new([23; 32]), CallTimeout::Default)
            .await
            .expect("candidate miss")
            .is_none()
    );
}

#[tokio::test]
async fn empty_storage_keeps_waiting_until_cancelled() {
    let (node, _listener, _manager) = new_test_subduction();
    let mut stream = node.load_and_watch(SedimentreeId::new([21; 32]));
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::StorageChecked
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), next_data(&mut stream))
            .await
            .is_err()
    );
    stream.close();
    assert!(next_data(&mut stream).await.is_none());
    node.shutdown();
}
