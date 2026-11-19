//! Stored streams participate in the managed node's lifetime.
#![allow(clippy::unwrap_used)]
use futures::StreamExt;
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use std::{collections::BTreeSet, time::Duration};
use subduction_core::{
    policy::open::OpenPolicy, storage::memory::MemoryStorage, subduction::AddOptions, watch::Lookup,
};
use subduction_crypto::signer::memory::MemorySigner;
use subduction_tokio::{ErrorKind, LoadError, Node, WatchEvent};

#[tokio::test]
async fn local_loading_stream_lives_until_closed_or_node_shutdown() {
    let owner = Node::builder()
        .storage(MemoryStorage::new())
        .policy(OpenPolicy)
        .signer(MemorySigner::from_bytes(&[20; 32]))
        .start()
        .unwrap();
    let node = owner.handle();
    let id = SedimentreeId::new([22; 32]);
    let blob = Blob::new(vec![1]);
    let commit = LooseCommit::new(
        id,
        CommitId::new([23; 32]),
        BTreeSet::new(),
        BlobMeta::new(&blob),
    )
    .unwrap();
    node.add(id, (commit, blob), AddOptions::default())
        .await
        .unwrap();
    let mut updates = node.load_and_watch(id).await.unwrap();
    assert!(matches!(
        updates.next().await,
        Some(Ok(WatchEvent::Item(_)))
    ));
    assert!(matches!(
        updates.next().await,
        Some(Ok(WatchEvent::StorageChecked))
    ));
    assert!(matches!(
        updates.next().await,
        Some(Ok(WatchEvent::Lookup(Lookup::Local { heads })))
            if heads == vec![CommitId::new([23; 32])]
    ));
    assert!(matches!(
        updates.next().await,
        Some(Ok(WatchEvent::PeerStates { peers })) if peers.is_empty()
    ));
    assert!(matches!(
        updates.next().await,
        Some(Ok(WatchEvent::Lookup(Lookup::Settled { heads, peers })))
            if heads == vec![CommitId::new([23; 32])] && peers.is_empty()
    ));
    let mut other = node.load_and_watch(id).await.unwrap();
    other.close();
    assert!(other.next().await.is_none());
    let report = tokio::time::timeout(Duration::from_secs(2), owner.close())
        .await
        .unwrap();
    assert!(!report.forced);
    assert!(matches!(updates.next().await, Some(Err(LoadError::Closed))));
    assert!(updates.next().await.is_none());
    assert_eq!(
        node.load_and_watch(id).await.unwrap_err().kind(),
        ErrorKind::Closed
    );
}
