//! Remote heads streams participate in the managed node's lifetime.
#![allow(clippy::unwrap_used)]
use std::time::Duration;

use futures::StreamExt;
use subduction_core::{policy::open::OpenPolicy, storage::memory::MemoryStorage};
use subduction_crypto::signer::memory::MemorySigner;
use subduction_tokio::{ErrorKind, Node};

#[tokio::test]
async fn remote_heads_stream_ends_with_the_node() {
    let owner = Node::builder()
        .storage(MemoryStorage::new())
        .policy(OpenPolicy)
        .signer(MemorySigner::from_bytes(&[30; 32]))
        .start()
        .unwrap();
    let node = owner.handle();
    let mut heads = node.remote_heads().await.unwrap();

    let report = tokio::time::timeout(Duration::from_secs(2), owner.close())
        .await
        .unwrap();
    assert!(!report.forced);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), heads.next())
            .await
            .unwrap()
            .is_none(),
        "the stream ends when the node shuts down"
    );
    assert_eq!(
        node.remote_heads().await.unwrap_err().kind(),
        ErrorKind::Closed
    );
}
