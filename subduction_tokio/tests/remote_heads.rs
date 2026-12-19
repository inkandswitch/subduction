//! Remote heads streams participate in the managed node's lifetime.
use std::time::Duration;

use futures::StreamExt;
use subduction_core::{policy::open::OpenPolicy, storage::memory::MemoryStorage};
use subduction_crypto::signer::memory::MemorySigner;
use subduction_tokio::{ErrorKind, Node};
use testresult::TestResult;

#[tokio::test]
async fn remote_heads_stream_ends_with_the_node() -> TestResult {
    let owner = Node::builder()
        .storage(MemoryStorage::new())
        .policy(OpenPolicy)
        .signer(MemorySigner::from_bytes(&[30; 32]))
        .start()?;
    let node = owner.handle();
    let mut heads = node.remote_heads().await?;

    let report = tokio::time::timeout(Duration::from_secs(2), owner.close()).await?;
    assert!(!report.forced);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), heads.next())
            .await?
            .is_none(),
        "the stream ends when the node shuts down"
    );
    let Err(error) = node.remote_heads().await else {
        return Err("a closed node refuses new streams".into());
    };
    assert_eq!(error.kind(), ErrorKind::Closed);
    Ok(())
}
