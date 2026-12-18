//! A message a peer sent before closing its connection is still handled.
//!
//! A reader queues each message before it reports its connection closed. The
//! listener handles closures ahead of queued messages, so it must dispatch
//! what was already queued before removing the link; otherwise a peer's last
//! write (for example a pushed commit) is silently lost.

use std::{collections::BTreeSet, sync::Arc};

use core::time::Duration;
use future_form::Sendable;
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::{
    connection::{
        message::SyncMessage,
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn, test_signer},
    },
    peer::id::PeerId,
    policy::open::OpenPolicy,
    remote_heads::RemoteHeads,
    storage::memory::MemoryStorage,
    subduction::builder::SubductionBuilder,
};
use subduction_crypto::signed::Signed;
use testresult::TestResult;

#[tokio::test]
async fn a_commit_sent_just_before_close_is_stored() -> TestResult {
    let (node, _handler, listener, manager) = SubductionBuilder::new()
        .signer(test_signer())
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    let peer = PeerId::new([1; 32]);
    let (conn, handle) = ChannelMockConnection::new_with_handle(peer);
    node.add_connection(conn.authenticated()).await?;

    let id = SedimentreeId::new([42; 32]);
    let blob = Blob::new(b"last words".to_vec());
    let commit = LooseCommit::new(
        id,
        CommitId::new([0xA1; 32]),
        BTreeSet::new(),
        BlobMeta::new(&blob),
    )?;
    let commit = Signed::seal::<Sendable, _>(&test_signer(), commit)
        .await
        .into_signed();
    handle
        .inbound_tx
        .send(SyncMessage::LooseCommit {
            id,
            commit,
            blob,
            sender_heads: RemoteHeads::default(),
        })
        .await?;
    // The peer closes right after its write.
    drop(handle);

    // Let the reader queue the commit and then report the close, so both are
    // waiting when the listener starts.
    let manager = tokio::spawn(manager);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let listener = tokio::spawn(listener);

    tokio::time::timeout(Duration::from_secs(5), async {
        while node
            .get_commits(id)
            .await
            .is_none_or(|commits| commits.is_empty())
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert!(
        node.connected_peer_ids().await.is_empty(),
        "the closed link is removed"
    );

    manager.abort();
    listener.abort();
    Ok(())
}
