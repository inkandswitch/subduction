//! An offline watch can fall behind storage even when its node never writes.
use super::*;
use crate::{is_synced, next};
use subduction_core::{
    test_utils::{commit_record, fragment_record},
    watch::WatchStream,
};

// Regression scenario from inkandswitch/subduction#463.
#[tokio::test]
async fn connecting_after_shared_storage_write_delivers_the_missing_commit() {
    let shared = MemoryStorage::new();
    let a = node(101, shared.clone());
    let b = node(102, shared);
    let server = node(103, MemoryStorage::new());
    let id = SedimentreeId::new([104; 32]);
    let initial = CommitId::new([1; 32]);
    let edit = CommitId::new([2; 32]);

    a.add(
        id,
        commit_record(id, initial, BTreeSet::new(), Blob::new(vec![1]))
            .expect("valid record fixture"),
        FORWARD,
    )
    .await
    .expect("create document");
    connect(&a, &server).await;
    let mut server_watch = server.load_and_watch(id);
    expect_commit(&mut server_watch, initial).await;

    // B finishes its offline scan before A writes the edit.
    let mut watch = b.load_and_watch(id);
    expect_commit(&mut watch, initial).await;
    assert!(matches!(next(&mut watch).await, WatchEvent::StorageChecked));

    a.add(
        id,
        commit_record(id, edit, BTreeSet::from([initial]), Blob::new(vec![2]))
            .expect("valid record fixture"),
        FORWARD,
    )
    .await
    .expect("edit document");
    // Both shared storage and the independent server now contain the edit.
    expect_commit(&mut server_watch, edit).await;

    connect(&b, &server).await;
    let mut delivered = false;
    loop {
        match next(&mut watch).await {
            WatchEvent::Item(StoredItem::Commit(commit)) => {
                delivered |= commit.payload().head() == edit;
            }
            WatchEvent::PeerStates { peers } if is_synced(&peers, server.peer_id()) => break,
            WatchEvent::RescanRequired => delivered = false,
            WatchEvent::Lookup(_) => unreachable!("not requested"),
            WatchEvent::StorageChecked | WatchEvent::PeerStates { .. } | WatchEvent::Item(_) => {}
        }
    }
    assert_eq!(b.get_heads(id).await.expect("B's heads"), Some(vec![edit]));
    assert!(
        delivered,
        "B synced at the edit without delivering it to its watch"
    );

    for node in [a, b, server] {
        node.shutdown();
    }
}

#[tokio::test]
async fn opening_a_second_watch_recovers_the_first_without_a_connection() {
    let shared = MemoryStorage::new();
    let a = node(101, shared.clone());
    let b = node(102, shared);
    let id = SedimentreeId::new([104; 32]);
    let edit = CommitId::new([2; 32]);
    let mut first = b.load_and_watch(id);
    assert!(matches!(next(&mut first).await, WatchEvent::StorageChecked));

    a.add(
        id,
        commit_record(id, edit, BTreeSet::new(), Blob::new(vec![2]))
            .expect("valid record fixture"),
        AddOptions::default(),
    )
    .await
    .expect("external write");
    let mut second = b.load_and_watch(id);
    expect_commit(&mut second, edit).await;
    assert!(matches!(
        next(&mut second).await,
        WatchEvent::StorageChecked
    ));
    assert!(matches!(next(&mut first).await, WatchEvent::RescanRequired));
    expect_commit(&mut first, edit).await;
    assert!(matches!(next(&mut first).await, WatchEvent::StorageChecked));

    // A local write followed by an unchanged full scan needs no more replays.
    b.add(
        id,
        fragment_record(id, edit, BTreeSet::new(), &[], Blob::new(vec![3]))
            .expect("valid record fixture"),
        AddOptions::default(),
    )
    .await
    .expect("local fragment");
    b.get_blobs(id).await.expect("full read");
    b.add(
        id,
        commit_record(
            id,
            CommitId::new([4; 32]),
            BTreeSet::from([edit]),
            Blob::new(vec![4]),
        )
        .expect("valid record fixture"),
        AddOptions::default(),
    )
    .await
    .expect("local commit");
    for stream in [&mut first, &mut second] {
        assert!(matches!(
            next(stream).await,
            WatchEvent::Item(StoredItem::Fragment(_))
        ));
        assert!(matches!(
            next(stream).await,
            WatchEvent::Item(StoredItem::Commit(_))
        ));
    }
    a.shutdown();
    b.shutdown();
}

async fn expect_commit(stream: &mut WatchStream, head: CommitId) {
    loop {
        if matches!(next(stream).await, WatchEvent::Item(StoredItem::Commit(c)) if c.payload().head() == head)
        {
            return;
        }
    }
}
