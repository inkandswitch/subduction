use super::*;
use subduction_core::watch::WatchStream;

async fn expect_event(stream: &mut WatchStream, matches: impl Fn(&WatchEvent) -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let event = stream
                .next()
                .await
                .expect("ongoing watch")
                .expect("watch event");
            if matches(&event) {
                return;
            }
        }
    })
    .await
    .expect("watch must deliver the expected event");
}

async fn expect_commit(stream: &mut WatchStream, head: CommitId) {
    expect_event(stream, |event| {
        matches!(event, WatchEvent::Item(StoredItem::Commit(commit)) if commit.payload().head() == head)
    })
    .await;
}

#[tokio::test]
async fn connecting_after_shared_storage_write_delivers_the_missing_commit() {
    let shared = MemoryStorage::new();
    let a = node(101, shared.clone());
    let b = node(102, shared);
    let server = node(103, MemoryStorage::new());
    let id = SedimentreeId::new([104; 32]);
    let initial = CommitId::new([1; 32]);
    let edit = CommitId::new([2; 32]);

    a.add_commit(id, initial, BTreeSet::new(), Blob::new(vec![1]))
        .await
        .expect("create document");
    connect(&a, &server).await;
    let mut server_watch = server.load_and_watch(id);
    expect_commit(&mut server_watch, initial).await;

    // B opens the existing document from shared storage while still offline.
    let mut watch = b.load_and_watch(id);
    expect_commit(&mut watch, initial).await;
    expect_event(&mut watch, |event| {
        matches!(event, WatchEvent::StorageChecked)
    })
    .await;

    a.add_commit(id, edit, BTreeSet::from([initial]), Blob::new(vec![2]))
        .await
        .expect("edit document");
    // Both shared storage and the independent server now contain the edit.
    expect_commit(&mut server_watch, edit).await;

    connect(&b, &server).await;
    // B's watch must deliver A's edit.
    expect_commit(&mut watch, edit).await;

    for node in [a, b, server] {
        node.shutdown();
    }
}
