use super::{connect, node};
use futures::StreamExt;
use sedimentree_core::{blob::Blob, id::SedimentreeId, loose_commit::id::CommitId};
use std::{collections::BTreeSet, time::Duration};
use subduction_core::{
    storage::memory::MemoryStorage,
    subduction::batch::AddOptions,
    watch::{LoadError, Lookup, LookupOutcome, StoredItem, WatchEvent},
};

async fn next(stream: &mut subduction_core::watch::WatchStream) -> WatchEvent {
    tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("event deadline")
        .expect("open watch")
        .expect("successful event")
}

#[tokio::test]
async fn an_empty_lookup_waits_for_declared_attempts_but_remains_live() {
    let local = node(11, MemoryStorage::new());
    let remote = node(12, MemoryStorage::new());
    let id = SedimentreeId::new([9; 32]);
    let attempt = local
        .begin_first_connection_attempt()
        .expect("startup open");
    let cancelled = local
        .begin_first_connection_attempt()
        .expect("startup open");
    let mut updates = local.load_and_watch_lookup(id);
    assert!(matches!(
        next(&mut updates).await,
        WatchEvent::StorageChecked
    ));
    assert!(
        matches!(next(&mut updates).await, WatchEvent::Lookup(Lookup::Local { heads }) if heads.is_empty())
    );
    assert!(
        matches!(next(&mut updates).await, WatchEvent::PeerStates { peers } if peers.is_empty())
    );
    assert!(matches!(
        next(&mut updates).await,
        WatchEvent::Lookup(Lookup::Searching)
    ));
    drop(cancelled);
    assert!(matches!(
        next(&mut updates).await,
        WatchEvent::Lookup(Lookup::Searching)
    ));
    attempt.finish();
    assert!(
        matches!(next(&mut updates).await, WatchEvent::Lookup(Lookup::Settled { heads, peers }) if heads.is_empty() && peers.is_empty())
    );

    let head = CommitId::new([13; 32]);
    remote
        .add(
            id,
            {
                let blob = Blob::new(vec![1]);
                (
                    sedimentree_core::loose_commit::LooseCommit::new(
                        id,
                        head,
                        BTreeSet::new(),
                        blob.meta(),
                    )
                    .expect("valid commit"),
                    blob,
                )
            },
            AddOptions::default(),
        )
        .await
        .expect("store");
    let dial = local
        .begin_first_connection_attempt()
        .expect("startup open");
    assert!(matches!(
        next(&mut updates).await,
        WatchEvent::Lookup(Lookup::Searching)
    ));
    connect(&local, &remote).await;
    dial.finish();
    let mut saw_record = false;
    let mut saw_ready = false;
    loop {
        match next(&mut updates).await {
            WatchEvent::Item(StoredItem::Commit(commit)) => {
                assert_eq!(commit.payload().head(), head);
                saw_record = true;
            }
            WatchEvent::Lookup(Lookup::Ready { heads }) => {
                assert!(saw_record);
                assert_eq!(heads, vec![head]);
                saw_ready = true;
            }
            WatchEvent::Lookup(Lookup::Settled { heads, peers }) => {
                assert!(saw_ready);
                assert_eq!(heads, vec![head]);
                assert_eq!(peers.len(), 1);
                assert_eq!(
                    peers.first().map(|peer| peer.outcome),
                    Some(LookupOutcome::Supplied)
                );
                break;
            }
            WatchEvent::Item(StoredItem::Fragment(_))
            | WatchEvent::StorageChecked
            | WatchEvent::PeerStates { .. }
            | WatchEvent::Lookup(Lookup::Local { .. } | Lookup::Searching)
            | WatchEvent::RescanRequired => {}
        }
    }
}

#[tokio::test]
async fn local_and_peer_history_are_ready_before_a_stalled_initial_attempt() {
    let local = node(14, MemoryStorage::new());
    let remote = node(15, MemoryStorage::new());
    let attempt = local
        .begin_first_connection_attempt()
        .expect("startup open");
    let present = SedimentreeId::new([16; 32]);
    let head = CommitId::new([18; 32]);
    local
        .add(
            present,
            {
                let blob = Blob::new(vec![1]);
                (
                    sedimentree_core::loose_commit::LooseCommit::new(
                        present,
                        head,
                        BTreeSet::new(),
                        blob.meta(),
                    )
                    .expect("valid commit"),
                    blob,
                )
            },
            AddOptions::default(),
        )
        .await
        .expect("store local");
    let mut local_watch = local.load_and_watch_lookup(present);
    assert!(matches!(next(&mut local_watch).await, WatchEvent::Item(_)));
    assert!(matches!(
        next(&mut local_watch).await,
        WatchEvent::StorageChecked
    ));
    assert!(
        matches!(next(&mut local_watch).await, WatchEvent::Lookup(Lookup::Local { heads }) if heads == vec![head])
    );

    let supplied = SedimentreeId::new([17; 32]);
    remote
        .add(
            supplied,
            {
                let blob = Blob::new(vec![1]);
                (
                    sedimentree_core::loose_commit::LooseCommit::new(
                        supplied,
                        head,
                        BTreeSet::new(),
                        blob.meta(),
                    )
                    .expect("valid commit"),
                    blob,
                )
            },
            AddOptions::default(),
        )
        .await
        .expect("store remote");
    let mut remote_watch = local.load_and_watch_lookup(supplied);
    let success = local
        .begin_first_connection_attempt()
        .expect("startup open");
    connect(&local, &remote).await;
    success.finish();
    loop {
        match next(&mut remote_watch).await {
            WatchEvent::Lookup(Lookup::Ready { heads }) => {
                assert_eq!(heads, vec![head]);
                break;
            }
            WatchEvent::Lookup(Lookup::Settled { .. }) => panic!("startup is still pending"),
            WatchEvent::Item(_)
            | WatchEvent::StorageChecked
            | WatchEvent::PeerStates { .. }
            | WatchEvent::Lookup(Lookup::Local { .. } | Lookup::Searching)
            | WatchEvent::RescanRequired => {}
        }
    }
    local.shutdown();
    while let Some(event) = remote_watch.next().await {
        if let Err(error) = event {
            assert!(matches!(error, LoadError::Closed));
            break;
        }
    }
    drop(attempt);
}

#[tokio::test]
async fn an_unpolled_lookup_syncs_and_then_delivers_searching_before_settlement() {
    let local = node(19, MemoryStorage::new());
    let remote = node(20, MemoryStorage::new());
    let id = SedimentreeId::new([19; 32]);
    let head = CommitId::new([20; 32]);
    remote
        .add(
            id,
            subduction_core::test_utils::commit_record(
                id,
                head,
                BTreeSet::new(),
                Blob::new(vec![1]),
            )
            .expect("valid record fixture"),
            AddOptions::default(),
        )
        .await
        .expect("seed remote history");
    connect(&local, &remote).await;
    let mut updates = local.load_and_watch_lookup(id);

    tokio::time::timeout(Duration::from_secs(3), async {
        while local.get_blobs(id).await.expect("local storage").is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("peer sync must not wait for the iterator");

    assert!(matches!(
        next(&mut updates).await,
        WatchEvent::StorageChecked
    ));
    assert!(matches!(
        next(&mut updates).await,
        WatchEvent::Lookup(Lookup::Local { heads }) if heads.is_empty()
    ));
    let mut searching = false;
    let mut record = false;
    let mut ready = false;
    loop {
        match next(&mut updates).await {
            WatchEvent::Lookup(Lookup::Searching) => searching = true,
            WatchEvent::Item(StoredItem::Commit(item)) => {
                assert!(searching);
                assert_eq!(item.payload().head(), head);
                record = true;
            }
            WatchEvent::Lookup(Lookup::Ready { heads }) => {
                assert!(record);
                assert_eq!(heads, vec![head]);
                ready = true;
            }
            WatchEvent::Lookup(Lookup::Settled { heads, peers }) => {
                assert!(ready);
                assert_eq!(heads, vec![head]);
                assert_eq!(peers.len(), 1);
                assert_eq!(
                    peers.first().map(|peer| peer.outcome),
                    Some(LookupOutcome::Supplied)
                );
                break;
            }
            WatchEvent::Item(StoredItem::Fragment(_))
            | WatchEvent::StorageChecked
            | WatchEvent::PeerStates { .. }
            | WatchEvent::Lookup(Lookup::Local { .. })
            | WatchEvent::RescanRequired => {}
        }
    }
    local.shutdown();
    remote.shutdown();
}
