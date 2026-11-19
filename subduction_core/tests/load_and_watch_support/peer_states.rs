//! Complete peer snapshots and their ordering relative to data barriers.
use super::{Node, connect, node};
use sedimentree_core::{blob::Blob, id::SedimentreeId, loose_commit::id::CommitId};
use std::{collections::BTreeSet, time::Duration};
use subduction_core::{
    peer::id::PeerId,
    storage::memory::MemoryStorage,
    subduction::{AddOptions, WriteSync},
    watch::{PeerState, PeerSyncState, WatchEvent, WatchStream},
};

const ID: SedimentreeId = SedimentreeId::new([151; 32]);
async fn next(stream: &mut WatchStream) -> WatchEvent {
    tokio::time::timeout(Duration::from_secs(5), crate::next_non_lookup(stream))
        .await
        .expect("event deadline")
        .expect("ongoing watch")
        .expect("event")
}
async fn states(stream: &mut WatchStream, expected: &[(PeerId, PeerSyncState)]) {
    let WatchEvent::PeerStates { peers } = next(stream).await else {
        panic!("expected peer states");
    };
    assert_eq!(
        peers,
        expected
            .iter()
            .map(|&(peer_id, status)| PeerState { peer_id, status })
            .collect::<Vec<_>>()
    );
}
async fn seed(node: &Node, n: u64) {
    let mut head = [0; 32];
    head[..8].copy_from_slice(&n.to_le_bytes());
    node.add(
        ID,
        subduction_core::test_utils::commit_record(
            ID,
            CommitId::new(head),
            BTreeSet::new(),
            Blob::new(n.to_le_bytes().to_vec()),
        ),
        AddOptions::default(),
    )
    .await
    .expect("seed");
}

#[tokio::test]
async fn initial_empty_snapshot_then_arrival_empty_check_disconnect_and_reconnect() {
    let a = node(151, MemoryStorage::new());
    let b = node(152, MemoryStorage::new());
    let mut stream = a.load_and_watch(ID);
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::StorageChecked
    ));
    states(&mut stream, &[]).await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(30),
            crate::next_non_lookup(&mut stream)
        )
        .await
        .is_err()
    );
    connect(&a, &b).await;
    states(&mut stream, &[(b.peer_id(), PeerSyncState::Syncing)]).await;
    states(&mut stream, &[(b.peer_id(), PeerSyncState::Synced)]).await;
    assert!(a.get_blobs(ID).await.expect("read").is_none());

    // Later pushes supply data but do not restart completed checks.
    b.add(
        ID,
        subduction_core::test_utils::commit_record(
            ID,
            CommitId::new([7; 32]),
            BTreeSet::new(),
            Blob::new(vec![7]),
        ),
        AddOptions {
            sync: WriteSync::Forward,
            ..Default::default()
        },
    )
    .await
    .expect("push");
    assert!(matches!(next(&mut stream).await, WatchEvent::Item(_)));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(30),
            crate::next_non_lookup(&mut stream)
        )
        .await
        .is_err()
    );

    a.disconnect_from_peer(&b.peer_id())
        .await
        .expect("disconnect");
    b.disconnect_from_peer(&a.peer_id())
        .await
        .expect("disconnect");
    states(&mut stream, &[]).await;
    seed(&b, 8).await;
    connect(&a, &b).await;
    states(&mut stream, &[(b.peer_id(), PeerSyncState::Syncing)]).await;
    assert!(matches!(next(&mut stream).await, WatchEvent::Item(_)));
    states(&mut stream, &[(b.peer_id(), PeerSyncState::Synced)]).await;
    a.shutdown();
    b.shutdown();
}

#[tokio::test]
async fn snapshot_deduplicates_connections_and_does_not_wait_for_redundant_stalled_round() {
    let a = node(153, MemoryStorage::new());
    let b = node(154, MemoryStorage::new());
    seed(&b, 1).await;
    connect(&a, &b).await.pause();
    let mut stream = a.load_and_watch(ID);
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::StorageChecked
    ));
    states(&mut stream, &[(b.peer_id(), PeerSyncState::Syncing)]).await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(30),
            crate::next_non_lookup(&mut stream)
        )
        .await
        .is_err()
    );
    connect(&a, &b).await;
    assert!(matches!(next(&mut stream).await, WatchEvent::Item(_)));
    states(&mut stream, &[(b.peer_id(), PeerSyncState::Synced)]).await;
    a.shutdown();
    b.shutdown();
}

#[tokio::test]
async fn peer_arriving_during_backpressured_local_replay_is_observed_after_initial_snapshot() {
    let a = node(155, MemoryStorage::new());
    let b = node(156, MemoryStorage::new());
    seed(&a, 1).await;
    seed(&a, 2).await;
    seed(&b, 3).await;
    let mut stream = a.load_and_watch(ID);
    assert!(matches!(next(&mut stream).await, WatchEvent::Item(_)));
    connect(&a, &b).await;
    assert!(matches!(next(&mut stream).await, WatchEvent::Item(_)));
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::StorageChecked
    ));
    states(&mut stream, &[]).await;
    let mut event = next(&mut stream).await;
    if let WatchEvent::PeerStates { peers } = event {
        assert_eq!(
            peers,
            vec![PeerState {
                peer_id: b.peer_id(),
                status: PeerSyncState::Syncing
            }]
        );
        event = next(&mut stream).await;
    }
    assert!(matches!(event, WatchEvent::Item(_)));
    states(&mut stream, &[(b.peer_id(), PeerSyncState::Synced)]).await;
    a.shutdown();
    b.shutdown();
}

#[tokio::test]
async fn synced_snapshot_follows_overflow_replay_even_with_backpressure() {
    let a = node(157, MemoryStorage::new());
    let b = node(158, MemoryStorage::new());
    for n in 0..260 {
        seed(&b, n).await;
    }
    connect(&a, &b).await;
    let mut stream = a.load_and_watch(ID);
    // Do not poll the handle at all until the peer's response is persisted.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if a.get_blobs(ID)
                .await
                .expect("read")
                .is_some_and(|blobs| blobs.len() == 260)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("response persisted");
    assert!(matches!(
        next(&mut stream).await,
        WatchEvent::StorageChecked
    ));
    let mut count = 0;
    let mut rescan = false;
    let mut storage_checked = false;
    loop {
        match next(&mut stream).await {
            WatchEvent::RescanRequired => {
                count = 0;
                rescan = true;
                storage_checked = false;
            }
            WatchEvent::Item(_) => count += 1,
            WatchEvent::StorageChecked => storage_checked = true,
            WatchEvent::Lookup(_) => unreachable!("filtered by the test reader"),
            WatchEvent::PeerStates { peers }
                if peers
                    == vec![PeerState {
                        peer_id: b.peer_id(),
                        status: PeerSyncState::Syncing,
                    }] => {}
            WatchEvent::PeerStates { peers } => {
                assert_eq!(
                    peers,
                    vec![PeerState {
                        peer_id: b.peer_id(),
                        status: PeerSyncState::Synced
                    }]
                );
                assert!(rescan && storage_checked);
                assert_eq!(count, 260, "completion cannot overtake recovery data");
                break;
            }
        }
    }
    a.shutdown();
    b.shutdown();
}
