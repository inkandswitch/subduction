#![allow(clippy::expect_used)]
use super::{LoadProgress, RoundOutcome, Startup, connection_rounds};
use crate::{
    peer::id::PeerId,
    watch::{LoadError, PeerState, PeerSyncState},
};
use alloc::{boxed::Box, sync::Arc, vec, vec::Vec};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use futures::{FutureExt, Stream, StreamExt};
use std::{sync::Mutex, time::Duration};

// These tests assert on connection snapshots, not lookup markers.
async fn next_peer_progress<S: Stream<Item = Result<LoadProgress, LoadError>> + Unpin>(
    stream: &mut S,
) -> Option<Result<LoadProgress, LoadError>> {
    loop {
        let progress = stream.next().await?;
        if !matches!(&progress, Ok(progress) if progress.peers.is_none()) {
            return Some(progress);
        }
    }
}

async fn next<S: Stream<Item = Result<LoadProgress, LoadError>> + Unpin>(
    stream: &mut S,
) -> Vec<PeerState> {
    tokio::time::timeout(Duration::from_secs(1), next_peer_progress(stream))
        .await
        .expect("progress deadline")
        .expect("ongoing stream")
        .expect("progress")
        .peers
        .expect("peer snapshot")
}
fn states(progress: &[PeerState], expected: &[(PeerId, PeerSyncState)]) {
    assert_eq!(
        progress,
        expected
            .iter()
            .map(|&(peer_id, status)| PeerState { peer_id, status })
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn arrival_during_snapshot_cannot_lose_its_wakeup() {
    let startup = Arc::new(Startup::default());
    let changed = &startup.changed;
    let current = Mutex::new(vec![]);
    let first = AtomicBool::new(true);
    let (release, wait) = async_channel::bounded(1);
    let mut rounds = Box::pin(connection_rounds(
        startup.clone(),
        || async {
            let snapshot = current.lock().expect("snapshot").clone();
            if first.swap(false, Ordering::SeqCst) {
                wait.recv().await.expect("release snapshot");
            }
            snapshot
        },
        |(), _: Arc<()>| async { Ok(RoundOutcome::Synced(false)) },
    ));
    assert!(next_peer_progress(&mut rounds).now_or_never().is_none());
    assert_eq!(changed.total_listeners(), 1);
    let peer = PeerId::new([1; 32]);
    current
        .lock()
        .expect("update")
        .push((peer, (), Arc::new(())));
    changed.notify(usize::MAX);
    release.send(()).await.expect("release");
    states(&next(&mut rounds).await, &[]);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    let completed = next(&mut rounds).await;
    states(&completed, &[(peer, PeerSyncState::Synced)]);
}

#[tokio::test]
async fn completed_generation_is_not_retried_but_replacement_is() {
    let startup = Arc::new(Startup::default());
    let changed = &startup.changed;
    let peer = PeerId::new([2; 32]);
    let current = Mutex::new(vec![(peer, (), Arc::new(()))]);
    let started = AtomicUsize::new(0);
    let mut rounds = Box::pin(connection_rounds(
        startup.clone(),
        || async { current.lock().expect("snapshot").clone() },
        |(), _| {
            let started = &started;
            async move {
                started.fetch_add(1, Ordering::SeqCst);
                Ok(RoundOutcome::Synced(false))
            }
        },
    ));
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Synced)]);
    assert!(next_peer_progress(&mut rounds).now_or_never().is_none());
    changed.notify(usize::MAX);
    assert!(next_peer_progress(&mut rounds).now_or_never().is_none());
    assert_eq!(started.load(Ordering::SeqCst), 1);
    *current.lock().expect("replace") = vec![(peer, (), Arc::new(()))];
    changed.notify(usize::MAX);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Synced)]);
    assert_eq!(started.load(Ordering::SeqCst), 2);
}

struct CountDrop<'a>(&'a AtomicUsize);
impl Drop for CountDrop<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn removal_and_stream_drop_cancel_rounds_and_release_listener() {
    let startup = Arc::new(Startup::default());
    let changed = &startup.changed;
    let peer = PeerId::new([3; 32]);
    let current = Mutex::new(vec![(peer, (), Arc::new(()))]);
    let started = AtomicUsize::new(0);
    let dropped = AtomicUsize::new(0);
    let mut rounds = Box::pin(connection_rounds(
        startup.clone(),
        || async { current.lock().expect("snapshot").clone() },
        |(), _| async {
            let _guard = CountDrop(&dropped);
            started.fetch_add(1, Ordering::SeqCst);
            futures::future::pending().await
        },
    ));
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    assert!(next_peer_progress(&mut rounds).now_or_never().is_none());
    assert_eq!(started.load(Ordering::SeqCst), 1);
    current.lock().expect("remove").clear();
    changed.notify(usize::MAX);
    states(&next(&mut rounds).await, &[]);
    assert!(next_peer_progress(&mut rounds).now_or_never().is_none());
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    current
        .lock()
        .expect("reconnect")
        .push((peer, (), Arc::new(())));
    changed.notify(usize::MAX);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    assert!(next_peer_progress(&mut rounds).now_or_never().is_none());
    assert_eq!(started.load(Ordering::SeqCst), 2);
    drop(rounds);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    assert_eq!(changed.total_listeners(), 0);
}

#[tokio::test]
async fn distinct_peers_are_sorted_and_all_outcomes_are_reported() {
    let startup = Arc::new(Startup::default());
    let changed = &startup.changed;
    let current = Mutex::new(vec![]);
    let mut rounds = Box::pin(connection_rounds(
        startup.clone(),
        || async { current.lock().expect("snapshot").clone() },
        |result, _: Arc<()>| async move { Ok(result) },
    ));
    states(&next(&mut rounds).await, &[]);
    let outcomes = [
        (RoundOutcome::NotFound, PeerSyncState::Synced),
        (RoundOutcome::Unavailable, PeerSyncState::Unavailable),
        (RoundOutcome::Excluded, PeerSyncState::Excluded),
    ];
    for (i, (outcome, status)) in outcomes.into_iter().enumerate() {
        let peer = PeerId::new([u8::try_from(i).expect("small index"); 32]);
        current
            .lock()
            .expect("add")
            .insert(0, (peer, outcome, Arc::new(())));
        changed.notify(usize::MAX);
        let syncing = next(&mut rounds).await;
        assert!(
            syncing
                .iter()
                .zip(syncing.iter().skip(1))
                .all(|(a, b)| a.peer_id < b.peer_id)
        );
        assert_eq!(
            syncing.last().expect("new peer").status,
            PeerSyncState::Syncing
        );
        let complete = next(&mut rounds).await;
        assert_eq!(complete.last().expect("new peer").status, status);
    }
}

#[tokio::test]
async fn one_synced_connection_covers_peer_but_disconnecting_it_uncovers_pending_attempt() {
    let startup = Arc::new(Startup::default());
    let changed = &startup.changed;
    let peer = PeerId::new([4; 32]);
    let stalled = Arc::new(());
    let good = Arc::new(());
    let current = Mutex::new(vec![(peer, false, stalled.clone())]);
    let mut rounds = Box::pin(connection_rounds(
        startup.clone(),
        || async { current.lock().expect("snapshot").clone() },
        |respond, _| async move {
            if !respond {
                futures::future::pending::<()>().await;
            }
            Ok(RoundOutcome::Synced(true))
        },
    ));
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    assert!(next_peer_progress(&mut rounds).now_or_never().is_none());
    current.lock().expect("add").push((peer, true, good));
    changed.notify(usize::MAX);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Synced)]);
    current
        .lock()
        .expect("remove")
        .retain(|(_, _, key)| Arc::ptr_eq(key, &stalled));
    changed.notify(usize::MAX);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
}

#[tokio::test]
async fn completion_cannot_certify_a_replacement_registered_during_the_round() {
    let startup = Arc::new(Startup::default());
    let peer = PeerId::new([5; 32]);
    let current = Mutex::new(vec![(peer, true, Arc::new(()))]);
    let mut rounds = Box::pin(connection_rounds(
        startup.clone(),
        || async { current.lock().expect("snapshot").clone() },
        |replace, _| {
            let current = &current;
            async move {
                if !replace {
                    return futures::future::pending().await;
                }
                *current.lock().expect("replace") = vec![(peer, false, Arc::new(()))];
                Ok(RoundOutcome::Synced(true))
            }
        },
    ));
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    assert!(
        next_peer_progress(&mut rounds).now_or_never().is_none(),
        "no synced result from retired generation"
    );
}

#[tokio::test]
async fn pending_attempts_outweigh_failures_and_failures_outweigh_exclusions() {
    let startup = Arc::new(Startup::default());
    let changed = &startup.changed;
    let peer = PeerId::new([6; 32]);
    let failed = Arc::new(());
    let current = Mutex::new(vec![
        (peer, Some(RoundOutcome::Unavailable), failed.clone()),
        (peer, Some(RoundOutcome::Excluded), Arc::new(())),
        (peer, None, Arc::new(())),
    ]);
    let (finish, pending) = async_channel::bounded(1);
    let mut rounds = Box::pin(connection_rounds(
        startup.clone(),
        || async { current.lock().expect("snapshot").clone() },
        |result, _| {
            let pending = pending.clone();
            async move {
                Ok(match result {
                    Some(result) => result,
                    None => pending.recv().await.expect("pending round"),
                })
            }
        },
    ));
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Syncing)]);
    assert!(
        next_peer_progress(&mut rounds).now_or_never().is_none(),
        "a failure cannot hide a pending attempt"
    );
    finish.send(RoundOutcome::Excluded).await.expect("finish");
    states(
        &next(&mut rounds).await,
        &[(peer, PeerSyncState::Unavailable)],
    );
    current
        .lock()
        .expect("remove failure")
        .retain(|(_, _, key)| !Arc::ptr_eq(key, &failed));
    changed.notify(usize::MAX);
    states(&next(&mut rounds).await, &[(peer, PeerSyncState::Excluded)]);
}
