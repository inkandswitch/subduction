//! Application-stream coordination above the shared storage validity boundary.
//!
//! This driver scans full verified items through the same local Fetcher used by
//! trusted reads, delivers catch-up/recovery with backpressure, and then consumes
//! bounded notifications. It does not execute mutations or route incoming sync
//! messages. No network listener is required for storage-only watching.
#[cfg(test)]
mod tests;

use crate::{
    peer::id::PeerId,
    spawn::yield_once,
    storage::{fetcher::Fetcher, state::Watch, traits::Storage},
    watch::{LoadError, PeerState, PeerSyncState, StoredItem, WatchEvent},
};
use alloc::{boxed::Box, sync::Arc, vec::Vec};
use future_form::FutureForm;
use futures::future::{Either, select};

#[cfg(test)]
mod connection_tests;

type Events = async_channel::Sender<Result<WatchEvent, LoadError>>;

async fn replay(items: Vec<StoredItem>, output: &Events) -> Result<(), LoadError> {
    for item in items {
        yield_once().await;
        output
            .send(Ok(WatchEvent::Item(item)))
            .await
            .map_err(|_| LoadError::Closed)?;
    }
    output
        .send(Ok(WatchEvent::StorageChecked))
        .await
        .map_err(|_| LoadError::Closed)
}

/// Open eagerly: validate the local scan first, then drive rounds independently
/// of how quickly the reader consumes replay or live notifications.
pub(super) async fn follow<Async, Store, Rounds>(
    fetcher: &Fetcher<Async, Store>,
    watch: &Watch,
    output: &Events,
    rounds: Rounds,
) -> Result<(), LoadError>
where
    Async: FutureForm,
    Store: Storage<Async>,
    Rounds: futures::Stream<Item = Result<Vec<PeerState>, LoadError>>,
{
    use futures::StreamExt;
    let scan = || super::snapshot::items(fetcher, |attempt| watch.finish_read(attempt));
    let items = scan().await?;
    let delivery = async {
        replay(items, output).await?;
        loop {
            yield_once().await;
            if let Some(event) = watch.take() {
                let rescan = matches!(event, WatchEvent::RescanRequired);
                output
                    .send(Ok(event))
                    .await
                    .map_err(|_| LoadError::Closed)?;
                if rescan {
                    replay(scan().await?, output).await?;
                }
            } else {
                watch.notified().await;
            }
        }
    };
    let sync = async {
        futures::pin_mut!(rounds);
        while let Some(progress) = rounds.next().await {
            watch.peer_states(progress?);
            yield_once().await;
        }
        Err(LoadError::Closed)
    };
    match select(Box::pin(sync), Box::pin(delivery)).await {
        Either::Left((result, _)) | Either::Right((result, _)) => result,
    }
}
/// Preserve sync outcomes without changing the success semantics of explicit
/// sync APIs or the collecting loader's supplier readiness.
#[derive(Debug, Clone, Copy)]
pub(super) enum RoundOutcome {
    Synced(bool),
    NotFound,
    Unavailable,
    Excluded,
}
impl RoundOutcome {
    const fn status(self) -> PeerSyncState {
        match self {
            Self::Synced(_) | Self::NotFound => PeerSyncState::Synced,
            Self::Unavailable => PeerSyncState::Unavailable,
            Self::Excluded => PeerSyncState::Excluded,
        }
    }
}

struct Generation<Key> {
    key: Arc<Key>,
    peer: PeerId,
    abort: futures::future::AbortHandle,
    status: PeerSyncState,
}

fn peer_states<Key>(known: &[Generation<Key>]) -> Vec<PeerState> {
    // Stable order makes equality independent of connection-map iteration order.
    let mut peers = alloc::collections::BTreeMap::new();
    for generation in known {
        peers
            .entry(generation.peer)
            .and_modify(|state| *state = combine_status(*state, generation.status))
            .or_insert(generation.status);
    }
    peers
        .into_iter()
        .map(|(peer_id, status)| PeerState { peer_id, status })
        .collect()
}

const fn combine_status(a: PeerSyncState, b: PeerSyncState) -> PeerSyncState {
    use PeerSyncState::{Excluded, Synced, Syncing, Unavailable};
    match (a, b) {
        (Synced, _) | (_, Synced) => Synced,
        (Syncing, _) | (_, Syncing) => Syncing,
        (Unavailable, _) | (_, Unavailable) => Unavailable,
        (Excluded, Excluded) => Excluded,
    }
}

/// Follow connection generations using level-triggered snapshots, not a lossy
/// event queue. Register the wakeup before scanning so arrivals cannot fall into
/// a snapshot/listen gap. Completed attempts remain remembered until disconnect;
/// removals cancel outstanding attempts, and a replacement gets a fresh round.
/// Dropping this stream drops its listener and every in-flight round.
#[allow(clippy::too_many_lines)]
pub(super) fn connection_rounds<Conn, Key, Snapshot, SnapshotFuture, Sync, Round>(
    changed: Arc<event_listener::Event>,
    snapshot: Snapshot,
    sync: Sync,
) -> impl futures::Stream<Item = Result<Vec<PeerState>, LoadError>>
where
    Snapshot: Fn() -> SnapshotFuture,
    SnapshotFuture: core::future::Future<Output = Vec<(PeerId, Conn, Arc<Key>)>>,
    Sync: Fn(Conn, Arc<Key>) -> Round,
    Round: core::future::Future<Output = Result<RoundOutcome, LoadError>>,
{
    use futures::{
        StreamExt,
        future::{AbortHandle, Abortable},
        stream::FuturesUnordered,
    };
    let known: Vec<Generation<Key>> = Vec::new();
    let rounds = FuturesUnordered::new();
    futures::stream::unfold(
        (snapshot, sync, known, rounds, None),
        move |(snapshot, sync, mut known, mut rounds, mut last)| {
            let changed = changed.clone();
            async move {
                let mut completed: Option<(Arc<Key>, Result<RoundOutcome, LoadError>)> = None;
                loop {
                    let listener = changed.listen();
                    let current = snapshot().await;
                    known.retain(|generation| {
                        if current
                            .iter()
                            .any(|(_, _, key)| Arc::ptr_eq(&generation.key, key))
                        {
                            true
                        } else {
                            generation.abort.abort();
                            false
                        }
                    });
                    for (peer, conn, key) in current {
                        if !known
                            .iter()
                            .any(|generation| Arc::ptr_eq(&generation.key, &key))
                        {
                            let (abort, registration) = AbortHandle::new_pair();
                            let round = sync(conn, key.clone());
                            let round_key = key.clone();
                            rounds.push(Abortable::new(
                                async move { (round_key, round.await) },
                                registration,
                            ));
                            known.push(Generation {
                                key,
                                peer,
                                abort,
                                status: PeerSyncState::Syncing,
                            });
                        }
                    }
                    if let Some((key, result)) = completed.take() {
                        let outcome = match result {
                            Ok(outcome) => outcome,
                            Err(error) => {
                                return Some((Err(error), (snapshot, sync, known, rounds, last)));
                            }
                        };
                        // Reconcile after completion too: an old registration's
                        // result must not certify a replacement connection.
                        if let Some(generation) = known
                            .iter_mut()
                            .find(|generation| Arc::ptr_eq(&generation.key, &key))
                        {
                            generation.status = outcome.status();
                        }
                    }
                    let peers = peer_states(&known);
                    if last.as_ref() != Some(&peers) {
                        last = Some(peers.clone());
                        return Some((Ok(peers), (snapshot, sync, known, rounds, last)));
                    }
                    if rounds.is_empty() {
                        listener.await;
                        continue;
                    }
                    match select(Box::pin(rounds.next()), Box::pin(listener)).await {
                        Either::Left((Some(Ok(result)), _)) => completed = Some(result),
                        // A removed connection's round was cancelled, or the
                        // connection snapshot changed. Reconcile before proceeding.
                        Either::Left(_) | Either::Right(_) => {}
                    }
                }
            }
        },
    )
}
