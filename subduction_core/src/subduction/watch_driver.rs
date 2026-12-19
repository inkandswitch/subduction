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
    storage::{
        fetcher::Fetcher,
        state::{Next, RecordKind, RecordRef, Watch, record_digest},
        traits::Storage,
    },
    subduction::per_peer_sync::SyncOutcome,
    watch::{LoadError, PeerState, PeerSyncState, StoredItem, WatchEvent},
};
use alloc::{boxed::Box, string::ToString, sync::Arc, vec::Vec};
use event_listener::EventListener;
use future_form::FutureForm;
use futures::future::{Either, select};

#[cfg(test)]
mod connection_tests;

type Events = async_channel::Sender<Result<WatchEvent, LoadError>>;

/// Load a record a metadata scan found, if storage still has exactly it.
async fn load<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
    record: RecordRef,
) -> Result<Option<StoredItem>, LoadError> {
    let error = |e: Store::Error| LoadError::Operation(e.to_string());
    Ok(match record.kind {
        RecordKind::Commit => fetcher
            .load_loose_commit(record.head)
            .await
            .map_err(error)?
            .filter(|c| record_digest(c.payload()) == record.digest)
            .map(|c| StoredItem::Commit(Arc::new(c))),
        RecordKind::Fragment => fetcher
            .load_fragment(record.head)
            .await
            .map_err(error)?
            .filter(|f| record_digest(f.payload()) == record.digest)
            .map(|f| StoredItem::Fragment(Arc::new(f))),
    })
}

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
    let scan = || super::snapshot::items(fetcher, Some(watch));
    let items = scan().await?;
    let delivery = async {
        replay(items, output).await?;
        loop {
            yield_once().await;
            match watch.take_next() {
                Some(Next::Event(event)) => {
                    let rescan = matches!(event, WatchEvent::RescanRequired);
                    output
                        .send(Ok(event))
                        .await
                        .map_err(|_| LoadError::Closed)?;
                    if rescan {
                        replay(scan().await?, output).await?;
                    }
                }
                Some(Next::Load(record)) => {
                    // Gone or replaced since the scan: recover as for overflow.
                    let event = match load(fetcher, record).await? {
                        Some(item) => WatchEvent::Item(item),
                        None => WatchEvent::RescanRequired,
                    };
                    let rescan = matches!(event, WatchEvent::RescanRequired);
                    output
                        .send(Ok(event))
                        .await
                        .map_err(|_| LoadError::Closed)?;
                    if rescan {
                        replay(scan().await?, output).await?;
                    }
                }
                None => watch.notified().await,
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
    /// Whether the round stored content the node didn't have.
    Synced(bool),
    Unauthorized,
    Unavailable,
    Excluded,
}
impl RoundOutcome {
    const fn status(self) -> PeerSyncState {
        match self {
            Self::Synced(_) => PeerSyncState::Synced,
            Self::Unauthorized => PeerSyncState::Unauthorized,
            Self::Unavailable => PeerSyncState::Unavailable,
            Self::Excluded => PeerSyncState::Excluded,
        }
    }

    pub(super) const fn outcome(self) -> SyncOutcome {
        match self {
            Self::Synced(_) => SyncOutcome::Synced,
            Self::Unauthorized => SyncOutcome::Unauthorized,
            Self::Unavailable => SyncOutcome::Unavailable,
            Self::Excluded => SyncOutcome::Excluded,
        }
    }
}

struct Generation<Key> {
    key: Key,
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
    use PeerSyncState::{Excluded, Synced, Syncing, Unauthorized, Unavailable};
    match (a, b) {
        (Synced, _) | (_, Synced) => Synced,
        (Syncing, _) | (_, Syncing) => Syncing,
        (Unauthorized, _) | (_, Unauthorized) => Unauthorized,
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
pub(super) fn connection_rounds<Conn, Key, Listen, Snapshot, SnapshotFuture, Sync, Round>(
    listen: Listen,
    snapshot: Snapshot,
    sync: Sync,
) -> impl futures::Stream<Item = Result<Vec<PeerState>, LoadError>>
where
    Key: Copy + Eq,
    Listen: Fn() -> EventListener + Clone,
    Snapshot: Fn() -> SnapshotFuture,
    SnapshotFuture: core::future::Future<Output = Vec<(PeerId, Conn, Key)>>,
    Sync: Fn(Conn) -> Round,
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
            let listen = listen.clone();
            async move {
                let mut completed: Option<(Key, Result<RoundOutcome, LoadError>)> = None;
                loop {
                    let listener = listen();
                    let current = snapshot().await;
                    known.retain(|generation| {
                        if current.iter().any(|(_, _, key)| &generation.key == key) {
                            true
                        } else {
                            generation.abort.abort();
                            false
                        }
                    });
                    for (peer, conn, key) in current {
                        if !known.iter().any(|generation| generation.key == key) {
                            let (abort, registration) = AbortHandle::new_pair();
                            let round = sync(conn);
                            rounds.push(Abortable::new(
                                async move { (key, round.await) },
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
                        if let Some(generation) =
                            known.iter_mut().find(|generation| generation.key == key)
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
