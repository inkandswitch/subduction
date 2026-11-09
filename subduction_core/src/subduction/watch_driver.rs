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
    watch::{LoadError, PeerState, PeerSyncState, StoredItem, WatchEvent, WatchNotification},
};
use alloc::{boxed::Box, string::ToString, sync::Arc, vec::Vec};
use future_form::FutureForm;
use futures::future::{Either, select};

#[cfg(test)]
mod connection_tests;

pub(super) struct Output {
    pub(super) sender: async_channel::Sender<crate::watch::StoredMessage>,
    pub(super) terminal: Arc<spin::Mutex<Option<LoadError>>>,
}
impl Output {
    pub(super) async fn send(&mut self, event: WatchEvent) -> Result<(), LoadError> {
        self.send_marker(event, false).await
    }
    pub(super) async fn send_marker(
        &mut self,
        event: WatchEvent,
        load_ready: bool,
    ) -> Result<(), LoadError> {
        self.send_notification(WatchNotification::Event(event), load_ready)
            .await
    }
    async fn send_ready(&mut self) -> Result<(), LoadError> {
        self.send_notification(WatchNotification::LoadReady, true)
            .await
    }
    async fn send_notification(
        &mut self,
        event: WatchNotification,
        load_ready: bool,
    ) -> Result<(), LoadError> {
        let (accepted, wait) = futures::channel::oneshot::channel();
        self.sender
            .send(crate::watch::StoredMessage {
                event,
                load_ready,
                accepted,
            })
            .await
            .map_err(|_| LoadError::Closed)?;
        // Do not remove another notification while this single delivery slot
        // is occupied. This is delivery backpressure, not a storage barrier.
        wait.await.map_err(|_| LoadError::Closed)
    }
}
impl Drop for Output {
    fn drop(&mut self) {
        let mut terminal = self.terminal.lock();
        if terminal.is_none() {
            *terminal = Some(LoadError::Closed);
        }
    }
}
pub(super) async fn snapshot<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
    watch: &Watch,
    output: &mut Output,
    initial: bool,
) -> Result<bool, LoadError> {
    loop {
        yield_once().await;
        let attempt = watch.prepare_read().await;
        let mut items: Vec<StoredItem> = fetcher
            .load_loose_commits()
            .await
            .map_err(|e| LoadError::Operation(e.to_string()))?
            .into_iter()
            .map(|item| StoredItem::Commit(Arc::new(item)))
            .collect();
        items.extend(
            fetcher
                .load_fragments()
                .await
                .map_err(|e| LoadError::Operation(e.to_string()))?
                .into_iter()
                .map(|item| StoredItem::Fragment(Arc::new(item))),
        );
        // Validate and clear only notifications covered by this stable read.
        // An overlapping mutation makes the scan retry, never certify a gap.
        if !watch.finish_read(&attempt) {
            continue;
        }
        let present = !items.is_empty();
        for item in items {
            yield_once().await;
            output.send(WatchEvent::Item(item)).await?;
        }
        output
            .send_marker(WatchEvent::StorageChecked, initial && present)
            .await?;
        return Ok(present);
    }
}
pub(super) async fn deliver<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
    watch: &Watch,
    output: &mut Output,
    event: WatchEvent,
) -> Result<Option<bool>, LoadError> {
    let rescan = matches!(event, WatchEvent::RescanRequired);
    output.send(event).await?;
    if rescan {
        snapshot(fetcher, watch, output, false).await.map(Some)
    } else {
        Ok(None)
    }
}
pub(super) async fn live<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
    watch: &Watch,
    output: &mut Output,
) -> Result<(), LoadError> {
    loop {
        yield_once().await;
        if let Some(notification) = watch.take() {
            match notification {
                WatchNotification::Event(event) => {
                    deliver(fetcher, watch, output, event).await?;
                }
                WatchNotification::LoadReady => output.send_ready().await?,
            }
        } else {
            watch.notified().await;
        }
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

#[derive(Debug, Default)]
pub(super) struct LoadProgress {
    // Only the finite collecting adapter uses supplier readiness. It is not a
    // public sync event, and must not be inferred from a Synced peer state.
    pub(super) supplied: bool,
    pub(super) peers: Option<Vec<PeerState>>,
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
) -> impl futures::Stream<Item = Result<LoadProgress, LoadError>>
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
                    let mut progress = LoadProgress::default();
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
                        progress.peers = Some(peers);
                    }
                    if progress.peers.is_some() {
                        return Some((Ok(progress), (snapshot, sync, known, rounds, last)));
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

/// Drive scoped peer rounds and notifications together. Round construction uses
/// the node's existing sync implementation; this delivery loop needs no network,
/// signer, handler or runtime-form construction bounds of its own.
pub(super) async fn load<Async, Store, Rounds>(
    fetcher: &Fetcher<Async, Store>,
    watch: &Watch,
    output: &mut Output,
    rounds: Rounds,
    load_ready: bool,
    stop_after_load: bool,
) -> Result<(), LoadError>
where
    Async: FutureForm,
    Store: Storage<Async>,
    Rounds: futures::Stream<Item = Result<LoadProgress, LoadError>>,
{
    use futures::{FutureExt, StreamExt};
    futures::pin_mut!(rounds);
    let mut exhausted = false;
    let mut present = false;
    let mut ready = None;
    let mut pending_markers = 0;
    loop {
        yield_once().await;
        // Poll rounds even under continuously ready local notification traffic,
        // but deliver one progress result's barriers before accepting another.
        // Letting full peer snapshots accumulate would defeat delivery
        // backpressure. Later writes cannot overtake their revision barriers,
        // so this stays fair.
        // A single result-handling path covers eager and awaited completions.
        let completed = ready.take().or_else(|| {
            if exhausted || pending_markers != 0 {
                None
            } else {
                rounds.next().now_or_never()
            }
        });
        if let Some(result) = completed {
            match result {
                Some(Ok(progress)) => {
                    if stop_after_load && progress.supplied && !load_ready {
                        watch.load_ready();
                        pending_markers += 1;
                    }
                    if let Some(peers) = progress.peers {
                        watch.peer_states(peers);
                        pending_markers += 1;
                    }
                }
                Some(Err(error)) => return Err(error),
                None => exhausted = true,
            }
        }
        if let Some(notification) = watch.take() {
            let event = match notification {
                WatchNotification::LoadReady => {
                    pending_markers -= 1;
                    if present {
                        output.send_ready().await?;
                        return Ok(());
                    }
                    continue;
                }
                WatchNotification::Event(event) => event,
            };
            if matches!(event, WatchEvent::PeerStates { .. }) {
                pending_markers -= 1;
            }
            if matches!(event, WatchEvent::Item(_)) {
                present = true;
            }
            if let Some(snapshot_present) = deliver(fetcher, watch, output, event).await? {
                present = snapshot_present;
            }
            continue;
        }
        if exhausted {
            return if load_ready {
                Ok(())
            } else {
                Err(LoadError::Unavailable)
            };
        }
        // Wait for either source, then loop through the same result path.
        // Keep a completed round so dropping the notification waiter loses none.
        match select(Box::pin(rounds.next()), Box::pin(watch.notified())).await {
            Either::Left((result, _)) => ready = Some(result),
            Either::Right(_) => {}
        }
    }
}
