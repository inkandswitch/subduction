//! Application-stream coordination above the shared storage validity boundary.
//!
//! This driver scans full verified items through the same local Fetcher used by
//! trusted reads, delivers catch-up/recovery with backpressure, and then consumes
//! bounded notifications. It does not execute mutations or route incoming sync
//! messages. No network listener is required for storage-only watching.
#[cfg(test)]
mod tests;

use super::startup::{Stamp, Startup};
use crate::{
    peer::id::PeerId,
    spawn::yield_once,
    storage::{
        fetcher::Fetcher,
        state::{Watch, WatchCheckpoint},
        traits::Storage,
    },
    watch::{
        Delivery, LoadError, Lookup, LookupOutcome, LookupPeer, PeerState, PeerSyncState,
        StoredItem, StoredMessage, WatchEvent,
    },
};
use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::sync::atomic::{AtomicBool, Ordering};
use future_form::FutureForm;
use futures::future::{Either, select};
use sedimentree_core::{
    depth::DepthMetric, loose_commit::id::CommitId, sedimentree::minimized::MinimizedSedimentree,
};

#[cfg(test)]
mod connection_tests;

type Events = async_channel::Sender<Result<StoredMessage, LoadError>>;

pub(super) struct Output<'a, Metric> {
    sender: &'a Events,
    metric: &'a Metric,
    lookup: Option<MinimizedSedimentree>,
    lookup_active: Arc<AtomicBool>,
    dirty: bool,
    initial_lookup: bool,
}
impl<'a, Metric: DepthMetric> Output<'a, Metric> {
    pub(super) const fn new(
        sender: &'a Events,
        metric: &'a Metric,
        lookup_active: Arc<AtomicBool>,
        initial_lookup: bool,
    ) -> Self {
        Self {
            sender,
            metric,
            lookup: None,
            lookup_active,
            dirty: false,
            initial_lookup,
        }
    }

    pub(super) async fn send(&mut self, event: WatchEvent) -> Result<(), LoadError> {
        if self.initial_lookup || self.lookup_active.load(Ordering::Relaxed) {
            match &event {
                WatchEvent::Item(item) => {
                    let view = self
                        .lookup
                        .get_or_insert_with(MinimizedSedimentree::default);
                    match item {
                        StoredItem::Commit(item) => {
                            self.dirty |= view.add_commit(item.payload().clone());
                        }
                        StoredItem::Fragment(item) => {
                            self.dirty |= view.add_fragment(item.payload().clone());
                        }
                    }
                }
                WatchEvent::RescanRequired => {
                    self.lookup = None;
                    self.dirty = false;
                }
                WatchEvent::StorageChecked
                | WatchEvent::PeerStates { .. }
                | WatchEvent::Lookup(_) => {}
            }
        } else {
            self.lookup = None;
        }
        self.send_marker(event, None).await
    }

    fn heads(&mut self) -> Option<Vec<CommitId>> {
        if !self.initial_lookup && !self.lookup_active.load(Ordering::Relaxed) {
            self.lookup = None;
            return None;
        }
        Some(
            self.lookup
                .as_mut()
                .map_or_else(Vec::new, |view| view.heads(self.metric)),
        )
    }

    async fn scan_complete(&mut self, initial: bool) -> Result<(), LoadError> {
        if initial {
            if let Some(heads) = self.heads() {
                self.dirty = false;
                self.send_marker(WatchEvent::Lookup(Lookup::Local { heads }), None)
                    .await?;
            }
            self.initial_lookup = false;
            Ok(())
        } else {
            self.ready(true).await
        }
    }

    async fn ready(&mut self, force: bool) -> Result<(), LoadError> {
        if (core::mem::take(&mut self.dirty) || force)
            && let Some(heads) = self.heads()
            && !heads.is_empty()
        {
            self.send_marker(WatchEvent::Lookup(Lookup::Ready { heads }), None)
                .await?;
        }
        Ok(())
    }

    async fn progress(&mut self, progress: LookupProgress) -> Result<(), LoadError> {
        if !progress.valid() || !self.lookup_active.load(Ordering::Relaxed) {
            return Ok(());
        }
        let (stamp, event) = match progress {
            LookupProgress::Searching(stamp) => (stamp, Lookup::Searching),
            LookupProgress::Settled { stamp, peers } => {
                let Some(heads) = self.heads() else {
                    return Ok(());
                };
                (stamp, Lookup::Settled { heads, peers })
            }
        };
        self.send_marker(WatchEvent::Lookup(event), Some(stamp))
            .await
    }
    async fn send_marker(&self, event: WatchEvent, stamp: Option<Stamp>) -> Result<(), LoadError> {
        self.sender
            .send(Ok(StoredMessage { event, stamp }))
            .await
            .map_err(|_| LoadError::Closed)
    }
}

async fn replay(
    items: Vec<StoredItem>,
    output: &mut Output<'_, impl DepthMetric>,
    initial: bool,
) -> Result<(), LoadError> {
    for item in items {
        yield_once().await;
        output.send(WatchEvent::Item(item)).await?;
    }
    output.send(WatchEvent::StorageChecked).await?;
    output.scan_complete(initial).await
}

/// Validate the local scan first, then drive rounds independently of how
/// quickly the reader consumes replay or live notifications.
pub(super) async fn follow<Async, Store, Rounds>(
    fetcher: &Fetcher<Async, Store>,
    watch: &Watch,
    output: &mut Output<'_, impl DepthMetric>,
    rounds: Rounds,
) -> Result<(), LoadError>
where
    Async: FutureForm,
    Store: Storage<Async>,
    Rounds: futures::Stream<Item = Result<LoadProgress, LoadError>>,
{
    use futures::StreamExt;
    let scan = || super::snapshot::items(fetcher, |attempt| watch.finish_read(attempt));
    let items = scan().await?;
    let active = output.lookup_active.clone();
    let delivery = async {
        replay(items, output, true).await?;
        loop {
            yield_once().await;
            match watch.take() {
                Some(Delivery::Change(item)) => output.send(WatchEvent::Item(item)).await?,
                Some(Delivery::NeedSnapshot) => {
                    output.send(WatchEvent::RescanRequired).await?;
                    replay(scan().await?, output, false).await?;
                }
                Some(Delivery::Checkpoint(WatchCheckpoint::PeerStates(peers))) => {
                    let peer_ready = peers
                        .iter()
                        .any(|peer| peer.status == PeerSyncState::Synced);
                    output.send(WatchEvent::PeerStates { peers }).await?;
                    if peer_ready {
                        output.ready(true).await?;
                    }
                }
                Some(Delivery::Checkpoint(WatchCheckpoint::Lookup(progress))) => {
                    if matches!(progress, LookupProgress::Settled { .. }) && progress.valid() {
                        output.ready(false).await?;
                    }
                    output.progress(progress).await?;
                }
                None => {
                    output.ready(false).await?;
                    watch.notified().await;
                }
            }
        }
    };
    let sync = async {
        futures::pin_mut!(rounds);
        while let Some(progress) = rounds.next().await {
            let progress = progress?;
            if let Some(peers) = progress.peers {
                watch.peer_states(peers);
            }
            if active.load(Ordering::Relaxed)
                && let Some(lookup) = progress.lookup
            {
                watch.lookup_progress(lookup);
            }
            yield_once().await;
        }
        Err(LoadError::Closed)
    };
    match select(Box::pin(sync), Box::pin(delivery)).await {
        Either::Left((result, _)) | Either::Right((result, _)) => result,
    }
}

/// Preserve sync outcomes for both explicit sync and watch progress.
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
    pub(super) peers: Option<Vec<PeerState>>,
    pub(super) lookup: Option<LookupProgress>,
}

#[derive(Debug, Clone)]
pub(crate) enum LookupProgress {
    Searching(Stamp),
    Settled {
        stamp: Stamp,
        peers: Vec<LookupPeer>,
    },
}

impl LookupProgress {
    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::Searching(stamp) | Self::Settled { stamp, .. } => stamp.valid(),
        }
    }
}

struct Generation<Key> {
    key: Arc<Key>,
    peer: PeerId,
    abort: futures::future::AbortHandle,
    status: PeerSyncState,
    outcome: Option<RoundOutcome>,
}

fn settled_peers<Key>(known: &[Generation<Key>]) -> Vec<LookupPeer> {
    use RoundOutcome::{Excluded, NotFound, Synced, Unavailable};
    let mut peers = alloc::collections::BTreeMap::new();
    for generation in known {
        // A supplying round is positive evidence. Otherwise failure takes
        // precedence over an empty result on a sibling connection.
        let outcome = match generation.outcome {
            Some(Synced(true)) => (3, LookupOutcome::Supplied),
            Some(Unavailable) => (2, LookupOutcome::Unavailable),
            Some(Excluded) => (1, LookupOutcome::Excluded),
            Some(NotFound | Synced(false)) => (0, LookupOutcome::Empty),
            None => continue,
        };
        peers
            .entry(generation.peer)
            .and_modify(|old: &mut (u8, _)| {
                if outcome.0 > old.0 {
                    *old = outcome;
                }
            })
            .or_insert(outcome);
    }
    peers
        .into_iter()
        .map(|(peer_id, (_, outcome))| LookupPeer { peer_id, outcome })
        .collect()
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
    startup: Option<Arc<Startup>>,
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
        (snapshot, sync, known, rounds, None, None),
        move |(snapshot, sync, mut known, mut rounds, mut last, mut last_lookup)| {
            let changed = changed.clone();
            let startup = startup.clone();
            async move {
                let mut completed: Option<(Arc<Key>, Result<RoundOutcome, LoadError>)> = None;
                loop {
                    let listener = changed.listen();
                    let stamp = startup.as_ref().map(Startup::stamp);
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
                                outcome: None,
                            });
                        }
                    }
                    let mut progress = LoadProgress::default();
                    if let Some((key, result)) = completed.take() {
                        // Do not let a superseded result (including its error)
                        // describe the replacement's generation.
                        if let Some(generation) = known
                            .iter_mut()
                            .find(|generation| Arc::ptr_eq(&generation.key, &key))
                        {
                            match result {
                                Ok(outcome) => {
                                    generation.status = outcome.status();
                                    generation.outcome = Some(outcome);
                                }
                                Err(error) => {
                                    return Some((
                                        Err(error),
                                        (snapshot, sync, known, rounds, last, last_lookup),
                                    ));
                                }
                            }
                        }
                    }
                    let peers = peer_states(&known);
                    if last.as_ref() != Some(&peers) {
                        last = Some(peers.clone());
                        progress.peers = Some(peers);
                    }
                    if let Some(stamp) = stamp
                        && stamp.valid()
                    {
                        let idle = stamp.idle
                            && known.iter().all(|generation| generation.outcome.is_some());
                        // A previous notification may have been discarded after
                        // a generation change, even if the state is the same.
                        let key = (stamp.revision, idle);
                        if last_lookup != Some(key) {
                            last_lookup = Some(key);
                            progress.lookup = Some(if idle {
                                LookupProgress::Settled {
                                    stamp,
                                    peers: settled_peers(&known),
                                }
                            } else {
                                LookupProgress::Searching(stamp)
                            });
                        }
                    }
                    if progress.peers.is_some() || progress.lookup.is_some() {
                        return Some((
                            Ok(progress),
                            (snapshot, sync, known, rounds, last, last_lookup),
                        ));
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
