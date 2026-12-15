//! Bounded, coalescing publication work. Only record identities are queued;
//! workers read the accepted records from storage when dispatching pushes.

use alloc::{
    collections::{BTreeMap, BTreeSet},
    vec::Vec,
};
use futures::future::{AbortHandle, AbortRegistration};
use sedimentree_core::{id::SedimentreeId, loose_commit::id::CommitId};

const MAX_TREES: usize = 256;
const MAX_KEYS: usize = 256;
pub(super) const CONCURRENT_TREES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Record {
    Commit(CommitId),
    Fragment(CommitId),
}

#[derive(Debug)]
pub(super) enum Records {
    Keys(BTreeSet<Record>),
    WholeTree,
}

impl Records {
    pub(super) fn new(keys: impl IntoIterator<Item = Record>) -> Option<Self> {
        let mut unique = BTreeSet::new();
        for key in keys {
            unique.insert(key);
            if unique.len() > MAX_KEYS {
                return Some(Self::WholeTree);
            }
        }
        let keys = unique;
        if keys.is_empty() {
            None
        } else {
            Some(Self::Keys(keys))
        }
    }

    fn merge(&mut self, newer: Self) {
        match (&mut *self, newer) {
            (Self::Keys(old), Self::Keys(new)) => {
                old.extend(new);
                if old.len() > MAX_KEYS {
                    *self = Self::WholeTree;
                }
            }
            _ => *self = Self::WholeTree,
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Forwarding {
    state: spin::Mutex<State>,
    pub(super) wake: event_listener::Event,
}

#[derive(Debug, Default)]
struct State {
    trees: BTreeMap<SedimentreeId, Slot>,
    next: u64,
    connections: u64,
    started: bool,
    closed: bool,
}

#[derive(Debug)]
struct Slot {
    sequence: u64,
    records: Option<Records>,
    reconsider: bool,
    ready: bool,
    in_flight: Option<AbortHandle>,
}

pub(super) struct Work {
    pub(super) id: SedimentreeId,
    sequence: u64,
    connections: u64,
    pub(super) records: Option<Records>,
    pub(super) reconsider: bool,
    pub(super) abort: AbortRegistration,
}

impl Forwarding {
    /// Returns whether the caller needs to start the node's one worker.
    pub(super) fn schedule(&self, id: SedimentreeId, records: Option<Records>) -> bool {
        let mut state = self.state.lock();
        if state.closed {
            return false;
        }
        if !state.trees.contains_key(&id) && state.trees.len() >= MAX_TREES {
            // Prefer dropping dormant interests over queued work. Work never
            // delays a local write, even when all egress is backpressured.
            let evict = state
                .trees
                .iter()
                .filter(|(_, slot)| slot.in_flight.is_none())
                .min_by_key(|(_, slot)| (slot.ready, slot.sequence))
                .map(|(tree, _)| *tree);
            if let Some(tree) = evict {
                state.trees.remove(&tree);
                tracing::warn!(?tree, "evicting pending forwarding work");
            } else {
                tracing::warn!(tree = ?id, "forwarding queue is full");
                return false;
            }
        }
        state.next = state.next.wrapping_add(1);
        let sequence = state.next;
        let slot = state.trees.entry(id).or_insert(Slot {
            sequence,
            records: None,
            reconsider: false,
            ready: true,
            in_flight: None,
        });
        if let Some(records) = records {
            if let Some(pending) = &mut slot.records {
                pending.merge(records);
            } else {
                slot.records = Some(records);
            }
        } else {
            slot.reconsider = true;
        }
        slot.ready = true;
        let start = !core::mem::replace(&mut state.started, true);
        drop(state);
        self.wake.notify(1);
        start
    }

    pub(super) fn take(&self) -> Vec<Work> {
        let mut state = self.state.lock();
        let mut ready: Vec<_> = state
            .trees
            .iter()
            .filter(|(_, slot)| slot.ready && slot.in_flight.is_none())
            .map(|(id, slot)| (slot.sequence, *id))
            .collect();
        ready.sort_unstable();
        let connections = state.connections;
        ready
            .into_iter()
            .take(CONCURRENT_TREES)
            .filter_map(|(sequence, id)| {
                let slot = state.trees.get_mut(&id)?;
                let (handle, abort) = AbortHandle::new_pair();
                slot.ready = false;
                slot.in_flight = Some(handle);
                Some(Work {
                    id,
                    sequence,
                    connections,
                    records: slot.records.take(),
                    reconsider: core::mem::take(&mut slot.reconsider),
                    abort,
                })
            })
            .collect()
    }

    pub(super) fn finish(&self, id: SedimentreeId, sequence: u64, connections: u64, retry: bool) {
        let mut state = self.state.lock();
        let connection_changed = connections != state.connections;
        state.next = state.next.wrapping_add(1);
        let next = state.next;
        let Some(slot) = state
            .trees
            .get_mut(&id)
            .filter(|slot| slot.sequence == sequence)
        else {
            return;
        };
        slot.in_flight = None;
        slot.sequence = next;
        if retry {
            slot.records = Some(Records::WholeTree);
            slot.ready |= connection_changed;
        }
        if !slot.ready && slot.records.is_none() {
            state.trees.remove(&id);
        }
    }

    pub(super) fn connected(&self) {
        let mut state = self.state.lock();
        state.connections = state.connections.wrapping_add(1);
        for slot in state.trees.values_mut() {
            slot.ready |= slot.records.is_some();
        }
        drop(state);
        self.wake.notify(1);
    }

    pub(super) fn remove(&self, id: SedimentreeId) {
        let removed = self.state.lock().trees.remove(&id);
        if let Some(handle) = removed.and_then(|slot| slot.in_flight) {
            handle.abort();
        }
    }

    pub(super) fn closed(&self) -> bool {
        self.state.lock().closed
    }

    pub(super) fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        let trees = core::mem::take(&mut state.trees);
        drop(state);
        for handle in trees.into_values().filter_map(|slot| slot.in_flight) {
            handle.abort();
        }
        self.wake.notify(1);
    }
}

impl Work {
    pub(super) const fn keys(&self) -> (u64, u64) {
        (self.sequence, self.connections)
    }
}
