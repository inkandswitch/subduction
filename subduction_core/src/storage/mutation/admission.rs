//! Node-owned mutation admission and point-in-time persistence barriers.
//!
//! A tree's acknowledgments have one ordered lane. Ordinary writes can save
//! concurrently; a deletion starts after earlier persistence and blocks later
//! persistence on its tree. Barriers retain handles, not data or error history.

use alloc::{string::String, sync::Arc, vec::Vec};
use sedimentree_core::{collections::Map, id::SedimentreeId};
use spin::Mutex;

/// A failure in a persistence operation captured by a mutation barrier.
#[derive(Debug, thiserror::Error)]
#[error("persistence for {tree:?} failed: {message}")]
pub struct PersistenceFailure {
    /// The tree whose storage operation failed.
    pub tree: SedimentreeId,
    /// A diagnostic from the storage backend or the mutation driver.
    pub message: String,
}

/// A snapshot of already-admitted mutations. Future admissions cannot extend it.
#[derive(Debug)]
#[must_use = "wait on the barrier to observe captured persistence"]
pub struct MutationBarrier(Vec<(SedimentreeId, Arc<Completion>)>);

impl MutationBarrier {
    /// Wait for every captured mutation, returning its persistence failures.
    pub async fn wait(self) -> Vec<PersistenceFailure> {
        let mut failures = Vec::new();
        for (tree, completion) in self.0 {
            completion.wait().await;
            if let Some(message) = completion.error.lock().clone() {
                failures.push(PersistenceFailure { tree, message });
            }
        }
        failures
    }
}

#[derive(Debug)]
struct Completion {
    done: async_channel::Sender<()>,
    waiting: async_channel::Receiver<()>,
    error: Mutex<Option<String>>,
    exclusive: bool,
}

impl Completion {
    fn new(exclusive: bool) -> Self {
        let (done, waiting) = async_channel::bounded(1);
        Self {
            done,
            waiting,
            error: Mutex::default(),
            exclusive,
        }
    }

    async fn wait(&self) {
        let _ = self.waiting.recv().await;
    }
}

#[derive(Debug, Default)]
pub(crate) struct Admission {
    inner: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    closed: bool,
    interrupted: bool,
    pending: Map<SedimentreeId, Vec<Arc<Completion>>>,
}

impl Admission {
    pub(crate) fn close(&self) {
        self.inner.lock().closed = true;
    }

    pub(crate) fn barrier(&self, ids: Option<&[SedimentreeId]>) -> MutationBarrier {
        let state = self.inner.lock();
        MutationBarrier(
            state
                .pending
                .iter()
                .filter(|(id, _)| ids.is_none_or(|ids| ids.contains(id)))
                .flat_map(|(id, operations)| operations.iter().map(|op| (*id, op.clone())))
                .collect(),
        )
    }

    pub(crate) fn admit<T>(
        self: &Arc<Self>,
        id: SedimentreeId,
        exclusive: bool,
        track: impl FnOnce() -> Option<T>,
    ) -> Option<(Admitted, T)> {
        let mut state = self.inner.lock();
        if state.closed {
            return None;
        }
        let tracked = track()?;
        let operations = state.pending.entry(id).or_default();
        let predecessor = operations.last().cloned();
        let start_after = if exclusive {
            predecessor.clone()
        } else {
            operations.iter().rev().find(|op| op.exclusive).cloned()
        };
        let completion = Arc::new(Completion::new(exclusive));
        operations.push(completion.clone());
        Some((
            Admitted {
                admission: self.clone(),
                id,
                predecessor,
                start_after,
                completion,
                settled: false,
            },
            tracked,
        ))
    }
}

pub(crate) struct Admitted {
    admission: Arc<Admission>,
    id: SedimentreeId,
    predecessor: Option<Arc<Completion>>,
    start_after: Option<Arc<Completion>>,
    completion: Arc<Completion>,
    settled: bool,
}

impl Admitted {
    pub(crate) async fn turn(&mut self) -> bool {
        if let Some(start_after) = self.start_after.take() {
            start_after.wait().await;
        }
        !self.admission.inner.lock().interrupted
    }

    pub(crate) async fn wait_to_acknowledge(&mut self) {
        if let Some(predecessor) = self.predecessor.take() {
            predecessor.wait().await;
        }
    }

    pub(crate) fn settle(&mut self, error: Option<String>) {
        if self.settled {
            return;
        }
        self.settled = true;
        *self.completion.error.lock() = error;
        {
            let mut state = self.admission.inner.lock();
            if let Some(operations) = state.pending.get_mut(&self.id) {
                operations.retain(|operation| !Arc::ptr_eq(operation, &self.completion));
                if operations.is_empty() {
                    state.pending.remove(&self.id);
                }
            }
        }
        self.completion.done.close();
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        if !self.settled {
            // A dropped task invalidates storage coordination. Reject new work
            // before releasing queued tasks and barriers.
            {
                let mut state = self.admission.inner.lock();
                state.closed = true;
                state.interrupted = true;
            }
            self.settle(Some("storage mutation interrupted".into()));
        }
    }
}
