//! Expected first connection attempts and a validity stamp for lookup results.
use alloc::sync::Arc;
use spin::Mutex;

#[derive(Debug, Default)]
struct State {
    revision: u64,
    pending: usize,
    closed: bool,
}

#[derive(Debug, Default)]
pub(crate) struct Startup {
    state: Mutex<State>,
    pub(super) changed: Arc<event_listener::Event>,
}

/// A host-declared first connection attempt. Finish or drop it after the
/// authenticated connection is registered, or after failure or cancellation.
/// Retries should not register another first attempt.
#[derive(Debug)]
#[must_use = "retain this handle until the first connection attempt settles"]
pub struct FirstConnectionAttempt(Arc<Startup>);

impl FirstConnectionAttempt {
    /// Settle this attempt, including an attempt that failed or was cancelled.
    pub fn finish(self) {}
}

impl Drop for FirstConnectionAttempt {
    fn drop(&mut self) {
        self.0.change(|state| {
            if !state.closed {
                state.pending -= 1;
            }
        });
    }
}

/// A result from this connection/startup revision can certify a settled lookup
/// only while the revision is still current at the point of delivery.
#[derive(Debug, Clone)]
pub(crate) struct Stamp {
    startup: Arc<Startup>,
    pub(super) revision: u64,
    pub(super) idle: bool,
}
impl Stamp {
    pub(crate) fn valid(&self) -> bool {
        let state = self.startup.state.lock();
        !state.closed && state.revision == self.revision
    }
}

impl Startup {
    pub(super) fn begin(self: &Arc<Self>) -> Option<FirstConnectionAttempt> {
        {
            let mut state = self.state.lock();
            if state.closed {
                return None;
            }
            state.pending += 1;
            state.revision = state.revision.wrapping_add(1);
        }
        self.changed.notify(usize::MAX);
        Some(FirstConnectionAttempt(self.clone()))
    }

    pub(crate) fn stamp(self: &Arc<Self>) -> Stamp {
        let state = self.state.lock();
        Stamp {
            startup: self.clone(),
            revision: state.revision,
            idle: state.pending == 0 && !state.closed,
        }
    }

    /// Invalidate outstanding results before changing the mux map, while
    /// holding its lock. A loader taking a new snapshot must then take the
    /// same lock before it can use the revised registration set.
    pub(crate) fn connections_changing(&self) {
        self.change(|_| {});
    }

    pub(super) fn close(&self) {
        self.change(|state| {
            state.closed = true;
            state.pending = 0;
        });
    }

    fn change(&self, update: impl FnOnce(&mut State)) {
        {
            let mut state = self.state.lock();
            update(&mut state);
            state.revision = state.revision.wrapping_add(1);
        }
        self.changed.notify(usize::MAX);
    }
}
