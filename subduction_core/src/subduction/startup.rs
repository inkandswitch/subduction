//! A shared lookup revision for live links, managed dial windows and initial Tokio connectors.
use alloc::sync::Arc;
use spin::Mutex;

#[derive(Debug, Default)]
struct State {
    revision: u64,
    initial_attempts: usize,
    dial_windows: usize,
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
                state.initial_attempts -= 1;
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
            state.initial_attempts += 1;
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
            idle: state.initial_attempts == 0 && state.dial_windows == 0 && !state.closed,
        }
    }

    /// Invalidate outstanding results before changing the link registry, while
    /// holding its lock. A loader taking a new snapshot must then take the
    /// same lock before it can use the revised registration set.
    pub(crate) fn connections_changing(&self) {
        self.change(|_| {});
    }

    pub(super) fn close(&self) {
        self.change(|state| {
            state.closed = true;
            state.initial_attempts = 0;
            state.dial_windows = 0;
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

#[derive(Debug)]
struct SettlementGuard(Arc<Startup>);

impl Drop for SettlementGuard {
    fn drop(&mut self) {
        self.0.change(|state| {
            if !state.closed {
                state.dial_windows -= 1;
            }
        });
    }
}

/// Holds lookup settlement until release or an absolute monotonic deadline.
#[derive(Debug, Default)]
pub(super) struct SettlementWindow {
    held: Mutex<Option<(core::time::Duration, SettlementGuard)>>,
    changed: event_listener::Event,
}

impl SettlementWindow {
    pub(super) fn hold_until(&self, startup: &Arc<Startup>, deadline: core::time::Duration) {
        *self.held.lock() = startup.hold().map(|guard| (deadline, guard));
        self.changed.notify(usize::MAX);
    }

    pub(super) fn release(&self) -> bool {
        let released = self.held.lock().take().is_some();
        if released {
            self.changed.notify(usize::MAX);
        }
        released
    }

    pub(super) fn is_held(&self) -> bool {
        self.held.lock().is_some()
    }

    /// Independent of attempt progress. Only rearm the timer when the guard
    /// changes, not on status updates or retries within the same window.
    pub(super) async fn expire<F: future_form::FutureForm, C: crate::clock::Clock<F>>(
        &self,
        clock: &C,
        on_expire: impl Fn(),
    ) {
        loop {
            let changed = self.changed.listen();
            let at = self.held.lock().as_ref().map(|(at, _)| *at);
            let Some(at) = at else {
                changed.await;
                continue;
            };
            let remaining = at.saturating_sub(C::monotonic());
            if remaining.is_zero() {
                let mut held = self.held.lock();
                if held.as_ref().is_some_and(|(deadline, _)| *deadline == at) {
                    held.take();
                    drop(held);
                    on_expire();
                }
            } else {
                futures::future::select(
                    core::pin::pin!(clock.sleep(remaining)),
                    core::pin::pin!(changed),
                )
                .await;
            }
        }
    }
}

impl Startup {
    pub(super) fn pending(&self) -> usize {
        self.state.lock().dial_windows
    }

    fn hold(self: &Arc<Self>) -> Option<SettlementGuard> {
        {
            let mut state = self.state.lock();
            if state.closed {
                return None;
            }
            state.dial_windows += 1;
            state.revision = state.revision.wrapping_add(1);
        }
        self.changed.notify(usize::MAX);
        Some(SettlementGuard(self.clone()))
    }
}
