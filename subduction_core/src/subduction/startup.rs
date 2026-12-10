//! Track pending dial settlement windows.
use alloc::sync::Arc;
use spin::Mutex;

#[derive(Debug, Default)]
struct State {
    pending: usize,
    closed: bool,
}

#[derive(Debug, Default)]
pub(crate) struct Startup {
    state: Mutex<State>,
}

#[derive(Debug)]
struct SettlementGuard(Arc<Startup>);

impl Drop for SettlementGuard {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        if !state.closed {
            state.pending -= 1;
        }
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
        self.state.lock().pending
    }

    fn hold(self: &Arc<Self>) -> Option<SettlementGuard> {
        let mut state = self.state.lock();
        if state.closed {
            return None;
        }
        state.pending += 1;
        Some(SettlementGuard(self.clone()))
    }

    pub(super) fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        state.pending = 0;
    }
}
