//! Runtime-independent time sources and cancellable waits.

use core::time::Duration;

use future_form::FutureForm;

use crate::timestamp::TimestampSeconds;

/// Read the wall and monotonic clocks and wait for elapsed time.
/// Use monotonic time for deadlines: wall time may jump.
pub trait Clock<F: FutureForm> {
    /// Elapsed time from a fixed, arbitrary origin shared by all calls.
    /// This must be cheap and must not call application code: it may be read
    /// while internal locks are held.
    fn monotonic() -> Duration;

    /// Current wall time, in seconds since the Unix epoch.
    fn wall_time() -> TimestampSeconds;

    /// Wait for an elapsed-time interval. Dropping the future cancels the wait.
    fn sleep(&self, duration: Duration) -> F::Future<'_, ()>;
}
