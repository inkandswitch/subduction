//! Reconnection policy and observable logical connections.
use crate::{Error, ErrorKind};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use subduction_core::{connection::backoff::exponential_delay, peer::id::PeerId};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/// Bounded retry scheduling. Disabled unless passed to `Connect::reconnect`.
#[derive(Debug, Clone, Copy)]
pub struct ReconnectPolicy {
    /// Initial backoff, before jitter.
    pub initial_delay: Duration,
    /// Maximum backoff, including jitter.
    pub max_delay: Duration,
    /// Maximum consecutive replacement attempts.
    pub max_attempts: u32,
    /// Maximum elapsed time in an outage, including attempts and cleanup.
    /// If cleanup cannot finish within this budget, its failure shuts down the
    /// node, just like exceeding the node's individual cleanup timeout.
    pub max_elapsed: Duration,
    /// A connection must remain healthy this long to reset retry history.
    pub healthy_after: Duration,
}
impl ReconnectPolicy {
    /// Exponential backoff with full jitter, capped at 30 seconds and 20 retries.
    #[must_use]
    pub const fn exponential_backoff() -> Self {
        Self {
            initial_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(30),
            max_attempts: 20,
            max_elapsed: Duration::from_secs(300),
            healthy_after: Duration::from_secs(30),
        }
    }
    /// The delay before retry `failures`, scaled by `jitter`, a uniform
    /// sample the node draws from its entropy.
    pub(crate) fn delay(&self, failures: u32, jitter: u32) -> Duration {
        let jitter = f64::from(jitter) / f64::from(u32::MAX);
        exponential_delay(self.initial_delay, self.max_delay, failures, jitter)
    }
}

/// Current logical connection state, independent of physical transport type.
#[derive(Debug, Clone)]
pub enum ConnectionStatus {
    /// Establishing a fresh physical connection.
    Connecting {
        /// Attempt generation.
        generation: u64,
    },
    /// Authenticated and registered, not necessarily caught up.
    Connected {
        /// Verified peer identity.
        peer: PeerId,
        /// Attempt generation.
        generation: u64,
    },
    /// Releasing one failed attempt before a retry or terminal outcome.
    CleaningUp {
        /// Physical attempt generation.
        generation: u64,
        /// Failure which caused cleanup.
        error: Error,
    },
    /// Waiting before a replacement attempt.
    Backoff {
        /// Next attempt generation.
        generation: u64,
        /// Last failure.
        error: Error,
        /// Scheduled delay.
        delay: Duration,
    },
    /// Explicit close or terminal cleanup in progress.
    Closing,
    /// Retained terminal outcome.
    Closed(Result<(), Error>),
}

pub(crate) struct Logical {
    pub(crate) id: u64,
    pub(crate) cancel: CancellationToken,
    pub(crate) peer: Mutex<Option<PeerId>>,
    pub(crate) status: watch::Sender<ConnectionStatus>,
}
impl std::fmt::Debug for Logical {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Logical")
            .field("id", &self.id)
            .field("status", &*self.status.borrow())
            .finish_non_exhaustive()
    }
}

/// Stable logical connection. Clones are observers/controllers, not owners.
/// Dropping a handle does not stop retries; `close` does.
#[derive(Debug, Clone)]
pub struct ConnectionHandle(pub(crate) Arc<Logical>);
impl ConnectionHandle {
    /// ID within this node; unchanged across attempts.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.0.id
    }
    /// Last bound peer, including while waiting to reconnect.
    pub fn peer_id(&self) -> Option<PeerId> {
        *self
            .0
            .peer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Current state. The terminal outcome is retained.
    #[must_use]
    pub fn status(&self) -> ConnectionStatus {
        self.0.status.borrow().clone()
    }
    /// Watch state changes; slow consumers see the latest state rather than an event log.
    #[must_use]
    pub fn watch(&self) -> watch::Receiver<ConnectionStatus> {
        self.0.status.subscribe()
    }
    /// Disable retries and request connection-scoped cleanup.
    pub fn shutdown(&self) {
        self.0.cancel.cancel();
    }
    /// Wait for terminal cleanup without initiating it.
    ///
    /// # Errors
    /// Returns the retained terminal connection or cleanup failure.
    pub async fn closed(&self) -> Result<(), Error> {
        let mut receiver = self.watch();
        loop {
            if let ConnectionStatus::Closed(outcome) = receiver.borrow_and_update().clone() {
                return outcome;
            }
            if receiver.changed().await.is_err() {
                return Err(Error::new(
                    ErrorKind::Background,
                    "connection supervisor disappeared",
                ));
            }
        }
    }
    /// Disable retries and await cleanup. Cancelling this wait does not cancel cleanup.
    ///
    /// # Errors
    /// Returns the retained terminal connection or cleanup failure.
    pub async fn close(&self) -> Result<(), Error> {
        self.shutdown();
        self.closed().await
    }
}
