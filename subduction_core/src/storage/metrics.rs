//! A storage wrapper that records metrics for all operations.
//!
//! This module is only available when the `metrics` feature is enabled.

use core::future::Future;
use std::time::Instant;

use alloc::vec::Vec;

use future_form::{FutureForm, Local, Sendable, future_form};
use sedimentree_core::{
    collections::Set,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_crypto::verified_meta::VerifiedMeta;

use crate::{
    metrics,
    storage::traits::{RecordHeaders, Records, Storage},
};

/// A storage wrapper that records metrics for all operations.
///
/// This wrapper delegates all storage operations to an inner storage implementation
/// while recording metrics for each operation.
#[derive(Debug, Clone)]
pub struct MetricsStorage<Store> {
    inner: Store,
}

/// Operations slower than this are logged with their tree id, so slow-storage
/// incidents can name the offending tree (the histogram can't carry it:
/// per-tree labels are unbounded cardinality).
const SLOW_OP_THRESHOLD_SECS: f64 = 1.0;

/// Record a storage operation's duration, and an error counter if it failed.
///
/// `tree` is `None` only for tree-independent operations; `items` is the
/// result's item count where the operation has one.
#[inline]
fn observe<T, E>(
    operation: &'static str,
    tree: Option<SedimentreeId>,
    items: Option<usize>,
    start: Instant,
    result: &Result<T, E>,
) {
    let elapsed_secs = start.elapsed().as_secs_f64();
    metrics::storage_operation_duration(operation, elapsed_secs);
    if result.is_err() {
        metrics::storage_operation_error(operation);
    }
    if elapsed_secs > SLOW_OP_THRESHOLD_SECS {
        tracing::warn!(
            operation,
            tree = ?tree,
            items,
            elapsed_secs,
            ok = result.is_ok(),
            "slow storage operation"
        );
    }
}

impl<Store> MetricsStorage<Store> {
    /// Create a new `MetricsStorage` wrapper around the given storage.
    #[must_use]
    pub const fn new(inner: Store) -> Self {
        Self { inner }
    }

    /// Get a reference to the inner storage.
    #[must_use]
    pub const fn inner(&self) -> &Store {
        &self.inner
    }

    /// Get a mutable reference to the inner storage.
    #[must_use]
    pub const fn inner_mut(&mut self) -> &mut Store {
        &mut self.inner
    }

    /// Unwrap this wrapper and return the inner storage.
    #[must_use]
    pub fn into_inner(self) -> Store {
        self.inner
    }
}

/// Trait for refreshing cheap storage gauges.
pub trait RefreshMetrics {
    /// The error type for storage operations.
    type Error;

    /// Refresh the cheap storage gauges from current state.
    ///
    /// Only the sedimentree-count gauge is refreshed here, sourced from
    /// `load_all_sedimentree_ids`. Its cost is backend-dependent: the FS backend
    /// returns a clone of its in-memory id cache (O(1)), while the redb backend
    /// scans the `trees` B+tree (O(trees) — ~20 ms at 190k trees, measured).
    /// Neither reads per-tree contents.
    ///
    /// Commit and fragment volume are tracked as cumulative write/delete
    /// counters maintained incrementally on each operation (see the `Storage`
    /// impl below), so this method never walks per-tree contents.
    ///
    /// Returns the current sedimentree count (also published to the gauge) so
    /// callers can log it — e.g. the boot-time tree count.
    fn refresh_metrics(&self) -> impl Future<Output = Result<usize, Self::Error>> + Send;
}

impl<Store: Storage<Sendable> + Send + Sync> RefreshMetrics for MetricsStorage<Store> {
    type Error = Store::Error;

    async fn refresh_metrics(&self) -> Result<usize, Self::Error> {
        // FS backend: a clone of its in-memory id cache (O(1)). redb backend:
        // an O(trees) `trees` B+tree scan (~20 ms at 190k trees).
        let sedimentree_count = Storage::<Sendable>::load_all_sedimentree_ids(&self.inner)
            .await?
            .len();
        metrics::set_storage_sedimentrees(sedimentree_count);

        tracing::trace!(sedimentrees = sedimentree_count, "refreshed storage gauges");
        Ok(sedimentree_count)
    }
}

#[future_form(Sendable where Store: Storage<Sendable> + Send + Sync, Local where Store: Storage<Local>)]
impl<Async: FutureForm, Store> Storage<Async> for MetricsStorage<Store> {
    type Error = Store::Error;

    fn save_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Async::Future<'_, Result<usize, Self::Error>> {
        Async::from_future(async move {
            let n_commits = commits.len();
            let n_fragments = fragments.len();
            let start = Instant::now();
            let result = self
                .inner
                .save_records(sedimentree_id, commits, fragments)
                .await;
            observe(
                "save_records",
                Some(sedimentree_id),
                Some(n_commits.saturating_add(n_fragments)),
                start,
                &result,
            );
            if result.is_ok() {
                metrics::storage_commits_written(n_commits as u64);
                metrics::storage_fragments_written(n_fragments as u64);
            }
            result
        })
    }

    fn load_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<Records, Self::Error>> {
        Async::from_future(async move {
            let start = Instant::now();
            let result = self
                .inner
                .load_records(sedimentree_id, commits, fragments)
                .await;
            observe(
                "load_records",
                Some(sedimentree_id),
                result.as_ref().ok().map(Records::len),
                start,
                &result,
            );
            result
        })
    }

    fn load_all_records(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<Records, Self::Error>> {
        Async::from_future(async move {
            let start = Instant::now();
            let result = self.inner.load_all_records(sedimentree_id).await;
            observe(
                "load_all_records",
                Some(sedimentree_id),
                result.as_ref().ok().map(Records::len),
                start,
                &result,
            );
            result
        })
    }

    fn load_all_record_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<RecordHeaders, Self::Error>> {
        Async::from_future(async move {
            let start = Instant::now();
            let result = self.inner.load_all_record_headers(sedimentree_id).await;
            observe(
                "load_all_record_headers",
                Some(sedimentree_id),
                result.as_ref().ok().map(RecordHeaders::len),
                start,
                &result,
            );
            result
        })
    }

    fn delete_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<(), Self::Error>> {
        Async::from_future(async move {
            let n_commits = commits.len();
            let n_fragments = fragments.len();
            let start = Instant::now();
            let result = self
                .inner
                .delete_records(sedimentree_id, commits, fragments)
                .await;
            observe(
                "delete_records",
                Some(sedimentree_id),
                Some(n_commits.saturating_add(n_fragments)),
                start,
                &result,
            );
            if result.is_ok() {
                metrics::storage_commits_deleted(n_commits as u64);
                metrics::storage_fragments_deleted(n_fragments as u64);
            }
            result
        })
    }

    fn delete_sedimentree(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::Error>> {
        Async::from_future(async move {
            let start = Instant::now();
            let result = self.inner.delete_sedimentree(sedimentree_id).await;
            observe(
                "delete_sedimentree",
                Some(sedimentree_id),
                None,
                start,
                &result,
            );
            result
        })
    }

    fn load_all_sedimentree_ids(
        &self,
    ) -> Async::Future<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Async::from_future(async move {
            let start = Instant::now();
            let result = self.inner.load_all_sedimentree_ids().await;
            observe(
                "load_all_sedimentree_ids",
                None,
                result.as_ref().ok().map(Set::len),
                start,
                &result,
            );
            result
        })
    }

    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<bool, Self::Error>> {
        Async::from_future(async move {
            let start = Instant::now();
            let result = self.inner.contains_sedimentree_id(sedimentree_id).await;
            observe(
                "contains_sedimentree_id",
                Some(sedimentree_id),
                None,
                start,
                &result,
            );
            result
        })
    }
}
