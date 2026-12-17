//! Bind a complete storage scan to the revision at which it started. Callers
//! must accept the snapshot or validate the read when populating the cache.

use super::{ReadAttempt, TreeCoordination, Watch, cache::CacheRead};
use crate::{minimized_tree_store::MinimizedTreeStore, storage::fetcher::Records};
use future_form::FutureForm;

#[must_use = "accept the snapshot or populate the store through this scan"]
pub(crate) struct Scan<T> {
    data: T,
    attempt: ReadAttempt,
}

impl<T> Scan<T> {
    pub(in crate::storage) async fn load<E>(
        tree: &TreeCoordination,
        read: impl Future<Output = Result<T, E>>,
    ) -> Result<Self, E> {
        let attempt = tree.prepare_read().await;
        let data = read.await?;
        Ok(Self { data, attempt })
    }

    /// Keep the final revision check under the store lock, after the caller
    /// has built the tree from the returned data.
    pub(crate) fn for_cache<Async: FutureForm, Trees: MinimizedTreeStore<Async>>(
        self,
        store: &Trees,
        seen: Option<Trees::Generation>,
    ) -> (T, CacheRead<'_, Async, Trees>) {
        (self.data, CacheRead::new(self.attempt, store, seen))
    }
}

impl Scan<Records> {
    /// A watch also clears the queued updates covered by this snapshot.
    /// An overlapping mutation makes either kind of reader retry.
    pub(crate) fn accept(self, watch: Option<&Watch>) -> Option<Records> {
        let current = match watch {
            Some(watch) => watch.finish_read(&self.attempt),
            None => self.attempt.is_current(),
        };
        current.then_some(self.data)
    }
}
