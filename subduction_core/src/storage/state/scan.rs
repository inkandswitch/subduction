//! A complete storage scan. Keep the read attempt private so callers cannot
//! validate a snapshot or populate the cache without first observing the raw
//! inventory, before deduplicating heads or minimizing the history.

use alloc::vec::Vec;

#[cfg(test)]
use super::TreeResidue;
use super::{Pending, ReadAttempt, RecordDigest, TreeCoordination, Watch, cache::CacheRead};
use crate::{minimized_tree_store::MinimizedTreeStore, storage::fetcher::Records};
use future_form::FutureForm;

pub(in crate::storage) trait Inventory {
    /// Each record's digest, in the order [`pending`](Self::pending) indexes
    /// them. Hashed once per scan, before the tree lock is taken.
    fn digests(&self) -> Vec<RecordDigest>;

    /// What a watch needs to deliver record `index`: the item, or where to
    /// load it. `None` when this inventory can't name its records, and the
    /// watches rescan instead.
    fn pending(&self, index: usize, digest: RecordDigest) -> Option<Pending> {
        let _ = (index, digest);
        None
    }
}

/// A bare residue (tests): it names no records, so a change it reveals makes
/// the watches rescan.
#[cfg(test)]
impl Inventory for TreeResidue {
    fn digests(&self) -> Vec<RecordDigest> {
        self.iter().copied().collect()
    }
}

#[must_use = "accept the snapshot or populate the store through this scan"]
pub(crate) struct Scan<T> {
    data: T,
    attempt: ReadAttempt,
}

impl<T> Scan<T> {
    pub(in crate::storage) async fn load<E>(
        tree: &TreeCoordination,
        read: impl Future<Output = Result<T, E>>,
    ) -> Result<Self, E>
    where
        T: Inventory,
    {
        let attempt = tree.prepare_read().await;
        Ok(Self::observed(attempt, read.await?))
    }

    /// Read immediately: never waits for pending writes and certifies no
    /// snapshot. Still observe the inventory when no write is pending, the
    /// only case in which the read can be tracked.
    pub(in crate::storage) async fn read_immediately<E>(
        tree: &TreeCoordination,
        read: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E>
    where
        T: Inventory,
    {
        let Some(attempt) = tree.try_read() else {
            return read.await;
        };
        Ok(Self::observed(attempt, read.await?).data)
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

    fn observed(mut attempt: ReadAttempt, data: T) -> Self
    where
        T: Inventory,
    {
        attempt.observe(&data);
        Self { data, attempt }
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
