//! A complete storage scan. Keep the read attempt private so callers cannot
//! validate a snapshot or populate the cache without first observing the raw
//! inventory, before deduplicating heads or minimizing the history.

use alloc::vec::Vec;

use super::{Pending, ReadAttempt, TreeCoordination, TreeResidue, Watch, cache::CacheRead};
use crate::{minimized_tree_store::MinimizedTreeStore, storage::fetcher::Records};
use future_form::FutureForm;

pub(in crate::storage) trait Inventory {
    fn residue(&self) -> TreeResidue;

    /// What to deliver for the records not in `known`: the items, or where to
    /// load them. `None` when this inventory can't name them, and the watches
    /// rescan instead.
    fn added(&self, known: &TreeResidue) -> Option<Vec<Pending>> {
        let _ = known;
        None
    }
}

/// A bare residue (tests): it names no records, so a change it reveals makes
/// the watches rescan.
#[cfg(test)]
impl Inventory for TreeResidue {
    fn residue(&self) -> TreeResidue {
        self.clone()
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
