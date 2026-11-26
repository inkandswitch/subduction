//! Read one coherent local tree. A watch accepts the read and clears covered
//! changes atomically; a finite fetch only validates and returns the data.
use crate::{
    spawn::yield_once,
    storage::{fetcher::Fetcher, state::ReadAttempt, traits::Storage},
    watch::{LoadError, StoredItem},
};
use alloc::{string::ToString, sync::Arc, vec::Vec};
use future_form::FutureForm;
use nonempty::NonEmpty;
use sedimentree_core::{blob::Blob, collections::Map, crypto::digest::Digest};

pub(super) async fn items<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
    accept: impl Fn(&ReadAttempt) -> bool,
) -> Result<Vec<StoredItem>, LoadError> {
    loop {
        yield_once().await;
        let attempt = fetcher.coordination().prepare_read().await;
        let mut items: Vec<StoredItem> = fetcher
            .load_loose_commits()
            .await
            .map_err(|e| LoadError::Operation(e.to_string()))?
            .into_iter()
            .map(|item| StoredItem::Commit(Arc::new(item)))
            .collect();
        items.extend(
            fetcher
                .load_fragments()
                .await
                .map_err(|e| LoadError::Operation(e.to_string()))?
                .into_iter()
                .map(|item| StoredItem::Fragment(Arc::new(item))),
        );
        // An overlapping mutation makes the scan retry, never certify a gap.
        if !accept(&attempt) {
            continue;
        }
        return Ok(items);
    }
}

pub(super) async fn blobs<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
) -> Result<Option<NonEmpty<Blob>>, LoadError> {
    let items = items(fetcher, ReadAttempt::is_current).await?;
    let mut blobs = Map::new();
    for item in items {
        yield_once().await;
        // Distinct metadata may have the same head or even identical blob bytes.
        let (key, blob) = match item {
            StoredItem::Commit(v) => (
                (0_u8, Digest::hash(v.payload()).into_bytes()),
                v.blob().clone(),
            ),
            StoredItem::Fragment(v) => (
                (1_u8, Digest::hash(v.payload()).into_bytes()),
                v.blob().clone(),
            ),
        };
        blobs.insert(key, blob);
    }
    Ok(NonEmpty::from_vec(blobs.into_values().collect()))
}
