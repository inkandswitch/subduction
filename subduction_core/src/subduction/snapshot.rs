//! Read one coherent local tree. A watch accepts the read and clears covered
//! changes atomically; a finite fetch only validates and returns the data.
use crate::{
    spawn::yield_once,
    storage::{fetcher::Fetcher, state::Watch, traits::Storage},
    watch::{LoadError, StoredItem},
};
use alloc::{string::ToString, sync::Arc, vec::Vec};
use future_form::FutureForm;
use nonempty::NonEmpty;
use sedimentree_core::{blob::Blob, collections::Map, crypto::digest::Digest};

pub(super) async fn items<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
    watch: Option<&Watch>,
) -> Result<Vec<StoredItem>, LoadError> {
    loop {
        yield_once().await;
        let scan = fetcher
            .scan_records()
            .await
            .map_err(|e| LoadError::Operation(e.to_string()))?;
        let Some(records) = scan.accept(watch) else {
            continue;
        };
        let commits = records
            .commits
            .into_iter()
            .map(|v| StoredItem::Commit(Arc::new(v)));
        let fragments = records
            .fragments
            .into_iter()
            .map(|v| StoredItem::Fragment(Arc::new(v)));
        return Ok(commits.chain(fragments).collect());
    }
}

pub(super) async fn blobs<Async: FutureForm, Store: Storage<Async>>(
    fetcher: &Fetcher<Async, Store>,
) -> Result<Option<NonEmpty<Blob>>, LoadError> {
    let items = items(fetcher, None).await?;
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
