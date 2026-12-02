//! `impl Storage<Async> for RedbStorage` for both [`Sendable`] and [`Local`]
//! future forms.
//!
//! The implementation is written once, generic over the [`FutureForm`], and
//! the [`future_form`] macro expands it into the two concrete impls — so the
//! `Local` form is the same code, not a hand-written delegation. Every method
//! runs its blocking redb/file work inside
//! [`RedbStorage::with_db`](crate::RedbStorage) on the blocking pool.
//!
//! Transaction boundaries:
//!
//! ```text
//! save_records (1 record)   → group-commit writer (coalesced, one fsync per drain)
//! save_records (0 or ≥ 2)   → one write txn: TREES + COMMITS + FRAGMENTS
//! load_records              → one read txn, one range scan per requested id
//! load_all_records          → one read txn, one range scan per table
//! load_all_record_headers   → one read txn, metadata-only scan per table
//! delete_records            → one write txn
//! delete_sedimentree        → one write txn (records + registration)
//! ```

use std::sync::Arc;

use future_form::{FutureForm, Local, Sendable, future_form};
use redb::{ReadableDatabase, ReadableTable};
use sedimentree_core::{
    collections::Set,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::storage::traits::{RecordHeaders, Records, Storage};
use subduction_crypto::verified_meta::VerifiedMeta;

use crate::{
    COMMITS, FRAGMENTS, RedbStorage, RedbStorageError, TREES,
    codec::DecodedCompound,
    insert::{
        PendingInsert, insert_compound, pending_commit, pending_fragment, stage_external_blobs_sync,
    },
    key::{item_range, tree_range},
    scan::{delete_range, resolve_items, scan_decoded, scan_payloads},
    writer::WriteKind,
};

#[future_form(Sendable, Local)]
impl<Async: FutureForm> Storage<Async> for RedbStorage {
    type Error = RedbStorageError;

    fn save_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Async::Future<'_, Result<usize, Self::Error>> {
        Async::from_future(async move {
            let num_commits = commits.len();
            let num_fragments = fragments.len();
            tracing::trace!(
                ?sedimentree_id,
                num_commits,
                num_fragments,
                "RedbStorage::save_records"
            );

            let mut pending_commits: Vec<PendingInsert> = commits
                .into_iter()
                .map(|v| pending_commit(sedimentree_id, v))
                .collect();
            let mut pending_fragments: Vec<PendingInsert> = fragments
                .into_iter()
                .map(|v| pending_fragment(sedimentree_id, v))
                .collect();

            // A lone record (the live-sync hot path) goes through the
            // group-commit writer, which coalesces it with concurrent saves
            // into one fsync'd transaction and registers the tree id in that
            // same transaction.
            let single = match (pending_commits.len(), pending_fragments.len()) {
                (1, 0) => pending_commits.pop().map(|p| (p, WriteKind::Commit)),
                (0, 1) => pending_fragments.pop().map(|p| (p, WriteKind::Fragment)),
                _ => None,
            };
            if let Some((insert, kind)) = single {
                self.enqueue_write(sedimentree_id, insert, kind).await?;
                return Ok(1);
            }

            // Empty saves and batches are one transaction, registration
            // included: all-or-nothing, with a single fsync at commit.
            // External blob files are staged durably *before* the write txn
            // opens, so their file I/O never holds the database-wide writer
            // slot; the commit then makes the references visible only after
            // the files exist.
            let threshold = self.inline_threshold;
            self.with_db(move |db, blobs_dir| {
                stage_external_blobs_sync(&pending_commits, blobs_dir, threshold)?;
                stage_external_blobs_sync(&pending_fragments, blobs_dir, threshold)?;

                let txn = db.begin_write()?;
                {
                    txn.open_table(TREES)?
                        .insert(sedimentree_id.as_bytes(), ())?;

                    let mut commits_table = txn.open_table(COMMITS)?;
                    for p in &pending_commits {
                        insert_compound(&mut commits_table, p, threshold)?;
                    }

                    let mut fragments_table = txn.open_table(FRAGMENTS)?;
                    for p in &pending_fragments {
                        insert_compound(&mut fragments_table, p, threshold)?;
                    }
                }
                txn.commit()?;
                Ok(())
            })
            .await?;

            Ok(num_commits + num_fragments)
        })
    }

    fn load_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<Records, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(
                ?sedimentree_id,
                num_commits = commits.len(),
                num_fragments = fragments.len(),
                "RedbStorage::load_records"
            );

            if commits.is_empty() && fragments.is_empty() {
                return Ok(Records::default());
            }

            // One read transaction (a consistent snapshot) for every lookup;
            // each id is a point range over its `tree ++ id` key prefix, which
            // returns every equivocating payload stored under that id.
            let (raw_commits, raw_fragments) = self
                .with_db(move |db, _blobs_dir| {
                    let txn = db.begin_read()?;
                    let raw_commits =
                        scan_ids(&txn.open_table(COMMITS)?, sedimentree_id, &commits)?;
                    let raw_fragments =
                        scan_ids(&txn.open_table(FRAGMENTS)?, sedimentree_id, &fragments)?;
                    Ok((raw_commits, raw_fragments))
                })
                .await?;

            resolve_records(&self.blobs_dir, raw_commits, raw_fragments).await
        })
    }

    fn load_all_records(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<Records, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "RedbStorage::load_all_records");

            // Scan hop (one read txn for both tables) → decode in async land →
            // parallel external blob reads.
            let (raw_commits, raw_fragments) = self
                .with_db(move |db, _blobs_dir| {
                    let (lo, hi) = tree_range(sedimentree_id);
                    let txn = db.begin_read()?;
                    let raw_commits = scan_decoded(&txn.open_table(COMMITS)?, &lo, &hi)?;
                    let raw_fragments = scan_decoded(&txn.open_table(FRAGMENTS)?, &lo, &hi)?;
                    Ok((raw_commits, raw_fragments))
                })
                .await?;

            resolve_records(&self.blobs_dir, raw_commits, raw_fragments).await
        })
    }

    fn load_all_record_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<RecordHeaders, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "RedbStorage::load_all_record_headers");
            // One blocking hop: B+tree range scans decoding payloads only — no
            // inline blob copies; external blobs only `stat`-ed, never read.
            self.with_db(move |db, blobs_dir| {
                let (lo, hi) = tree_range(sedimentree_id);
                let txn = db.begin_read()?;
                let commits = scan_payloads::<LooseCommit>(
                    &txn.open_table(COMMITS)?,
                    &lo,
                    &hi,
                    blobs_dir,
                    "loose commit",
                )?;
                let fragments = scan_payloads::<Fragment>(
                    &txn.open_table(FRAGMENTS)?,
                    &lo,
                    &hi,
                    blobs_dir,
                    "fragment",
                )?;
                Ok(RecordHeaders::new(commits, fragments))
            })
            .await
        })
    }

    fn delete_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> Async::Future<'_, Result<(), Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(
                ?sedimentree_id,
                num_commits = commits.len(),
                num_fragments = fragments.len(),
                "RedbStorage::delete_records"
            );

            if commits.is_empty() && fragments.is_empty() {
                return Ok(());
            }

            self.with_db(move |db, _blobs_dir| {
                let txn = db.begin_write()?;
                {
                    let mut commits_table = txn.open_table(COMMITS)?;
                    for id in &commits {
                        let (lo, hi) = item_range(sedimentree_id, *id);
                        delete_range(&mut commits_table, &lo, &hi)?;
                    }

                    let mut fragments_table = txn.open_table(FRAGMENTS)?;
                    for id in &fragments {
                        let (lo, hi) = item_range(sedimentree_id, *id);
                        delete_range(&mut fragments_table, &lo, &hi)?;
                    }
                }
                txn.commit()?;
                Ok(())
            })
            .await
        })
    }

    fn delete_sedimentree(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<(), Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "RedbStorage::delete_sedimentree");
            self.with_db(move |db, _blobs_dir| {
                let (lo, hi) = tree_range(sedimentree_id);
                let txn = db.begin_write()?;
                {
                    txn.open_table(TREES)?.remove(sedimentree_id.as_bytes())?;
                    delete_range(&mut txn.open_table(COMMITS)?, &lo, &hi)?;
                    delete_range(&mut txn.open_table(FRAGMENTS)?, &lo, &hi)?;
                }
                txn.commit()?;
                Ok(())
            })
            .await
        })
    }

    fn load_all_sedimentree_ids(
        &self,
    ) -> Async::Future<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!("RedbStorage::load_all_sedimentree_ids");
            self.with_db(|db, _blobs_dir| {
                let txn = db.begin_read()?;
                let table = txn.open_table(TREES)?;
                let mut ids = Set::new();
                for entry in table.iter()? {
                    let (key, _) = entry?;
                    ids.insert(SedimentreeId::new(*key.value()));
                }
                Ok(ids)
            })
            .await
        })
    }

    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> Async::Future<'_, Result<bool, Self::Error>> {
        Async::from_future(async move {
            tracing::trace!(?sedimentree_id, "RedbStorage::contains_sedimentree_id");
            self.with_db(move |db, _blobs_dir| {
                let txn = db.begin_read()?;
                let table = txn.open_table(TREES)?;
                Ok(table.get(sedimentree_id.as_bytes())?.is_some())
            })
            .await
        })
    }
}

/// Range-scan each requested id's `tree ++ id` key prefix, in id order.
///
/// Each scan is a B+tree seek plus the (usually single) matching entries, so
/// the cost is `O(ids · log n)` rather than a whole-tree scan.
fn scan_ids(
    table: &impl ReadableTable<&'static [u8; 96], &'static [u8]>,
    tree: SedimentreeId,
    ids: &Set<CommitId>,
) -> Result<Vec<DecodedCompound>, RedbStorageError> {
    let mut out = Vec::new();
    for id in ids {
        let (lo, hi) = item_range(tree, *id);
        out.extend(scan_decoded(table, &lo, &hi)?);
    }
    Ok(out)
}

/// Resolve scanned commits and fragments (reading any external blob files)
/// into [`Records`].
async fn resolve_records(
    blobs_dir: &Arc<std::path::PathBuf>,
    raw_commits: Vec<DecodedCompound>,
    raw_fragments: Vec<DecodedCompound>,
) -> Result<Records, RedbStorageError> {
    let (commits, fragments) = futures::future::try_join(
        resolve_items(Arc::clone(blobs_dir), raw_commits, "loose commit"),
        resolve_items(Arc::clone(blobs_dir), raw_fragments, "fragment"),
    )
    .await?;
    Ok(Records::new(commits, fragments))
}
