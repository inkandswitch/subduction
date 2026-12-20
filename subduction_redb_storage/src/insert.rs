//! Resolving verified items into pending B+tree inserts, and staging their
//! external blob files.
//!
//! External blob files are staged ([`stage_external_blobs_sync`]) *before*
//! the write transaction opens — redb has a single database-wide writer, so
//! file I/O inside an open transaction would stall every other writer — then
//! the B+tree inserts ([`insert_compound`]) run inside the transaction.

use std::path::Path;

use redb::ReadableTable;
use sedimentree_core::{
    blob::has_meta::HasBlobMeta, fragment::Fragment, id::SedimentreeId, loose_commit::LooseCommit,
};
use subduction_core::storage::traits::MAX_PAYLOADS_PER_HEAD;
use subduction_crypto::verified_meta::VerifiedMeta;

use crate::{
    blob_store::write_blob_file_sync,
    codec::{encode_external, encode_inline},
    error::RedbStorageError,
    key::{Key96, digest_of, head_key_of, head_range_of, key96},
};

/// Resolved write for one item: key + byte payloads + the blob's own
/// content digest (names the external file when the blob is large).
pub(crate) struct PendingInsert {
    key: Key96,
    meta: Vec<u8>,
    blob: Vec<u8>,
    blob_digest: [u8; 32],
}

/// Resolve a verified commit into its key and payloads, consuming it so the
/// blob bytes move into the [`PendingInsert`] rather than being cloned.
pub(crate) fn pending_commit(
    tree: SedimentreeId,
    verified: VerifiedMeta<LooseCommit>,
) -> PendingInsert {
    let digest = verified.digest();
    let (signed, payload, blob) = verified.into_full_parts();
    PendingInsert {
        key: key96(tree, payload.head(), digest.as_bytes()),
        meta: signed.as_bytes().to_vec(),
        blob: blob.into_contents(),
        blob_digest: *payload.blob_meta().digest().as_bytes(),
    }
}

/// Resolve a verified fragment into its key and payloads, consuming it so the
/// blob bytes move into the [`PendingInsert`] rather than being cloned.
pub(crate) fn pending_fragment(
    tree: SedimentreeId,
    verified: VerifiedMeta<Fragment>,
) -> PendingInsert {
    let digest = verified.digest();
    let (signed, payload, blob) = verified.into_full_parts();
    PendingInsert {
        key: key96(tree, payload.head(), digest.as_bytes()),
        meta: signed.as_bytes().to_vec(),
        blob: blob.into_contents(),
        blob_digest: *payload.blob_meta().digest().as_bytes(),
    }
}

/// Durably write the external blob files for every over-threshold item.
///
/// Runs **before** `begin_write()`: redb has a single database-wide writer,
/// so file fsyncs done inside an open write transaction would stall every
/// other writer (all trees, all peers) for the duration of the blob I/O.
/// Staging first keeps the exclusive window down to the B+tree inserts and
/// one commit fsync, with identical crash consistency — the only invariant
/// is "file durable before the referencing transaction commits", and a
/// crash before that commit leaves only harmless content-addressed
/// orphans. Must be called from a blocking context.
pub(crate) fn stage_external_blobs_sync(
    items: &[PendingInsert],
    blobs_dir: &Path,
    inline_threshold: usize,
) -> Result<(), RedbStorageError> {
    for item in items {
        stage_external_blob_sync(item, blobs_dir, inline_threshold)?;
    }
    Ok(())
}

/// Stage a single item's external blob file (no-op for inline blobs).
///
/// The one-item counterpart of [`stage_external_blobs_sync`], used by the
/// group-commit writer which holds its pending items as individual jobs
/// rather than a contiguous slice. Must be called from a blocking context.
pub(crate) fn stage_external_blob_sync(
    item: &PendingInsert,
    blobs_dir: &Path,
    inline_threshold: usize,
) -> Result<(), RedbStorageError> {
    if item.blob.len() > inline_threshold {
        write_blob_file_sync(blobs_dir, &item.blob_digest, &item.blob)?;
    }
    Ok(())
}

/// Insert one compound item (CAS: no-op if the key already exists).
///
/// A head keeps at most [`MAX_PAYLOADS_PER_HEAD`] payloads; one beyond that
/// is dropped. The first payload for a head needs no `first` entry; when a
/// later one arrives and none exists yet, the head's lowest key, which loads
/// have been returning, is pinned in `first` in the same transaction.
///
/// Pure B+tree work: any external blob file must already have been staged
/// via [`stage_external_blobs_sync`] before the surrounding transaction
/// commits.
pub(crate) fn insert_compound(
    table: &mut redb::Table<'_, &'static [u8; 96], &'static [u8]>,
    first: &mut redb::Table<'_, &'static [u8; 64], &'static [u8; 32]>,
    item: &PendingInsert,
    inline_threshold: usize,
) -> Result<(), RedbStorageError> {
    if table.get(&item.key)?.is_some() {
        return Ok(());
    }

    let (lo, hi) = head_range_of(&item.key);
    let existing: Vec<[u8; 32]> = table
        .range::<&[u8; 96]>(&lo..=&hi)?
        .take(MAX_PAYLOADS_PER_HEAD)
        .map(|entry| entry.map(|(key, _)| digest_of(key.value())))
        .collect::<Result<_, _>>()?;
    if existing.len() >= MAX_PAYLOADS_PER_HEAD {
        tracing::warn!("dropping a payload: its head already holds the most payloads kept");
        return Ok(());
    }
    let head = head_key_of(&item.key);
    if let Some(lowest) = existing.first()
        && first.get(&head)?.is_none()
    {
        first.insert(&head, lowest)?;
    }

    if item.blob.len() > inline_threshold {
        table.insert(&item.key, encode_external(&item.meta).as_slice())?;
    } else {
        table.insert(&item.key, encode_inline(&item.meta, &item.blob).as_slice())?;
    }

    Ok(())
}
