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
    blob::has_meta::HasBlobMeta, crypto::digest::Digest, fragment::Fragment, id::SedimentreeId,
    loose_commit::LooseCommit,
};
use subduction_crypto::{signed::Signed, verified_meta::VerifiedMeta};

use crate::{
    blob_store::write_blob_file_sync,
    codec::{encode_external, encode_inline, split_meta},
    error::RedbStorageError,
    key::{Key96, key96},
};

/// Resolved write for one item: key + byte payloads + the blob's own
/// content digest (names the external file when the blob is large).
pub(crate) struct PendingInsert {
    key: Key96,
    meta: Vec<u8>,
    blob: Vec<u8>,
    blob_digest: [u8; 32],
    /// The payload, for a fragment: used to find the records it replaces.
    fragment: Option<Fragment>,
}

/// Resolve a verified commit into its key and payloads, consuming it so the
/// blob bytes move into the [`PendingInsert`] rather than being cloned.
pub(crate) fn pending_commit(
    tree: SedimentreeId,
    verified: VerifiedMeta<LooseCommit>,
) -> PendingInsert {
    let (signed, payload, blob) = verified.into_full_parts();
    let digest = Digest::hash(&payload);
    PendingInsert {
        key: key96(tree, payload.head(), digest.as_bytes()),
        meta: signed.as_bytes().to_vec(),
        blob: blob.into_contents(),
        blob_digest: *payload.blob_meta().digest().as_bytes(),
        fragment: None,
    }
}

/// Resolve a verified fragment into its key and payloads, consuming it so the
/// blob bytes move into the [`PendingInsert`] rather than being cloned.
pub(crate) fn pending_fragment(
    tree: SedimentreeId,
    verified: VerifiedMeta<Fragment>,
) -> PendingInsert {
    let (signed, payload, blob) = verified.into_full_parts();
    let digest = Digest::hash(&payload);
    PendingInsert {
        key: key96(tree, payload.head(), digest.as_bytes()),
        meta: signed.as_bytes().to_vec(),
        blob: blob.into_contents(),
        blob_digest: *payload.blob_meta().digest().as_bytes(),
        fragment: Some(payload),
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
/// Pure B+tree work: any external blob file must already have been staged
/// via [`stage_external_blobs_sync`] before the surrounding transaction
/// commits.
pub(crate) fn insert_compound(
    table: &mut redb::Table<'_, &'static [u8; 96], &'static [u8]>,
    item: &PendingInsert,
    inline_threshold: usize,
) -> Result<(), RedbStorageError> {
    if table.get(&item.key)?.is_some() {
        return Ok(());
    }

    if item.blob.len() > inline_threshold {
        table.insert(&item.key, encode_external(&item.meta).as_slice())?;
    } else {
        table.insert(&item.key, encode_inline(&item.meta, &item.blob).as_slice())?;
    }

    Ok(())
}

/// Insert a fragment and remove the records under the same head that it
/// takes the place of (see [`Fragment::supersedes`]), in the surrounding
/// transaction: a reader sees the old record or the new one, never neither.
///
/// The removed record's external blob file, if any, is left as a
/// content-addressed orphan, as it is when a fragment is deleted.
pub(crate) fn insert_fragment(
    table: &mut redb::Table<'_, &'static [u8; 96], &'static [u8]>,
    item: &PendingInsert,
    inline_threshold: usize,
) -> Result<(), RedbStorageError> {
    insert_compound(table, item, inline_threshold)?;
    let Some(fragment) = &item.fragment else {
        return Ok(());
    };

    // Every record under this (tree, head) prefix.
    let (mut lo, mut hi) = (item.key, item.key);
    for (l, h) in lo.iter_mut().zip(hi.iter_mut()).skip(64) {
        *l = 0;
        *h = 0xff;
    }

    let mut superseded: Vec<Key96> = Vec::new();
    for entry in table.range::<&[u8; 96]>(&lo..=&hi)? {
        let (key, value) = entry?;
        if *key.value() == item.key {
            continue;
        }
        let held = split_meta(value.value())
            .and_then(|(_, meta)| Signed::<Fragment>::try_decode(&meta).ok())
            .and_then(|signed| signed.try_decode_trusted_payload().ok());
        if held.is_some_and(|held| fragment.supersedes(&held)) {
            superseded.push(*key.value());
        }
    }
    for key in &superseded {
        table.remove(key)?;
    }
    Ok(())
}
