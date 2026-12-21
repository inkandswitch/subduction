//! External content-addressed blob files for blobs over the inline
//! threshold: `blobs/{hex[0..2]}/{digest_hex}`, one flat file per blob,
//! deduplicated by content digest.
//!
//! Files are written durably (temp file fsynced before rename, bucket
//! directory fsynced after) **before** the referencing database transaction
//! commits, so a stored record always points at a complete file. A crash in
//! between leaves at most a harmless content-addressed orphan.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::error::{FileContext, FileError, FileOp, RedbStorageError};

/// Process-wide counter distinguishing concurrent writers that target the
/// same content-addressed blob path.
static TMP_NONCE: AtomicU64 = AtomicU64::new(0);

/// Blob files this process is writing whose directory entry may not be
/// durable yet: renamed into place, but the bucket directory not yet fsynced.
///
/// A write that finds the blob file already present checks this set. If
/// another call is still mid-write, a crash could lose the file, so the
/// write fsyncs the bucket itself before reporting success. Otherwise the
/// file is already durable and the write returns at once, which keeps the
/// common case (a blob written long ago) free of extra fsyncs. One set per
/// process, keyed by full path.
#[derive(Debug, Clone, Default)]
pub(crate) struct InFlight(Arc<Mutex<HashMap<PathBuf, usize>>>);

impl InFlight {
    /// Mark `path` as being written until the returned guard drops. Call it
    /// before the rename that makes `path` visible.
    fn mark(&self, path: &Path) -> InFlightGuard {
        *self.writers().entry(path.to_path_buf()).or_default() += 1;
        InFlightGuard {
            in_flight: self.clone(),
            path: path.to_path_buf(),
        }
    }

    fn contains(&self, path: &Path) -> bool {
        self.writers().contains_key(path)
    }

    fn writers(&self) -> MutexGuard<'_, HashMap<PathBuf, usize>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Unmarks a path in [`InFlight`] when dropped.
struct InFlightGuard {
    in_flight: InFlight,
    path: PathBuf,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut writers = self.in_flight.writers();
        if let Some(count) = writers.get_mut(&self.path) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                writers.remove(&self.path);
            }
        }
    }
}

/// The process-wide [`InFlight`] set every blob write goes through.
static IN_FLIGHT: LazyLock<InFlight> = LazyLock::new(InFlight::default);

/// Lowercase hex of a 32-byte digest.
pub(crate) fn hex_encode(digest: &[u8; 32]) -> String {
    use core::fmt::Write;
    digest
        .iter()
        .fold(String::with_capacity(64), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

/// Path of the external blob file for `digest`:
/// `blobs/{hex[0..2]}/{digest_hex}`.
pub(crate) fn blob_file_path(blobs_dir: &Path, digest: &[u8; 32]) -> PathBuf {
    let hex = hex_encode(digest);
    let (bucket, _) = hex.split_at(2);
    blobs_dir.join(bucket).join(&hex)
}

/// Durably write an external blob file (CAS: a no-op if an intact file for
/// this digest already exists).
///
/// Must complete — including fsyncs — *before* the database transaction
/// referencing the digest commits, so a stored record always points at a
/// complete file. Crash before the commit leaves only a harmless
/// content-addressed orphan. Must be called from a blocking context.
pub(crate) fn write_blob_file_sync(
    blobs_dir: &Path,
    digest: &[u8; 32],
    data: &[u8],
) -> Result<(), RedbStorageError> {
    write_blob_file_with(blobs_dir, digest, data, &IN_FLIGHT).map(|_| ())
}

/// What [`write_blob_file_with`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlobWrite {
    /// Wrote the file.
    Written,
    /// The file was already present and durable.
    Present,
    /// The file was present while another call was still writing it, so this
    /// call fsynced the bucket itself.
    PresentFsynced,
}

/// [`write_blob_file_sync`] against an explicit [`InFlight`] set.
pub(crate) fn write_blob_file_with(
    blobs_dir: &Path,
    digest: &[u8; 32],
    data: &[u8],
    in_flight: &InFlight,
) -> Result<BlobWrite, RedbStorageError> {
    use std::io::Write;

    let hex = hex_encode(digest);
    let (bucket, _) = hex.split_at(2);
    let bucket_dir = blobs_dir.join(bucket);
    let path = bucket_dir.join(&hex);

    // CAS: skip only if the existing file is intact (a crash-truncated file
    // is rewritten — same lesson as the filesystem backend).
    if let Ok(existing) = std::fs::metadata(&path) {
        if existing.len() == data.len() as u64 {
            if in_flight.contains(&path) {
                fsync_dir_sync(&bucket_dir)?;
                return Ok(BlobWrite::PresentFsynced);
            }
            return Ok(BlobWrite::Present);
        }

        tracing::warn!(
            path = %path.display(),
            have = existing.len(),
            need = data.len(),
            "rewriting corrupt external blob file (size mismatch)"
        );
    }

    // Held until the bucket fsync below, so a concurrent hit on this path
    // knows the rename may not be durable yet.
    let _writing = in_flight.mark(&path);

    // Bucket dirs are one level below `blobs/`; if this one is new, fsync
    // `blobs/` so the bucket's link survives a crash (the constructor made
    // `blobs/` itself durable).
    if std::fs::metadata(&bucket_dir).is_err() {
        std::fs::create_dir_all(&bucket_dir).file_context(FileOp::CreateDir, &bucket_dir)?;
        fsync_dir_sync(blobs_dir)?;
    }

    // Temp-then-rename with the fsyncs ordered for crash consistency:
    // contents durable before the name appears, name durable before return.
    // The guard removes the temp on any early error exit (e.g. ENOSPC), so
    // failures don't strand `.tmp` files that worsen a full disk on retry.
    let nonce = TMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let mut temp = TempFileGuard {
        path: path.with_extension(format!("{nonce}.tmp")),
        renamed: false,
    };

    let mut file =
        std::fs::File::create(&temp.path).file_context(FileOp::CreateTemp, &temp.path)?;
    file.write_all(data)
        .file_context(FileOp::Write, &temp.path)?;
    file.sync_all().file_context(FileOp::Sync, &temp.path)?;
    drop(file);

    std::fs::rename(&temp.path, &path).file_context(FileOp::Rename, &path)?;
    temp.renamed = true;
    fsync_dir_sync(&bucket_dir)?;

    Ok(BlobWrite::Written)
}

/// Fsync a directory so its entries survive a crash.
///
/// No-op on non-Unix targets: `std` cannot open a directory handle on
/// Windows (it would need `FILE_FLAG_BACKUP_SEMANTICS`), and Windows has
/// no portable directory-fsync concept — directory-entry durability there
/// is best-effort.
pub(crate) fn fsync_dir_sync(dir: &Path) -> Result<(), RedbStorageError> {
    #[cfg(unix)]
    std::fs::File::open(dir)
        .and_then(|handle| handle.sync_all())
        .file_context(FileOp::SyncDir, dir)?;
    #[cfg(not(unix))]
    let _ = dir;

    Ok(())
}

/// Removes its temp file on drop unless the rename into place completed.
struct TempFileGuard {
    path: PathBuf,
    renamed: bool,
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if !self.renamed {
            std::fs::remove_file(&self.path).ok();
        }
    }
}

/// Read an external blob file. `Ok(None)` if absent.
pub(crate) fn read_blob_file_sync(
    blobs_dir: &Path,
    digest: &[u8; 32],
) -> Result<Option<Vec<u8>>, RedbStorageError> {
    let path = blob_file_path(blobs_dir, digest);
    match std::fs::read(&path) {
        Ok(data) => Ok(Some(data)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(FileError::new(FileOp::Read, &path, e).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use testresult::TestResult;

    #[test]
    fn a_present_blob_is_fsynced_again_only_while_another_write_is_in_flight() -> TestResult {
        let dir = tempfile::tempdir()?;
        let in_flight = InFlight::default();
        let digest = [7; 32];
        let data = [1, 2, 3];

        assert_eq!(
            write_blob_file_with(dir.path(), &digest, &data, &in_flight)?,
            BlobWrite::Written
        );
        assert_eq!(
            write_blob_file_with(dir.path(), &digest, &data, &in_flight)?,
            BlobWrite::Present
        );

        let writing = in_flight.mark(&blob_file_path(dir.path(), &digest));
        assert_eq!(
            write_blob_file_with(dir.path(), &digest, &data, &in_flight)?,
            BlobWrite::PresentFsynced
        );
        drop(writing);
        assert_eq!(
            write_blob_file_with(dir.path(), &digest, &data, &in_flight)?,
            BlobWrite::Present
        );
        assert!(!in_flight.contains(&blob_file_path(dir.path(), &digest)));
        Ok(())
    }
}
