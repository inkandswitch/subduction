//! Filesystem-based storage for Sedimentree.
//!
//! This crate provides [`FsStorage`], a filesystem storage implementation
//! that implements the [`Storage`] trait from `subduction_core`.
//!
//! Both commits and fragments are content-addressed internally: the CAS
//! digest is used for file naming within identity subdirectories. The
//! trait surface uses [`CommitId`] for lookup.
//!
//! A head can hold several payloads (different blobs, say, one of them bad),
//! up to [`MAX_PAYLOADS_PER_HEAD`]. Every load returns the first one stored:
//! the pair named by the head directory's `first` file, or, while the head
//! holds only one payload and so needs no marker, that payload. The marker
//! is written when a second payload arrives, under a per-head lock, so it is
//! exact within one process; across processes sharing a directory, it is
//! best-effort.
//!
//! # Storage Layout
//!
//! Trees are sharded one level deep under `trees/` by a hex bucket taken from
//! the first two bytes of the `SedimentreeId` (65,536 buckets, `0000`..`ffff`).
//! The leaf directory is the hex of the remaining 30 bytes, so the full id is
//! never stored redundantly — it is reconstructed by concatenating the bucket
//! and leaf names. Because the id is a cryptographic hash, its prefix bytes are
//! uniformly distributed and buckets fill evenly with no extra hashing.
//!
//! Commits and fragments are stored together with their blobs:
//!
//! ```text
//! root/
//! └── trees/
//!     └── {id_prefix_hex}/                   ← bucket: first 2 bytes (4 hex chars)
//!         └── {id_remainder_hex}/            ← leaf: remaining 30 bytes (60 hex chars)
//!             ├── commits/
//!             │   └── {commit_id_hex}/
//!             │       ├── {digest_hex}.meta   ← Signed<LooseCommit> bytes
//!             │       ├── {digest_hex}.blob   ← Blob bytes
//!             │       └── first               ← first payload's digest hex, once there are two
//!             └── fragments/
//!                 └── {fragment_head_hex}/
//!                     ├── {digest_hex}.meta   ← Signed<Fragment> bytes
//!                     └── {digest_hex}.blob   ← Blob bytes
//! ```
//!
//! # Example
//!
//! ```no_run
//! use sedimentree_fs_storage::FsStorage;
//! use std::path::PathBuf;
//!
//! let storage = FsStorage::new(PathBuf::from("./data")).expect("failed to create storage");
//! ```

#![forbid(unsafe_code)]

use async_lock::Mutex;
use future_form::{FutureForm, Local, Sendable};
use sedimentree_core::{
    blob::{Blob, has_meta::HasBlobMeta},
    codec::{decode::DecodeFields, encode::EncodeFields, error::DecodeError, schema::Schema},
    collections::Set,
    crypto::digest::Digest,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex as BlockingMutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};
use subduction_core::storage::traits::{MAX_PAYLOADS_PER_HEAD, RecordHeaders, Records, Storage};
use subduction_crypto::{signed::Signed, verified_meta::VerifiedMeta};
use thiserror::Error;

/// Process-wide counter for distinguishing concurrent writers that target
/// the same content-addressed path.
static TMP_NONCE: AtomicU64 = AtomicU64::new(0);

/// Name of the directory, under the storage root, that deleted directories
/// are renamed into before they are removed.
const TRASH_DIR: &str = "trash";

/// Name of the file, in a head directory, that names the head's first
/// payload by its digest stem. Written only once a second payload arrives.
const FIRST_MARKER: &str = "first";

/// Number of process-wide [`HEAD_LOCKS`] stripes.
const HEAD_LOCK_STRIPES: usize = 64;

/// Serializes installing payloads into one head directory, so the cap count
/// and the `first` marker see every other install in this process. Striped
/// by head directory path; held only around a few renames (and, rarely, the
/// marker write), never across a whole save.
static HEAD_LOCKS: LazyLock<[BlockingMutex<()>; HEAD_LOCK_STRIPES]> =
    LazyLock::new(|| core::array::from_fn(|_| BlockingMutex::new(())));

fn lock_head(id_dir: &Path) -> MutexGuard<'static, ()> {
    let mut hasher = DefaultHasher::new();
    id_dir.hash(&mut hasher);
    #[allow(clippy::cast_possible_truncation)]
    let stripe = (hasher.finish() as usize) % HEAD_LOCK_STRIPES;
    #[allow(
        clippy::indexing_slicing,
        reason = "stripe < HEAD_LOCK_STRIPES by construction"
    )]
    HEAD_LOCKS[stripe]
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Content paths this process is writing whose directory entries may not be
/// durable yet: renamed into place, but the directory not yet fsynced.
///
/// A save that finds a record already present checks this set. If another
/// call is still mid-write, a crash could lose the record, so the save
/// fsyncs the directory itself before reporting success. Otherwise the
/// record is already durable and the save returns at once, which keeps the
/// common case (a record that was written long ago) free of extra fsyncs.
///
/// One set per process, keyed by full path, so that several [`FsStorage`]
/// instances on the same directory see each other's writes.
#[derive(Debug, Clone, Default)]
struct InFlight(Arc<BlockingMutex<HashMap<PathBuf, usize>>>);

/// The process-wide [`InFlight`] set every [`FsStorage`] writes through.
static IN_FLIGHT: LazyLock<InFlight> = LazyLock::new(InFlight::default);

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

/// One compound item (meta + blob) to persist, with its target paths already
/// resolved. Carried into a blocking closure so the whole write sequence runs
/// in a single `spawn_blocking` hop.
struct PendingWrite {
    id_dir: PathBuf,
    meta_path: PathBuf,
    blob_path: PathBuf,
    signed_data: Vec<u8>,
    blob_data: Vec<u8>,
}

/// Synchronously persist one compound item with full crash durability.
/// Must be called from a blocking context (e.g. inside `spawn_blocking`).
///
/// # Crash consistency
///
/// The ordering is load-bearing:
///
/// 1. fsync both temp files: contents are durable *before* any name points
///    at them. `rename` is atomic in the namespace but says nothing about
///    data blocks; renaming first risks a visible-but-empty `.meta` after a
///    crash (and ext4's `auto_da_alloc` rescue only applies when replacing
///    an *existing* file, which a fresh CAS target never is).
/// 2. rename blob before meta: the `.meta`'s existence is the CAS marker,
///    so it must imply the blob is already in place.
/// 3. fsync the containing directories, so the renames (and the `id_dir`
///    creation) survive a crash. The item stays marked in [`InFlight`] until
///    this returns.
///
/// If the item is already present but another call in this process may not
/// have finished step 3, this call does step 3 itself.
fn write_compound_sync(item: &PendingWrite, in_flight: &InFlight) -> Result<(), FsStorageError> {
    match stage_compound_write_sync(item, in_flight)? {
        Staged::Present { durable: true } => Ok(()),
        Staged::Present { durable: false } => fsync_compound_dirs_sync(item),
        Staged::Write(mut staged) => {
            fsync_file_sync(&staged.blob_temp)?;
            fsync_file_sync(&staged.meta_temp)?;
            match staged.install()? {
                // `staged`, and with it the in-flight mark, drops after this.
                Installed::Renamed => fsync_compound_dirs_sync(item),
                Installed::OverCap => Ok(()),
            }
        }
    }
}

/// Synchronously persist many compound items with full crash durability.
///
/// A single item takes the sequential [`write_compound_sync`] path (no thread
/// fan-out). Larger batches are phased so the fsync cost amortizes (via the
/// journal's group commit) instead of being paid per item:
///
///   1. stage every item (CAS check + write temps, no fsync)
///   2. fsync all temps in parallel: group commit coalesces concurrent fsyncs
///      into shared journal transactions
///   3. install each item: rename its temps into place (blob before meta),
///      or drop it if its head is at [`MAX_PAYLOADS_PER_HEAD`]
///   4. fsync each touched directory exactly once, in parallel, including
///      those of present items another call is still writing
///
/// An early error return drops the staged writes, whose `Drop` impl removes
/// the not-yet-renamed temp files. Must be called from a blocking context.
fn write_compounds_sync(
    items: &[PendingWrite],
    in_flight: &InFlight,
) -> Result<(), FsStorageError> {
    if let [item] = items {
        return write_compound_sync(item, in_flight);
    }

    let mut staged = Vec::new();
    let mut dirs = std::collections::BTreeSet::new();
    for item in items {
        match stage_compound_write_sync(item, in_flight)? {
            Staged::Present { durable: true } => {}
            Staged::Present { durable: false } => {
                dirs.insert(item.id_dir.as_path());
                if let Some(parent) = item.id_dir.parent() {
                    dirs.insert(parent);
                }
            }
            Staged::Write(write) => staged.push(write),
        }
    }

    let temp_paths: Vec<&Path> = staged
        .iter()
        .flat_map(|s| [s.blob_temp.as_path(), s.meta_temp.as_path()])
        .collect();
    fsync_paths_parallel_sync(&temp_paths)?;

    for s in &mut staged {
        if s.install()? == Installed::OverCap {
            continue;
        }
        dirs.insert(s.item.id_dir.as_path());
        if let Some(parent) = s.item.id_dir.parent() {
            dirs.insert(parent);
        }
    }

    // Parallel on Unix; directory fsync is a no-op concept on Windows (see
    // `fsync_dir_sync`). `staged`, and with it the in-flight marks, drops
    // after this.
    #[cfg(unix)]
    {
        let dir_paths: Vec<&Path> = dirs.into_iter().collect();
        fsync_paths_parallel_sync(&dir_paths)?;
    }
    #[cfg(not(unix))]
    drop(dirs);

    Ok(())
}

/// What staging found for one compound item.
enum Staged<'a> {
    /// The pair is already on disk. `durable` is false while another call in
    /// this process may still be fsyncing its directory.
    Present { durable: bool },

    /// Temp files written for an item that needs writing.
    Write(StagedWrite<'a>),
}

/// Temp files written (but not yet fsynced or renamed) for one compound item.
///
/// Dropping a `StagedWrite` whose [`rename_into_place`](Self::rename_into_place)
/// did not complete best-effort-removes the temp files, so a failure
/// mid-write (fsync error, ENOSPC, blocked rename) doesn't strand `.tmp`
/// files on disk — which would otherwise accumulate per retry and, in the
/// ENOSPC case, worsen the very condition that caused the failure.
struct StagedWrite<'a> {
    item: &'a PendingWrite,
    blob_temp: PathBuf,
    meta_temp: PathBuf,
    renamed: bool,
    /// Held until the item's directories are fsynced.
    _writing: InFlightGuard,
}

/// What [`StagedWrite::install`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Installed {
    /// The pair is in place; its directories still need an fsync.
    Renamed,

    /// The head already holds [`MAX_PAYLOADS_PER_HEAD`] other payloads, so
    /// this one was dropped. Its temps are removed when it drops.
    OverCap,
}

impl StagedWrite<'_> {
    /// Rename both temp files to their final CAS paths, blob before meta
    /// (the `.meta`'s existence is the marker that the pair is complete),
    /// unless the head is full. Call only after both temps are fsynced.
    ///
    /// Runs under the head's lock. A head's first payload needs no marker.
    /// When another payload is already there and no valid marker names it,
    /// this writes one, durably, before its own `.meta` appears: loads never
    /// see two payloads for a head without knowing which came first.
    fn install(&mut self) -> Result<Installed, FsStorageError> {
        let _head = lock_head(&self.item.id_dir);
        let own = pair_stem(&self.item.meta_path);
        let names = list_dir_names_sync(&self.item.id_dir)?.unwrap_or_default();
        let others: Vec<&str> = complete_pair_stems_sorted(&names)
            .into_iter()
            .filter(|stem| Some(*stem) != own)
            .collect();

        if others.len() >= MAX_PAYLOADS_PER_HEAD {
            tracing::warn!(
                dir = %self.item.id_dir.display(),
                "dropping a payload: its head already holds the most payloads kept"
            );
            return Ok(Installed::OverCap);
        }

        if let Some(lowest) = others.first()
            && marked_stem(&self.item.id_dir, &names).is_none()
        {
            write_first_marker_sync(&self.item.id_dir, lowest)?;
        }

        std::fs::rename(&self.blob_temp, &self.item.blob_path)?;
        std::fs::rename(&self.meta_temp, &self.item.meta_path)?;
        self.renamed = true;
        Ok(Installed::Renamed)
    }
}

/// The digest stem of a `{digest}.meta` path.
fn pair_stem(meta_path: &Path) -> Option<&str> {
    meta_path.file_stem().and_then(|stem| stem.to_str())
}

/// Durably name `stem` as the first payload of the head in `dir`: write a
/// temp, fsync it, rename it over any stale marker, then fsync `dir`. The
/// directory fsync also makes the named pair's own entries durable, since
/// they live in the same directory. Must be called from a blocking context.
fn write_first_marker_sync(dir: &Path, stem: &str) -> Result<(), FsStorageError> {
    let nonce = TMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let temp = dir.join(format!("{FIRST_MARKER}.{nonce}.tmp"));
    std::fs::write(&temp, stem)?;
    let written = fsync_file_sync(&temp).and_then(|()| {
        std::fs::rename(&temp, dir.join(FIRST_MARKER))?;
        Ok(())
    });
    if written.is_err() {
        std::fs::remove_file(&temp).ok();
    }
    written?;
    fsync_dir_sync(dir)
}

impl Drop for StagedWrite<'_> {
    fn drop(&mut self) {
        if self.renamed {
            return;
        }

        // Best-effort cleanup; an already-renamed (or never-created) temp
        // just yields NotFound, which is fine.
        std::fs::remove_file(&self.blob_temp).ok();
        std::fs::remove_file(&self.meta_temp).ok();
    }
}

/// Run the CAS check and, if the item needs writing, mark it in flight,
/// create its directory and write (but do not fsync or rename) both temp
/// files.
///
/// Returns [`Staged::Present`] if an intact pair already exists. Batch callers stage
/// every item first, then fsync all temps in one pass — on journaling
/// filesystems the first fsync commits the shared journal transaction, making
/// the remaining fsyncs nearly free — then rename, then fsync directories.
///
/// # CAS validation
///
/// The skip requires the existing *pair* to be intact: the `.meta` length
/// must match the expected signed bytes and the `.blob` must exist at its
/// expected length (same CAS path ⇒ same content ⇒ same lengths). A
/// truncated `.meta` *or* a missing/short `.blob` left by a crash is
/// rewritten instead of being preserved forever — a meta-intact /
/// blob-missing pair would otherwise be unhealable (loads skip the
/// incomplete pair, and a bare-meta CAS check would skip every re-save).
fn stage_compound_write_sync<'a>(
    item: &'a PendingWrite,
    in_flight: &InFlight,
) -> Result<Staged<'a>, FsStorageError> {
    // CAS: skip only if the existing meta+blob pair is intact.
    if let Ok(existing_meta) = std::fs::metadata(&item.meta_path) {
        let meta_intact = existing_meta.len() == item.signed_data.len() as u64;
        let blob_intact = std::fs::metadata(&item.blob_path)
            .is_ok_and(|m| m.len() == item.blob_data.len() as u64);

        if meta_intact && blob_intact {
            return Ok(Staged::Present {
                durable: !in_flight.contains(&item.meta_path),
            });
        }

        tracing::warn!(
            meta_path = %item.meta_path.display(),
            meta_intact,
            blob_intact,
            "rewriting corrupt compound pair (likely a crash artifact)"
        );
    }

    let writing = in_flight.mark(&item.meta_path);
    create_dir_all_durable(&item.id_dir)?;

    let nonce = TMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let blob_temp = item.blob_path.with_extension(format!("{nonce}.blob.tmp"));
    let meta_temp = item.meta_path.with_extension(format!("{nonce}.meta.tmp"));

    std::fs::write(&blob_temp, &item.blob_data)?;
    std::fs::write(&meta_temp, &item.signed_data)?;

    Ok(Staged::Write(StagedWrite {
        item,
        blob_temp,
        meta_temp,
        renamed: false,
        _writing: writing,
    }))
}

/// Fsync `path`'s contents. Opening a fresh read handle is sufficient:
/// `fsync` flushes the *inode's* dirty pages, regardless of which descriptor
/// wrote them.
fn fsync_file_sync(path: &Path) -> Result<(), FsStorageError> {
    std::fs::File::open(path)?.sync_all()?;
    Ok(())
}

/// Fsync many paths (files or directories), fanned across scoped threads.
///
/// A sequential fsync loop pays one device flush per call, which makes large
/// batches scale linearly with item count. Concurrent fsyncs let the
/// journal's group commit (e.g. ext4's jbd2) coalesce many waiters into
/// shared transactions, amortizing the flushes.
/// Must be called from a blocking context.
fn fsync_paths_parallel_sync(paths: &[&Path]) -> Result<(), FsStorageError> {
    const MAX_FSYNC_THREADS: usize = 16;

    if paths.len() <= 1 {
        return paths.iter().try_for_each(|p| fsync_file_sync(p));
    }

    let threads = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .min(MAX_FSYNC_THREADS);
    let chunk_size = paths.len().div_ceil(threads).max(1);

    std::thread::scope(|scope| {
        let handles: Vec<_> = paths
            .chunks(chunk_size)
            .map(|chunk| scope.spawn(move || chunk.iter().try_for_each(|p| fsync_file_sync(p))))
            .collect();

        for handle in handles {
            match handle.join() {
                Ok(result) => result?,
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }

        Ok(())
    })
}

/// Fsync the directories whose entries `write_compound_files_sync` mutated:
/// `id_dir` (the renames) and its parent (the `create_dir_all` of `id_dir`).
fn fsync_compound_dirs_sync(item: &PendingWrite) -> Result<(), FsStorageError> {
    fsync_dir_sync(&item.id_dir)?;
    if let Some(parent) = item.id_dir.parent() {
        fsync_dir_sync(parent)?;
    }
    Ok(())
}

/// Fsync a directory so renames/creations of its entries are durable.
///
/// No-op on non-Unix targets: `std` cannot open a directory handle on
/// Windows (it would need `FILE_FLAG_BACKUP_SEMANTICS`), and Windows has
/// no portable directory-fsync concept — directory-entry durability there
/// is best-effort.
fn fsync_dir_sync(dir: &Path) -> Result<(), FsStorageError> {
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;

    Ok(())
}

/// Create `dir` and any missing ancestors, fsyncing the parent of every
/// directory this call actually created.
///
/// `create_dir_all` alone leaves the *links* of freshly created ancestors
/// (`trees/{bucket}/`, `{leaf}/`, `commits/`, …) unsynced: strictly per
/// POSIX, a crash could lose the whole new chain even though the leaf's
/// contents were fsynced. (ext4's journal usually entangles them with the
/// child fsync, but that is filesystem-specific behavior, not a contract.)
///
/// Steady-state cost is one `metadata` call; the extra fsyncs are paid only
/// when directories are actually created (typically once per new tree).
/// Must be called from a blocking context.
fn create_dir_all_durable(dir: &Path) -> Result<(), FsStorageError> {
    if std::fs::metadata(dir).is_ok() {
        return Ok(());
    }

    // Record the missing chain before creating it, deepest first.
    let mut missing = vec![dir.to_path_buf()];
    while let Some(parent) = missing
        .last()
        .and_then(|p| p.parent())
        .filter(|p| !p.as_os_str().is_empty() && std::fs::metadata(p).is_err())
    {
        missing.push(parent.to_path_buf());
    }

    std::fs::create_dir_all(dir)?;

    // Each created directory's link lives in its parent; fsync each such
    // parent so the chain survives a crash. (Concurrent creators may race
    // the existence checks above — the worst case is a redundant fsync.)
    for created in &missing {
        if let Some(parent) = created.parent() {
            fsync_dir_sync(parent)?;
        }
    }

    Ok(())
}

/// Delete `dir` so the deletion survives a crash and is never left half done.
///
/// `remove_dir_all` alone is neither: it removes entries one by one, so a
/// crash can leave part of a tree behind for a reopened store to rediscover,
/// and it fsyncs nothing, so on filesystems such as btrfs the deletion can be
/// lost while later writes survive. Instead, rename `dir` into `trash`
/// (atomic), fsync both parents so the rename is durable, then remove it. A
/// crash after the rename leaves the directory in `trash`, which
/// [`FsStorage::new`] clears. Must be called from a blocking context.
fn remove_dir_durable(dir: &Path, trash: &Path) -> Result<(), FsStorageError> {
    let nonce = TMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let target = trash.join(format!("{}-{nonce}", std::process::id()));
    match std::fs::rename(dir, &target) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    }

    if let Some(parent) = dir.parent() {
        fsync_dir_sync(parent)?;
    }
    fsync_dir_sync(trash)?;

    if let Err(error) = std::fs::remove_dir_all(&target) {
        tracing::warn!(path = %target.display(), %error, "deleted, but could not clear it from trash");
    }
    Ok(())
}

/// Whether a tree directory holds at least one record: a tree exists exactly
/// when it does. An empty directory, left by a first save interrupted before
/// its first record landed, doesn't count.
fn has_records(tree_dir: &Path) -> bool {
    ["commits", "fragments"].iter().any(|kind| {
        std::fs::read_dir(tree_dir.join(kind)).is_ok_and(|mut entries| entries.next().is_some())
    })
}

/// Remove whatever an interrupted [`remove_dir_durable`] left in `trash`.
/// Best effort: anything left is retried on the next open.
fn clear_trash_sync(trash: &Path) {
    let Ok(entries) = std::fs::read_dir(trash) else {
        return;
    };
    for entry in entries.flatten() {
        if let Err(error) = std::fs::remove_dir_all(entry.path()) {
            tracing::warn!(path = %entry.path().display(), %error, "could not clear trash");
        }
    }
}

/// The undecoded `.meta` + `.blob` byte pair read from one identity directory.
type MetaBlobPair = (Vec<u8>, Vec<u8>);

/// One raw on-disk compound item: its identity-dir name plus the undecoded
/// `.meta` and `.blob` bytes. Decoding is deferred to async land so the
/// blocking closure stays pure I/O.
type RawCompound = (String, Vec<u8>, Vec<u8>);

/// Number of compound `<id>/` directories read per blocking task when bulk
/// loads fan out. Small enough that a 10k-item tree spreads across ~80 tasks
/// (well under the blocking pool's default 512 threads), large enough that
/// per-task spawn overhead stays negligible.
const READ_CHUNK_SIZE: usize = 128;

/// Synchronously list the valid `<id>/` subdirectories of `parent`.
///
/// `parent` absent → empty result. Entries whose name isn't a valid id are
/// skipped. Must be called from a blocking context.
fn list_compound_dirs_sync(parent: &Path) -> Result<Vec<(String, PathBuf)>, FsStorageError> {
    let entries = match std::fs::read_dir(parent) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };

    let mut out = Vec::new();
    for entry in entries {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };

        if FsStorage::parse_commit_id_from_dirname(&name).is_none() {
            continue;
        }

        out.push((name, entry.path()));
    }

    Ok(out)
}

/// Synchronously read the first `.meta` + `.blob` pair from each listed
/// directory. Directories holding no complete pair are skipped. Must be
/// called from a blocking context.
fn read_compound_chunk_sync(
    dirs: &[(String, PathBuf)],
) -> Result<Vec<RawCompound>, FsStorageError> {
    let mut out = Vec::with_capacity(dirs.len());

    for (name, path) in dirs {
        if let Some((signed_data, blob_data)) = read_first_meta_blob_pair_sync(path)? {
            out.push((name.clone(), signed_data, blob_data));
        }
    }

    Ok(out)
}

/// Result of the first blocking hop of [`read_all_compound_parallel`]: small
/// trees are read to completion in that same hop; large trees return the
/// directory listing for fan-out.
enum FirstHop {
    /// Tree fit in one chunk and was fully read.
    Done(Vec<RawCompound>),
    /// Tree is large; the listing to fan out over.
    FanOut(Vec<(String, PathBuf)>),
}

/// Read every compound item under `parent`.
///
/// Small trees (≤ [`READ_CHUNK_SIZE`] items) are listed *and* read in a
/// single blocking hop — the common case pays exactly one hop. Larger trees
/// return the listing from the first hop and fan the per-directory reads
/// (one `readdir` + two file reads) across blocking tasks in chunks of
/// [`READ_CHUNK_SIZE`], so a big tree's load isn't bound by one thread's
/// sequential syscall throughput (and seeks overlap on cold caches).
async fn read_all_compound_parallel(parent: PathBuf) -> Result<Vec<RawCompound>, FsStorageError> {
    let first = tokio::task::spawn_blocking(move || -> Result<FirstHop, FsStorageError> {
        let dirs = list_compound_dirs_sync(&parent)?;
        if dirs.len() <= READ_CHUNK_SIZE {
            Ok(FirstHop::Done(read_compound_chunk_sync(&dirs)?))
        } else {
            Ok(FirstHop::FanOut(dirs))
        }
    })
    .await??;

    match first {
        FirstHop::Done(out) => Ok(out),
        FirstHop::FanOut(dirs) => read_compound_dirs_parallel(dirs).await,
    }
}

/// Read the first payload's compound item from each of the given
/// `(name, <id>/ dir)` entries, fanned across blocking tasks in chunks of
/// [`READ_CHUNK_SIZE`] (so at most one hop for a small set). Absent
/// directories, and directories holding no complete pair, are skipped.
async fn read_compound_dirs_parallel(
    dirs: Vec<(String, PathBuf)>,
) -> Result<Vec<RawCompound>, FsStorageError> {
    let handles: Vec<_> = dirs
        .chunks(READ_CHUNK_SIZE)
        .map(|chunk| {
            let chunk = chunk.to_vec();
            tokio::task::spawn_blocking(move || read_compound_chunk_sync(&chunk))
        })
        .collect();

    let mut out = Vec::with_capacity(dirs.len());
    for handle in handles {
        out.extend(handle.await??);
    }

    Ok(out)
}

/// Decode raw `(dir_name, signed_bytes, blob_bytes)` items into trusted
/// [`VerifiedMeta`]s, skipping corrupt items with a warning so one bad record
/// doesn't make the rest of the tree unreadable.
fn decode_compounds<T: HasBlobMeta + Schema + EncodeFields + DecodeFields>(
    raw: Vec<RawCompound>,
    sedimentree_id: SedimentreeId,
    what: &str,
) -> Vec<VerifiedMeta<T>> {
    let mut out = Vec::with_capacity(raw.len());
    for (name, signed_data, blob_data) in raw {
        match Signed::<T>::try_decode(&signed_data)
            .and_then(|signed| VerifiedMeta::try_from_trusted(signed, Blob::new(blob_data)))
        {
            Ok(verified) => out.push(verified),
            Err(e) => tracing::warn!(
                ?sedimentree_id,
                dir = %name,
                "skipping corrupt stored {what}: {e}"
            ),
        }
    }
    out
}

/// Collect the file names directly under `dir`, or `None` if the directory
/// is absent. Names that aren't valid UTF-8 are skipped (no such name is a
/// valid `{digest}.meta`/`.blob`). Must be called from a blocking context.
fn list_dir_names_sync(dir: &Path) -> Result<Option<Vec<String>>, FsStorageError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };

    let mut names = Vec::new();
    for entry in entries {
        if let Ok(name) = entry?.file_name().into_string() {
            names.push(name);
        }
    }

    Ok(Some(names))
}

/// Content-digest stems of every *complete* `.meta` + `.blob` pair in a
/// directory listing, sorted ascending.
///
/// The CAS filename stem is the record's digest, so the sort is a
/// deterministic order independent of `readdir`.
fn complete_pair_stems_sorted(names: &[String]) -> Vec<&str> {
    let mut stems: Vec<&str> = names
        .iter()
        .filter_map(|name| name.strip_suffix(".meta"))
        .filter(|stem| {
            let blob = format!("{stem}.blob");
            names.contains(&blob)
        })
        .collect();

    stems.sort_unstable();
    stems
}

/// The stem the `first` marker in `dir` names, if it names a complete pair
/// in `names` (the listing of `dir`). A missing, unreadable or stale marker
/// gives `None`. Must be called from a blocking context.
fn marked_stem<'a>(dir: &Path, names: &'a [String]) -> Option<&'a str> {
    if !names.iter().any(|name| name == FIRST_MARKER) {
        return None;
    }
    let marked = std::fs::read_to_string(dir.join(FIRST_MARKER)).ok()?;
    complete_pair_stems_sorted(names)
        .into_iter()
        .find(|stem| *stem == marked.trim())
}

/// Complete pair stems in the order loads try them: the marked first
/// payload, then the rest by digest. A head with one payload has no marker,
/// and loads never see a second payload without one (see
/// [`StagedWrite::install`]); the digest order only matters after a crash.
fn load_order<'a>(dir: &Path, names: &'a [String]) -> Vec<&'a str> {
    let mut stems = complete_pair_stems_sorted(names);
    if let Some(marked) = marked_stem(dir, names) {
        stems.retain(|stem| *stem != marked);
        stems.insert(0, marked);
    }
    stems
}

/// Synchronously read the first payload's `.meta` + `.blob` pair from `dir`
/// (see [`load_order`]). Returns `None` if the directory is absent or holds
/// no complete pair. Must be called from a blocking context.
fn read_first_meta_blob_pair_sync(dir: &Path) -> Result<Option<MetaBlobPair>, FsStorageError> {
    let Some(names) = list_dir_names_sync(dir)? else {
        return Ok(None);
    };

    for stem in load_order(dir, &names) {
        let meta_path = dir.join(format!("{stem}.meta"));
        let blob_path = dir.join(format!("{stem}.blob"));

        let signed_data = match std::fs::read(&meta_path) {
            Ok(data) => data,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };

        let blob_data = match std::fs::read(&blob_path) {
            Ok(data) => data,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };

        return Ok(Some((signed_data, blob_data)));
    }

    Ok(None)
}

/// Synchronously read the first payload's `.meta` from `dir` whose sibling
/// `.blob` exists — **without reading the blob's contents**. Returns `None`
/// if the directory is absent or holds no complete pair.
///
/// Blob existence is checked from the directory listing itself (the `.meta`
/// and `.blob` live in the same `<id>/` dir we already `read_dir`), so the
/// parity check costs no extra syscall — no per-item `stat`, no blob-inode
/// fault on a cold cache. Selection is identical to
/// [`read_first_meta_blob_pair_sync`] (both follow [`load_order`]), so
/// metadata-only hydration sees exactly the item the full load would.
/// Must be called from a blocking context.
fn read_first_meta_only_sync(dir: &Path) -> Result<Option<Vec<u8>>, FsStorageError> {
    let Some(names) = list_dir_names_sync(dir)? else {
        return Ok(None);
    };

    for stem in load_order(dir, &names) {
        match std::fs::read(dir.join(format!("{stem}.meta"))) {
            Ok(data) => return Ok(Some(data)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }

    Ok(None)
}

/// Synchronously read the first `.meta` (blob existence checked, contents
/// not read) from each listed directory. Must be called from a blocking
/// context.
fn read_metas_chunk_sync(
    dirs: &[(String, PathBuf)],
) -> Result<Vec<(String, Vec<u8>)>, FsStorageError> {
    let mut out = Vec::with_capacity(dirs.len());
    for (name, path) in dirs {
        if let Some(signed_data) = read_first_meta_only_sync(path)? {
            out.push((name.clone(), signed_data));
        }
    }
    Ok(out)
}

/// Read every item's `.meta` bytes under `parent`, skipping blob contents.
///
/// Mirrors [`read_all_compound_parallel`]'s small-tree-single-hop /
/// large-tree-fan-out structure, but reads only metadata — the
/// metadata-only hydration path.
async fn read_all_metas_parallel(
    parent: PathBuf,
) -> Result<Vec<(String, Vec<u8>)>, FsStorageError> {
    enum MetasFirstHop {
        Done(Vec<(String, Vec<u8>)>),
        FanOut(Vec<(String, PathBuf)>),
    }

    let first = tokio::task::spawn_blocking(move || -> Result<MetasFirstHop, FsStorageError> {
        let dirs = list_compound_dirs_sync(&parent)?;
        if dirs.len() <= READ_CHUNK_SIZE {
            Ok(MetasFirstHop::Done(read_metas_chunk_sync(&dirs)?))
        } else {
            Ok(MetasFirstHop::FanOut(dirs))
        }
    })
    .await??;

    let dirs = match first {
        MetasFirstHop::Done(out) => return Ok(out),
        MetasFirstHop::FanOut(dirs) => dirs,
    };

    let handles: Vec<_> = dirs
        .chunks(READ_CHUNK_SIZE)
        .map(|chunk| {
            let chunk = chunk.to_vec();
            tokio::task::spawn_blocking(move || read_metas_chunk_sync(&chunk))
        })
        .collect();

    let mut out = Vec::with_capacity(dirs.len());
    for handle in handles {
        out.extend(handle.await??);
    }
    Ok(out)
}

/// Decode metadata-only `(dir_name, signed_bytes)` pairs into payloads,
/// skipping corrupt items with a warning (mirroring the full-load
/// tolerance).
fn decode_metas<T: Schema + EncodeFields + DecodeFields>(
    raw: Vec<(String, Vec<u8>)>,
    what: &str,
) -> Vec<T> {
    let mut out = Vec::with_capacity(raw.len());
    for (name, signed_data) in raw {
        match Signed::<T>::try_decode(&signed_data).and_then(|s| s.try_decode_trusted_payload()) {
            Ok(payload) => out.push(payload),
            Err(e) => tracing::warn!(dir = %name, "skipping corrupt stored {what}: {e}"),
        }
    }
    out
}

/// Number of leading [`SedimentreeId`] bytes used as the on-disk bucket name
/// under `trees/`. Two bytes give 65,536 buckets (`0000`..`ffff`).
///
/// Because a `SedimentreeId` is a cryptographic hash, its leading bytes are
/// uniformly distributed, so this prefix shards trees evenly across buckets
/// with no additional hashing. The remaining bytes form the leaf directory
/// name, so the full id is never stored redundantly.
const TREE_BUCKET_PREFIX_BYTES: usize = 2;

/// Errors that can occur during filesystem storage operations.
#[derive(Debug, Error)]
pub enum FsStorageError {
    /// I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Decoding error.
    #[error(transparent)]
    Decode(#[from] DecodeError),

    /// A blocking storage task panicked or was cancelled.
    #[error("blocking storage task failed: {0}")]
    Join(#[from] tokio::task::JoinError),

    /// Signed data is too short to be valid — refusing to write corrupt data.
    #[error("signed data too short: have {have} bytes, need at least {need} bytes")]
    SignedDataTooShort {
        /// Actual size of the signed data.
        have: usize,
        /// Minimum expected size.
        need: usize,
    },
}

/// Filesystem-based storage backend.
///
/// Uses a CAS layout with compound storage (commits/fragments stored with their
/// blobs), sharded one level deep by a hex bucket from the first two bytes of
/// the `SedimentreeId`:
/// ```text
/// root/
/// └── trees/
///     └── {id_prefix_hex}/                   ← bucket: first 2 bytes (4 hex chars)
///         └── {id_remainder_hex}/            ← leaf: remaining 30 bytes (60 hex chars)
///             ├── commits/
///             │   └── {commit_id_hex}/
///             │       ├── {digest_hex}.meta   ← Signed<LooseCommit>
///             │       └── {digest_hex}.blob   ← Blob
///             └── fragments/
///                 └── {fragment_head_hex}/
///                     ├── {digest_hex}.meta   ← Signed<Fragment>
///                     └── {digest_hex}.blob   ← Blob
/// ```
///
/// Deleted directories pass through `root/trash/` on their way out, so a
/// deletion is atomic and survives a crash; opening the storage clears
/// anything left there.
///
/// # Sharing a directory
///
/// Several `FsStorage` instances in one process may share a root. Sharing one
/// across _processes_ works for reads and writes, but gives no crash-ordering
/// guarantee: a save that finds a record already present can't tell whether
/// another process has made it durable yet, and each process's id cache
/// misses trees the others create until it reopens.
#[derive(Debug, Clone)]
pub struct FsStorage {
    root: PathBuf,
    ids_cache: Arc<Mutex<Set<SedimentreeId>>>,
}

impl FsStorage {
    /// Create a new filesystem storage backend at the given root directory.
    ///
    /// # Errors
    ///
    /// Returns an error if the directories cannot be created.
    pub fn new(root: PathBuf) -> Result<Self, FsStorageError> {
        create_dir_all_durable(&root)?;
        create_dir_all_durable(&root.join("trees"))?;
        let trash = root.join(TRASH_DIR);
        create_dir_all_durable(&trash)?;
        clear_trash_sync(&trash);

        let ids_cache = Arc::new(Mutex::new(Self::load_tree_ids(&root)));

        Ok(Self { root, ids_cache })
    }

    /// Returns the root directory of the storage.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn load_tree_ids(root: &Path) -> Set<SedimentreeId> {
        let trees_dir = root.join("trees");
        let mut ids = Set::new();

        // Two-level walk: trees/{bucket}/{leaf}. The bucket is the first
        // `TREE_BUCKET_PREFIX_BYTES` of the id (hex-encoded), the leaf is the
        // remaining bytes. A full id is reconstructed by concatenating the two.
        let Ok(buckets) = std::fs::read_dir(&trees_dir) else {
            return ids;
        };

        for bucket in buckets.flatten() {
            let Ok(bucket_name) = bucket.file_name().into_string() else {
                continue;
            };

            // Bucket dir names are exactly the hex of the prefix bytes.
            if bucket_name.len() != TREE_BUCKET_PREFIX_BYTES * 2 {
                continue;
            }

            let Ok(leaves) = std::fs::read_dir(bucket.path()) else {
                continue;
            };

            for leaf in leaves.flatten() {
                if let Ok(leaf_name) = leaf.file_name().into_string()
                    && let Some(id) = Self::reconstruct_id(&bucket_name, &leaf_name)
                    && has_records(&leaf.path())
                {
                    ids.insert(id);
                }
            }
        }

        ids
    }

    /// Reconstruct a [`SedimentreeId`] from its on-disk bucket + leaf names.
    ///
    /// The bucket holds the hex of the first `TREE_BUCKET_PREFIX_BYTES` of the
    /// id; the leaf holds the hex of the remaining bytes. Concatenating them
    /// yields the full 64-char hex id. Returns `None` for any name that does
    /// not decode to exactly 32 bytes.
    fn reconstruct_id(bucket_name: &str, leaf_name: &str) -> Option<SedimentreeId> {
        let mut full_hex = String::with_capacity(bucket_name.len() + leaf_name.len());
        full_hex.push_str(bucket_name);
        full_hex.push_str(leaf_name);

        let bytes = hex::decode(&full_hex).ok()?;
        let arr: [u8; 32] = bytes.try_into().ok()?;
        Some(SedimentreeId::new(arr))
    }

    fn trash_dir(&self) -> PathBuf {
        self.root.join(TRASH_DIR)
    }

    fn tree_path(&self, id: SedimentreeId) -> PathBuf {
        // Shard into one level of hex buckets: trees/{bucket}/{leaf}. The id is
        // already a cryptographic hash, so its prefix bytes are uniformly
        // distributed — slicing the prefix gives an even fan-out for free with
        // no additional hashing. See the module docs for the rationale.
        let (prefix, rest) = id.as_bytes().split_at(TREE_BUCKET_PREFIX_BYTES);
        let bucket = hex::encode(prefix);
        let leaf = hex::encode(rest);
        self.root.join("trees").join(bucket).join(leaf)
    }

    fn commits_dir(&self, id: SedimentreeId) -> PathBuf {
        self.tree_path(id).join("commits")
    }

    fn fragments_dir(&self, id: SedimentreeId) -> PathBuf {
        self.tree_path(id).join("fragments")
    }

    fn commit_id_dir(&self, id: SedimentreeId, commit_id: CommitId) -> PathBuf {
        self.commits_dir(id).join(hex::encode(commit_id.as_bytes()))
    }

    fn fragment_id_dir(&self, id: SedimentreeId, fragment_head: CommitId) -> PathBuf {
        self.fragments_dir(id)
            .join(hex::encode(fragment_head.as_bytes()))
    }

    fn commit_meta_path(
        &self,
        id: SedimentreeId,
        commit_id: CommitId,
        digest: Digest<LooseCommit>,
    ) -> PathBuf {
        self.commit_id_dir(id, commit_id)
            .join(format!("{}.meta", hex::encode(digest.as_bytes())))
    }

    fn commit_blob_path(
        &self,
        id: SedimentreeId,
        commit_id: CommitId,
        digest: Digest<LooseCommit>,
    ) -> PathBuf {
        self.commit_id_dir(id, commit_id)
            .join(format!("{}.blob", hex::encode(digest.as_bytes())))
    }

    fn fragment_meta_path(
        &self,
        id: SedimentreeId,
        fragment_head: CommitId,
        digest: Digest<Fragment>,
    ) -> PathBuf {
        self.fragment_id_dir(id, fragment_head)
            .join(format!("{}.meta", hex::encode(digest.as_bytes())))
    }

    fn fragment_blob_path(
        &self,
        id: SedimentreeId,
        fragment_head: CommitId,
        digest: Digest<Fragment>,
    ) -> PathBuf {
        self.fragment_id_dir(id, fragment_head)
            .join(format!("{}.blob", hex::encode(digest.as_bytes())))
    }

    /// Record that `sedimentree_id` now has records: create its `commits/`
    /// and `fragments/` directories durably, then add it to the id cache.
    ///
    /// Called only after a durable record write, so the cache never lists a
    /// tree without records. Already-cached ids skip the filesystem entirely.
    async fn register(&self, sedimentree_id: SedimentreeId) -> Result<(), FsStorageError> {
        if self.ids_cache.lock().await.contains(&sedimentree_id) {
            return Ok(());
        }

        let commits_dir = self.commits_dir(sedimentree_id);
        let fragments_dir = self.fragments_dir(sedimentree_id);
        tokio::task::spawn_blocking(move || -> Result<(), FsStorageError> {
            create_dir_all_durable(&commits_dir)?;
            create_dir_all_durable(&fragments_dir)
        })
        .await??;

        self.ids_cache.lock().await.insert(sedimentree_id);
        Ok(())
    }

    /// Parse a hex-encoded directory name into a [`CommitId`].
    ///
    /// Used for both commit and fragment identity subdirectories, since
    /// both are keyed by [`CommitId`] (fragments use their head commit).
    fn parse_commit_id_from_dirname(name: &str) -> Option<CommitId> {
        let bytes = hex::decode(name).ok()?;
        if bytes.len() == 32 {
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&bytes);
            Some(CommitId::new(arr))
        } else {
            None
        }
    }

    /// Resolve paths and validate a loose commit into a [`PendingWrite`].
    ///
    /// Validation (the undersized-`.meta` guard) is pure CPU and runs here,
    /// off the filesystem, so the blocking closure only does I/O.
    fn build_commit_write(
        &self,
        sedimentree_id: SedimentreeId,
        verified: &VerifiedMeta<LooseCommit>,
    ) -> Result<PendingWrite, FsStorageError> {
        let commit_id = verified.payload().head();
        let digest = verified.digest();
        let signed_data = verified.signed().as_bytes().to_vec();
        let min_size = <LooseCommit as DecodeFields>::MIN_SIGNED_SIZE;
        if signed_data.len() < min_size {
            tracing::error!(
                ?sedimentree_id,
                ?digest,
                have = signed_data.len(),
                need = min_size,
                "refusing to write undersized LooseCommit .meta file"
            );
            return Err(FsStorageError::SignedDataTooShort {
                have: signed_data.len(),
                need: min_size,
            });
        }

        Ok(PendingWrite {
            id_dir: self.commit_id_dir(sedimentree_id, commit_id),
            meta_path: self.commit_meta_path(sedimentree_id, commit_id, digest),
            blob_path: self.commit_blob_path(sedimentree_id, commit_id, digest),
            signed_data,
            blob_data: verified.blob().contents().clone(),
        })
    }

    /// Resolve paths and validate a fragment into a [`PendingWrite`].
    fn build_fragment_write(
        &self,
        sedimentree_id: SedimentreeId,
        verified: &VerifiedMeta<Fragment>,
    ) -> Result<PendingWrite, FsStorageError> {
        let fragment_head = verified.payload().head();
        let digest = verified.digest();
        let signed_data = verified.signed().as_bytes().to_vec();
        let min_size = <Fragment as DecodeFields>::MIN_SIGNED_SIZE;
        if signed_data.len() < min_size {
            tracing::error!(
                ?sedimentree_id,
                ?digest,
                have = signed_data.len(),
                need = min_size,
                "refusing to write undersized Fragment .meta file"
            );
            return Err(FsStorageError::SignedDataTooShort {
                have: signed_data.len(),
                need: min_size,
            });
        }

        Ok(PendingWrite {
            id_dir: self.fragment_id_dir(sedimentree_id, fragment_head),
            meta_path: self.fragment_meta_path(sedimentree_id, fragment_head, digest),
            blob_path: self.fragment_blob_path(sedimentree_id, fragment_head, digest),
            signed_data,
            blob_data: verified.blob().contents().clone(),
        })
    }
}

impl Storage<Sendable> for FsStorage {
    type Error = FsStorageError;

    fn save_records(
        &self,
        sedimentree_id: SedimentreeId,
        records: Records,
    ) -> <Sendable as FutureForm>::Future<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            if records.is_empty() {
                return Ok(());
            }
            let (commits, fragments) = records.into_parts();
            let num_commits = commits.len();
            let num_fragments = fragments.len();
            tracing::trace!(
                ?sedimentree_id,
                num_commits,
                num_fragments,
                "FsStorage::save_records"
            );

            // Validate + resolve every item off the filesystem, then persist the
            // whole batch in a single blocking-pool hop, so an N-item save pays
            // the spawn-scheduling cost once instead of once per item.
            let mut items = Vec::with_capacity(num_commits + num_fragments);
            for verified in &commits {
                items.push(self.build_commit_write(sedimentree_id, verified)?);
            }
            for verified in &fragments {
                items.push(self.build_fragment_write(sedimentree_id, verified)?);
            }

            tokio::task::spawn_blocking(move || write_compounds_sync(&items, &IN_FLIGHT)).await??;

            // The tree exists once it has a record. Cached only _after_ the
            // durable write, so a failed save doesn't make it look present.
            self.register(sedimentree_id).await?;

            Ok(())
        })
    }

    fn load_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> <Sendable as FutureForm>::Future<'_, Result<Records, Self::Error>> {
        Sendable::from_future(async move {
            tracing::trace!(
                ?sedimentree_id,
                num_commits = commits.len(),
                num_fragments = fragments.len(),
                "FsStorage::load_records"
            );

            // Read only the requested identity directories; never list the
            // whole tree.
            let id_dirs =
                |ids: Set<CommitId>, id_dir: fn(&Self, SedimentreeId, CommitId) -> PathBuf| {
                    ids.into_iter()
                        .map(|id| (hex::encode(id.as_bytes()), id_dir(self, sedimentree_id, id)))
                        .collect::<Vec<_>>()
                };
            let commit_dirs = id_dirs(commits, Self::commit_id_dir);
            let fragment_dirs = id_dirs(fragments, Self::fragment_id_dir);

            let (raw_commits, raw_fragments) = tokio::try_join!(
                read_compound_dirs_parallel(commit_dirs),
                read_compound_dirs_parallel(fragment_dirs),
            )?;

            Ok(Records::new(
                decode_compounds(raw_commits, sedimentree_id, "loose commit"),
                decode_compounds(raw_fragments, sedimentree_id, "fragment"),
            ))
        })
    }

    fn load_all_records(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Sendable as FutureForm>::Future<'_, Result<Records, Self::Error>> {
        Sendable::from_future(async move {
            tracing::trace!(?sedimentree_id, "FsStorage::load_all_records");

            // List once per kind, then fan the per-record reads across
            // blocking tasks; decode in async land. See
            // `read_all_compound_parallel`.
            let (raw_commits, raw_fragments) = tokio::try_join!(
                read_all_compound_parallel(self.commits_dir(sedimentree_id)),
                read_all_compound_parallel(self.fragments_dir(sedimentree_id)),
            )?;

            Ok(Records::new(
                decode_compounds(raw_commits, sedimentree_id, "loose commit"),
                decode_compounds(raw_fragments, sedimentree_id, "fragment"),
            ))
        })
    }

    fn load_all_record_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Sendable as FutureForm>::Future<'_, Result<RecordHeaders, Self::Error>> {
        Sendable::from_future(async move {
            tracing::trace!(?sedimentree_id, "FsStorage::load_all_record_headers");

            // Read only `.meta` files (blob existence checked, contents not
            // read), then decode payloads: the metadata-only hydration read.
            let (raw_commits, raw_fragments) = tokio::try_join!(
                read_all_metas_parallel(self.commits_dir(sedimentree_id)),
                read_all_metas_parallel(self.fragments_dir(sedimentree_id)),
            )?;

            Ok(RecordHeaders::new(
                decode_metas(raw_commits, "loose commit"),
                decode_metas(raw_fragments, "fragment"),
            ))
        })
    }

    fn delete_sedimentree(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Sendable as FutureForm>::Future<'_, Result<(), Self::Error>> {
        Sendable::from_future(async move {
            tracing::trace!(?sedimentree_id, "FsStorage::delete_sedimentree");

            let tree_dir = self.tree_path(sedimentree_id);
            let trash = self.trash_dir();
            tokio::task::spawn_blocking(move || remove_dir_durable(&tree_dir, &trash)).await??;

            // Only once the deletion is durable: a failed delete must not hide
            // a tree that is still on disk.
            self.ids_cache.lock().await.remove(&sedimentree_id);

            Ok(())
        })
    }

    fn load_all_sedimentree_ids(
        &self,
    ) -> <Sendable as FutureForm>::Future<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Sendable::from_future(async move {
            tracing::trace!("FsStorage::load_all_sedimentree_ids");
            Ok(self.ids_cache.lock().await.clone())
        })
    }

    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Sendable as FutureForm>::Future<'_, Result<bool, Self::Error>> {
        Sendable::from_future(async move {
            tracing::trace!(?sedimentree_id, "FsStorage::contains_sedimentree_id");
            // Single-key check against the in-memory id cache (no directory scan).
            Ok(self.ids_cache.lock().await.contains(&sedimentree_id))
        })
    }
}

impl Storage<Local> for FsStorage {
    type Error = FsStorageError;

    fn save_records(
        &self,
        sedimentree_id: SedimentreeId,
        records: Records,
    ) -> <Local as FutureForm>::Future<'_, Result<(), Self::Error>> {
        Local::from_future(<Self as Storage<Sendable>>::save_records(
            self,
            sedimentree_id,
            records,
        ))
    }

    fn load_records(
        &self,
        sedimentree_id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> <Local as FutureForm>::Future<'_, Result<Records, Self::Error>> {
        Local::from_future(<Self as Storage<Sendable>>::load_records(
            self,
            sedimentree_id,
            commits,
            fragments,
        ))
    }

    fn load_all_records(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Local as FutureForm>::Future<'_, Result<Records, Self::Error>> {
        Local::from_future(<Self as Storage<Sendable>>::load_all_records(
            self,
            sedimentree_id,
        ))
    }

    fn load_all_record_headers(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Local as FutureForm>::Future<'_, Result<RecordHeaders, Self::Error>> {
        Local::from_future(<Self as Storage<Sendable>>::load_all_record_headers(
            self,
            sedimentree_id,
        ))
    }

    fn delete_sedimentree(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Local as FutureForm>::Future<'_, Result<(), Self::Error>> {
        Local::from_future(<Self as Storage<Sendable>>::delete_sedimentree(
            self,
            sedimentree_id,
        ))
    }

    fn load_all_sedimentree_ids(
        &self,
    ) -> <Local as FutureForm>::Future<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Local::from_future(<Self as Storage<Sendable>>::load_all_sedimentree_ids(self))
    }

    fn contains_sedimentree_id(
        &self,
        sedimentree_id: SedimentreeId,
    ) -> <Local as FutureForm>::Future<'_, Result<bool, Self::Error>> {
        Local::from_future(<Self as Storage<Sendable>>::contains_sedimentree_id(
            self,
            sedimentree_id,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use testresult::TestResult;

    fn pending_write(root: &Path) -> PendingWrite {
        let id_dir = root.join("commits").join("aa");
        PendingWrite {
            meta_path: id_dir.join("digest.meta"),
            blob_path: id_dir.join("digest.blob"),
            id_dir,
            signed_data: vec![1, 2, 3],
            blob_data: vec![4, 5],
        }
    }

    fn is_present(staged: &Staged<'_>, expected: bool) -> bool {
        matches!(staged, Staged::Present { durable } if *durable == expected)
    }

    #[test]
    fn a_present_record_is_durable_only_once_no_writer_is_in_flight() -> TestResult {
        let dir = tempfile::tempdir()?;
        let item = pending_write(dir.path());
        let in_flight = InFlight::default();
        write_compound_sync(&item, &in_flight)?;

        assert!(is_present(
            &stage_compound_write_sync(&item, &in_flight)?,
            true
        ));

        let first = in_flight.mark(&item.meta_path);
        let second = in_flight.mark(&item.meta_path);
        assert!(is_present(
            &stage_compound_write_sync(&item, &in_flight)?,
            false
        ));

        drop(first);
        assert!(
            is_present(&stage_compound_write_sync(&item, &in_flight)?, false),
            "still in flight while another writer holds it"
        );

        drop(second);
        assert!(is_present(
            &stage_compound_write_sync(&item, &in_flight)?,
            true
        ));
        Ok(())
    }

    #[test]
    fn a_finished_write_leaves_nothing_in_flight() -> TestResult {
        let dir = tempfile::tempdir()?;
        let item = pending_write(dir.path());
        let in_flight = InFlight::default();
        write_compound_sync(&item, &in_flight)?;
        assert!(!in_flight.contains(&item.meta_path));
        Ok(())
    }
}
