//! Group-commit writer: coalesces concurrent saves into one redb transaction
//! (one fsync per drain), preserving per-call durability and atomicity.
//!
//! redb has a single database-wide writer and fsyncs on every commit, so a
//! burst of N concurrent [`save_records`] calls would serialize into N
//! fsync'd transactions — the last waits behind every fsync ahead of it.
//!
//! Routing every save through a single task that drains the queue and writes
//! the whole drain in **one** transaction turns N fsyncs into one. There is no
//! added latency: a lone write drains immediately (batch of one), while writes
//! that arrive *during* a commit ride the next drain — the batching window is
//! exactly however long the previous fsync took, self-tuning to the load. A
//! drain stops taking calls once it holds [`WRITER_DRAIN_RECORDS`] records, so
//! one transaction stays bounded; a single larger call drains alone.
//!
//! Durability is unchanged ([`redb::Durability::Immediate`]): a waiter is
//! signalled only after `commit()` returns, and the whole drain is one atomic
//! transaction, so a crash never leaves a partial batch. If the drain fails,
//! each call is retried in its own transaction, so a call is all-or-nothing
//! either way.
//!
//! Each call stages its external blob files before it is queued, so file I/O
//! for a large batch never holds up other calls' commits.
//!
//! [`save_records`]: subduction_core::storage::traits::Storage::save_records

mod ack;

use std::sync::{Arc, Weak};

use redb::{Database, ReadableTable};
use sedimentree_core::id::SedimentreeId;
use tokio::sync::{mpsc, oneshot};

use crate::{
    COMMIT_FIRST, COMMITS, FRAGMENT_FIRST, FRAGMENTS, RedbStorageError, TREES,
    insert::{PendingInsert, insert_compound},
};

use self::ack::Ack;

/// Bounded write queue depth, in calls. When full, callers await on `send` —
/// backpressure that bounds queued work.
pub(crate) const WRITER_QUEUE_CAPACITY: usize = 1024;

/// The most records a drain takes before it stops coalescing, so one
/// transaction (and the time every waiter spends behind it) stays bounded.
pub(crate) const WRITER_DRAIN_RECORDS: usize = 4096;

/// One queued `save_records` call awaiting durability: its records, with
/// external blobs already staged, and the channel to signal its caller once
/// the containing transaction commits (or, on drain failure, once its isolated
/// retry resolves).
pub(crate) struct WriteJob {
    pub(crate) tree: SedimentreeId,
    pub(crate) commits: Vec<PendingInsert>,
    pub(crate) fragments: Vec<PendingInsert>,
    pub(crate) responder: oneshot::Sender<Result<(), RedbStorageError>>,
}

impl WriteJob {
    const fn records(&self) -> usize {
        self.commits.len() + self.fragments.len()
    }
}

/// Spawn the group-commit writer task and return its queue sender.
///
/// Must be called from within a Tokio runtime (writes always are; the redb
/// backend already runs every op on the blocking pool).
///
/// The task holds only a [`Weak`] handle to the database, upgrading per drain,
/// so the last [`RedbStorage`](crate::RedbStorage) drop releases the file lock
/// immediately rather than waiting for the task to notice its queue closed.
pub(crate) fn spawn(db: &Arc<Database>, inline_threshold: usize) -> mpsc::Sender<WriteJob> {
    let (tx, rx) = mpsc::channel(WRITER_QUEUE_CAPACITY);
    tokio::runtime::Handle::current().spawn(run(rx, Arc::downgrade(db), inline_threshold));
    tx
}

/// Drain-and-commit loop. Exits when every sender is dropped (storage closed)
/// or the database has been released, after flushing whatever is already
/// queued.
async fn run(mut rx: mpsc::Receiver<WriteJob>, db: Weak<Database>, inline_threshold: usize) {
    let mut carried: Option<WriteJob> = None;
    loop {
        let first = match carried.take() {
            Some(job) => job,
            None => match rx.recv().await {
                Some(job) => job,
                None => return,
            },
        };
        let jobs = fill_drain(first, &mut rx, &mut carried);
        #[cfg(feature = "metrics")]
        subduction_core::metrics::redb_drain(jobs.iter().map(WriteJob::records).sum());

        // Upgrade only for the write: a live caller awaiting its ack keeps the
        // storage (hence the database) alive, so this succeeds whenever there's
        // real work. It fails only if every caller cancelled and the storage was
        // dropped — then the database is gone and there's nothing to write.
        let Some(db) = db.upgrade() else {
            for job in jobs {
                drop(job.responder.send(Err(RedbStorageError::WriterClosed)));
            }
            return;
        };

        let blocking =
            tokio::task::spawn_blocking(move || write_drain(&db, inline_threshold, jobs));

        match blocking.await {
            // The blocking closure has returned, so the strong `Arc<Database>`
            // it captured is already dropped. Acking only now guarantees a
            // caller that drops its storage the instant it's signalled still
            // releases redb's file lock: this drain no longer holds a handle.
            Ok(acks) => {
                for ack in acks {
                    ack.send();
                }
            }

            Err(join_err) => {
                // The blocking task panicked: its `WriteJob`s (and their
                // responders) were dropped, so callers already observe
                // `WriterClosed` via the closed oneshot. Keep the writer alive.
                tracing::error!(error = %join_err, "redb group-commit writer task panicked");
            }
        }
    }
}

/// Coalesce `first` with whatever is already queued, up to
/// [`WRITER_DRAIN_RECORDS`] records. A call that would overflow the budget is
/// left in `carried` to open the next drain; `first` is always taken, so a
/// single larger call drains alone.
fn fill_drain(
    first: WriteJob,
    rx: &mut mpsc::Receiver<WriteJob>,
    carried: &mut Option<WriteJob>,
) -> Vec<WriteJob> {
    let mut records = first.records();
    let mut jobs = vec![first];
    while records < WRITER_DRAIN_RECORDS {
        let Ok(job) = rx.try_recv() else { break };
        if records + job.records() > WRITER_DRAIN_RECORDS {
            *carried = Some(job);
            break;
        }
        records += job.records();
        jobs.push(job);
    }
    jobs
}

/// Write a whole drain in one transaction, returning each waiter's channel
/// paired with its result for the caller to deliver *after* this function's
/// strong [`Database`] handle is dropped (see [`Ack`]).
///
/// On a drain failure, fall back to writing each call in its own transaction
/// so one poison call can't fail unrelated writes — and each caller gets its
/// own real error (`RedbStorageError` is not `Clone`, so a shared result can't
/// be fanned out).
///
/// Runs on the blocking pool.
fn write_drain(db: &Database, inline_threshold: usize, jobs: Vec<WriteJob>) -> Vec<Ack> {
    #[cfg(feature = "metrics")]
    let _blocking = crate::BlockingGuard::new();

    match flush(db, inline_threshold, &jobs) {
        Ok(()) => jobs
            .into_iter()
            .map(|job| Ack::new(job.responder, Ok(())))
            .collect(),

        Err(_drain_err) => jobs
            .into_iter()
            .map(|job| {
                let result = flush(db, inline_threshold, core::slice::from_ref(&job));
                Ack::new(job.responder, result)
            })
            .collect(),
    }
}

/// Insert every call's records, and each call's tree id, in one transaction.
/// External blobs must already be staged.
fn flush(
    db: &Database,
    inline_threshold: usize,
    jobs: &[WriteJob],
) -> Result<(), RedbStorageError> {
    let txn = db.begin_write()?;
    {
        let mut trees = txn.open_table(TREES)?;
        let mut commits = txn.open_table(COMMITS)?;
        let mut fragments = txn.open_table(FRAGMENTS)?;
        let mut commit_first = txn.open_table(COMMIT_FIRST)?;
        let mut fragment_first = txn.open_table(FRAGMENT_FIRST)?;
        for job in jobs {
            // A redundant insert would still rewrite the index's leaf page.
            if trees.get(job.tree.as_bytes())?.is_none() {
                trees.insert(job.tree.as_bytes(), ())?;
            }
            for insert in &job.commits {
                insert_compound(&mut commits, &mut commit_first, insert, inline_threshold)?;
            }
            for insert in &job.fragments {
                insert_compound(
                    &mut fragments,
                    &mut fragment_first,
                    insert,
                    inline_threshold,
                )?;
            }
        }
    }
    txn.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use sedimentree_core::id::SedimentreeId;
    use testresult::TestResult;
    use tokio::sync::{mpsc, oneshot};

    use super::{WRITER_DRAIN_RECORDS, WriteJob, fill_drain};
    use crate::insert::PendingInsert;

    fn job(records: usize) -> WriteJob {
        let (responder, _rx) = oneshot::channel();
        WriteJob {
            tree: SedimentreeId::new([1; 32]),
            commits: (0..records).map(|_| PendingInsert::empty()).collect(),
            fragments: Vec::new(),
            responder,
        }
    }

    /// Drains the queue the way `run` does, returning each drain's sizes.
    fn drains(sizes: &[usize]) -> TestResult<Vec<Vec<usize>>> {
        let (tx, mut rx) = mpsc::channel(sizes.len().max(1));
        for &size in sizes {
            tx.try_send(job(size)).map_err(|_| "queue full")?;
        }
        drop(tx);
        let mut carried = None;
        let mut out = Vec::new();
        while let Some(first) = carried.take().or_else(|| rx.try_recv().ok()) {
            let jobs = fill_drain(first, &mut rx, &mut carried);
            out.push(jobs.iter().map(WriteJob::records).collect());
        }
        Ok(out)
    }

    #[test]
    fn small_calls_share_one_drain() -> TestResult {
        assert_eq!(drains(&[1, 1, 40, 1])?, vec![vec![1, 1, 40, 1]]);
        Ok(())
    }

    #[test]
    fn a_call_that_would_overflow_the_budget_opens_the_next_drain() -> TestResult {
        let near = WRITER_DRAIN_RECORDS - 10;
        assert_eq!(drains(&[near, 20, 5])?, vec![vec![near], vec![20, 5]]);
        assert_eq!(drains(&[near, 10, 1])?, vec![vec![near, 10], vec![1]]);
        Ok(())
    }

    #[test]
    fn a_call_larger_than_the_budget_drains_alone() -> TestResult {
        let big = WRITER_DRAIN_RECORDS + 1;
        assert_eq!(drains(&[1, big, 1])?, vec![vec![1], vec![big], vec![1]]);
        Ok(())
    }
}
