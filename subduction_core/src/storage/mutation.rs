//! The mutation vocabulary shared by managed put and delete capabilities.
//!
//! Backends only persist data. A node gives its powerbox a `Submission`: a
//! handle to the node's mutation worker, which capabilities use to submit
//! persistence and cache completion together. The worker runs on the existing
//! spawner, not another executor or registry, and spawns one task per mutation.
//! Every powerbox is constructed with its worker; mutations never execute inline.

pub(crate) mod admission;
pub use admission::{MutationBarrier, PersistenceFailure};

use super::{fetcher::Fetcher, state::TreeCoordination, traits::Storage};
use crate::minimized_tree_store::MinimizedTreeStore;
use alloc::{
    string::{String, ToString},
    sync::Arc,
    vec::Vec,
};
use future_form::FutureForm;
use sedimentree_core::{
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
    sedimentree::Sedimentree,
};
use subduction_crypto::verified_meta::VerifiedMeta;

/// A backend failure or loss of the node-owned mutation driver.
#[derive(Debug, thiserror::Error)]
pub enum MutationError<E> {
    /// Persistence failed; effects may be partial.
    #[error(transparent)]
    Storage(E),
    /// Admission closed or the executor dropped the mutation driver.
    #[error("storage mutation interrupted")]
    Closed,
    /// An intervening local deletion retired the operation's tree generation.
    #[error("storage mutation superseded by deletion")]
    Superseded,
    /// A local delete is in progress for this tree.
    #[error("local deletion in progress")]
    Deleting,
    /// A preceding overlapping write failed; this operation may have persisted.
    #[error("an earlier store to this document failed: {0}")]
    Earlier(String),
    /// Local input could not be prepared for persistence.
    #[error(transparent)]
    BlobMismatch(subduction_crypto::verified_meta::BlobMismatch),
}
impl<E> From<E> for MutationError<E> {
    fn from(error: E) -> Self {
        Self::Storage(error)
    }
}

pub(crate) enum Operation {
    Commit(VerifiedMeta<LooseCommit>),
    Fragment(VerifiedMeta<Fragment>),
    Batch {
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
        if_absent: bool,
    },
    Register,
    DeleteCommit(CommitId),
    DeleteCommits,
    DeleteFragment(CommitId),
    DeleteFragments,
    DeleteId,
    DeleteTree,
}
impl Operation {
    pub(crate) const fn exclusive(&self) -> bool {
        matches!(
            self,
            Self::DeleteTree
                | Self::Batch {
                    if_absent: true,
                    ..
                }
        )
    }

    pub(crate) const fn requires_absent(&self) -> bool {
        matches!(
            self,
            Self::Batch {
                if_absent: true,
                ..
            }
        )
    }

    pub(crate) fn items(&self) -> Option<Vec<crate::watch::StoredItem>> {
        use crate::{
            storage::state::{MAX_PENDING_BYTES, MAX_PENDING_ITEMS},
            watch::{StoredItem, item_size},
        };
        let (count, bytes) = match self {
            Self::Commit(v) => (1, item_size(v)),
            Self::Fragment(v) => (1, item_size(v)),
            Self::Batch {
                commits, fragments, ..
            } => (
                commits.len().saturating_add(fragments.len()),
                commits
                    .iter()
                    .map(item_size)
                    .chain(fragments.iter().map(item_size))
                    .fold(0usize, usize::saturating_add),
            ),
            Self::Register => return Some(Vec::new()),
            Self::DeleteCommit(_)
            | Self::DeleteCommits
            | Self::DeleteFragment(_)
            | Self::DeleteFragments
            | Self::DeleteId
            | Self::DeleteTree => return None,
        };
        // Do not clone a batch just to discover it exceeds the queue budget.
        if count > MAX_PENDING_ITEMS || bytes > MAX_PENDING_BYTES {
            return None;
        }
        match self {
            Self::Commit(v) => Some(alloc::vec![StoredItem::Commit(Arc::new(v.clone()))]),
            Self::Fragment(v) => Some(alloc::vec![StoredItem::Fragment(Arc::new(v.clone()))]),
            Self::Batch {
                commits, fragments, ..
            } => Some(
                commits
                    .iter()
                    .cloned()
                    .map(|v| StoredItem::Commit(Arc::new(v)))
                    .chain(
                        fragments
                            .iter()
                            .cloned()
                            .map(|v| StoredItem::Fragment(Arc::new(v))),
                    )
                    .collect(),
            ),
            Self::Register
            | Self::DeleteCommit(_)
            | Self::DeleteCommits
            | Self::DeleteFragment(_)
            | Self::DeleteFragments
            | Self::DeleteId
            | Self::DeleteTree => None,
        }
    }

    pub(crate) fn update(&self) -> Option<Sedimentree> {
        match self {
            Self::Commit(v) => Some(Sedimentree::new(
                Vec::new(),
                alloc::vec![v.payload().clone()],
            )),
            Self::Fragment(v) => Some(Sedimentree::new(
                alloc::vec![v.payload().clone()],
                Vec::new(),
            )),
            Self::Batch {
                commits, fragments, ..
            } => Some(Sedimentree::new(
                fragments.iter().map(|v| v.payload().clone()).collect(),
                commits.iter().map(|v| v.payload().clone()).collect(),
            )),
            Self::Register => Some(Sedimentree::default()),
            Self::DeleteCommit(_)
            | Self::DeleteCommits
            | Self::DeleteFragment(_)
            | Self::DeleteFragments
            | Self::DeleteId
            | Self::DeleteTree => None,
        }
    }
    pub(crate) async fn persist<Async: FutureForm, Store: Storage<Async>>(
        self,
        storage: &Store,
        id: SedimentreeId,
    ) -> Result<usize, Store::Error> {
        match self {
            Self::Commit(v) => storage.save_loose_commit(id, v).await?,
            Self::Fragment(v) => storage.save_fragment(id, v).await?,
            Self::Batch {
                commits, fragments, ..
            } => {
                return storage.save_batch(id, commits, fragments).await;
            }
            Self::Register => storage.save_sedimentree_id(id).await?,
            Self::DeleteCommit(head) => storage.delete_loose_commit(id, head).await?,
            Self::DeleteCommits => storage.delete_loose_commits(id).await?,
            Self::DeleteFragment(head) => storage.delete_fragment(id, head).await?,
            Self::DeleteFragments => storage.delete_fragments(id).await?,
            Self::DeleteId => storage.delete_sedimentree_id(id).await?,
            Self::DeleteTree => {
                storage.delete_loose_commits(id).await?;
                storage.delete_fragments(id).await?;
                storage.delete_sedimentree_id(id).await?;
            }
        }
        Ok(1)
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "keep verified inbound operations allocation-free at submission"
)]
pub(crate) enum Request<Async: FutureForm, Error: 'static> {
    Ready(Operation),
    Prepare {
        exclusive: bool,
        work: Async::Future<'static, Result<Operation, MutationError<Error>>>,
        committed: Async::Future<'static, ()>,
    },
}
impl<Async: FutureForm, Error: 'static> Request<Async, Error> {
    pub(crate) const fn exclusive(&self) -> bool {
        match self {
            Self::Ready(operation) => operation.exclusive(),
            Self::Prepare { exclusive, .. } => *exclusive,
        }
    }
    pub(crate) const fn requires_absent(&self) -> bool {
        match self {
            Self::Ready(operation) => operation.requires_absent(),
            Self::Prepare { exclusive, .. } => *exclusive,
        }
    }
    pub(crate) const fn delete(&self) -> bool {
        matches!(self, Self::Ready(Operation::DeleteTree))
    }
    pub(crate) const fn local(&self) -> bool {
        matches!(self, Self::Prepare { .. })
    }
}

/// A request already admitted to its tree's persistence lane.
pub(crate) struct Queued<Async: FutureForm, Store: Storage<Async>> {
    pub(crate) fetcher: Fetcher<Async, Store>,
    pub(crate) request: Request<Async, Store::Error>,
    pub(crate) admitted: admission::Admitted,
    pub(crate) reply: async_channel::Sender<Result<usize, MutationError<Store::Error>>>,
    pub(crate) active: CloseOnLoss,
}

impl<Async: FutureForm, Store: Storage<Async>> Queued<Async, Store> {
    pub(crate) async fn execute<Trees: MinimizedTreeStore<Async>>(
        self,
        minimized_tree_store: Trees,
    ) {
        let Self {
            fetcher,
            request: operation,
            mut admitted,
            reply: sender,
            mut active,
        } = self;
        let local = operation.local();
        let delete = operation.delete();
        let conditional = operation.requires_absent();
        if !admitted.turn().await {
            drop(sender.try_send(Err(MutationError::Closed)));
            return;
        }
        let condition = if conditional {
            fetcher.contains_sedimentree_id().await
        } else {
            Ok(false)
        };
        let prepared = match condition {
            Ok(true) => {
                drop(sender.try_send(Ok(0)));
                active.completed();
                admitted.settle(None, None);
                return;
            }
            Ok(false) => match operation {
                Request::Ready(operation) => Ok((operation, None)),
                Request::Prepare {
                    work, committed, ..
                } => work.await.map(|op| (op, Some(committed))),
            },
            Err(error) => Err(MutationError::Storage(error)),
        };
        let (operation, committed) = match prepared {
            Ok(operation) => operation,
            Err(error) => {
                let earlier = admitted.wait_to_acknowledge().await;
                let message = ToString::to_string(&error);
                drop(sender.try_send(Err(error)));
                active.completed();
                admitted.settle(Some(message), earlier);
                return;
            }
        };
        let tracked = fetcher.coordination().track_mutation();
        let update = operation.update();
        // Avoid notification clones when nobody observes this tree.
        // A watcher joining mid-write waits for settlement, then scans.
        let items = if tracked.observed() {
            operation.items()
        } else {
            None
        };
        let result = tracked
            .persist(
                &minimized_tree_store,
                async {
                    let result = operation
                        .persist::<Async, Store>(fetcher.storage(), fetcher.sedimentree_id())
                        .await?;
                    // A successful conditional save is distinct from
                    // conflict even if the backend returns zero.
                    Ok(if conditional { result.max(1) } else { result })
                },
                update,
                items,
            )
            .await
            .map_err(MutationError::Storage);
        let error = result.as_ref().err().map(ToString::to_string);
        if result.is_ok()
            && let Some(committed) = committed
        {
            committed.await;
        }
        let earlier = admitted.wait_to_acknowledge().await;
        let ack = if local && result.is_ok() {
            earlier
                .clone()
                .map_or(result, |error| Err(MutationError::Earlier(error)))
        } else {
            result
        };
        drop(sender.try_send(ack));
        active.completed();
        admitted.settle(error, if delete { None } else { earlier });
    }
}

// A request can be lost before the storage phase installs its tracked write.
// Close validity on driver loss without marking the tree busy during signing.
pub(crate) struct CloseOnLoss(Option<TreeCoordination>);

impl CloseOnLoss {
    pub(crate) fn completed(&mut self) {
        self.0 = None;
    }
}

impl Drop for CloseOnLoss {
    fn drop(&mut self) {
        if let Some(coordination) = &self.0 {
            coordination.close();
        }
    }
}

// Dropping the last channel receiver closes the channel, but senders may
// still retain queued messages. Return those requests to their loss guards
// immediately, so neither acknowledgments nor flush can be stranded.
pub(crate) struct MutationInbox<T>(pub(crate) async_channel::Receiver<T>);

impl<T> core::ops::Deref for MutationInbox<T> {
    type Target = async_channel::Receiver<T>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> Drop for MutationInbox<T> {
    fn drop(&mut self) {
        self.0.close();
        while self.0.try_recv().is_ok() {}
    }
}

/// Starts a not-yet-running worker on the node's spawner.
pub(crate) type SpawnWorker<Async> =
    dyn Fn(<Async as FutureForm>::Future<'static, ()>) + Send + Sync;

/// The capabilities' handle to the node's mutation worker.
///
/// The worker owns the minimized tree store and the spawner, so this handle
/// is `Send` exactly when its requests and the pending worker future are:
/// always on `Sendable`, and on `Local` without requiring a thread-safe store.
/// The worker starts on the first submission, so building a node does not
/// need a running executor.
pub(crate) struct Submission<Async: FutureForm, Store: Storage<Async>> {
    requests: async_channel::Sender<Queued<Async, Store>>,
    start: Arc<Start<Async>>,
}

struct Start<Async: FutureForm> {
    worker: spin::Mutex<Option<Async::Future<'static, ()>>>,
    spawn: Arc<SpawnWorker<Async>>,
}

impl<Async: FutureForm, Store: Storage<Async>> Submission<Async, Store> {
    /// A handle to `worker`, which must serve the receiving end of
    /// `requests`. `spawn` starts it on the first submission.
    pub(crate) fn new(
        requests: async_channel::Sender<Queued<Async, Store>>,
        worker: Async::Future<'static, ()>,
        spawn: Arc<SpawnWorker<Async>>,
    ) -> Self {
        Self {
            requests,
            start: Arc::new(Start {
                worker: spin::Mutex::new(Some(worker)),
                spawn,
            }),
        }
    }

    pub(crate) fn submit(
        &self,
        fetcher: Fetcher<Async, Store>,
        request: Request<Async, Store::Error>,
    ) -> async_channel::Receiver<Result<usize, MutationError<Store::Error>>> {
        let (reply, receiver) = async_channel::bounded(1);
        let coordination = fetcher.coordination().clone();
        let admitted = match coordination.admit_mutation(
            request.exclusive(),
            request.delete(),
            request.local(),
            fetcher.expected_epoch.as_deref(),
        ) {
            Ok(admitted) => admitted,
            Err(rejected) => {
                let error = match rejected {
                    admission::Rejected::Closed => MutationError::Closed,
                    admission::Rejected::Deleting => MutationError::Deleting,
                    admission::Rejected::Superseded => MutationError::Superseded,
                };
                drop(reply.try_send(Err(error)));
                return receiver;
            }
        };
        let queued = Queued {
            fetcher,
            request,
            admitted,
            reply,
            active: CloseOnLoss(Some(coordination)),
        };
        if self.requests.try_send(queued).is_ok() {
            self.start_worker();
        }
        receiver
    }

    fn start_worker(&self) {
        let worker = self.start.worker.lock().take();
        if let Some(worker) = worker {
            (self.start.spawn)(worker);
        }
    }
}

impl<Async: FutureForm, Store: Storage<Async>> Clone for Submission<Async, Store> {
    fn clone(&self) -> Self {
        Self {
            requests: self.requests.clone(),
            start: self.start.clone(),
        }
    }
}

pub(crate) async fn apply<Async: FutureForm, Store: Storage<Async>>(
    submission: &Submission<Async, Store>,
    fetcher: Fetcher<Async, Store>,
    operation: Operation,
) -> Result<usize, MutationError<Store::Error>> {
    submission
        .submit(fetcher, Request::Ready(operation))
        .recv()
        .await
        .unwrap_or(Err(MutationError::Closed))
}
