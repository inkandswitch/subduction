//! Best-effort observations are separate from the reliable record stream.
use crate::{runtime::WasmSpawn, subduction::NodeEphemeral};
use alloc::{collections::BTreeMap, rc::Rc, vec::Vec};
use core::cell::{Cell, RefCell};
use futures::{FutureExt, future::AbortHandle};
use sedimentree_core::{id::SedimentreeId, loose_commit::id::CommitId};
use subduction_core::{peer::id::PeerId, spawn::Spawn};

#[derive(Debug)]
pub(crate) enum Event {
    Heads(PeerId, Vec<CommitId>),
    Ephemeral(PeerId, Vec<u8>),
}

type TreeWatches = BTreeMap<SedimentreeId, BTreeMap<u64, async_channel::Sender<Rc<Event>>>>;

#[derive(Clone, Debug, Default)]
pub(crate) struct Events(Rc<State>);
#[derive(Debug, Default)]
struct State {
    next: Cell<u64>,
    closed: Cell<bool>,
    watches: RefCell<TreeWatches>,
    controls: RefCell<BTreeMap<SedimentreeId, (u64, AbortHandle)>>,
}

pub(crate) struct Interest {
    pub(crate) receiver: async_channel::Receiver<Rc<Event>>,
    // Dropping the iterator wakes the membership task even with no active read.
    _release: async_channel::Sender<()>,
}

impl Events {
    pub(crate) fn watch(
        &self,
        id: SedimentreeId,
        stopped: async_channel::Receiver<()>,
        ephemeral: NodeEphemeral,
        spawn: &WasmSpawn,
    ) -> Interest {
        let (sender, receiver) = async_channel::bounded(16);
        let (release, released) = async_channel::bounded(1);
        let key = self.next_key();
        let first = {
            let mut trees = self.0.watches.borrow_mut();
            let watches = trees.entry(id).or_default();
            let first = watches.is_empty();
            watches.insert(key, sender);
            first
        };
        let events = self.clone();
        let worker = spawn.clone();
        if first {
            self.set_interest(id, true, ephemeral.clone(), spawn);
        }
        spawn.spawn(
            async move {
                let released = released.recv();
                let stopped = stopped.recv();
                futures::pin_mut!(released, stopped);
                let _ = futures::future::select(released, stopped).await;
                let last = {
                    let mut trees = events.0.watches.borrow_mut();
                    let Some(watches) = trees.get_mut(&id) else {
                        return;
                    };
                    watches.remove(&key);
                    if watches.is_empty() {
                        trees.remove(&id);
                        true
                    } else {
                        false
                    }
                };
                if last && !events.0.closed.get() {
                    events.set_interest(id, false, ephemeral, &worker);
                }
            }
            .boxed_local(),
        );
        Interest {
            receiver,
            _release: release,
        }
    }

    fn next_key(&self) -> u64 {
        let key = self.0.next.get();
        self.0.next.set(key.wrapping_add(1));
        key
    }

    fn set_interest(
        &self,
        id: SedimentreeId,
        present: bool,
        ephemeral: NodeEphemeral,
        spawn: &WasmSpawn,
    ) {
        // A stuck control send cannot build a queue of transitions for a
        // frequently opened tree. This does not undo a JS send already made.
        let key = self.next_key();
        let events = self.clone();
        let task = spawn.spawn(
            async move {
                ephemeral.set_watch_interest(id.into(), present).await;
                let mut controls = events.0.controls.borrow_mut();
                if controls
                    .get(&id)
                    .is_some_and(|&(current, _)| current == key)
                {
                    controls.remove(&id);
                }
            }
            .boxed_local(),
        );
        if let Some((_, old)) = self.0.controls.borrow_mut().insert(id, (key, task)) {
            old.abort();
        }
    }

    pub(crate) fn emit(&self, id: SedimentreeId, event: impl FnOnce() -> Event) {
        if let Some(watches) = self.0.watches.borrow().get(&id) {
            let event = Rc::new(event());
            for watch in watches.values() {
                // Drop on overflow: auxiliary signals never delay persistence.
                drop(watch.try_send(event.clone()));
            }
        }
    }

    pub(crate) fn close(&self) {
        self.0.closed.set(true);
        self.0.watches.borrow_mut().clear();
        for (_, (_, task)) in core::mem::take(&mut *self.0.controls.borrow_mut()) {
            task.abort();
        }
    }
}
