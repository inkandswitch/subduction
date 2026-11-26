use alloc::collections::VecDeque;
use core::mem;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Delivery<I, C> {
    Change(I),
    Checkpoint(C),
    NeedSnapshot,
}

#[derive(Debug)]
enum State<I, C> {
    Live {
        items: VecDeque<(I, usize)>,
        bytes: usize,
        checkpoints: VecDeque<(usize, C)>,
    },
    /// Changes were lost. The checkpoints wait for the recovery scan, so
    /// their positions in the discarded change queue no longer matter.
    NeedSnapshot { checkpoints: VecDeque<C> },
}

/// Nonblocking handoff from a producer of changes and checkpoints to one reader.
/// Serialize calls externally, e.g. under the lock that validates storage reads.
/// This buffer owns neither a task nor a wakeup mechanism.
///
/// Changes are incremental; checkpoints are complete replacement values. Keep
/// the oldest pending checkpoint (so initial progress is visible) and the latest.
/// Positions count preceding pending changes, not wall-clock or revision numbers.
#[derive(Debug)]
pub(crate) struct CheckpointedBuffer<I, C> {
    state: State<I, C>,
    max_items: usize,
    max_bytes: usize,
}

impl<I, C> CheckpointedBuffer<I, C> {
    pub(crate) const fn new(max_items: usize, max_bytes: usize) -> Self {
        Self {
            state: State::Live {
                items: VecDeque::new(),
                bytes: 0,
                checkpoints: VecDeque::new(),
            },
            max_items,
            max_bytes,
        }
    }

    /// Clone only items that actually fit in the pending budget.
    pub(crate) fn push(&mut self, item: &I, size: usize)
    where
        I: Clone,
    {
        let State::Live { items, bytes, .. } = &mut self.state else {
            return;
        };
        if items.len() == self.max_items || size > self.max_bytes - *bytes {
            self.invalidate();
        } else {
            items.push_back((item.clone(), size));
            *bytes += size;
        }
    }

    pub(crate) fn checkpoint(&mut self, value: C) {
        match &mut self.state {
            State::Live {
                items, checkpoints, ..
            } => keep_first_and_latest(checkpoints, (items.len(), value)),
            State::NeedSnapshot { checkpoints } => keep_first_and_latest(checkpoints, value),
        }
    }

    pub(crate) fn invalidate(&mut self) {
        let State::Live { checkpoints, .. } = &mut self.state else {
            return;
        };
        self.state = State::NeedSnapshot {
            checkpoints: mem::take(checkpoints)
                .into_iter()
                .map(|(_, value)| value)
                .collect(),
        };
    }

    /// Caller validated a read covering *all* currently pending changes and
    /// must replay it before consuming more deliveries. Checkpoints survive.
    pub(crate) fn snapshot_accepted(&mut self) {
        match &mut self.state {
            State::Live {
                items,
                bytes,
                checkpoints,
            } => {
                items.clear();
                *bytes = 0;
                for (before, _) in checkpoints {
                    *before = 0;
                }
            }
            State::NeedSnapshot { checkpoints } => {
                self.state = State::Live {
                    items: VecDeque::new(),
                    bytes: 0,
                    checkpoints: mem::take(checkpoints)
                        .into_iter()
                        .map(|value| (0, value))
                        .collect(),
                };
            }
        }
    }

    pub(crate) fn take(&mut self) -> Option<Delivery<I, C>> {
        let State::Live {
            items,
            bytes,
            checkpoints,
        } = &mut self.state
        else {
            return Some(Delivery::NeedSnapshot);
        };
        if matches!(checkpoints.front(), Some((0, _))) {
            return checkpoints
                .pop_front()
                .map(|(_, value)| Delivery::Checkpoint(value));
        }
        let (item, size) = items.pop_front()?;
        *bytes -= size;
        for (before, _) in checkpoints {
            *before -= 1;
        }
        Some(Delivery::Change(item))
    }
}

fn keep_first_and_latest<T>(checkpoints: &mut VecDeque<T>, latest: T) {
    if checkpoints.len() == 2 {
        checkpoints.pop_back();
    }
    checkpoints.push_back(latest);
}

#[cfg(test)]
mod tests {
    use super::{CheckpointedBuffer, Delivery::*};

    #[test]
    fn overflow_requires_a_snapshot_before_releasing_any_checkpoint() {
        let mut q = CheckpointedBuffer::new(8, 4);
        q.push(&'a', 3);
        q.checkpoint(1);
        q.push(&'b', 2);
        q.checkpoint(2);
        assert_eq!(q.take(), Some(NeedSnapshot));
        q.push(&'c', 1);
        assert_eq!(q.take(), Some(NeedSnapshot));
        q.snapshot_accepted();
        q.push(&'d', 4);
        assert_eq!(q.take(), Some(Checkpoint(1)));
        assert_eq!(q.take(), Some(Checkpoint(2)));
        assert_eq!(q.take(), Some(Change('d')));
        assert_eq!(q.take(), None);
    }

    #[test]
    fn checkpoints_coalesce_while_waiting_for_a_snapshot() {
        let mut q = CheckpointedBuffer::new(2, 2);
        q.push(&'a', 1);
        q.checkpoint(1);
        q.checkpoint(2);
        q.invalidate();
        q.checkpoint(3);
        q.invalidate();
        q.checkpoint(4);
        assert_eq!(q.take(), Some(NeedSnapshot));
        q.snapshot_accepted();
        assert_eq!(q.take(), Some(Checkpoint(1)));
        assert_eq!(q.take(), Some(Checkpoint(4)));
        assert_eq!(q.take(), None);
    }

    #[test]
    fn accepting_a_snapshot_while_live_clears_changes_but_keeps_checkpoints() {
        let mut q = CheckpointedBuffer::new(2, 2);
        q.push(&'a', 1);
        q.checkpoint(1);
        q.push(&'b', 1);
        q.checkpoint(2);
        q.snapshot_accepted();
        q.push(&'c', 2);
        assert_eq!(q.take(), Some(Checkpoint(1)));
        assert_eq!(q.take(), Some(Checkpoint(2)));
        assert_eq!(q.take(), Some(Change('c')));
        assert_eq!(q.take(), None);
    }

    #[test]
    fn progress_during_stall_keeps_first_and_latest_behind_their_changes() {
        let mut q = CheckpointedBuffer::new(2, 2);
        q.checkpoint(1);
        q.push(&'a', 1);
        q.checkpoint(2);
        q.push(&'b', 1);
        q.checkpoint(3);
        assert_eq!(q.take(), Some(Checkpoint(1)));
        assert_eq!(q.take(), Some(Change('a')));
        assert_eq!(q.take(), Some(Change('b')));
        assert_eq!(q.take(), Some(Checkpoint(3)));
        assert_eq!(q.take(), None);
    }
}
