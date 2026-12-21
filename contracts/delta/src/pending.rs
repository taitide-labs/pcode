//! Slow-consumer pending operation queue with leaf folding and overflow fallback.

use std::collections::BTreeMap;
use std::mem;

use crate::{JsonValue, NonEmptyPath, Op, is_primitive, is_replace};

/// Pending op threshold past which the queue degrades to a full root replacement.
pub const MAX_PENDING_OPS: usize = 10_000;

/// Output of [`PendingOps::take`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingTake {
    /// Folded operations ready to replay.
    Ops(Vec<Op>),
    /// Queue overflowed [`MAX_PENDING_OPS`]; caller should emit `Op::ReplaceRoot(current)`.
    Replace,
}

#[derive(Debug, Clone)]
struct Folding {
    ops: Vec<Op>,
    leaves: BTreeMap<NonEmptyPath, usize>,
}

#[derive(Debug, Default, Clone)]
enum State {
    #[default]
    Empty,
    Batch(Vec<Op>),
    Folding(Folding),
    Replace,
}

/// Accumulates and folds delta batches for a slow consumer.
#[derive(Debug, Default, Clone)]
pub struct PendingOps {
    state: State,
}

impl PendingOps {
    /// Creates an empty pending queue.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: State::Empty,
        }
    }

    /// Pushes one committed batch into the queue.
    pub fn push(&mut self, ops: &[Op]) {
        if ops.is_empty() {
            return;
        }
        if ops.first().is_some_and(is_replace) {
            self.state = State::Batch(ops.to_vec());
            return;
        }
        let prev = mem::take(&mut self.state);
        self.state = match prev {
            State::Empty => State::Batch(ops.to_vec()),
            State::Batch(first) => {
                let mut folding = Folding {
                    ops: Vec::with_capacity(first.len().saturating_add(ops.len())),
                    leaves: BTreeMap::new(),
                };
                if fold_into(&first, &mut folding) && fold_into(ops, &mut folding) {
                    State::Folding(folding)
                } else {
                    State::Replace
                }
            }
            State::Folding(mut folding) => {
                if fold_into(ops, &mut folding) {
                    State::Folding(folding)
                } else {
                    State::Replace
                }
            }
            State::Replace => State::Replace,
        };
    }

    /// Returns the number of pending operations after folding (1 when overflowed).
    #[must_use]
    pub fn len(&self) -> usize {
        match &self.state {
            State::Empty => 0,
            State::Batch(ops) => ops.len(),
            State::Folding(folding) => folding.ops.len(),
            State::Replace => 1,
        }
    }

    /// Returns true if no operations are pending.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        matches!(self.state, State::Empty)
    }

    /// Drains all pending operations and resets the queue to empty.
    pub fn take(&mut self) -> PendingTake {
        match mem::take(&mut self.state) {
            State::Empty => PendingTake::Ops(Vec::new()),
            State::Batch(ops) => PendingTake::Ops(ops),
            State::Folding(folding) => PendingTake::Ops(folding.ops),
            State::Replace => PendingTake::Replace,
        }
    }
}

fn fold_into(ops: &[Op], folding: &mut Folding) -> bool {
    for op in ops {
        match op {
            Op::ReplaceRoot(_) => {
                folding.ops.clear();
                folding.leaves.clear();
            }
            Op::AppendString { path, .. } => {
                if merge_leaf(path, op, folding) {
                    continue;
                }
            }
            Op::Set { path, value } => {
                if is_primitive(value) {
                    if merge_leaf(path, op, folding) {
                        continue;
                    }
                } else {
                    folding.leaves.clear();
                }
            }
            Op::Delete { .. }
            | Op::TruncateString { .. }
            | Op::SpliceArray { .. }
            | Op::PermuteArray { .. } => {
                folding.leaves.clear();
            }
        }
        folding.ops.push(op.clone());
        if folding.ops.len() > MAX_PENDING_OPS {
            return false;
        }
    }
    true
}

fn merge_leaf(path: &NonEmptyPath, next: &Op, folding: &mut Folding) -> bool {
    if let Some(&slot_idx) = folding.leaves.get(path)
        && let Some(slot) = folding.ops.get_mut(slot_idx)
        && let Some(merged) = try_merge_pair(slot, next)
    {
        *slot = merged;
        return true;
    }
    folding.leaves.insert(path.clone(), folding.ops.len());
    false
}

fn try_merge_pair(prev: &Op, next: &Op) -> Option<Op> {
    match (prev, next) {
        (Op::AppendString { path, text: a }, Op::AppendString { text: b, .. }) => {
            let mut joined = String::with_capacity(a.len().saturating_add(b.len()));
            joined.push_str(a);
            joined.push_str(b);
            Some(Op::AppendString {
                path: path.clone(),
                text: joined,
            })
        }
        (
            Op::Set {
                path,
                value: JsonValue::String(a),
            },
            Op::AppendString { text: b, .. },
        ) => {
            let mut joined = String::with_capacity(a.len().saturating_add(b.len()));
            joined.push_str(a);
            joined.push_str(b);
            Some(Op::Set {
                path: path.clone(),
                value: JsonValue::String(joined),
            })
        }
        (Op::Set { .. } | Op::AppendString { .. }, Op::Set { path, value }) => Some(Op::Set {
            path: path.clone(),
            value: value.clone(),
        }),
        (_, _) => None,
    }
}
