use std::collections::BTreeMap;
use std::mem;

use crate::{JsonValue, NonEmptyPath, Op, is_primitive, is_replace};

pub const MAX_PENDING_OPS: usize = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingTake {
    Ops(Vec<Op>),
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

#[derive(Debug, Default, Clone)]
pub struct PendingOps {
    state: State,
}

impl PendingOps {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: State::Empty,
        }
    }

    pub fn push_append_text(&mut self, path: &NonEmptyPath, chunk: &str) {
        if chunk.is_empty() {
            return;
        }
        match &mut self.state {
            State::Empty => {
                self.state = State::Batch(vec![Op::AppendString {
                    path: path.clone(),
                    text: chunk.to_owned(),
                }]);
            }
            State::Batch(ops) => {
                if let [
                    Op::AppendString {
                        path: prev_path,
                        text,
                    },
                ] = ops.as_mut_slice()
                    && prev_path == path
                {
                    text.push_str(chunk);
                    return;
                }
                let prev = mem::take(ops);
                let mut folding = Folding {
                    ops: Vec::with_capacity(prev.len().saturating_add(1)),
                    leaves: BTreeMap::new(),
                };
                if fold_into(&prev, &mut folding) && fold_append_str(path, chunk, &mut folding) {
                    self.state = State::Folding(folding);
                } else {
                    self.state = State::Replace;
                }
            }
            State::Folding(folding) => {
                if !fold_append_str(path, chunk, folding) {
                    self.state = State::Replace;
                }
            }
            State::Replace => {}
        }
    }

    pub fn push(&mut self, ops: &[Op]) {
        if ops.is_empty() {
            return;
        }
        if ops.len() > MAX_PENDING_OPS {
            self.state = State::Replace;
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

    #[must_use]
    pub fn len(&self) -> usize {
        match &self.state {
            State::Empty => 0,
            State::Batch(ops) => ops.len(),
            State::Folding(folding) => folding.ops.len(),
            State::Replace => 1,
        }
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        matches!(self.state, State::Empty)
    }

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

fn fold_append_str(path: &NonEmptyPath, chunk: &str, folding: &mut Folding) -> bool {
    if let Some(&slot_idx) = folding.leaves.get(path)
        && let Some(slot) = folding.ops.get_mut(slot_idx)
    {
        match slot {
            Op::AppendString { text, .. }
            | Op::Set {
                value: JsonValue::String(text),
                ..
            } => {
                text.push_str(chunk);
                return true;
            }
            Op::ReplaceRoot(_)
            | Op::Set { .. }
            | Op::Delete { .. }
            | Op::TruncateString { .. }
            | Op::SpliceArray { .. }
            | Op::PermuteArray { .. } => {}
        }
    }
    let idx = folding.ops.len();
    folding.leaves.insert(path.clone(), idx);
    folding.ops.push(Op::AppendString {
        path: path.clone(),
        text: chunk.to_owned(),
    });
    folding.ops.len() <= MAX_PENDING_OPS
}

fn merge_leaf(path: &NonEmptyPath, next: &Op, folding: &mut Folding) -> bool {
    if let Some(&slot_idx) = folding.leaves.get(path)
        && let Some(slot) = folding.ops.get_mut(slot_idx)
        && try_merge_in_place(slot, next)
    {
        return true;
    }
    folding.leaves.insert(path.clone(), folding.ops.len());
    false
}

fn try_merge_in_place(prev: &mut Op, next: &Op) -> bool {
    match (prev, next) {
        (Op::AppendString { text: a, .. }, Op::AppendString { text: b, .. })
        | (
            Op::Set {
                value: JsonValue::String(a),
                ..
            },
            Op::AppendString { text: b, .. },
        ) => {
            a.push_str(b);
            true
        }
        (
            Op::Set {
                value: prev_val, ..
            },
            Op::Set { value, .. },
        ) => {
            *prev_val = value.clone();
            true
        }
        (slot @ Op::AppendString { .. }, Op::Set { path, value }) => {
            *slot = Op::Set {
                path: path.clone(),
                value: value.clone(),
            };
            true
        }
        (_, _) => false,
    }
}
