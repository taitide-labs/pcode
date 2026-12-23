use std::sync::atomic::{AtomicU64, Ordering};

use crate::apply::apply_append;
use crate::{DeltaError, JsonValue, NonEmptyPath, Op, PendingOps, PendingTake, diff_revisions};

static NEXT_TRACKER_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub struct Tracker {
    id: u64,
    value: JsonValue,
    revision: u64,
}

impl Clone for Tracker {
    fn clone(&self) -> Self {
        Self {
            id: NEXT_TRACKER_ID.fetch_add(1, Ordering::Relaxed),
            value: self.value.clone(),
            revision: self.revision,
        }
    }
}

#[must_use]
pub fn track(initial: JsonValue) -> Tracker {
    Tracker::new(initial)
}

impl Tracker {
    #[must_use]
    pub fn new(initial: JsonValue) -> Self {
        Self {
            id: NEXT_TRACKER_ID.fetch_add(1, Ordering::Relaxed),
            value: initial,
            revision: 0,
        }
    }

    #[must_use]
    pub const fn value(&self) -> &JsonValue {
        &self.value
    }

    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    #[must_use]
    pub fn begin_change(&self) -> Change<'_> {
        Change {
            tracker: self,
            draft: self.value.clone(),
            fast_ops: PendingOps::new(),
            dirty_direct: false,
        }
    }

    #[must_use]
    pub fn prepare_replace(&self, next: JsonValue) -> Prepared {
        let ops = if next == self.value {
            Vec::new()
        } else {
            vec![Op::ReplaceRoot(next.clone())]
        };
        let value = if ops.is_empty() {
            self.value.clone()
        } else {
            next
        };
        Prepared {
            tracker_id: self.id,
            base_revision: self.revision,
            value,
            ops,
        }
    }

    pub fn adopt(&mut self, prepared: Prepared) -> Result<(), DeltaError> {
        if prepared.tracker_id != self.id {
            return Err(DeltaError::InvalidAdoption {
                detail: "prepared change belongs to a different tracker",
            });
        }
        if prepared.base_revision != self.revision {
            return Err(DeltaError::InvalidAdoption {
                detail: "prepared change is stale",
            });
        }
        self.value = prepared.value;
        self.revision = self.revision.saturating_add(1);
        Ok(())
    }
}

#[derive(Debug)]
pub struct Change<'t> {
    tracker: &'t Tracker,
    draft: JsonValue,
    fast_ops: PendingOps,
    dirty_direct: bool,
}

impl Change<'_> {
    #[must_use]
    pub const fn state(&self) -> &JsonValue {
        &self.draft
    }

    #[must_use]
    pub fn state_mut(&mut self) -> &mut JsonValue {
        self.dirty_direct = true;
        &mut self.draft
    }

    pub fn append_text(&mut self, path: &NonEmptyPath, chunk: &str) -> Result<(), DeltaError> {
        if chunk.is_empty() {
            return Ok(());
        }
        apply_append(&mut self.draft, path, chunk)?;
        if !self.dirty_direct {
            self.fast_ops.push_append_text(path, chunk);
        }
        Ok(())
    }

    #[must_use]
    pub fn prepare(mut self) -> Prepared {
        let ops = if self.dirty_direct {
            diff_revisions(&self.tracker.value, &self.draft)
        } else {
            match self.fast_ops.take() {
                PendingTake::Ops(ops) => ops,
                PendingTake::Replace => vec![Op::ReplaceRoot(self.draft.clone())],
            }
        };
        let value = if ops.is_empty() {
            self.tracker.value.clone()
        } else {
            self.draft
        };
        Prepared {
            tracker_id: self.tracker.id,
            base_revision: self.tracker.revision,
            value,
            ops,
        }
    }

    pub fn abort(self) {}
}

/// A prepared delta batch produced by [`Tracker`] and ready for adoption.
#[derive(Debug, Clone)]
pub struct Prepared {
    tracker_id: u64,
    base_revision: u64,
    value: JsonValue,
    ops: Vec<Op>,
}

impl Prepared {
    /// Returns the resulting JSON document value after applying [`Self::ops`].
    #[must_use]
    pub const fn value(&self) -> &JsonValue {
        &self.value
    }

    /// Returns the minimal ordered operations transforming the tracked base into [`Self::value`].
    #[must_use]
    pub fn ops(&self) -> &[Op] {
        &self.ops
    }

    /// Consumes this prepared change into `(next_value, ops)`.
    #[must_use]
    pub fn into_value_and_ops(self) -> (JsonValue, Vec<Op>) {
        (self.value, self.ops)
    }
}
