//! Transactional revision tracker producing immutable snapshots and exact delta batches.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::{
    DeltaError, JsonValue, NonEmptyPath, Op, PendingOps, PendingTake, apply, diff_revisions,
};

static NEXT_TRACKER_ID: AtomicU64 = AtomicU64::new(1);

/// Tracks authoritative immutable JSON revisions and prepares atomic delta batches.
#[derive(Debug, Clone)]
pub struct Tracker {
    id: u64,
    value: JsonValue,
    revision: u64,
}

/// Convenience constructor matching `track(initial)`.
#[must_use]
pub fn track(initial: JsonValue) -> Tracker {
    Tracker::new(initial)
}

impl Tracker {
    /// Creates a tracker owning `initial` at revision 0.
    #[must_use]
    pub fn new(initial: JsonValue) -> Self {
        Self {
            id: NEXT_TRACKER_ID.fetch_add(1, Ordering::Relaxed),
            value: initial,
            revision: 0,
        }
    }

    /// Returns the latest adopted revision value.
    #[must_use]
    pub const fn value(&self) -> &JsonValue {
        &self.value
    }

    /// Returns the monotonically increasing adoption revision counter.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// Opens a transactional draft over the current adopted revision.
    #[must_use]
    pub fn begin_change(&self) -> Change<'_> {
        Change {
            tracker: self,
            draft: self.value.clone(),
            fast_ops: PendingOps::new(),
            dirty_direct: false,
        }
    }

    /// Prepares a whole-root replacement (emitting an empty batch if deeply equal).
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
            base: self.value.clone(),
            value,
            ops,
        }
    }

    /// Adopts a prepared change if it matches this tracker and revision.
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

/// Open transactional draft scoped to a tracker borrow.
#[derive(Debug)]
pub struct Change<'t> {
    tracker: &'t Tracker,
    draft: JsonValue,
    fast_ops: PendingOps,
    dirty_direct: bool,
}

impl Change<'_> {
    /// Returns an immutable view of the current draft.
    #[must_use]
    pub const fn state(&self) -> &JsonValue {
        &self.draft
    }

    /// Returns a mutable handle to edit the draft directly.
    #[must_use]
    pub fn state_mut(&mut self) -> &mut JsonValue {
        self.dirty_direct = true;
        &mut self.draft
    }

    /// Appends `chunk` to a string leaf in O(chunk) without re-scanning the prefix.
    pub fn append_text(&mut self, path: NonEmptyPath, chunk: &str) -> Result<(), DeltaError> {
        if chunk.is_empty() {
            return Ok(());
        }
        let op = Op::AppendString {
            path,
            text: chunk.to_owned(),
        };
        let next = apply(Some(self.draft.clone()), std::slice::from_ref(&op))?;
        self.draft = next;
        if !self.dirty_direct {
            self.fast_ops.push(std::slice::from_ref(&op));
        }
        Ok(())
    }

    /// Materializes the candidate value and exact operation batch without adopting yet.
    #[must_use]
    pub fn prepare(mut self) -> Prepared {
        let ops = if !self.dirty_direct {
            match self.fast_ops.take() {
                PendingTake::Ops(ops) => ops,
                PendingTake::Replace => vec![Op::ReplaceRoot(self.draft.clone())],
            }
        } else {
            diff_revisions(&self.tracker.value, &self.draft)
        };
        let value = if ops.is_empty() {
            self.tracker.value.clone()
        } else {
            self.draft
        };
        Prepared {
            tracker_id: self.tracker.id,
            base_revision: self.tracker.revision,
            base: self.tracker.value.clone(),
            value,
            ops,
        }
    }

    /// Discards the draft without mutating the tracker.
    pub fn abort(self) {}
}

/// Prepared immutable candidate revision and its exact operation batch.
#[derive(Debug, Clone)]
pub struct Prepared {
    tracker_id: u64,
    base_revision: u64,
    base: JsonValue,
    value: JsonValue,
    ops: Vec<Op>,
}

impl Prepared {
    /// Returns the base revision this preparation was computed from.
    #[must_use]
    pub const fn base(&self) -> &JsonValue {
        &self.base
    }

    /// Returns the candidate value produced by this preparation.
    #[must_use]
    pub const fn value(&self) -> &JsonValue {
        &self.value
    }

    /// Returns the exact operations transforming [`Self::base`] into [`Self::value`].
    #[must_use]
    pub fn ops(&self) -> &[Op] {
        &self.ops
    }
}
