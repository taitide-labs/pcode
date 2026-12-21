//! Pure submission inbox ordering, display-only write checks, stale-head rejection,
//! and deterministic boundary selection (`spec.md §6`, `harness:INV-02, INV-07`).

use pcode_harness_public::{InboxItem, QueueMode};
use pcode_session::{EntryDraft, EntryHead, EntryId};
use serde::{Deserialize, Serialize};

/// Durable state stored in `pi.inbox`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxState {
    /// Queued items in strictly ascending `SubmissionId` order.
    #[serde(default)]
    pub items: Vec<InboxItem>,
}

/// Placement boundary kind (`spec.md §6`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryKind {
    /// Between tool rounds: drains all writes + steers (upgraded to `Final` if a reset write is selected).
    PostTools,
    /// End of run or idle drain: drains all writes + steers + follow-ups.
    Final,
}

/// Pure selection result produced by [`select_boundary`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundarySelection {
    /// Selected write items to place first, in ID order.
    pub writes: Vec<InboxItem>,
    /// Selected user items (`Steer` / `FollowUp`) to place after writes, in ID order.
    pub user_items: Vec<InboxItem>,
    /// Remaining items left in `pi.inbox` preserving original relative order.
    pub remaining: Vec<InboxItem>,
    /// True if a `head: "self"` reset write was selected (forces `Final` behavior at `PostTools`).
    pub selected_reset: bool,
}

/// Returns true if `draft` is a display-only write (no `model`, no `head`, no `edits`, `harness:INV-02`).
#[must_use]
pub fn is_display_only_write(draft: &EntryDraft) -> bool {
    let _ = draft;
    false
}

/// Returns true if `inbox` contains any queued reset write (`head == "self"`).
#[must_use]
pub fn has_queued_reset(inbox: &InboxState) -> bool {
    let _ = inbox;
    false
}

/// Returns true if a write with `head` is stale relative to `active_range_start` (`harness:INV-07`).
#[must_use]
pub fn is_stale_head_write(head: Option<EntryHead>, active_range_start: Option<EntryId>) -> bool {
    let _ = (head, active_range_start);
    false
}

/// Deterministically selects writes and user items from `inbox` for `boundary` (`spec.md §6`).
#[must_use]
pub fn select_boundary(
    inbox: &InboxState,
    boundary: BoundaryKind,
    steering_mode: QueueMode,
    follow_up_mode: QueueMode,
) -> BoundarySelection {
    let _ = (inbox, boundary, steering_mode, follow_up_mode);
    BoundarySelection::default()
}

/// Splits `inbox` on conversation abort into `(withdrawn_inputs, retained_items)` (`spec.md §6`).
#[must_use]
pub fn withdraw_on_abort(inbox: &InboxState) -> (Vec<InboxItem>, Vec<InboxItem>) {
    let _ = inbox;
    (Vec::new(), Vec::new())
}
