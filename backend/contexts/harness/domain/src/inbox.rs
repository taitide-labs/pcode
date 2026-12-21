//! Pure submission inbox ordering, display-only write checks, stale-head rejection,
//! and deterministic boundary selection (`spec.md §6`, `harness:INV-02, INV-07`).

use pcode_delta::{JsonObject, JsonValue};
use pcode_harness_public::{InboxItem, OnAbortPolicy, QueueMode};
use pcode_session::{ContextEdit, EntryDraft, EntryHead, EntryId, TaskId};
use serde::{Deserialize, Serialize};
use serde_json::json;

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

/// Encodes an [`EntryDraft`] into the plain JSON object stored in [`InboxItem::Write`].
#[must_use]
pub fn encode_entry_draft(draft: &EntryDraft) -> JsonObject {
    let mut obj = JsonObject::new();
    obj.insert("kind".to_owned(), json!(draft.kind));
    if let Some(ref model) = draft.model {
        obj.insert("model".to_owned(), json!(model));
    }
    if let Some(ref data) = draft.data {
        obj.insert("data".to_owned(), data.clone());
    }
    if let Some(head) = draft.head {
        match head {
            EntryHead::SelfEntry => {
                obj.insert("head".to_owned(), json!("self"));
            }
            EntryHead::Entry(id) => {
                obj.insert("head".to_owned(), json!(id.get()));
            }
        }
    }
    if !draft.edits.is_empty()
        && let Ok(val) = serde_json::to_value(&draft.edits)
    {
        obj.insert("edits".to_owned(), val);
    }
    if let Some(by_task) = draft.by_task_id {
        obj.insert("byTaskId".to_owned(), json!(by_task.get()));
    }
    obj
}

/// Decodes a plain JSON object stored in [`InboxItem::Write`] back into an [`EntryDraft`].
#[must_use]
pub fn decode_entry_draft(obj: &JsonObject) -> Option<EntryDraft> {
    let kind = obj.get("kind").and_then(JsonValue::as_str)?.to_owned();
    let model = obj.get("model").and_then(JsonValue::as_array).cloned();
    let data = obj.get("data").cloned();
    let head = match obj.get("head") {
        Some(JsonValue::String(s)) if s == "self" => Some(EntryHead::SelfEntry),
        Some(JsonValue::Number(n)) => n.as_u64().and_then(EntryId::new).map(EntryHead::Entry),
        Some(_) | None => None,
    };
    let edits: Vec<ContextEdit> = obj
        .get("edits")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    let by_task_id = obj
        .get("byTaskId")
        .and_then(JsonValue::as_u64)
        .and_then(TaskId::new);
    Some(EntryDraft {
        kind,
        model,
        data,
        head,
        edits,
        by_task_id,
    })
}

fn is_reset_write_obj(entry: &JsonObject) -> bool {
    entry.get("head").and_then(JsonValue::as_str) == Some("self")
}

/// Returns true if `draft` is a display-only write (no `model`, no `head`, no `edits`, `harness:INV-02`).
#[must_use]
pub fn is_display_only_write(draft: &EntryDraft) -> bool {
    draft.model.is_none() && draft.head.is_none() && draft.edits.is_empty()
}

/// Returns true if `inbox` contains any queued reset write (`head == "self"`).
#[must_use]
pub fn has_queued_reset(inbox: &InboxState) -> bool {
    inbox.items.iter().any(|item| match item {
        InboxItem::Write { entry, .. } => is_reset_write_obj(entry),
        InboxItem::Steer { .. } | InboxItem::FollowUp { .. } => false,
    })
}

/// Returns true if a write with `head` is stale relative to `active_range_start` (`harness:INV-07`).
#[must_use]
pub fn is_stale_head_write(head: Option<EntryHead>, active_range_start: Option<EntryId>) -> bool {
    match (head, active_range_start) {
        (Some(EntryHead::Entry(target)), Some(active_start)) => target < active_start,
        (Some(EntryHead::SelfEntry | EntryHead::Entry(_)) | None, _) => false,
    }
}

/// Deterministically selects writes and user items from `inbox` for `boundary` (`spec.md §6`).
#[must_use]
pub fn select_boundary(
    inbox: &InboxState,
    boundary: BoundaryKind,
    steering_mode: QueueMode,
    follow_up_mode: QueueMode,
) -> BoundarySelection {
    let selected_reset = has_queued_reset(inbox);
    let effective_final = matches!(boundary, BoundaryKind::Final) || selected_reset;

    let mut writes = Vec::new();
    let mut user_items = Vec::new();
    let mut remaining = Vec::new();
    let mut took_steer = false;
    let mut took_follow_up = false;

    for item in &inbox.items {
        match item {
            InboxItem::Write { .. } => writes.push(item.clone()),
            InboxItem::Steer { .. } => {
                let take = match steering_mode {
                    QueueMode::All => true,
                    QueueMode::OneAtATime => !took_steer,
                };
                if take {
                    took_steer = true;
                    user_items.push(item.clone());
                } else {
                    remaining.push(item.clone());
                }
            }
            InboxItem::FollowUp { .. } => {
                let take = effective_final
                    && match follow_up_mode {
                        QueueMode::All => true,
                        QueueMode::OneAtATime => !took_follow_up,
                    };
                if take {
                    took_follow_up = true;
                    user_items.push(item.clone());
                } else {
                    remaining.push(item.clone());
                }
            }
        }
    }

    BoundarySelection {
        writes,
        user_items,
        remaining,
        selected_reset,
    }
}

/// Splits `inbox` on conversation abort into `(withdrawn_inputs, retained_items)` (`spec.md §6`).
#[must_use]
pub fn withdraw_on_abort(inbox: &InboxState) -> (Vec<InboxItem>, Vec<InboxItem>) {
    let mut withdrawn = Vec::new();
    let mut retained = Vec::new();
    for item in &inbox.items {
        match item {
            InboxItem::Write { .. } => retained.push(item.clone()),
            InboxItem::Steer { on_abort, .. } | InboxItem::FollowUp { on_abort, .. } => {
                match on_abort {
                    OnAbortPolicy::Withdraw => withdrawn.push(item.clone()),
                    OnAbortPolicy::Keep => retained.push(item.clone()),
                }
            }
        }
    }
    (withdrawn, retained)
}
