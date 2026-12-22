use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{ContextEdit, EntryDraft, EntryHead, EntryId, TaskId};
use pcode_harness_public::{InboxItem, OnAbortPolicy, QueueMode, WhenBusy, WhenIdle};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::primitives::WriteKind;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxState {
    #[serde(default)]
    pub items: Vec<InboxItem>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConversationActivity {
    Idle,
    Busy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuedInputMode {
    Steer,
    FollowUp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputAdmissionDecision {
    RejectBusy,
    RejectIdle,
    Enqueue(QueuedInputMode),
    PlaceAndStartRun { drain_existing_inbox: bool },
}

#[must_use]
pub const fn decide_input_admission(
    activity: ConversationActivity,
    inbox_empty: bool,
    when_busy: WhenBusy,
    when_idle: WhenIdle,
) -> InputAdmissionDecision {
    match (activity, when_busy, when_idle) {
        (ConversationActivity::Busy, WhenBusy::Reject, _) => InputAdmissionDecision::RejectBusy,
        (ConversationActivity::Busy, WhenBusy::Steer, _) => {
            InputAdmissionDecision::Enqueue(QueuedInputMode::Steer)
        }
        (ConversationActivity::Busy, WhenBusy::FollowUp, _) => {
            InputAdmissionDecision::Enqueue(QueuedInputMode::FollowUp)
        }
        (ConversationActivity::Idle, _, WhenIdle::Reject) => InputAdmissionDecision::RejectIdle,
        (ConversationActivity::Idle, _, WhenIdle::Start) => {
            InputAdmissionDecision::PlaceAndStartRun {
                drain_existing_inbox: !inbox_empty,
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteAdmissionDecision {
    DirectDisplayWrite,
    EnqueueWhenBusy,
    QueueBehindReset,
    RejectStale,
    PlaceImmediately,
    DrainInboxWithWrite,
}

#[must_use]
pub const fn decide_write_admission(
    activity: ConversationActivity,
    write_kind: WriteKind,
    inbox_empty: bool,
    queued_reset: bool,
    stale_head: bool,
) -> WriteAdmissionDecision {
    match (write_kind, activity, queued_reset, inbox_empty, stale_head) {
        (WriteKind::DisplayOnly, _, false, _, _) => WriteAdmissionDecision::DirectDisplayWrite,
        (WriteKind::DisplayOnly, ConversationActivity::Busy, true, _, _)
        | (WriteKind::Context | WriteKind::Reset, ConversationActivity::Busy, _, _, _) => {
            WriteAdmissionDecision::EnqueueWhenBusy
        }
        (WriteKind::DisplayOnly, ConversationActivity::Idle, true, _, _) => {
            WriteAdmissionDecision::QueueBehindReset
        }
        (WriteKind::Context | WriteKind::Reset, ConversationActivity::Idle, _, false, _) => {
            WriteAdmissionDecision::DrainInboxWithWrite
        }
        (WriteKind::Context | WriteKind::Reset, ConversationActivity::Idle, _, true, true) => {
            WriteAdmissionDecision::RejectStale
        }
        (WriteKind::Context | WriteKind::Reset, ConversationActivity::Idle, _, true, false) => {
            WriteAdmissionDecision::PlaceImmediately
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryKind {
    PostTools,
    Final,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundarySelection {
    pub writes: Vec<InboxItem>,
    pub user_items: Vec<InboxItem>,
    pub remaining: Vec<InboxItem>,
    pub selected_reset: bool,
}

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

#[must_use]
pub const fn is_display_only_write(draft: &EntryDraft) -> bool {
    matches!(WriteKind::classify(draft), WriteKind::DisplayOnly)
}

#[must_use]
pub fn has_queued_reset(inbox: &InboxState) -> bool {
    inbox.items.iter().any(|item| match item {
        InboxItem::Write { entry, .. } => is_reset_write_obj(entry),
        InboxItem::Steer { .. } | InboxItem::FollowUp { .. } => false,
    })
}

#[must_use]
pub const fn is_stale_head_write(
    head: Option<EntryHead>,
    active_range_start: Option<EntryId>,
) -> bool {
    match (head, active_range_start) {
        (Some(EntryHead::Entry(target)), Some(active_start)) => target.get() < active_start.get(),
        (Some(EntryHead::SelfEntry | EntryHead::Entry(_)) | None, _) => false,
    }
}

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
