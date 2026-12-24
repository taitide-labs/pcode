use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_core::{ContextEdit, EntryDraft, EntryHead, EntryId, ModelMessage, TaskId};
use pcode_harness_public::{InboxItem, OnAbortPolicy, QueueMode, WhenBusy, WhenIdle};
use serde::{Deserialize, Serialize};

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
        (ConversationActivity::Busy, WhenBusy::Steer, _) => {
            InputAdmissionDecision::Enqueue(QueuedInputMode::Steer)
        }
        (ConversationActivity::Busy, WhenBusy::FollowUp, _) => {
            InputAdmissionDecision::Enqueue(QueuedInputMode::FollowUp)
        }
        (ConversationActivity::Busy, WhenBusy::Reject | _, _) => InputAdmissionDecision::RejectBusy,
        (ConversationActivity::Idle, _, WhenIdle::Start) => {
            InputAdmissionDecision::PlaceAndStartRun {
                drain_existing_inbox: !inbox_empty,
            }
        }
        (ConversationActivity::Idle, _, WhenIdle::Reject | _) => InputAdmissionDecision::RejectIdle,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InboxQueueState {
    Empty,
    HasItems,
    HasQueuedReset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WriteHeadState {
    Current,
    Stale,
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
    inbox: InboxQueueState,
    head: WriteHeadState,
) -> WriteAdmissionDecision {
    match (write_kind, activity, inbox, head) {
        (WriteKind::DisplayOnly, _, InboxQueueState::Empty | InboxQueueState::HasItems, _) => {
            WriteAdmissionDecision::DirectDisplayWrite
        }
        (
            WriteKind::DisplayOnly,
            ConversationActivity::Busy,
            InboxQueueState::HasQueuedReset,
            _,
        )
        | (WriteKind::Context | WriteKind::Reset, ConversationActivity::Busy, _, _) => {
            WriteAdmissionDecision::EnqueueWhenBusy
        }
        (
            WriteKind::DisplayOnly,
            ConversationActivity::Idle,
            InboxQueueState::HasQueuedReset,
            _,
        ) => WriteAdmissionDecision::QueueBehindReset,
        (
            WriteKind::Context | WriteKind::Reset,
            ConversationActivity::Idle,
            InboxQueueState::HasItems | InboxQueueState::HasQueuedReset,
            _,
        ) => WriteAdmissionDecision::DrainInboxWithWrite,
        (
            WriteKind::Context | WriteKind::Reset,
            ConversationActivity::Idle,
            InboxQueueState::Empty,
            WriteHeadState::Stale,
        ) => WriteAdmissionDecision::RejectStale,
        (
            WriteKind::Context | WriteKind::Reset,
            ConversationActivity::Idle,
            InboxQueueState::Empty,
            WriteHeadState::Current,
        ) => WriteAdmissionDecision::PlaceImmediately,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum WireEntryHead {
    SelfMarker(String),
    Entry(EntryId),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireEntryDraft {
    kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<Vec<ModelMessage>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    head: Option<WireEntryHead>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    edits: Vec<ContextEdit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    by_task_id: Option<TaskId>,
}

#[must_use]
pub fn encode_entry_draft(draft: &EntryDraft) -> JsonObject {
    let wire = WireEntryDraft {
        kind: draft.kind.clone(),
        model: draft.model.clone(),
        data: draft.data.clone(),
        head: draft.head.map(|h| match h {
            EntryHead::SelfEntry => WireEntryHead::SelfMarker("self".to_owned()),
            EntryHead::Entry(id) => WireEntryHead::Entry(id),
        }),
        edits: draft.edits.clone(),
        by_task_id: draft.by_task_id,
    };
    match serde_json::to_value(&wire) {
        Ok(JsonValue::Object(map)) => map,
        Ok(
            JsonValue::Null
            | JsonValue::Bool(_)
            | JsonValue::Number(_)
            | JsonValue::String(_)
            | JsonValue::Array(_),
        )
        | Err(_) => JsonObject::new(),
    }
}

#[must_use]
pub fn decode_entry_draft(obj: &JsonObject) -> Option<EntryDraft> {
    let wire: WireEntryDraft = serde_json::from_value(JsonValue::Object(obj.clone())).ok()?;
    let head = match wire.head {
        Some(WireEntryHead::SelfMarker(ref s)) if s == "self" => Some(EntryHead::SelfEntry),
        Some(WireEntryHead::Entry(id)) => Some(EntryHead::Entry(id)),
        Some(WireEntryHead::SelfMarker(_)) => return None,
        None => None,
    };
    Some(EntryDraft {
        kind: wire.kind,
        model: wire.model,
        data: wire.data,
        head,
        edits: wire.edits,
        by_task_id: wire.by_task_id,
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
        InboxItem::Steer { .. } | InboxItem::FollowUp { .. } | _ => false,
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
                    QueueMode::OneAtATime | _ => !took_steer,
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
                        QueueMode::OneAtATime | _ => !took_follow_up,
                    };
                if take {
                    took_follow_up = true;
                    user_items.push(item.clone());
                } else {
                    remaining.push(item.clone());
                }
            }
            _ => remaining.push(item.clone()),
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
            InboxItem::Steer { on_abort, .. } | InboxItem::FollowUp { on_abort, .. } => {
                match on_abort {
                    OnAbortPolicy::Withdraw => withdrawn.push(item.clone()),
                    OnAbortPolicy::Keep => retained.push(item.clone()),
                }
            }
            InboxItem::Write { .. } | _ => retained.push(item.clone()),
        }
    }
    (withdrawn, retained)
}
