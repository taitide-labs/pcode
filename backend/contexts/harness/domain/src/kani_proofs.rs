use crate::{
    ConversationActivity, InboxQueueState, InputAdmissionDecision, WriteAdmissionDecision,
    WriteHeadState, WriteKind, decide_input_admission, decide_write_admission,
};
use pcode_harness_public::{WhenBusy, WhenIdle};

#[kani::proof]
fn kani_input_admission_busy_never_starts_run() {
    let inbox_empty: bool = kani::any();
    let busy_idx: u8 = kani::any();
    let idle_idx: u8 = kani::any();
    kani::assume(busy_idx < 3 && idle_idx < 2);

    let when_busy = match busy_idx {
        0 => WhenBusy::Steer,
        1 => WhenBusy::FollowUp,
        _ => WhenBusy::Reject,
    };
    let when_idle = match idle_idx {
        0 => WhenIdle::Start,
        _ => WhenIdle::Reject,
    };

    let busy_decision = decide_input_admission(
        ConversationActivity::Busy,
        inbox_empty,
        when_busy,
        when_idle,
    );
    assert!(
        !matches!(
            busy_decision,
            InputAdmissionDecision::PlaceAndStartRun { .. }
        ),
        "busy conversation must never start a second run"
    );

    let idle_decision = decide_input_admission(
        ConversationActivity::Idle,
        inbox_empty,
        when_busy,
        when_idle,
    );
    assert!(
        !matches!(idle_decision, InputAdmissionDecision::Enqueue(_)),
        "idle conversation must never leave input queued without starting"
    );
    if matches!(when_idle, WhenIdle::Start) {
        assert!(
            idle_decision
                == InputAdmissionDecision::PlaceAndStartRun {
                    drain_existing_inbox: !inbox_empty
                },
            "idle Start must drain existing inbox iff inbox is non-empty"
        );
    }
}

#[kani::proof]
fn kani_write_admission_display_and_stale_invariants() {
    let act_idx: u8 = kani::any();
    let kind_idx: u8 = kani::any();
    let inbox_idx: u8 = kani::any();
    let head_idx: u8 = kani::any();
    kani::assume(act_idx < 2 && kind_idx < 3 && inbox_idx < 3 && head_idx < 2);

    let activity = if act_idx == 0 {
        ConversationActivity::Idle
    } else {
        ConversationActivity::Busy
    };
    let kind = match kind_idx {
        0 => WriteKind::DisplayOnly,
        1 => WriteKind::Context,
        _ => WriteKind::Reset,
    };
    let inbox = match inbox_idx {
        0 => InboxQueueState::Empty,
        1 => InboxQueueState::HasItems,
        _ => InboxQueueState::HasQueuedReset,
    };
    let head = if head_idx == 0 {
        WriteHeadState::Current
    } else {
        WriteHeadState::Stale
    };

    let decision = decide_write_admission(activity, kind, inbox, head);

    if matches!(kind, WriteKind::DisplayOnly) && !matches!(inbox, InboxQueueState::HasQueuedReset) {
        assert!(
            decision == WriteAdmissionDecision::DirectDisplayWrite,
            "display-only write without queued reset always takes direct fast path"
        );
    }
    if matches!(kind, WriteKind::DisplayOnly) && matches!(inbox, InboxQueueState::HasQueuedReset) {
        assert!(
            decision != WriteAdmissionDecision::DirectDisplayWrite,
            "display-only write must never bypass a queued reset"
        );
    }
    if !matches!(kind, WriteKind::DisplayOnly)
        && matches!(activity, ConversationActivity::Idle)
        && matches!(inbox, InboxQueueState::Empty)
        && matches!(head, WriteHeadState::Stale)
    {
        assert!(
            decision == WriteAdmissionDecision::RejectStale,
            "stale head write on idle empty inbox must be rejected"
        );
    }
}
