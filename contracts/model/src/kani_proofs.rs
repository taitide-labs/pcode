use crate::{AssistantStopReason, ModelCost, ModelUsage, PicoUsd};

#[kani::proof]
fn kani_assistant_stop_reason_exclusion_decision_table() {
    let tag: u8 = kani::any();
    kani::assume(tag < 7);
    let reason = match tag {
        0 => AssistantStopReason::Pending,
        1 => AssistantStopReason::Stop,
        2 => AssistantStopReason::ToolUse,
        3 => AssistantStopReason::Length,
        4 => AssistantStopReason::Aborted,
        5 => AssistantStopReason::Error,
        _ => AssistantStopReason::Deferred,
    };
    let expected_excluded = matches!(
        reason,
        AssistantStopReason::Aborted | AssistantStopReason::Error | AssistantStopReason::Deferred
    );
    assert!(
        reason.is_excluded_from_context() == expected_excluded,
        "stop reason exclusion table must match Aborted | Error | Deferred"
    );
}

#[kani::proof]
fn kani_model_usage_add_assign_monotonic_and_overflow_safe() {
    let in_a: u64 = kani::any();
    let in_b: u64 = kani::any();
    let out_a: u64 = kani::any();
    let out_b: u64 = kani::any();
    let cost_a: u64 = kani::any();
    let cost_b: u64 = kani::any();

    let mut acc = ModelUsage {
        input_tokens: in_a,
        output_tokens: out_a,
        cost: ModelCost {
            total: PicoUsd::from_pico(cost_a),
            ..ModelCost::default()
        },
        ..ModelUsage::default()
    };
    let rhs = ModelUsage {
        input_tokens: in_b,
        output_tokens: out_b,
        cost: ModelCost {
            total: PicoUsd::from_pico(cost_b),
            ..ModelCost::default()
        },
        ..ModelUsage::default()
    };
    acc += rhs;
    assert!(
        acc.input_tokens >= in_a && acc.input_tokens >= in_b,
        "input_tokens saturating accumulation must be monotonic"
    );
    assert!(
        acc.output_tokens >= out_a && acc.output_tokens >= out_b,
        "output_tokens saturating accumulation must be monotonic"
    );
    assert!(
        acc.cost.total.as_pico() >= cost_a && acc.cost.total.as_pico() >= cost_b,
        "cost.total saturating accumulation must be monotonic"
    );
}
