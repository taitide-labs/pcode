use pcode_durable_core::{
    AbortReason, ConversationId, ConversationOwner, ConversationRecord, JoinPolicy,
    ROOT_CONVERSATION_ID, SignalKey, SignalMemoEntry, TaskEnvelopeData, TaskEnvelopeState, TaskId,
    TaskOutcome, TaskOutcomeError, TaskRecord, Wake, WakeReason,
};
use pcode_durable_core::{
    compute_wake, derive_cascade_marks, derive_fail_fast_marks, detect_wait_cycle,
    evaluate_sleep_wakeup, evaluate_wait_wakeup, has_live_ordinary_owned_work,
    ordinary_conversation_live_tasks, ordinary_owned_live_tasks,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).unwrap_or(ROOT_CONVERSATION_ID)
}

fn tid(raw: u64) -> TaskId {
    TaskId::new(raw).unwrap_or_else(|| TaskId::new(1).unwrap_or_else(|| unreachable!()))
}

#[derive(Clone, Copy, Default)]
struct TaskFlags {
    background: bool,
    abort_requested: bool,
}

const ORDINARY: TaskFlags = TaskFlags {
    background: false,
    abort_requested: false,
};
const BACKGROUND: TaskFlags = TaskFlags {
    background: true,
    abort_requested: false,
};
const ABORTED: TaskFlags = TaskFlags {
    background: false,
    abort_requested: true,
};

fn mk_task(
    id: u64,
    conv: u64,
    owner: Option<u64>,
    flags: TaskFlags,
    envelope: &TaskEnvelopeData,
) -> TaskRecord {
    let mut rec = TaskRecord {
        id: tid(id),
        conversation_id: cid(conv),
        kind: "test.task".to_owned(),
        version: 1,
        input: json!({}),
        status: envelope.state.status(),
        state_data: json!({}),
        owner_task_id: owner.map(tid),
        background: flags.background,
        abort_requested: flags.abort_requested,
        restarts: 0,
        started_at: None,
        ended_at: None,
    };
    let _encoded = envelope.write_into(&mut rec);
    rec
}

fn pending_env() -> TaskEnvelopeData {
    TaskEnvelopeData {
        state: TaskEnvelopeState::Pending {
            checkpoint: json!({"phase": "start"}),
            wake: None,
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    }
}

fn terminal_env(outcome: TaskOutcome) -> TaskEnvelopeData {
    TaskEnvelopeData {
        state: TaskEnvelopeState::Terminal { outcome },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    }
}

#[test]
fn ownership_traversal_crosses_owned_conversations_and_stops_at_background_boundary() {
    let convs = vec![
        ConversationRecord {
            id: cid(1),
            parent: None,
            owner: None,
        },
        ConversationRecord {
            id: cid(2),
            parent: None,
            owner: Some(ConversationOwner {
                conversation_id: cid(1),
                task_id: tid(1),
            }),
        },
    ];
    let p = pending_env();
    let tasks = vec![
        mk_task(1, 1, None, ORDINARY, &p),
        mk_task(2, 1, Some(1), ORDINARY, &p),
        mk_task(3, 2, None, ORDINARY, &p),
        mk_task(4, 2, None, BACKGROUND, &p),
        mk_task(5, 2, Some(4), ORDINARY, &p),
    ];

    let owned = ordinary_owned_live_tasks(tid(1), &tasks, &convs);
    assert_eq!(owned, vec![tid(2), tid(3)]);
    assert!(has_live_ordinary_owned_work(tid(1), &tasks, &convs));

    let conv_ordinary = ordinary_conversation_live_tasks(cid(1), false, &tasks, &convs);
    assert_eq!(conv_ordinary, vec![tid(1), tid(2), tid(3)]);

    let conv_with_bg = ordinary_conversation_live_tasks(cid(1), true, &tasks, &convs);
    assert_eq!(conv_with_bg, vec![tid(1), tid(2), tid(3), tid(4), tid(5)]);

    let conv2_ordinary = ordinary_conversation_live_tasks(cid(2), false, &tasks, &convs);
    assert_eq!(conv2_ordinary, vec![tid(3)]);
}

#[test]
fn wait_cycle_detection_catches_direct_mutual_and_ownership_cycles_while_allowing_bg_wait() {
    let convs = vec![
        ConversationRecord {
            id: cid(1),
            parent: None,
            owner: None,
        },
        ConversationRecord {
            id: cid(2),
            parent: None,
            owner: Some(ConversationOwner {
                conversation_id: cid(1),
                task_id: tid(1),
            }),
        },
    ];
    let p = pending_env();
    let w_env = TaskEnvelopeData {
        state: TaskEnvelopeState::Waiting {
            checkpoint: json!({"phase": "w"}),
            on: vec![tid(1)],
            policy: JoinPolicy::AllSettled,
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    let tasks = vec![
        mk_task(1, 1, None, ORDINARY, &p),
        mk_task(2, 1, Some(1), ORDINARY, &p),
        mk_task(3, 1, None, ORDINARY, &w_env),
        mk_task(4, 2, None, BACKGROUND, &p),
    ];

    assert!(detect_wait_cycle(tid(1), &[tid(1)], &tasks, &convs).is_some());
    assert!(detect_wait_cycle(tid(1), &[tid(3)], &tasks, &convs).is_some());
    assert!(detect_wait_cycle(tid(2), &[tid(1)], &tasks, &convs).is_some());
    assert!(detect_wait_cycle(tid(1), &[tid(2)], &tasks, &convs).is_none());
    assert!(detect_wait_cycle(tid(4), &[tid(1)], &tasks, &convs).is_none());
}

#[test]
fn cascade_abort_and_fail_fast_marks_follow_cancellation_intent_rules() {
    let convs = vec![ConversationRecord {
        id: cid(1),
        parent: None,
        owner: None,
    }];
    let p = pending_env();
    let mut parent_env = pending_env();
    parent_env.abort_reason = Some(AbortReason::Restart);

    let completing_ok_env = TaskEnvelopeData {
        state: TaskEnvelopeState::Completing {
            outcome: TaskOutcome::Completed { result: json!(1) },
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    let completing_failed_env = TaskEnvelopeData {
        state: TaskEnvelopeState::Completing {
            outcome: TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: "boom".to_owned(),
                    detail: None,
                },
                result: None,
            },
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    let tasks = vec![
        mk_task(1, 1, None, ABORTED, &parent_env),
        mk_task(2, 1, Some(1), ORDINARY, &p),
        mk_task(3, 1, None, ORDINARY, &completing_ok_env),
        mk_task(4, 1, Some(3), ORDINARY, &p),
        mk_task(5, 1, None, ORDINARY, &completing_failed_env),
        mk_task(6, 1, Some(5), ORDINARY, &p),
    ];
    let marks = derive_cascade_marks(&tasks, &convs);
    assert_eq!(
        marks,
        vec![(tid(2), Some(AbortReason::Restart)), (tid(6), None)]
    );

    let ff_waiter_env = TaskEnvelopeData {
        state: TaskEnvelopeState::Waiting {
            checkpoint: json!({"phase": "join"}),
            on: vec![tid(11), tid(12)],
            policy: JoinPolicy::FailFast,
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    let ff_failed_env = terminal_env(TaskOutcome::Failed {
        error: TaskOutcomeError {
            message: "card expired".to_owned(),
            detail: None,
        },
        result: None,
    });
    let ff_marks = derive_fail_fast_marks(&[
        mk_task(10, 1, None, ORDINARY, &ff_waiter_env),
        mk_task(11, 1, Some(10), ORDINARY, &ff_failed_env),
        mk_task(12, 1, Some(10), ORDINARY, &p),
    ]);
    assert_eq!(ff_marks, vec![tid(12)]);

    let aborted_waiter_marks = derive_fail_fast_marks(&[
        mk_task(10, 1, None, ABORTED, &ff_waiter_env),
        mk_task(11, 1, Some(10), ORDINARY, &ff_failed_env),
        mk_task(12, 1, Some(10), ORDINARY, &p),
    ]);
    assert_eq!(aborted_waiter_marks, []);
}

#[test]
fn sleep_wakeup_obeys_signal_priority_and_deadline_expiry() {
    let sig1 = SignalKey::new("app.ans", "k1").expect("valid signal key k1");
    let sig2 = SignalKey::new("app.ans", "k2").expect("valid signal key k2");
    let mut env = TaskEnvelopeData {
        state: TaskEnvelopeState::Sleeping {
            checkpoint: json!({"phase": "after"}),
            until: Some(5_000),
            signals: vec![sig1.clone(), sig2.clone()],
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    assert_eq!(evaluate_sleep_wakeup(&env, 4_000), None);

    let _set = env.set_signal_memo(
        "app.ans",
        "k2",
        &SignalMemoEntry::Value {
            version: 1,
            value: json!({"text": "yes"}),
            consumed: false,
        },
    );
    let woke = evaluate_sleep_wakeup(&env, 4_000);
    assert!(matches!(
        woke,
        Some(ref w)
            if w.reason == WakeReason::Signal { signal: "app.ans".to_owned(), key: "k2".to_owned() }
                && w.consume_key == Some(sig2.clone())
                && w.expire_keys.is_empty()
    ));

    let env_empty = TaskEnvelopeData {
        state: TaskEnvelopeState::Sleeping {
            checkpoint: json!({"phase": "after"}),
            until: Some(5_000),
            signals: vec![sig1.clone(), sig2.clone()],
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    let expired = evaluate_sleep_wakeup(&env_empty, 5_000);
    assert!(matches!(
        expired,
        Some(ref w)
            if w.reason == WakeReason::Expired
                && w.consume_key.is_none()
                && w.expire_keys == vec![sig1, sig2]
    ));
}

#[test]
fn wait_policy_and_host_wake_reflect_parked_and_blocked_tasks() {
    let sig1 = SignalKey::new("app.ans", "k1").expect("valid signal key k1");
    let convs = vec![ConversationRecord {
        id: cid(1),
        parent: None,
        owner: None,
    }];
    let sleep_future_env = TaskEnvelopeData {
        state: TaskEnvelopeState::Sleeping {
            checkpoint: json!({"phase": "after"}),
            until: Some(5_000),
            signals: vec![sig1.clone()],
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    let sleep_sig_only_env = TaskEnvelopeData {
        state: TaskEnvelopeState::Sleeping {
            checkpoint: json!({"phase": "wait"}),
            until: None,
            signals: vec![sig1],
        },
        memos: BTreeMap::new(),
        abort_reason: None,
        abandon_on_restart: false,
    };
    let p = pending_env();
    let mut blocked = BTreeSet::new();
    blocked.insert(tid(3));

    let wake_parked = compute_wake(
        &[
            mk_task(1, 1, None, ORDINARY, &sleep_future_env),
            mk_task(2, 1, None, ORDINARY, &sleep_sig_only_env),
            mk_task(3, 1, None, ORDINARY, &p),
        ],
        &convs,
        &blocked,
        4_000,
        false,
    );
    assert_eq!(
        wake_parked,
        Wake {
            active: false,
            at: Some(5_000),
        }
    );

    let term1 = mk_task(
        20,
        1,
        None,
        ORDINARY,
        &terminal_env(TaskOutcome::Completed { result: json!(1) }),
    );
    let live2 = mk_task(21, 1, None, ORDINARY, &p);
    assert_eq!(
        evaluate_wait_wakeup(
            &[tid(20), tid(21)],
            JoinPolicy::AllSettled,
            &[term1.clone(), live2.clone()],
        ),
        None
    );
    assert_eq!(
        evaluate_wait_wakeup(&[tid(20), tid(21)], JoinPolicy::Any, &[term1, live2]),
        Some(WakeReason::Tasks {
            ended: vec![tid(20)],
        })
    );
}

#[test]
fn detect_wait_cycle_handles_20000_deep_ownership_chain_without_stack_overflow() {
    let depth = 20_000u64;
    let p = pending_env();
    let convs = vec![ConversationRecord {
        id: cid(1),
        parent: None,
        owner: None,
    }];
    let mut tasks = Vec::with_capacity(usize::try_from(depth).expect("fits usize"));
    for i in 1..=depth {
        let owner = if i == 1 { None } else { Some(i - 1) };
        tasks.push(mk_task(i, 1, owner, ORDINARY, &p));
    }

    let cycle = detect_wait_cycle(tid(depth), &[tid(1)], &tasks, &convs);
    assert!(cycle.is_some());
    assert_eq!(
        detect_wait_cycle(tid(1), &[tid(depth)], &tasks, &convs),
        None
    );
}
