#![expect(
    clippy::expect_used,
    reason = "tests construct fixed valid non-zero ids and signal keys"
)]

use pcode_durable_core::{
    AbortReason, ActiveTaskGraph, CompactString, ConversationDocPolicy, ConversationId,
    ConversationParent, ConversationRecord, DocumentAddress, DocumentCreate, DocumentId,
    DocumentRecord, DocumentScope, DocumentScopeKey, EntryId, EntryRecord, JoinPolicy,
    LatestForkPolicy, ModelMessage, ROOT_CONVERSATION_ID, Seq, SignalKey, SignalMemoEntry,
    SmallVec, TaskEnvelopeState, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus,
    WakeReason, derive_cascade_marks, evaluate_sleep_wakeup, visible_entries,
};
use serde_json::json;
use std::sync::Arc;

fn cid(raw: u64) -> ConversationId {
    ConversationId::new(raw).unwrap_or(ROOT_CONVERSATION_ID)
}

fn tid(raw: u64) -> TaskId {
    TaskId::new(raw).expect("non-zero task id")
}

fn eid(raw: u64) -> EntryId {
    EntryId::new(raw).expect("non-zero entry id")
}

fn doc_id(raw: u64) -> DocumentId {
    DocumentId::new(raw).expect("non-zero document id")
}

fn seq(raw: u64) -> Seq {
    Seq::new(raw).expect("non-zero seq")
}

fn conv(id: u64) -> ConversationRecord {
    ConversationRecord {
        id: cid(id),
        parent: None,
        owner: None,
        root_conversation_id: None,
    }
}

fn mk_task(
    id: u64,
    conv_id: u64,
    owner: Option<u64>,
    background: bool,
    envelope: TaskEnvelopeState,
) -> TaskRecord {
    TaskRecord {
        id: tid(id),
        conversation_id: cid(conv_id),
        kind: "test.incremental".to_owned(),
        version: 1,
        input: json!({}),
        envelope,
        memos: Arc::default(),
        abort_reason: None,
        abandon_on_restart: false,
        owner_task_id: owner.map(tid),
        background,
        abort_requested: false,
        restarts: 0,
        started_at: None,
        ended_at: None,
    }
}

fn completing_ok(val: i64) -> TaskEnvelopeState {
    TaskEnvelopeState::Completing {
        outcome: TaskOutcome::Completed { result: json!(val) },
    }
}

fn completing_failed(msg: &str) -> TaskEnvelopeState {
    TaskEnvelopeState::Completing {
        outcome: TaskOutcome::Failed {
            error: TaskOutcomeError {
                message: msg.to_owned(),
                detail: None,
            },
            result: None,
        },
    }
}

fn running_env() -> TaskEnvelopeState {
    TaskEnvelopeState::Running {
        checkpoint: json!({"step": 1}),
        wake: None,
    }
}

#[test]
fn drain_completing_ancestors_promotes_multi_level_chain_in_single_pass() {
    let mut great = mk_task(1, 1, None, false, completing_ok(1));
    great
        .set_signal_memo(
            "s",
            "k1",
            &SignalMemoEntry::Value {
                version: 1,
                value: json!(true),
                consumed: true,
            },
        )
        .expect("set memo on great-grandparent");
    let grand = mk_task(2, 1, Some(1), false, completing_ok(2));
    let parent = mk_task(3, 1, Some(2), false, completing_ok(3));
    let leaf = mk_task(4, 1, Some(3), false, running_env());
    let bg_on_grand = mk_task(5, 1, Some(2), true, running_env());
    let bg_on_parent = mk_task(6, 1, Some(3), true, running_env());

    let mut graph = ActiveTaskGraph::from_records(
        vec![great, grand, parent, leaf, bg_on_grand, bg_on_parent],
        vec![conv(1)],
    );
    assert!(
        graph.check_invariants(),
        "initial multi-level graph must satisfy invariants"
    );
    assert_eq!(
        graph.live_owned_count(tid(1)),
        3,
        "great-grandparent counts grand, parent, and leaf"
    );

    let completed_leaf = graph
        .apply_task_outcome(tid(4), TaskOutcome::Completed { result: json!(4) }, 100)
        .expect("leaf completes directly");
    assert_eq!(
        completed_leaf.status(),
        TaskStatus::Terminal,
        "leaf has no ordinary children so it terminates directly"
    );
    assert_eq!(
        graph.live_owned_count(tid(3)),
        0,
        "parent ordinary child count hits zero immediately after leaf terminates"
    );

    let drained = graph.drain_completing_ancestors(&completed_leaf, 200);
    let drained_ids: Vec<TaskId> = drained.iter().map(|t| t.id).collect();
    assert_eq!(
        drained_ids,
        vec![tid(3), tid(2), tid(1)],
        "single pass must promote parent -> grandparent -> great-grandparent"
    );
    for rec in &drained {
        assert_eq!(
            rec.status(),
            TaskStatus::Terminal,
            "drained ancestor must be Terminal"
        );
        assert_eq!(
            rec.ended_at,
            Some(200),
            "drained ancestor must record drain timestamp"
        );
        assert!(rec.memos.is_empty(), "drained ancestor must clear memos");
    }
    assert_eq!(
        graph.active_len(),
        2,
        "only the two background tasks should remain active"
    );
    assert_eq!(
        graph.live_owned_count(tid(2)),
        0,
        "grandparent owned count must be zero after chain drain"
    );
    assert!(
        graph.check_invariants(),
        "graph invariants must hold after single-pass ancestor drain"
    );
}

#[test]
fn drain_completing_ancestors_stops_at_live_sibling_and_ignores_background_child() {
    let grand = mk_task(1, 1, None, false, completing_ok(1));
    let parent = mk_task(2, 1, Some(1), false, completing_ok(2));
    let leaf_a = mk_task(3, 1, Some(2), false, running_env());
    let leaf_b = mk_task(4, 1, Some(2), false, running_env());
    let bg_leaf = mk_task(5, 1, Some(2), true, running_env());

    let mut graph =
        ActiveTaskGraph::from_records(vec![grand, parent, leaf_a, leaf_b, bg_leaf], vec![conv(1)]);

    let done_bg = graph
        .apply_task_outcome(tid(5), TaskOutcome::Completed { result: json!(5) }, 10)
        .expect("bg leaf completes");
    assert!(
        graph.drain_completing_ancestors(&done_bg, 11).is_empty(),
        "completing a background task must not drain ancestors"
    );

    let done_a = graph
        .apply_task_outcome(tid(3), TaskOutcome::Completed { result: json!(3) }, 20)
        .expect("leaf_a completes");
    assert!(
        graph.drain_completing_ancestors(&done_a, 21).is_empty(),
        "live ordinary sibling must hold parent and grandparent in Completing"
    );
    assert!(
        graph.get_task(tid(2)).is_some(),
        "parent must remain active while leaf_b is live"
    );

    let done_b = graph
        .apply_task_outcome(tid(4), TaskOutcome::Completed { result: json!(4) }, 30)
        .expect("leaf_b completes");
    let drained_ids: Vec<TaskId> = graph
        .drain_completing_ancestors(&done_b, 31)
        .into_iter()
        .map(|t| t.id)
        .collect();
    assert_eq!(
        drained_ids,
        vec![tid(2), tid(1)],
        "completing the last ordinary sibling drains both parent and grandparent"
    );
    assert!(
        graph.is_empty(),
        "all tasks are terminal so active graph must be empty"
    );
    assert!(
        graph.check_invariants(),
        "graph invariants must hold after draining final sibling"
    );
}

#[test]
fn drain_completing_tasks_promotes_ready_chains_and_tracks_fail_fast_targets() {
    let waiter = mk_task(
        10,
        1,
        None,
        false,
        TaskEnvelopeState::Waiting {
            checkpoint: json!({}),
            on: SmallVec::from_slice(&[tid(2)]),
            policy: JoinPolicy::FailFast,
        },
    );
    let root = mk_task(1, 1, None, false, completing_ok(1));
    let failed_child = mk_task(2, 1, Some(1), false, completing_failed("child boom"));
    let blocked_root = mk_task(3, 1, None, false, completing_ok(3));
    let live_child = mk_task(4, 1, Some(3), false, running_env());

    let mut graph = ActiveTaskGraph::from_records(
        vec![waiter, root, failed_child, blocked_root, live_child],
        vec![conv(1)],
    );

    let drained = graph.drain_completing_tasks(300);
    let drained_ids: Vec<TaskId> = drained.iter().map(|t| t.id).collect();
    assert_eq!(
        drained_ids,
        vec![tid(2), tid(1)],
        "drain_completing_tasks must finalize failed_child and then root"
    );
    assert!(
        graph.failed_terminal_wait_targets().contains(&tid(2)),
        "non-completed drained task watched by FailFast waiter must be tracked"
    );
    assert!(
        graph.get_task(tid(3)).is_some(),
        "completing task with a live ordinary child must stay active"
    );
    assert!(
        graph.check_invariants(),
        "graph invariants must hold after drain_completing_tasks"
    );
}

fn mk_task_with_memo(
    id: u64,
    conv_id: u64,
    owner: Option<u64>,
    envelope: TaskEnvelopeState,
    val: i64,
) -> TaskRecord {
    let mut task = mk_task(id, conv_id, owner, false, envelope);
    task.set_signal_memo(
        "s",
        "k",
        &SignalMemoEntry::Value {
            version: 1,
            value: json!(val),
            consumed: false,
        },
    )
    .expect("set memo");
    task
}

#[test]
fn apply_task_outcome_handles_zero_children_background_only_and_ordinary_children() {
    let solo = mk_task_with_memo(1, 1, None, running_env(), 1);
    let with_bg = mk_task_with_memo(2, 1, None, running_env(), 2);
    let bg_child = mk_task(3, 1, Some(2), true, running_env());
    let with_ord = mk_task_with_memo(4, 1, None, running_env(), 4);
    let ord_child = mk_task(5, 1, Some(4), false, running_env());
    let waiter = mk_task(
        6,
        1,
        None,
        false,
        TaskEnvelopeState::Waiting {
            checkpoint: json!({}),
            on: SmallVec::from_slice(&[tid(1)]),
            policy: JoinPolicy::FailFast,
        },
    );

    let mut graph = ActiveTaskGraph::from_records(
        vec![solo, with_bg, bg_child, with_ord, ord_child, waiter],
        vec![conv(1)],
    );

    let solo_done = graph
        .apply_task_outcome(
            tid(1),
            TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: "oops".to_owned(),
                    detail: None,
                },
                result: None,
            },
            500,
        )
        .expect("solo transitions");
    assert_eq!(
        solo_done.status(),
        TaskStatus::Terminal,
        "task with zero children must enter Terminal directly"
    );
    assert_eq!(solo_done.ended_at, Some(500), "must stamp ended_at");
    assert!(solo_done.memos.is_empty(), "must clear memos");
    assert!(
        graph.failed_terminal_wait_targets().contains(&tid(1)),
        "non-completed direct Terminal watched by FailFast waiter must be tracked"
    );
    assert!(
        graph
            .apply_task_outcome(tid(1), TaskOutcome::Completed { result: json!(0) }, 501)
            .is_none(),
        "repeating apply_task_outcome on removed task must return None"
    );

    let bg_parent_done = graph
        .apply_task_outcome(tid(2), TaskOutcome::Completed { result: json!(2) }, 510)
        .expect("parent with only background child transitions");
    assert_eq!(
        bg_parent_done.status(),
        TaskStatus::Terminal,
        "background children must not prevent direct Terminal transition"
    );
    assert_eq!(bg_parent_done.ended_at, Some(510), "must stamp ended_at");
    assert!(bg_parent_done.memos.is_empty(), "must clear memos");

    let ord_parent_comp = graph
        .apply_task_outcome(tid(4), TaskOutcome::Completed { result: json!(4) }, 520)
        .expect("parent with ordinary child transitions");
    assert_eq!(
        ord_parent_comp.status(),
        TaskStatus::Completing,
        "ordinary live child must move parent to Completing"
    );
    assert_eq!(ord_parent_comp.ended_at, None, "Completing leaves ended_at");
    assert!(ord_parent_comp.memos.is_empty(), "must clear memos");
    assert!(
        graph.get_task(tid(4)).is_some(),
        "Completing task must stay inside active_tasks"
    );
    assert!(
        graph.check_invariants(),
        "graph invariants must hold after apply_task_outcome cases"
    );
}

#[test]
fn update_task_envelope_updates_active_removes_terminal_and_recomputes_broken_chain() {
    let waiter = mk_task(
        1,
        1,
        None,
        false,
        TaskEnvelopeState::Waiting {
            checkpoint: json!({}),
            on: SmallVec::from_slice(&[tid(2)]),
            policy: JoinPolicy::FailFast,
        },
    );
    let failed = mk_task(
        2,
        1,
        None,
        false,
        TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: "err".to_owned(),
                    detail: None,
                },
                result: None,
            },
        },
    );
    let grand = mk_task(3, 1, None, false, running_env());
    let mid = mk_task(4, 1, Some(3), false, running_env());
    let leaf = mk_task(5, 1, Some(4), false, running_env());

    let mut graph =
        ActiveTaskGraph::from_records(vec![waiter, failed, grand, mid, leaf], vec![conv(1)]);
    assert!(
        graph.failed_terminal_wait_targets().contains(&tid(2)),
        "FailFast waiter must track failed terminal target initially"
    );

    let updated = graph
        .update_task_envelope(tid(1), running_env(), Some(42))
        .expect("update waiter to running");
    assert_eq!(
        updated.status(),
        TaskStatus::Running,
        "update_task_envelope must apply new non-terminal envelope"
    );
    assert_eq!(
        updated.ended_at,
        Some(42),
        "update_task_envelope must apply supplied ended_at"
    );
    assert!(
        graph.failed_terminal_wait_targets().is_empty(),
        "leaving FailFast wait must prune failed_terminal_wait_targets"
    );

    let forced_mid = graph
        .update_task_envelope(
            tid(4),
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Orphaned {
                    reason: "forced".to_owned(),
                },
            },
            Some(99),
        )
        .expect("force mid terminal");
    assert_eq!(
        forced_mid.status(),
        TaskStatus::Terminal,
        "forced terminal update must set Terminal status"
    );
    assert!(
        graph.get_task(tid(4)).is_none(),
        "terminal task must be removed from active_tasks"
    );
    assert!(
        graph
            .update_task_envelope(tid(4), running_env(), None)
            .is_none(),
        "updating a removed terminal task must return None"
    );
    assert_eq!(
        graph.live_owned_count(tid(3)),
        0,
        "removing mid breaks active ownership path from leaf to grand"
    );
    assert!(
        graph.check_invariants(),
        "graph invariants must hold after recomputing counts for broken chain"
    );
}

#[test]
fn mark_task_abort_and_derive_cascade_marks_preserve_nearest_reason() {
    let mut root = mk_task(1, 1, None, false, running_env());
    root.restarts = 3;
    let mut mid = mk_task(2, 1, Some(1), false, running_env());
    mid.restarts = 2;
    let leaf = mk_task(3, 1, Some(2), false, running_env());
    let deep_leaf = mk_task(4, 1, Some(3), false, running_env());
    let root_sibling = mk_task(5, 1, Some(1), false, running_env());
    let waiter = mk_task(
        6,
        1,
        None,
        false,
        TaskEnvelopeState::Waiting {
            checkpoint: json!({}),
            on: SmallVec::from_slice(&[tid(7)]),
            policy: JoinPolicy::FailFast,
        },
    );
    let failed_target = mk_task(
        7,
        1,
        None,
        false,
        TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: "boom".to_owned(),
                    detail: None,
                },
                result: None,
            },
        },
    );

    let mut graph = ActiveTaskGraph::from_records(
        vec![
            root,
            mid,
            leaf,
            deep_leaf,
            root_sibling,
            waiter,
            failed_target,
        ],
        vec![conv(1)],
    );

    let marked_root = graph
        .mark_task_abort(tid(1), None, true)
        .expect("mark root abort");
    assert!(marked_root.abort_requested, "must set abort_requested");
    assert_eq!(marked_root.abort_reason, None, "must store None reason");
    assert_eq!(marked_root.restarts, 0, "reset_restarts=true zeros count");

    let marked_mid = graph
        .mark_task_abort(tid(2), Some(AbortReason::Restart), false)
        .expect("mark mid restart abort");
    assert_eq!(
        marked_mid.abort_reason,
        Some(AbortReason::Restart),
        "must store AbortReason::Restart"
    );
    assert_eq!(
        marked_mid.restarts, 2,
        "reset_restarts=false preserves existing restart count"
    );
    assert_eq!(
        graph.derive_cascade_marks(),
        vec![
            (tid(2), None),
            (tid(3), Some(AbortReason::Restart)),
            (tid(4), Some(AbortReason::Restart)),
            (tid(5), None),
        ],
        "nearest cancelled ancestor reason must be preserved while root upgrades mid"
    );

    let _aborted_waiter = graph
        .mark_task_abort(tid(6), None, false)
        .expect("abort fail-fast waiter");
    assert!(
        graph.failed_terminal_wait_targets().is_empty(),
        "aborting FailFast waiter must prune failed_terminal_wait_targets"
    );
    assert!(
        graph.mark_task_abort(tid(999), None, false).is_none(),
        "marking unknown task must return None"
    );
}

#[test]
fn derive_cascade_marks_handles_deep_chain_without_recursion() {
    let depth = 20_000u64;
    let mut deep_tasks = Vec::with_capacity(usize::try_from(depth).expect("fits usize"));
    for i in 1..=depth {
        let owner = if i == 1 { None } else { Some(i - 1) };
        let mut task = mk_task(i, 1, owner, false, running_env());
        if i == 1 {
            task.abort_requested = true;
            task.abort_reason = Some(AbortReason::Restart);
        }
        deep_tasks.push(task);
    }
    let deep_marks = derive_cascade_marks(&deep_tasks, &[conv(1)]);
    assert_eq!(
        deep_marks.len(),
        usize::try_from(depth - 1).expect("fits usize"),
        "iterative cascade marks must reach all 19999 descendants without recursion"
    );
    assert!(
        deep_marks
            .iter()
            .all(|(_, reason)| *reason == Some(AbortReason::Restart)),
        "all deep descendants must inherit root Restart reason"
    );
}

#[test]
fn evaluate_sleep_wakeup_prefers_signal_over_expired_at_deadline() {
    let s1 = SignalKey::new("app.ans", "k1").expect("valid signal k1");
    let s2 = SignalKey::new("app.ans", "k2").expect("valid signal k2");

    let non_sleeping = mk_task(1, 1, None, false, running_env());
    assert_eq!(
        evaluate_sleep_wakeup(&non_sleeping, 9_999),
        None,
        "non-sleeping task must never wake from sleep evaluation"
    );

    let mut sig_and_deadline = mk_task(
        2,
        1,
        None,
        false,
        TaskEnvelopeState::Sleeping {
            checkpoint: json!({}),
            until: Some(5_000),
            signals: vec![s1.clone(), s2.clone()],
        },
    );
    assert_eq!(
        evaluate_sleep_wakeup(&sig_and_deadline, 4_999),
        None,
        "before deadline without memo must stay asleep"
    );

    sig_and_deadline
        .set_signal_memo(
            s2.signal(),
            s2.key(),
            &SignalMemoEntry::Value {
                version: 1,
                value: json!({"answer": "ok"}),
                consumed: false,
            },
        )
        .expect("set s2 memo");
    let woke_signal =
        evaluate_sleep_wakeup(&sig_and_deadline, 5_000).expect("must wake at deadline with signal");
    assert_eq!(
        woke_signal.reason,
        WakeReason::Signal {
            signal: "app.ans".to_owned(),
            key: "k2".to_owned(),
        },
        "Signal must take priority over Expired when deadline is reached"
    );
    assert_eq!(
        woke_signal.consume_key,
        Some(s2.clone()),
        "Signal wakeup must request consuming the matched key"
    );
    assert!(
        woke_signal.expire_keys.is_empty(),
        "Signal wakeup must not expire sibling keys"
    );

    sig_and_deadline
        .set_signal_memo(
            s2.signal(),
            s2.key(),
            &SignalMemoEntry::Value {
                version: 1,
                value: json!({"answer": "ok"}),
                consumed: true,
            },
        )
        .expect("mark s2 consumed");
    let woke_expired = evaluate_sleep_wakeup(&sig_and_deadline, 5_000)
        .expect("must wake expired once signal is consumed");
    assert_eq!(woke_expired.reason, WakeReason::Expired, "must be Expired");
    assert_eq!(woke_expired.consume_key, None, "Expired consumes nothing");
    assert_eq!(
        woke_expired.expire_keys,
        vec![s1],
        "Expired wakeup must list only signals without a Value memo"
    );
}

#[test]
fn evaluate_sleep_wakeup_handles_time_only_and_signal_only_modes() {
    let s1 = SignalKey::new("app.ans", "k1").expect("valid signal k1");
    let mut time_only = mk_task(
        3,
        1,
        None,
        false,
        TaskEnvelopeState::Sleeping {
            checkpoint: json!({}),
            until: Some(5_000),
            signals: Vec::new(),
        },
    );
    time_only
        .set_signal_memo(
            s1.signal(),
            s1.key(),
            &SignalMemoEntry::Value {
                version: 1,
                value: json!(1),
                consumed: false,
            },
        )
        .expect("set unrelated memo");
    assert_eq!(
        evaluate_sleep_wakeup(&time_only, 4_999),
        None,
        "time-only sleep must ignore unrelated memos before deadline"
    );
    let woke_time = evaluate_sleep_wakeup(&time_only, 5_000).expect("must wake on time");
    assert_eq!(
        woke_time.reason,
        WakeReason::Time,
        "empty-signal deadline wakeup must report WakeReason::Time"
    );
    assert_eq!(woke_time.consume_key, None, "Time consumes nothing");
    assert!(woke_time.expire_keys.is_empty(), "Time expires nothing");

    let mut signal_only = mk_task(
        4,
        1,
        None,
        false,
        TaskEnvelopeState::Sleeping {
            checkpoint: json!({}),
            until: None,
            signals: vec![s1.clone()],
        },
    );
    assert_eq!(
        evaluate_sleep_wakeup(&signal_only, u64::MAX),
        None,
        "signal-only sleep without memo must stay asleep regardless of clock"
    );
    signal_only
        .set_signal_memo(
            s1.signal(),
            s1.key(),
            &SignalMemoEntry::Value {
                version: 1,
                value: json!(true),
                consumed: false,
            },
        )
        .expect("set s1 memo");
    assert_eq!(
        evaluate_sleep_wakeup(&signal_only, 0)
            .expect("signal-only wake")
            .reason,
        WakeReason::Signal {
            signal: "app.ans".to_owned(),
            key: "k1".to_owned(),
        },
        "signal-only sleep must wake immediately when signal arrives"
    );
}

#[test]
fn document_address_try_new_accepts_valid_and_rejects_empty_kind() {
    let scope = DocumentScope::Conversation {
        conversation_id: cid(1),
        policy: ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        },
    };
    let doc_create = DocumentCreate {
        id: doc_id(1),
        kind: "notes".to_owned(),
        key: Some("main".to_owned()),
        scope: scope.clone(),
    };
    let expected = DocumentAddress::try_new(
        "notes",
        DocumentScopeKey::Conversation(cid(1)),
        Some(CompactString::from("main")),
    )
    .expect("valid document address");
    assert_eq!(
        doc_create.address().expect("create address"),
        expected,
        "DocumentCreate::address must match DocumentAddress::try_new"
    );
    let doc_rec = DocumentRecord {
        id: doc_id(1),
        kind: "notes".to_owned(),
        key: Some("main".to_owned()),
        scope,
        created_at: seq(1),
        retired_at: None,
    };
    assert_eq!(
        doc_rec.address().expect("record address"),
        expected,
        "DocumentRecord::address must match DocumentAddress::try_new"
    );
    let invalid_create = DocumentCreate {
        id: doc_id(2),
        kind: String::new(),
        key: None,
        scope: DocumentScope::Session,
    };
    assert!(
        invalid_create.address().is_err(),
        "empty document kind must be rejected by DocumentAddress::try_new"
    );
}

#[test]
fn entry_record_preserves_typed_model_messages_through_visible_entries() {
    let conv1 = conv(1);
    let conv2 = ConversationRecord {
        id: cid(2),
        parent: Some(ConversationParent {
            conversation_id: cid(1),
            at: eid(1),
        }),
        owner: None,
        root_conversation_id: None,
    };
    let e1 = EntryRecord {
        id: eid(1),
        conversation_id: cid(1),
        kind: "user".to_owned(),
        model: Some(vec![ModelMessage::user_text("hello")]),
        data: None,
        head: Some(eid(1)),
        edits: Vec::new(),
        by_task_id: None,
    };
    let e2 = EntryRecord {
        id: eid(2),
        conversation_id: cid(1),
        kind: "user".to_owned(),
        model: Some(vec![ModelMessage::user_text("after fork")]),
        data: None,
        head: Some(eid(2)),
        edits: Vec::new(),
        by_task_id: None,
    };
    let e3 = EntryRecord {
        id: eid(3),
        conversation_id: cid(2),
        kind: "tool".to_owned(),
        model: Some(vec![ModelMessage::tool_result_text(
            "c1", "sh", "ok", false,
        )]),
        data: None,
        head: Some(eid(3)),
        edits: Vec::new(),
        by_task_id: None,
    };
    let visible = visible_entries(cid(2), &[conv1, conv2], &[e1.clone(), e2, e3.clone()]);
    assert_eq!(
        visible.iter().map(|e| e.id).collect::<Vec<_>>(),
        vec![eid(1), eid(3)],
        "visible_entries must keep forked ancestor prefix and child entries"
    );
    assert_eq!(
        visible.first().and_then(|e| e.model.as_ref()),
        e1.model.as_ref(),
        "ModelMessage payloads must remain intact on EntryRecord"
    );
    assert_eq!(
        visible.get(1).and_then(|e| e.model.as_ref()),
        e3.model.as_ref(),
        "tool result ModelMessage payload must remain intact on EntryRecord"
    );
}

#[test]
fn update_task_envelope_ignores_background_child_for_owner_count() {
    let parent = mk_task(1, 1, None, false, running_env());
    let ord_child = mk_task(2, 1, Some(1), false, running_env());
    let bg_child = mk_task(3, 1, Some(1), true, running_env());
    let mut graph = ActiveTaskGraph::from_records(vec![parent, ord_child, bg_child], vec![conv(1)]);

    let _bg_done = graph
        .update_task_envelope(
            tid(3),
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Completed { result: json!(3) },
            },
            Some(10),
        )
        .expect("bg child terminates via envelope");
    assert_eq!(
        graph.live_owned_count(tid(1)),
        1,
        "terminating background child must not decrement parent ordinary live_owned_count"
    );
    assert!(
        graph.check_invariants(),
        "graph invariants must hold after background child terminates via envelope"
    );
}

#[test]
fn fail_fast_targets_ignore_completed_and_unwatched_terminal_tasks() {
    let watched_ok_env = mk_task(4, 1, None, false, running_env());
    let watched_fail_env = mk_task(5, 1, None, false, running_env());
    let watched_ok_outcome = mk_task(6, 1, None, false, running_env());
    let watched_ok_completing = mk_task(7, 1, None, false, completing_ok(7));
    let unwatched_fail_env = mk_task(8, 1, None, false, running_env());
    let waiter = mk_task(
        9,
        1,
        None,
        false,
        TaskEnvelopeState::Waiting {
            checkpoint: json!({}),
            on: SmallVec::from_slice(&[tid(4), tid(5), tid(6), tid(7)]),
            policy: JoinPolicy::FailFast,
        },
    );

    let mut graph = ActiveTaskGraph::from_records(
        vec![
            watched_ok_env,
            watched_fail_env,
            watched_ok_outcome,
            watched_ok_completing,
            unwatched_fail_env,
            waiter,
        ],
        vec![conv(1)],
    );

    let _ok_env_done = graph
        .update_task_envelope(
            tid(4),
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Completed { result: json!(4) },
            },
            Some(11),
        )
        .expect("watched ok task terminates via envelope");
    assert!(
        !graph.failed_terminal_wait_targets().contains(&tid(4)),
        "Completed task watched by FailFast waiter must not be marked failed"
    );

    let _fail_env_done = graph
        .update_task_envelope(
            tid(5),
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Aborted {
                    reason: Some("stop".to_owned()),
                    result: None,
                },
            },
            Some(12),
        )
        .expect("watched failed task terminates via envelope");
    assert!(
        graph.failed_terminal_wait_targets().contains(&tid(5)),
        "non-completed task watched by FailFast waiter must be tracked"
    );

    let _unwatched_fail = graph
        .update_task_envelope(
            tid(8),
            TaskEnvelopeState::Terminal {
                outcome: TaskOutcome::Aborted {
                    reason: Some("ignored".to_owned()),
                    result: None,
                },
            },
            Some(13),
        )
        .expect("unwatched failed task terminates via envelope");
    assert!(
        !graph.failed_terminal_wait_targets().contains(&tid(8)),
        "unwatched failed task must not enter failed_terminal_wait_targets"
    );

    let _ok_outcome_done = graph
        .apply_task_outcome(tid(6), TaskOutcome::Completed { result: json!(6) }, 14)
        .expect("watched ok task finishes via apply_task_outcome");
    assert!(
        !graph.failed_terminal_wait_targets().contains(&tid(6)),
        "Completed outcome watched by FailFast waiter must not be marked failed"
    );

    let drained = graph.drain_completing_tasks(15);
    assert_eq!(
        drained.len(),
        1,
        "only watched_ok_completing should be drainable"
    );
    assert!(
        !graph.failed_terminal_wait_targets().contains(&tid(7)),
        "Completed completing task watched by FailFast waiter must not be marked failed"
    );
    assert!(
        graph.check_invariants(),
        "graph invariants must hold after mixed FailFast terminal updates"
    );
}
