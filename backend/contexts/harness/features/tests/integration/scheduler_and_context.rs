use pcode_backend_core::SimClock;
use pcode_contracts_core::MessageRole;
use pcode_durable_engine::{
    AbortReason, CommitOptions, ContextEdit, ConversationId, ConversationOwnership, EntryDraft,
    EntryId, EntryQuery, EntryRecord, ScanOrder, SchedulerOptions, Session, SessionOptions,
    TaskCreateOptions, TaskEnvelopeState, TaskId, TaskOutcome, TaskOutcomeError, TaskOwnership,
    TaskRecord, TaskRegistry, TaskScheduler, derive_cascade_marks,
};
use pcode_durable_sqlite::SqliteStorage;
use pcode_harness_domain::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, DOC_LIVE, DOC_USAGE,
    ENTRY_ASSISTANT, ENTRY_USER, LiveGenerationMessage, LiveState, ModelMessage, RunState,
    TASK_GENERATION, ToolCheckpoint, UsageState, derive_context, live_doc_spec,
};
use pcode_harness_features::commands::create_conversation;
use pcode_harness_features::doc_ops::{mutate_doc_in_tx, read_doc_typed};
use pcode_harness_features::{
    ContextCache, ModelUsage, cleanup_scheduler_terminal, is_tool_abandon_exempt,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

fn make_task(
    id: u64,
    owner: Option<u64>,
    abort_requested: bool,
    abort_reason: Option<AbortReason>,
) -> Result<TaskRecord, pcode_durable_engine::SessionError> {
    let task_id =
        TaskId::new(id).ok_or_else(|| pcode_durable_engine::SessionError::InvalidTaskState {
            detail: format!("invalid task id {id}"),
        })?;
    let conversation_id = ConversationId::new(1).ok_or_else(|| {
        pcode_durable_engine::SessionError::InvalidTaskState {
            detail: "invalid conversation id".to_owned(),
        }
    })?;
    let owner_task_id = match owner {
        Some(o) => Some(TaskId::new(o).ok_or_else(|| {
            pcode_durable_engine::SessionError::InvalidTaskState {
                detail: format!("invalid owner id {o}"),
            }
        })?),
        None => None,
    };
    Ok(TaskRecord {
        id: task_id,
        conversation_id,
        kind: "ext.demo".to_owned(),
        version: 1,
        input: json!({}),
        envelope: TaskEnvelopeState::Pending {
            checkpoint: json!({ "phase": "init" }),
            wake: None,
        },
        memos: Arc::new(BTreeMap::new()),
        abort_reason,
        abandon_on_restart: false,
        owner_task_id,
        background: false,
        abort_requested,
        restarts: 0,
        started_at: None,
        ended_at: None,
    })
}

#[test]
fn cascade_abort_inherits_reason_from_nearest_cancelling_ancestor() {
    let top = make_task(1, None, true, None).expect("make top");
    let mid = make_task(2, Some(1), true, Some(AbortReason::Restart)).expect("make mid");
    let leaf = make_task(3, Some(2), false, None).expect("make leaf");

    let marks = derive_cascade_marks(&[top, mid, leaf], &[]);
    assert_eq!(
        marks,
        vec![
            (TaskId::new(2).expect("mid"), None),
            (TaskId::new(3).expect("leaf"), Some(AbortReason::Restart)),
        ],
        "leaf must inherit AbortReason::Restart from nearest cancelling owner (mid), while mid upgrades from top"
    );
}

#[test]
fn baseline_system_hoist_is_blocked_even_when_earlier_system_message_was_omitted() {
    let cid = ConversationId::new(1).expect("cid");
    let e1 = EntryRecord {
        id: EntryId::new(1).expect("e1"),
        conversation_id: cid,
        kind: "app.custom".to_owned(),
        model: Some(vec![ModelMessage::system_text("early custom sys")]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let e2 = EntryRecord {
        id: EntryId::new(2).expect("e2"),
        conversation_id: cid,
        kind: "app.edit".to_owned(),
        model: None,
        data: None,
        head: None,
        edits: vec![ContextEdit::Omit {
            target: EntryId::new(1).expect("e1"),
        }],
        by_task_id: None,
    };
    let e3 = EntryRecord {
        id: EntryId::new(3).expect("e3"),
        conversation_id: cid,
        kind: "sys.user".to_owned(),
        model: Some(vec![ModelMessage::user_text("hello")]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let e4 = EntryRecord {
        id: EntryId::new(4).expect("e4"),
        conversation_id: cid,
        kind: "sys.assistant".to_owned(),
        model: Some(vec![ModelMessage::assistant(AssistantMessage {
            model: "m".to_owned(),
            ..AssistantMessage::default()
        })]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };
    let e5 = EntryRecord {
        id: EntryId::new(5).expect("e5"),
        conversation_id: cid,
        kind: "sys.system".to_owned(),
        model: Some(vec![ModelMessage::system_text("later pcode.system")]),
        data: None,
        head: None,
        edits: Vec::new(),
        by_task_id: None,
    };

    let ctx = derive_context(&[e1, e2, e3, e4, e5]);
    assert_eq!(
        ctx.messages.first().map(ModelMessage::role),
        Some(MessageRole::User),
        "later pcode.system must not hoist to front because an earlier entry carried system even though omitted"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "integration test seeds multi-task ownership graph and verifies two scheduling phases"
)]
#[tokio::test]
async fn abandon_on_restart_waits_for_first_schedule_pass_and_exempts_parked_tool_owner() {
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite")),
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let (exempt_child, normal_ephemeral) = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let parked_cp = ToolCheckpoint::Parked {
                    tool: "demo_tool".to_owned(),
                    arguments: serde_json::Map::new(),
                    checkpoint: json!({ "step": 1 }),
                }
                .to_json()?;
                let tool_owner = w.create_task(
                    "sys.tool",
                    5,
                    json!({}),
                    parked_cp,
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )?;
                let exempt = w.create_task(
                    "ext.nested",
                    1,
                    json!({}),
                    json!({ "phase": "run" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Task(tool_owner),
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: true,
                    },
                )?;
                let ephem = w.create_task(
                    "ext.ephem",
                    1,
                    json!({}),
                    json!({ "phase": "run" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: true,
                        abandon_on_restart: true,
                    },
                )?;
                Ok((exempt, ephem))
            })
        })
        .await
        .expect("create tasks");

    let scheduler = TaskScheduler::new(
        session.clone(),
        TaskRegistry::new(),
        SchedulerOptions {
            is_abandon_exempt: Some(Arc::new(is_tool_abandon_exempt)),
            ..SchedulerOptions::default()
        },
    );
    scheduler.reconcile_on_open().await.expect("reconcile");

    let ephem_after_open = session
        .get_task_published(normal_ephemeral)
        .await
        .expect("get ephem")
        .expect("ephem exists");
    assert!(
        !ephem_after_open.abort_requested,
        "reconcile_on_open must not mark abandon_on_restart before first scheduling pass"
    );

    let _ = scheduler.step_once().await.expect("first schedule pass");

    let ephem_after_pass = session
        .get_task_published(normal_ephemeral)
        .await
        .expect("get ephem")
        .expect("ephem exists");
    assert!(
        ephem_after_pass.abort_requested,
        "ephemeral task must be abort-marked on first pass"
    );
    assert_eq!(
        ephem_after_pass.abort_reason,
        Some(AbortReason::Restart),
        "abort reason must be Restart"
    );

    let exempt_after_pass = session
        .get_task_published(exempt_child)
        .await
        .expect("get exempt")
        .expect("exempt exists");
    assert!(
        !exempt_after_pass.abort_requested,
        "child owned by sys.tool in parked phase must be exempt from abandon_on_restart"
    );
}

#[tokio::test]
async fn abort_task_resets_restart_count_so_abort_handler_can_clean_up() {
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite")),
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let tid = session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(|w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                w.create_task(
                    "ext.work",
                    1,
                    json!({}),
                    json!({ "phase": "run" }),
                    &TaskCreateOptions {
                        ownership: TaskOwnership::Conversation,
                        conversation_id: cid,
                        background: false,
                        abandon_on_restart: false,
                    },
                )
            })
        })
        .await
        .expect("seed task");

    session
        .commit(CommitOptions::default(), move |tx| {
            let mut rec = tx.task(tid)?.expect("task exists");
            rec.restarts = 4;
            tx.write(move |w| w.upsert_task(rec))
        })
        .await
        .expect("bump restarts");

    let scheduler = TaskScheduler::new(
        session.clone(),
        TaskRegistry::new(),
        SchedulerOptions::default(),
    );
    let _ = scheduler.abort_task(tid).await.expect("abort task");
    let after = session
        .get_task_published(tid)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(after.restarts, 0, "abort_task must reset restarts to 0");
}

#[expect(
    clippy::too_many_lines,
    reason = "verifies partial stream conversion, usage accounting, and live state cleanup atomically"
)]
#[tokio::test]
async fn cleanup_scheduler_terminal_converts_partial_stream_and_accounts_usage() {
    let clock = Arc::new(SimClock::new(5_000));
    let session = Session::open(
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite")),
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");

    let gen_id = TaskId::new(999).expect("task id");
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                    live.run = Some(RunState::new_active(gen_id, Vec::new(), None));
                    let mut partial =
                        LiveGenerationMessage::new("messages", "anthropic", "claude-4", None);
                    partial
                        .blocks
                        .push(AssistantContentBlock::text("partial stream output"));
                    partial.usage = ModelUsage {
                        input_tokens: 120,
                        output_tokens: 30,
                        total_tokens: 150,
                        ..ModelUsage::default()
                    };
                    live.generation_message = Some(partial);
                    Ok(())
                })
            })
        })
        .await
        .expect("seed live partial stream");

    let outcome = TaskOutcome::Faulted {
        error: TaskOutcomeError {
            message: "worker crashed".to_owned(),
            detail: None,
        },
    };
    let faulted_task = TaskRecord {
        id: gen_id,
        conversation_id: cid,
        kind: TASK_GENERATION.to_owned(),
        version: 3,
        input: json!({}),
        envelope: TaskEnvelopeState::Terminal {
            outcome: outcome.clone(),
        },
        memos: Arc::new(BTreeMap::new()),
        abort_reason: None,
        abandon_on_restart: false,
        owner_task_id: None,
        background: false,
        abort_requested: false,
        restarts: 5,
        started_at: Some(1_000),
        ended_at: Some(5_000),
    };

    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| cleanup_scheduler_terminal(w, &faulted_task, &outcome))
        })
        .await
        .expect("run cleanup_scheduler_terminal");

    let live: LiveState = read_doc_typed(&session, cid, DOC_LIVE)
        .await
        .expect("read live state");
    assert!(
        live.generation_message.is_none(),
        "cleanup must clear live.generation_message"
    );
    assert!(
        live.run.is_none(),
        "cleanup must clear live.run on faulted generation"
    );

    let entries = session
        .scan_entries(
            &EntryQuery {
                conversation_id: cid,
                min_entry_id: None,
                max_entry_id: None,
                order: ScanOrder::Ascending,
            },
            20,
            None,
        )
        .await
        .expect("scan entries");
    let asst_entry = entries
        .items
        .iter()
        .find(|e| e.kind == ENTRY_ASSISTANT)
        .expect("partial stream must be persisted as sys.assistant entry");
    let raw_msg = asst_entry
        .model
        .as_ref()
        .and_then(|v| v.first())
        .expect("assistant entry has model message");
    let ModelMessage::Assistant(asst) = raw_msg else {
        panic!("expected assistant message");
    };
    assert_eq!(
        asst.stop_reason,
        AssistantStopReason::Aborted,
        "partial stream must convert with stop_reason = Aborted"
    );
    assert_eq!(
        asst.text_content(),
        "partial stream output",
        "partial text must be preserved"
    );

    let usage: UsageState = read_doc_typed(&session, cid, DOC_USAGE)
        .await
        .expect("read usage state");
    let recorded = usage
        .models
        .get("anthropic/claude-4")
        .expect("partial stream usage must be accounted in sys.usage");
    assert_eq!(recorded.input_tokens, 120, "input_tokens must be accounted");
    assert_eq!(
        recorded.output_tokens, 30,
        "output_tokens must be accounted"
    );
}

async fn append_user_entry(
    session: &Session,
    cid: ConversationId,
    text: &str,
) -> Result<EntryId, pcode_durable_engine::SessionError> {
    let owned = text.to_owned();
    session
        .commit(CommitOptions::default(), move |tx| {
            tx.write(move |w| {
                w.append_entry(
                    cid,
                    EntryDraft {
                        kind: ENTRY_USER.to_owned(),
                        model: Some(vec![ModelMessage::user_text(owned)]),
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )
            })
        })
        .await
}

#[expect(
    clippy::too_many_lines,
    reason = "verifies cold, warm, prefix, and post-append Arc pointer sharing across ContextCache APIs"
)]
#[tokio::test]
async fn context_cache_warm_calls_return_arc_ptr_eq_shared_views() {
    let clock = Arc::new(SimClock::new(2_000));
    let session = Session::open(
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite")),
        SessionOptions {
            clock,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");
    let cid = create_conversation(&session, ConversationOwnership::Ownerless, None)
        .await
        .expect("create conversation");

    let e1 = append_user_entry(&session, cid, "first message")
        .await
        .expect("append e1");
    let e2 = append_user_entry(&session, cid, "second message")
        .await
        .expect("append e2");
    let cache = ContextCache::new(session.clone());

    let active_1 = cache
        .active_context_shared(cid)
        .await
        .expect("cold active_context_shared");
    let active_2 = cache
        .active_context_shared(cid)
        .await
        .expect("warm active_context_shared");
    assert!(
        Arc::ptr_eq(&active_1, &active_2),
        "warm active_context_shared must return an Arc::ptr_eq shared view"
    );

    let snapshot = cache
        .prepare_snapshot(cid)
        .await
        .expect("warm prepare_snapshot");
    assert!(
        Arc::ptr_eq(&active_1, &snapshot.derived),
        "prepare_snapshot must share the exact Arc<DerivedContext> with active_context_shared"
    );
    assert_eq!(
        snapshot.latest_entry_id,
        Some(e2),
        "prepare_snapshot latest_entry_id must equal newest entry"
    );

    let derived_none = cache
        .derived_at_shared(cid, None)
        .await
        .expect("warm derived_at_shared(None)");
    assert!(
        Arc::ptr_eq(&active_1, &derived_none),
        "derived_at_shared(None) must share the exact Arc<DerivedContext>"
    );

    let derived_tail = cache
        .derived_at_shared(cid, Some(e2))
        .await
        .expect("warm derived_at_shared(tail)");
    assert!(
        Arc::ptr_eq(&active_1, &derived_tail),
        "derived_at_shared(Some(tail)) must share the exact Arc<DerivedContext>"
    );

    let derived_prefix = cache
        .derived_at_shared(cid, Some(e1))
        .await
        .expect("derived_at_shared(e1)");
    assert!(
        !Arc::ptr_eq(&active_1, &derived_prefix),
        "derived_at_shared at an earlier cutoff must not alias the full tail Arc"
    );
    assert_eq!(
        derived_prefix.messages.len(),
        1,
        "derived_at_shared(e1) must only include the prefix message"
    );

    let e3 = append_user_entry(&session, cid, "third message")
        .await
        .expect("append e3");
    let after_1 = cache
        .active_context_shared(cid)
        .await
        .expect("active_context_shared after append");
    assert!(
        !Arc::ptr_eq(&active_1, &after_1),
        "appending a new entry must publish a new Arc<DerivedContext>"
    );
    assert_eq!(
        after_1.messages.len(),
        3,
        "advanced context cache must include all three messages"
    );

    let after_2 = cache
        .active_context_shared(cid)
        .await
        .expect("second warm active_context_shared after append");
    let after_snap = cache
        .prepare_snapshot(cid)
        .await
        .expect("prepare_snapshot after append");
    let after_tail = cache
        .derived_at_shared(cid, Some(e3))
        .await
        .expect("derived_at_shared(new_tail)");
    assert!(
        Arc::ptr_eq(&after_1, &after_2),
        "warm active_context_shared after append must reuse the new Arc"
    );
    assert!(
        Arc::ptr_eq(&after_1, &after_snap.derived),
        "prepare_snapshot after append must reuse the new Arc"
    );
    assert!(
        Arc::ptr_eq(&after_1, &after_tail),
        "derived_at_shared(new_tail) after append must reuse the new Arc"
    );
    assert_eq!(
        after_snap.latest_entry_id,
        Some(e3),
        "prepare_snapshot latest_entry_id must advance to e3"
    );
}
