use pcode_contracts_core::{
    AbortReason, AbortScope, AssistantContentBlock, AssistantMessage, AssistantStopReason,
    BoxFuture, CancelSignal, CancelToken, ContextEdit, ContractError, ConversationId, Cursor,
    DocumentAddress, DocumentScopeKey, EntryDraft, EntryHead, EntryId, EntryPageQuery, EntryRecord,
    JoinPolicy, ModelMessage, ModelToolDeclaration, OnAbortPolicy, Page, ScanOrder,
    SelectionFilter, Seq, SignalKey, SignalMemoEntry, SignalSpec, SmallVec, SubmissionNotify,
    SubmissionStatus, SystemMessage, TaskBlockedReason, TaskEnvelopeState, TaskId, TaskOutcome,
    TaskOutcomeError, TaskRecord, TaskStatus, ToolExecutionMode, ToolResultContentBlock,
    ToolResultMessage, UserContentBlock, WakeReason, WhenBusy, WhenIdle, signal_memo_key,
};
use pcode_delta::{JsonObject, JsonValue};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};

fn assert_send_sync<T: Send + Sync>() {}

struct FlagSignal {
    cancelled: AtomicBool,
}

impl CancelSignal for FlagSignal {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancelled(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            if !self.is_cancelled() {
                std::future::pending::<()>().await;
            }
        })
    }
}

fn approved_object(value: bool) -> JsonValue {
    let mut obj = JsonObject::new();
    obj.insert("approved".to_owned(), JsonValue::Bool(value));
    JsonValue::Object(obj)
}

fn base_task_record(
    id: TaskId,
    conv_id: ConversationId,
    envelope: TaskEnvelopeState,
) -> TaskRecord {
    TaskRecord {
        id,
        conversation_id: conv_id,
        kind: "ext.job".to_owned(),
        version: 1,
        input: JsonValue::Null,
        envelope,
        memos: Arc::new(BTreeMap::new()),
        abort_reason: None,
        abandon_on_restart: false,
        owner_task_id: None,
        background: false,
        abort_requested: false,
        restarts: 0,
        started_at: None,
        ended_at: None,
    }
}

#[test]
fn signal_memo_key_uses_neutral_sys_signal_namespace() {
    assert_eq!(
        signal_memo_key("approval", "req-42"),
        "sys.signal.approval/req-42",
        "signal memo key format mismatch"
    );
}

#[test]
fn signal_key_rejects_empty_or_slash_in_name_and_empty_key() {
    assert!(
        matches!(
            SignalKey::new("", "k"),
            Err(ContractError::InvalidSignalSpec { .. })
        ),
        "empty signal name must fail"
    );
    assert!(
        matches!(
            SignalKey::new("a/b", "k"),
            Err(ContractError::InvalidSignalSpec { .. })
        ),
        "slash in signal name must fail"
    );
    assert!(
        matches!(
            SignalKey::new("approval", ""),
            Err(ContractError::InvalidSignalSpec { .. })
        ),
        "empty signal key must fail"
    );
}

#[test]
fn signal_spec_validates_version_and_migrates_same_and_older_payloads() {
    assert!(
        matches!(
            SignalSpec::new("approval", 0, Arc::new(|_| true), None),
            Err(ContractError::InvalidSignalSpec { .. })
        ),
        "version 0 signal spec must fail"
    );

    let spec = SignalSpec::new(
        "approval",
        2,
        Arc::new(|v| v.get("approved").and_then(JsonValue::as_bool).is_some()),
        Some(Arc::new(|v, from| {
            if from == 1 {
                Ok(approved_object(v.as_bool().unwrap_or(false)))
            } else {
                Err(ContractError::InvalidSignalPayload {
                    detail: format!("unsupported version {from}"),
                })
            }
        })),
    )
    .expect("valid v2 signal spec");

    assert_eq!(spec.name(), "approval", "spec name mismatch");
    assert_eq!(spec.version(), 2, "spec version mismatch");
    assert_eq!(
        spec.key("req-1").expect("valid key"),
        SignalKey::new("approval", "req-1").expect("valid signal key"),
        "spec key must match SignalKey::new"
    );

    let same_version = spec
        .migrate_value(approved_object(false), 2)
        .expect("current version passes validation without invoking migrator");
    assert_eq!(
        same_version,
        approved_object(false),
        "same version value must be preserved"
    );

    let upgraded = spec
        .migrate_value(JsonValue::Bool(true), 1)
        .expect("v1 payload migrates to v2");
    assert_eq!(
        upgraded,
        approved_object(true),
        "migrated v1 payload mismatch"
    );

    assert!(
        matches!(
            spec.migrate_value(approved_object(true), 3),
            Err(ContractError::InvalidSignalPayload { .. })
        ),
        "newer stored version must fail"
    );
    assert!(
        matches!(
            spec.migrate_value(JsonValue::Object(JsonObject::new()), 2),
            Err(ContractError::InvalidSignalPayload { .. })
        ),
        "invalid payload shape must fail"
    );
}

#[test]
fn task_outcome_and_blocked_reason_expose_stable_predicates_and_codes() {
    assert!(
        TaskOutcome::Completed {
            result: JsonValue::Null
        }
        .is_completed(),
        "Completed outcome must report is_completed"
    );
    assert!(
        !TaskOutcome::Failed {
            error: TaskOutcomeError {
                message: "err".to_owned(),
                detail: None,
            },
            result: None,
        }
        .is_completed(),
        "Failed outcome must not report is_completed"
    );
    assert!(
        !TaskOutcome::Aborted {
            reason: None,
            result: None,
        }
        .is_completed(),
        "Aborted outcome must not report is_completed"
    );
    assert!(
        !TaskOutcome::Orphaned {
            reason: "missing_task".to_owned(),
        }
        .is_completed(),
        "Orphaned outcome must not report is_completed"
    );
    assert!(
        !TaskOutcome::Faulted {
            error: TaskOutcomeError {
                message: "boom".to_owned(),
                detail: None,
            },
        }
        .is_completed(),
        "Faulted outcome must not report is_completed"
    );

    assert_eq!(
        TaskBlockedReason::MissingTask.as_str(),
        "missing_task",
        "MissingTask code mismatch"
    );
    assert_eq!(
        TaskBlockedReason::TaskTooOld.as_str(),
        "task_too_old",
        "TaskTooOld code mismatch"
    );
    assert_eq!(
        TaskBlockedReason::MigrationFailed.as_str(),
        "migration_failed",
        "MigrationFailed code mismatch"
    );
}

#[test]
fn document_address_try_new_and_deserialize_enforce_invariants() {
    let conv_id = ConversationId::new(4).expect("conv id");
    let task_id = TaskId::new(9).expect("task id");

    let session_addr = DocumentAddress::try_new("sys.agent", DocumentScopeKey::Session, None)
        .expect("valid session address");
    assert_eq!(session_addr.kind(), "sys.agent", "kind accessor mismatch");
    assert_eq!(
        session_addr.scope(),
        DocumentScopeKey::Session,
        "scope accessor mismatch"
    );
    assert_eq!(session_addr.key(), None, "absent key accessor mismatch");

    let keyed_addr = DocumentAddress::try_new(
        "ext.state",
        DocumentScopeKey::Conversation(conv_id),
        Some("slot-1".into()),
    )
    .expect("valid keyed conversation address");
    assert_eq!(keyed_addr.key(), Some("slot-1"), "present key mismatch");

    let task_addr = DocumentAddress::try_new(
        "task.note",
        DocumentScopeKey::Task(task_id),
        Some("meta".into()),
    )
    .expect("valid task address");
    assert_eq!(
        task_addr.scope(),
        DocumentScopeKey::Task(task_id),
        "task scope mismatch"
    );

    for addr in [session_addr, keyed_addr, task_addr] {
        let encoded = serde_json::to_string(&addr).expect("serialize DocumentAddress");
        let decoded: DocumentAddress =
            serde_json::from_str(&encoded).expect("deserialize DocumentAddress");
        assert_eq!(decoded, addr, "DocumentAddress serde roundtrip mismatch");
    }

    let omitted_key: DocumentAddress = serde_json::from_value(json!({
        "kind": "sys.agent",
        "scope": { "kind": "session" }
    }))
    .expect("omitted key should default to None");
    assert_eq!(omitted_key.key(), None, "omitted key must decode as None");

    let invalid_cases = [
        ("", None, "empty kind"),
        ("bad\0kind", None, "NUL byte in kind"),
        ("valid.kind", Some(""), "empty Some key"),
        ("valid.kind", Some("bad\0key"), "NUL byte in key"),
    ];
    for (kind, key, label) in invalid_cases {
        let err = DocumentAddress::try_new(kind, DocumentScopeKey::Session, key.map(Into::into));
        assert!(
            matches!(err, Err(ContractError::InvalidDocumentAddress { .. })),
            "try_new must reject {label}"
        );

        let payload = match key {
            Some(key_val) => json!({
                "kind": kind,
                "scope": { "kind": "session" },
                "key": key_val
            }),
            None => json!({
                "kind": kind,
                "scope": { "kind": "session" }
            }),
        };
        assert!(
            serde_json::from_value::<DocumentAddress>(payload).is_err(),
            "Deserialize must reject {label}"
        );
    }
}

#[test]
fn system_and_user_messages_ignore_unknown_fields() {
    let sys_raw = json!({
        "role": "system",
        "content": "be helpful",
        "sections": [["env", "prod"]],
        "toolsAdded": [{
            "name": "read",
            "description": "read file",
            "parametersSchema": { "type": "object" },
            "futureToolField": true
        }],
        "futureSystemField": { "nested": 1 }
    });
    let sys: ModelMessage =
        serde_json::from_value(sys_raw).expect("system message ignores unknown fields");
    assert_eq!(
        sys,
        ModelMessage::System(SystemMessage {
            content: "be helpful".to_owned(),
            sections: vec![("env".to_owned(), Some("prod".to_owned()))],
            tools_added: vec![ModelToolDeclaration {
                name: "read".to_owned(),
                description: "read file".to_owned(),
                parameters_schema: json!({ "type": "object" }),
            }],
            tools_removed: Vec::new(),
        }),
        "system message fields must roundtrip cleanly despite extra fields"
    );

    let user_raw = json!({
        "role": "user",
        "content": [
            { "type": "text", "text": "hello", "futureTextField": "x" },
            { "type": "image", "data": "AA==", "mimeType": "image/png", "futureImgField": 42 }
        ],
        "futureUserField": "ignored"
    });
    let user: ModelMessage =
        serde_json::from_value(user_raw).expect("user message ignores unknown fields");
    assert_eq!(
        user,
        ModelMessage::user(vec![
            UserContentBlock::text("hello"),
            UserContentBlock::image("AA==", "image/png"),
        ]),
        "user message and content blocks must ignore unknown fields"
    );
}

#[test]
fn assistant_and_tool_result_messages_ignore_unknown_fields() {
    let assistant_raw = json!({
        "role": "assistant",
        "api": "messages",
        "provider": "anthropic",
        "model": "claude",
        "content": [
            { "type": "text", "text": "answer", "futureText": 1 },
            { "type": "thinking", "thinking": "hmm", "thinkingSignature": "sig", "futureThink": 2 },
            {
                "type": "toolCall",
                "id": "call-1",
                "name": "bash",
                "arguments": { "cmd": "ls" },
                "futureCall": 3
            }
        ],
        "stopReason": "toolUse",
        "futureAssistantField": ["a", "b"]
    });
    let assistant: ModelMessage =
        serde_json::from_value(assistant_raw).expect("assistant message ignores unknown fields");
    let mut expected_args = JsonObject::new();
    expected_args.insert("cmd".to_owned(), JsonValue::String("ls".to_owned()));
    match assistant {
        ModelMessage::Assistant(msg) => {
            assert_eq!(msg.model, "claude", "assistant model mismatch");
            assert_eq!(
                msg.stop_reason,
                AssistantStopReason::ToolUse,
                "assistant stop reason mismatch"
            );
            assert_eq!(msg.content.len(), 3, "assistant block count mismatch");
            assert_eq!(
                msg.tool_calls().next().map(|call| &call.arguments),
                Some(&expected_args),
                "assistant tool call arguments mismatch"
            );
        }
        ModelMessage::System(_) | ModelMessage::User(_) | ModelMessage::ToolResult(_) | _ => {
            panic!("expected Assistant variant");
        }
    }

    let tool_raw = json!({
        "role": "toolResult",
        "toolCallId": "call-1",
        "toolName": "bash",
        "content": [
            { "type": "text", "text": "ok", "futureToolText": true },
            { "type": "image", "data": "BB==", "mimeType": "image/jpeg", "futureToolImg": 7 }
        ],
        "isError": false,
        "futureToolResultField": "ignored"
    });
    let tool_msg: ModelMessage =
        serde_json::from_value(tool_raw).expect("tool result message ignores unknown fields");
    assert_eq!(
        tool_msg,
        ModelMessage::ToolResult(ToolResultMessage {
            tool_call_id: "call-1".to_owned(),
            tool_name: "bash".to_owned(),
            content: vec![
                ToolResultContentBlock::text("ok"),
                ToolResultContentBlock::image("BB==", "image/jpeg"),
            ],
            details: None,
            usage: None,
            is_error: false,
            duration_ms: None,
        }),
        "tool result message and content blocks must ignore unknown fields"
    );
}

#[test]
fn task_record_status_derives_from_all_six_envelope_states() {
    let conv_id = ConversationId::new(1).expect("conv id");
    let task_id = TaskId::new(2).expect("task id");
    let outcome = TaskOutcome::Completed {
        result: json!({ "ok": true }),
    };

    let cases = [
        (
            TaskEnvelopeState::Pending {
                checkpoint: json!({ "step": 0 }),
                wake: None,
            },
            TaskStatus::Pending,
        ),
        (
            TaskEnvelopeState::Running {
                checkpoint: json!({ "step": 1 }),
                wake: Some(WakeReason::Time),
            },
            TaskStatus::Running,
        ),
        (
            TaskEnvelopeState::Waiting {
                checkpoint: json!({ "step": 2 }),
                on: SmallVec::from_slice(&[TaskId::new(10).expect("t10")]),
                policy: JoinPolicy::FailFast,
            },
            TaskStatus::Waiting,
        ),
        (
            TaskEnvelopeState::Sleeping {
                checkpoint: json!({ "step": 3 }),
                until: Some(1_234),
                signals: vec![SignalKey::new("approval", "k1").expect("signal key")],
            },
            TaskStatus::Sleeping,
        ),
        (
            TaskEnvelopeState::Completing {
                outcome: outcome.clone(),
            },
            TaskStatus::Completing,
        ),
        (
            TaskEnvelopeState::Terminal { outcome },
            TaskStatus::Terminal,
        ),
    ];

    for (envelope, expected_status) in cases {
        let record = base_task_record(task_id, conv_id, envelope);
        assert_eq!(
            record.status(),
            expected_status,
            "TaskRecord::status must match envelope status {expected_status:?}"
        );
        let parsed = TaskStatus::parse(expected_status.as_str());
        assert_eq!(
            parsed,
            Some(expected_status),
            "TaskStatus::parse must roundtrip as_str"
        );
        let encoded = serde_json::to_string(&record).expect("serialize TaskRecord");
        let decoded: TaskRecord = serde_json::from_str(&encoded).expect("deserialize TaskRecord");
        assert_eq!(decoded, record, "TaskRecord serde roundtrip mismatch");
    }
}

#[test]
fn task_record_waiting_smallvec_roundtrips_inline_and_spilled() {
    let conv_id = ConversationId::new(1).expect("conv id");
    let task_id = TaskId::new(2).expect("task id");

    let inline_ids: SmallVec<[TaskId; 4]> = (1..=4)
        .map(|n| TaskId::new(n).expect("inline task id"))
        .collect();
    assert!(
        !inline_ids.spilled(),
        "four TaskIds must remain inline in SmallVec<[TaskId; 4]>"
    );

    let inline_record = base_task_record(
        task_id,
        conv_id,
        TaskEnvelopeState::Waiting {
            checkpoint: json!({ "phase": "inline" }),
            on: inline_ids.clone(),
            policy: JoinPolicy::AllSettled,
        },
    );
    let inline_decoded: TaskRecord =
        serde_json::from_str(&serde_json::to_string(&inline_record).expect("serialize inline"))
            .expect("deserialize inline");
    assert_eq!(
        inline_decoded, inline_record,
        "inline Waiting TaskRecord must roundtrip"
    );
    match inline_decoded.envelope {
        TaskEnvelopeState::Waiting { on, .. } => {
            assert!(!on.spilled(), "deserialized 4-item SmallVec stays inline");
            assert_eq!(on, inline_ids, "inline waiting ids mismatch");
        }
        TaskEnvelopeState::Pending { .. }
        | TaskEnvelopeState::Running { .. }
        | TaskEnvelopeState::Sleeping { .. }
        | TaskEnvelopeState::Completing { .. }
        | TaskEnvelopeState::Terminal { .. } => panic!("expected Waiting envelope"),
    }

    let spilled_ids: SmallVec<[TaskId; 4]> = (1..=6)
        .map(|n| TaskId::new(n).expect("spilled task id"))
        .collect();
    assert!(
        spilled_ids.spilled(),
        "six TaskIds must spill in SmallVec<[TaskId; 4]>"
    );

    let spilled_record = base_task_record(
        task_id,
        conv_id,
        TaskEnvelopeState::Waiting {
            checkpoint: json!({ "phase": "spilled" }),
            on: spilled_ids.clone(),
            policy: JoinPolicy::Any,
        },
    );
    let spilled_decoded: TaskRecord =
        serde_json::from_str(&serde_json::to_string(&spilled_record).expect("serialize spilled"))
            .expect("deserialize spilled");
    assert_eq!(
        spilled_decoded, spilled_record,
        "spilled Waiting TaskRecord must roundtrip"
    );
    match spilled_decoded.envelope {
        TaskEnvelopeState::Waiting { on, .. } => {
            assert!(on.spilled(), "deserialized 6-item SmallVec spills");
            assert_eq!(on, spilled_ids, "spilled waiting ids mismatch");
        }
        TaskEnvelopeState::Pending { .. }
        | TaskEnvelopeState::Running { .. }
        | TaskEnvelopeState::Sleeping { .. }
        | TaskEnvelopeState::Completing { .. }
        | TaskEnvelopeState::Terminal { .. } => panic!("expected Waiting envelope"),
    }
}

#[test]
fn task_record_memos_skip_when_empty_and_roundtrip_signal_memos() {
    let conv_id = ConversationId::new(1).expect("conv id");
    let task_id = TaskId::new(2).expect("task id");
    let mut record = base_task_record(
        task_id,
        conv_id,
        TaskEnvelopeState::Pending {
            checkpoint: json!({}),
            wake: None,
        },
    );
    record.abort_reason = Some(AbortReason::Restart);
    record.abandon_on_restart = true;

    let empty_value = serde_json::to_value(&record).expect("serialize empty-memo TaskRecord");
    let empty_obj = empty_value
        .as_object()
        .expect("serialized TaskRecord must be object");
    assert!(
        !empty_obj.contains_key("memos"),
        "empty memos map must be omitted from JSON"
    );
    let decoded_empty: TaskRecord =
        serde_json::from_value(empty_value).expect("deserialize empty-memo TaskRecord");
    assert!(
        decoded_empty.memos.is_empty(),
        "omitted memos field must deserialize as empty"
    );

    assert_eq!(
        record
            .get_signal_memo("approval", "req-1")
            .expect("read missing signal memo"),
        None,
        "absent signal memo must return None"
    );

    let cloned_before_write = record.clone();

    let value_entry = SignalMemoEntry::Value {
        version: 2,
        value: approved_object(true),
        consumed: false,
    };
    record
        .set_signal_memo("approval", "req-1", &value_entry)
        .expect("store value signal memo");
    record
        .set_signal_memo("approval", "req-2", &SignalMemoEntry::Expired)
        .expect("store expired signal memo");

    assert!(
        cloned_before_write.memos.is_empty(),
        "Arc::make_mut must isolate cloned TaskRecord memos"
    );
    assert_eq!(
        record
            .get_signal_memo("approval", "req-1")
            .expect("read stored value memo"),
        Some(value_entry.clone()),
        "value signal memo mismatch"
    );
    assert_eq!(
        record
            .get_signal_memo("approval", "req-2")
            .expect("read stored expired memo"),
        Some(SignalMemoEntry::Expired),
        "expired signal memo mismatch"
    );

    let encoded = serde_json::to_value(&record).expect("serialize populated TaskRecord");
    assert!(
        encoded.get("memos").is_some(),
        "non-empty memos map must be serialized"
    );
    let decoded: TaskRecord =
        serde_json::from_value(encoded).expect("deserialize populated TaskRecord");
    assert_eq!(decoded, record, "populated TaskRecord must roundtrip");
    assert_eq!(
        decoded
            .get_signal_memo("approval", "req-1")
            .expect("read memo after serde roundtrip"),
        Some(value_entry),
        "signal memo must survive TaskRecord serde roundtrip"
    );
    assert_eq!(
        decoded
            .get_signal_memo("approval", "req-2")
            .expect("read expired memo after serde roundtrip"),
        Some(SignalMemoEntry::Expired),
        "expired signal memo must survive TaskRecord serde roundtrip"
    );

    Arc::make_mut(&mut record.memos).insert(
        signal_memo_key("approval", "bad"),
        json!({ "expired": false }),
    );
    assert!(
        matches!(
            record.get_signal_memo("approval", "bad"),
            Err(ContractError::InvalidSignalPayload { .. })
        ),
        "corrupt signal memo payload must return InvalidSignalPayload"
    );
}

#[test]
fn signal_key_deserialize_enforces_constructor_invariants() {
    assert!(
        serde_json::from_str::<SignalKey>(r#"{"signal":"","key":"k"}"#).is_err(),
        "empty signal name must be rejected on deserialize"
    );
    assert!(
        serde_json::from_str::<SignalKey>(r#"{"signal":"a/b","key":"k"}"#).is_err(),
        "slash in signal name must be rejected on deserialize"
    );
    assert!(
        serde_json::from_str::<SignalKey>(r#"{"signal":"ok","key":""}"#).is_err(),
        "empty signal key must be rejected on deserialize"
    );
}

#[test]
fn signal_memo_entry_expired_roundtrips_true_and_rejects_false() {
    let encoded = serde_json::to_string(&SignalMemoEntry::Expired).expect("serialize expired");
    assert_eq!(
        encoded, r#"{"expired":true}"#,
        "expired memo JSON shape mismatch"
    );
    assert_eq!(
        serde_json::from_str::<SignalMemoEntry>(&encoded).expect("deserialize expired"),
        SignalMemoEntry::Expired,
        "expired memo must roundtrip"
    );
    assert!(
        serde_json::from_str::<SignalMemoEntry>(r#"{"expired":false}"#).is_err(),
        "expired:false is not a valid SignalMemoEntry"
    );
}

#[test]
fn id_checked_next_returns_none_at_u64_max() {
    let max = Seq::new(u64::MAX).expect("max seq");
    assert_eq!(
        max.checked_next(),
        None,
        "u64::MAX checked_next must overflow"
    );
    let one = Seq::new(1).expect("seq 1");
    assert_eq!(
        one.checked_next(),
        Seq::new(2),
        "seq 1 checked_next must equal seq 2"
    );
    assert_eq!(one.to_string(), "1", "Seq Display mismatch");
}

#[test]
fn cancel_token_is_send_sync_and_propagates_signal_state() {
    assert_send_sync::<CancelToken>();

    let never = CancelToken::never();
    assert!(!never.is_cancelled(), "never token starts uncancelled");

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut never_fut = never.cancelled();
    assert_eq!(
        never_fut.as_mut().poll(&mut cx),
        Poll::Pending,
        "never token stays Pending"
    );

    let flag = Arc::new(FlagSignal {
        cancelled: AtomicBool::new(false),
    });
    let cloned = Arc::clone(&flag);
    let signal: Arc<dyn CancelSignal> = cloned;
    let token = CancelToken::from_signal(signal);
    assert!(!token.is_cancelled(), "flag token starts uncancelled");

    flag.cancelled.store(true, Ordering::Release);
    assert!(token.is_cancelled(), "flag token observes cancellation");
    let mut ready_fut = token.cancelled();
    assert_eq!(
        ready_fut.as_mut().poll(&mut cx),
        Poll::Ready(()),
        "cancelled token resolves Ready"
    );
}

#[test]
fn selection_filter_serializes_as_array_or_patch_object() {
    let exact = SelectionFilter::exact(vec!["bash".to_owned(), "read".to_owned()]);
    let exact_json = serde_json::to_string(&exact).expect("serialize exact filter");
    assert_eq!(
        exact_json, r#"["bash","read"]"#,
        "exact SelectionFilter wire shape mismatch"
    );
    assert_eq!(
        serde_json::from_str::<SelectionFilter>(&exact_json).expect("deserialize exact"),
        exact,
        "exact SelectionFilter roundtrip mismatch"
    );

    let patch = SelectionFilter::patch(vec!["search".to_owned()], vec!["write".to_owned()]);
    let patch_json = serde_json::to_string(&patch).expect("serialize patch filter");
    assert_eq!(
        patch_json, r#"{"add":["search"],"remove":["write"]}"#,
        "patch SelectionFilter wire shape mismatch"
    );
    assert_eq!(
        serde_json::from_str::<SelectionFilter>(&patch_json).expect("deserialize patch"),
        patch,
        "patch SelectionFilter roundtrip mismatch"
    );
}

#[test]
fn entry_records_drafts_and_context_edit_replace_roundtrip_typed_messages() {
    let entry_id = EntryId::new(10).expect("entry id");
    let target_id = EntryId::new(8).expect("target entry id");
    let conv_id = ConversationId::new(1).expect("conv id");
    let task_id = TaskId::new(2).expect("task id");

    let messages = vec![
        ModelMessage::system_text("system directive"),
        ModelMessage::user_text("user question"),
        ModelMessage::assistant(AssistantMessage {
            api: "messages".to_owned(),
            provider: "anthropic".to_owned(),
            model: "claude".to_owned(),
            content: vec![AssistantContentBlock::text("reply")],
            stop_reason: AssistantStopReason::Stop,
            ..AssistantMessage::default()
        }),
        ModelMessage::tool_result_text("c1", "read", "contents", false),
    ];

    let record = EntryRecord {
        id: entry_id,
        conversation_id: conv_id,
        kind: "custom.note".to_owned(),
        model: Some(messages.clone()),
        data: Some(JsonValue::String("hello".to_owned())),
        head: Some(entry_id),
        edits: vec![
            ContextEdit::Omit { target: target_id },
            ContextEdit::Replace {
                target: entry_id,
                messages: vec![ModelMessage::user_text("compacted summary")],
            },
        ],
        by_task_id: Some(task_id),
    };
    let page = Page {
        items: vec![record],
        next: Some(Cursor(10)),
    };
    let page_json = serde_json::to_string(&page).expect("serialize page");
    assert_eq!(
        serde_json::from_str::<Page<EntryRecord>>(&page_json).expect("deserialize page"),
        page,
        "Page<EntryRecord> with typed ModelMessage must roundtrip"
    );

    let draft = EntryDraft {
        kind: "custom.note".to_owned(),
        model: Some(messages),
        data: None,
        head: Some(EntryHead::SelfEntry),
        edits: vec![ContextEdit::Replace {
            target: target_id,
            messages: vec![ModelMessage::system_text("replaced")],
        }],
        by_task_id: None,
    };
    let draft_json = serde_json::to_string(&draft).expect("serialize draft");
    assert_eq!(
        serde_json::from_str::<EntryDraft>(&draft_json).expect("deserialize draft"),
        draft,
        "EntryDraft with typed ModelMessage and ContextEdit::Replace must roundtrip"
    );
}

#[test]
fn query_notify_and_policy_enums_roundtrip_cleanly() {
    let entry_id = EntryId::new(10).expect("entry id");
    let task_id = TaskId::new(2).expect("task id");

    let query = EntryPageQuery {
        min_entry_id: Some(entry_id),
        max_entry_id: None,
        order: ScanOrder::Descending,
        limit: 25,
        cursor: Some(Cursor(9)),
    };
    let query_json = serde_json::to_string(&query).expect("serialize query");
    assert_eq!(
        serde_json::from_str::<EntryPageQuery>(&query_json).expect("deserialize query"),
        query,
        "EntryPageQuery roundtrip mismatch"
    );

    let notify = SubmissionNotify {
        task_id,
        key: "sub-1".to_owned(),
    };
    assert_eq!(
        serde_json::from_str::<SubmissionNotify>(
            &serde_json::to_string(&notify).expect("serialize notify")
        )
        .expect("deserialize notify"),
        notify,
        "SubmissionNotify roundtrip mismatch"
    );

    for status in [
        SubmissionStatus::Queued,
        SubmissionStatus::Placed,
        SubmissionStatus::Done,
        SubmissionStatus::Unanswered,
    ] {
        assert_eq!(
            SubmissionStatus::parse(status.as_str()),
            Some(status),
            "SubmissionStatus::parse must roundtrip as_str"
        );
    }
    assert_eq!(
        AbortScope::default(),
        AbortScope::ForegroundOnly,
        "AbortScope default mismatch"
    );
    assert_eq!(
        ToolExecutionMode::default(),
        ToolExecutionMode::Parallel,
        "ToolExecutionMode default mismatch"
    );
    assert_eq!(
        WhenBusy::default(),
        WhenBusy::Steer,
        "WhenBusy default mismatch"
    );
    assert_eq!(
        WhenIdle::default(),
        WhenIdle::Start,
        "WhenIdle default mismatch"
    );
    assert_eq!(
        OnAbortPolicy::default(),
        OnAbortPolicy::Withdraw,
        "OnAbortPolicy default mismatch"
    );
}
