use pcode_contracts_core::{
    AbortScope, BoxFuture, CancelSignal, CancelToken, ContextEdit, ContractError, ConversationId,
    Cursor, EntryDraft, EntryHead, EntryId, EntryPageQuery, EntryRecord, OnAbortPolicy, Page,
    ScanOrder, SelectionFilter, SignalKey, SignalSpec, SubmissionNotify, SubmissionStatus,
    TaskBlockedReason, TaskId, TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus,
    ToolExecutionMode, WhenBusy, WhenIdle, signal_memo_key,
};
use pcode_delta::{JsonObject, JsonValue};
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

#[test]
fn signal_memo_key_uses_neutral_sys_signal_namespace() {
    assert_eq!(
        signal_memo_key("approval", "req-42"),
        "sys.signal.approval/req-42"
    );
}

#[test]
fn signal_key_rejects_empty_or_slash_in_name_and_empty_key() {
    assert!(matches!(
        SignalKey::new("", "k"),
        Err(ContractError::InvalidSignalSpec { .. })
    ));
    assert!(matches!(
        SignalKey::new("a/b", "k"),
        Err(ContractError::InvalidSignalSpec { .. })
    ));
    assert!(matches!(
        SignalKey::new("approval", ""),
        Err(ContractError::InvalidSignalSpec { .. })
    ));
}

#[test]
fn signal_spec_validates_version_and_migrates_same_and_older_payloads() {
    assert!(matches!(
        SignalSpec::new("approval", 0, Arc::new(|_| true), None),
        Err(ContractError::InvalidSignalSpec { .. })
    ));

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

    assert_eq!(spec.name(), "approval");
    assert_eq!(spec.version(), 2);
    assert_eq!(
        spec.key("req-1").expect("valid key"),
        SignalKey::new("approval", "req-1").expect("valid signal key")
    );

    let same_version = spec
        .migrate_value(approved_object(false), 2)
        .expect("current version passes validation without invoking migrator");
    assert_eq!(same_version, approved_object(false));

    let upgraded = spec
        .migrate_value(JsonValue::Bool(true), 1)
        .expect("v1 payload migrates to v2");
    assert_eq!(upgraded, approved_object(true));

    assert!(matches!(
        spec.migrate_value(approved_object(true), 3),
        Err(ContractError::InvalidSignalPayload { .. })
    ));
    assert!(matches!(
        spec.migrate_value(JsonValue::Object(JsonObject::new()), 2),
        Err(ContractError::InvalidSignalPayload { .. })
    ));
}

#[test]
fn task_outcome_and_blocked_reason_expose_stable_predicates_and_codes() {
    assert!(
        TaskOutcome::Completed {
            result: JsonValue::Null
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Failed {
            error: TaskOutcomeError {
                message: "err".to_owned(),
                detail: None,
            },
            result: None,
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Aborted {
            reason: None,
            result: None,
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Orphaned {
            reason: "missing_task".to_owned(),
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Faulted {
            error: TaskOutcomeError {
                message: "boom".to_owned(),
                detail: None,
            },
        }
        .is_completed()
    );

    assert_eq!(TaskBlockedReason::MissingTask.as_str(), "missing_task");
    assert_eq!(TaskBlockedReason::TaskTooOld.as_str(), "task_too_old");
    assert_eq!(
        TaskBlockedReason::MigrationFailed.as_str(),
        "migration_failed"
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
    let encoded = serde_json::to_string(&pcode_contracts_core::SignalMemoEntry::Expired)
        .expect("serialize expired");
    assert_eq!(encoded, r#"{"expired":true}"#);
    assert_eq!(
        serde_json::from_str::<pcode_contracts_core::SignalMemoEntry>(&encoded)
            .expect("deserialize expired"),
        pcode_contracts_core::SignalMemoEntry::Expired
    );
    assert!(
        serde_json::from_str::<pcode_contracts_core::SignalMemoEntry>(r#"{"expired":false}"#)
            .is_err(),
        "expired:false is not a valid SignalMemoEntry"
    );
}

#[test]
fn id_checked_next_returns_none_at_u64_max() {
    let max = pcode_contracts_core::Seq::new(u64::MAX).expect("max seq");
    assert_eq!(max.checked_next(), None);
    let one = pcode_contracts_core::Seq::new(1).expect("seq 1");
    assert_eq!(one.checked_next(), pcode_contracts_core::Seq::new(2));
    assert_eq!(one.to_string(), "1");
}

#[test]
fn cancel_token_is_send_sync_and_propagates_signal_state() {
    assert_send_sync::<CancelToken>();

    let never = CancelToken::never();
    assert!(!never.is_cancelled());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut never_fut = never.cancelled();
    assert_eq!(never_fut.as_mut().poll(&mut cx), Poll::Pending);

    let flag = Arc::new(FlagSignal {
        cancelled: AtomicBool::new(false),
    });
    let cloned = Arc::clone(&flag);
    let signal: Arc<dyn CancelSignal> = cloned;
    let token = CancelToken::from_signal(signal);
    assert!(!token.is_cancelled());

    flag.cancelled.store(true, Ordering::Release);
    assert!(token.is_cancelled());
    let mut ready_fut = token.cancelled();
    assert_eq!(ready_fut.as_mut().poll(&mut cx), Poll::Ready(()));
}

#[test]
fn selection_filter_serializes_as_array_or_patch_object() {
    let exact = SelectionFilter::exact(vec!["bash".to_owned(), "read".to_owned()]);
    let exact_json = serde_json::to_string(&exact).expect("serialize exact filter");
    assert_eq!(exact_json, r#"["bash","read"]"#);
    assert_eq!(
        serde_json::from_str::<SelectionFilter>(&exact_json).expect("deserialize exact"),
        exact
    );

    let patch = SelectionFilter::patch(vec!["search".to_owned()], vec!["write".to_owned()]);
    let patch_json = serde_json::to_string(&patch).expect("serialize patch filter");
    assert_eq!(patch_json, r#"{"add":["search"],"remove":["write"]}"#);
    assert_eq!(
        serde_json::from_str::<SelectionFilter>(&patch_json).expect("deserialize patch"),
        patch
    );
}

#[test]
fn sunk_record_and_policy_dtos_roundtrip_cleanly() {
    let entry_id = EntryId::new(10).expect("entry id");
    let conv_id = ConversationId::new(1).expect("conv id");
    let task_id = TaskId::new(2).expect("task id");

    let record = EntryRecord {
        id: entry_id,
        conversation_id: conv_id,
        kind: "custom.note".to_owned(),
        model: None,
        data: Some(JsonValue::String("hello".to_owned())),
        head: Some(entry_id),
        edits: vec![ContextEdit::Omit { target: entry_id }],
        by_task_id: Some(task_id),
    };
    let page = Page {
        items: vec![record],
        next: Some(Cursor(10)),
    };
    let page_json = serde_json::to_string(&page).expect("serialize page");
    assert_eq!(
        serde_json::from_str::<Page<EntryRecord>>(&page_json).expect("deserialize page"),
        page
    );

    let draft = EntryDraft {
        kind: "custom.note".to_owned(),
        model: None,
        data: None,
        head: Some(EntryHead::SelfEntry),
        edits: Vec::new(),
        by_task_id: None,
    };
    let draft_json = serde_json::to_string(&draft).expect("serialize draft");
    assert_eq!(
        serde_json::from_str::<EntryDraft>(&draft_json).expect("deserialize draft"),
        draft
    );

    let task = TaskRecord {
        id: task_id,
        conversation_id: conv_id,
        kind: "ext.job".to_owned(),
        version: 1,
        input: JsonValue::Null,
        status: TaskStatus::Pending,
        state_data: JsonValue::Null,
        owner_task_id: None,
        background: false,
        abort_requested: false,
        restarts: 0,
        started_at: None,
        ended_at: None,
    };
    let task_json = serde_json::to_string(&task).expect("serialize task");
    assert_eq!(
        serde_json::from_str::<TaskRecord>(&task_json).expect("deserialize task"),
        task
    );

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
        query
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
        notify
    );

    assert_eq!(SubmissionStatus::Queued, SubmissionStatus::Queued);
    assert_eq!(AbortScope::default(), AbortScope::ForegroundOnly);
    assert_eq!(ToolExecutionMode::default(), ToolExecutionMode::Parallel);
    assert_eq!(WhenBusy::default(), WhenBusy::Steer);
    assert_eq!(WhenIdle::default(), WhenIdle::Start);
    assert_eq!(OnAbortPolicy::default(), OnAbortPolicy::Withdraw);
}
