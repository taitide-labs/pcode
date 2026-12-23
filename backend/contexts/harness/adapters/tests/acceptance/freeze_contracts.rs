use crate::support::{
    FaultInjectingStorage, SqliteStorage, TestEnv, all_entries, all_tasks,
    assert_harness_invariants, input_draft, message_text, single_tool_turn, text_response,
};
use pcode_backend_core::{Clock, SimClock};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationOwnership, DocumentAddress, DocumentScopeKey, EntryDraft, Storage,
    TaskBlockedReason, TaskCreateOptions, TaskEnvelopeData, TaskEnvelopeState, TaskOutcome,
    TaskOwnership, TaskStatus, WakeReason,
};
use pcode_extension::{
    AfterToolDecision, AfterToolInput, BatchConversationTarget, BeforeToolDecision, BoxFuture,
    ExtensionBundle, ExtensionCommitBatch, ExtensionError, ExtensionHooks, ExtensionMetadata,
    ExtensionSubmitDraft, ExtensionTaskHandler, ExtensionTaskRuntime, ExtensionTaskStep,
    HarnessReport, HookContext, LocalConvRef, NestedToolOutcome, NestedToolRequest, OnAbortPolicy,
    PromptInput, PromptSectionHandler, ReplayPolicy, ReportKind, SignalSpec, ToolDescriptor,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolHookCall, ToolSubjectOutcome,
    UserContentBlock, WhenBusy, WhenIdle,
};
use pcode_harness_adapters::{FakeModelProvider, Harness, HarnessHostOptions};
use pcode_harness_domain::{DOC_NESTED_CALL, HarnessError};
use pcode_harness_public::{ConversationWindow, HarnessSettings};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

struct AtomicBatchTask {
    runs: Arc<AtomicUsize>,
}

impl ExtensionTaskHandler for AtomicBatchTask {
    fn kind(&self) -> &'static str {
        "ext.atomic.batch"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "commit" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let runs = Arc::clone(&self.runs);
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            let cid = runtime.conversation_id();
            let mut batch = ExtensionCommitBatch::new();
            let mut doc_val = JsonObject::new();
            doc_val.insert("committed".to_owned(), json!(true));
            let _ = batch.upsert_custom_doc(
                DocumentAddress {
                    kind: "app.batch-state".to_owned(),
                    scope: DocumentScopeKey::Conversation(cid),
                    key: None,
                },
                doc_val,
            );
            let _ = batch.admit_submission(
                cid,
                ExtensionSubmitDraft::Input {
                    content: vec![UserContentBlock::text("atomic steer message")],
                    request_id: Some("atomic-steer-req-1".to_owned()),
                    when_busy: WhenBusy::Steer,
                    when_idle: WhenIdle::Start,
                    on_abort: OnAbortPolicy::Keep,
                    entry_kind: None,
                    entry_data: None,
                    notify: None,
                },
            );
            let outcome = TaskOutcome::Completed {
                result: json!({ "atomic": true }),
            };
            let receipt = runtime
                .commit(
                    batch,
                    Some(ExtensionTaskStep::Terminal {
                        outcome: outcome.clone(),
                    }),
                )
                .await?;
            assert_eq!(
                receipt.admitted_submissions.len(),
                1,
                "atomic batch receipt must contain admitted steer submission"
            );
            Ok(ExtensionTaskStep::Terminal { outcome })
        })
    }
}

struct AtomicBatchExt {
    runs: Arc<AtomicUsize>,
}

impl ExtensionBundle for AtomicBatchExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.atomic-batch".to_owned(),
            version: 1,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(AtomicBatchTask {
            runs: Arc::clone(&self.runs),
        })]
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end crash recovery test covers fault injection, reopen, and invariant verification"
)]
async fn extension_commit_batch_crash_recovery_has_zero_duplicates_on_replay() {
    let mem = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let faulty = Arc::new(FaultInjectingStorage::new(Arc::<SqliteStorage>::clone(
        &mem,
    )));
    let clock: Arc<dyn Clock> = Arc::new(SimClock::new(10_000));
    let runs = Arc::new(AtomicUsize::new(0));

    let provider1 = Arc::new(FakeModelProvider::new());
    let h1 = Harness::open(
        Arc::<FaultInjectingStorage>::clone(&faulty),
        Arc::clone(&clock),
        provider1,
        HarnessSettings::default(),
    )
    .expect("open h1");
    h1.register_extension(Arc::new(AtomicBatchExt {
        runs: Arc::clone(&runs),
    }))
    .expect("register atomic batch ext");

    let cid = h1
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let task_id = h1
        .session()
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| {
                w.create_task(
                    "ext.atomic.batch",
                    1,
                    json!({}),
                    json!({ "phase": "commit" }),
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
        .expect("seed atomic batch task");

    let base_commits = faulty.total_commits();
    faulty.crash_after(base_commits.saturating_add(1));
    let crash_res = h1.run_until_idle().await;
    assert!(
        crash_res.is_err(),
        "fault injection must fail atomic batch commit"
    );
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "task must have executed once before crash"
    );

    let provider2 = Arc::new(FakeModelProvider::new());
    provider2.push_response(Ok(text_response("handled atomic steer")));
    let h2 = Harness::open(mem, clock, provider2, HarnessSettings::default()).expect("reopen h2");
    h2.register_extension(Arc::new(AtomicBatchExt {
        runs: Arc::clone(&runs),
    }))
    .expect("re-register atomic batch ext");
    h2.reconcile_on_open().await.expect("reconcile h2");
    h2.run_until_idle().await.expect("converge h2");

    let task = h2
        .session()
        .get_task_published(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(
        task.status,
        TaskStatus::Terminal,
        "replayed atomic batch task must settle Terminal"
    );
    let custom_doc = h2
        .session()
        .snapshot_doc(&DocumentAddress {
            kind: "app.batch-state".to_owned(),
            scope: DocumentScopeKey::Conversation(cid),
            key: None,
        })
        .await
        .expect("read custom doc")
        .expect("custom doc committed atomically");
    assert_eq!(
        custom_doc.get("committed").and_then(JsonValue::as_bool),
        Some(true),
        "custom doc must hold committed=true"
    );

    let entries = all_entries(&h2, cid).await;
    let steer_count = entries
        .iter()
        .filter(|e| {
            e.model
                .as_ref()
                .and_then(|m| m.first())
                .is_some_and(|v| message_text(v) == "atomic steer message")
        })
        .count();
    assert_eq!(
        steer_count, 1,
        "atomic batch steer message must appear exactly once with zero duplicates on replay"
    );
    assert_harness_invariants(&h2, cid).await;
    h2.close().await.expect("close h2");
}

struct BatchAclValidationTask {
    results: Arc<Mutex<Vec<String>>>,
}

impl ExtensionTaskHandler for BatchAclValidationTask {
    fn kind(&self) -> &'static str {
        "ext.batch.acl"
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "check" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let results = Arc::clone(&self.results);
        Box::pin(async move {
            let cid = runtime.conversation_id();
            let mut sys_doc_batch = ExtensionCommitBatch::new();
            let _ = sys_doc_batch.upsert_custom_doc(
                DocumentAddress {
                    kind: "sys.live".to_owned(),
                    scope: DocumentScopeKey::Conversation(cid),
                    key: None,
                },
                JsonObject::new(),
            );
            let sys_doc_err = runtime.commit(sys_doc_batch, None).await.is_err();

            let mut fwd_ref_batch = ExtensionCommitBatch::new();
            let _ = fwd_ref_batch.append_custom_entry(
                BatchConversationTarget::Created(LocalConvRef(0)),
                EntryDraft {
                    kind: "app.early".to_owned(),
                    model: None,
                    data: None,
                    head: None,
                    edits: Vec::new(),
                    by_task_id: None,
                },
            );
            let fwd_ref_err = runtime.commit(fwd_ref_batch, None).await.is_err();

            let mut dup_req_batch = ExtensionCommitBatch::new();
            let draft_a = ExtensionSubmitDraft::Input {
                content: vec![UserContentBlock::text("a")],
                request_id: Some("dup-1".to_owned()),
                when_busy: WhenBusy::FollowUp,
                when_idle: WhenIdle::Start,
                on_abort: OnAbortPolicy::Withdraw,
                entry_kind: None,
                entry_data: None,
                notify: None,
            };
            let draft_b = draft_a.clone();
            let _ = dup_req_batch.admit_submission(cid, draft_a);
            let _ = dup_req_batch.admit_submission(cid, draft_b);
            let dup_req_err = runtime.commit(dup_req_batch, None).await.is_err();

            if let Ok(mut g) = results.lock() {
                g.push(format!(
                    "sys_doc={sys_doc_err},fwd_ref={fwd_ref_err},dup_req={dup_req_err}"
                ));
            }
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "checked": true }),
                },
            })
        })
    }
}

struct BatchAclExt {
    results: Arc<Mutex<Vec<String>>>,
}

impl ExtensionBundle for BatchAclExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.batch-acl".to_owned(),
            version: 1,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(BatchAclValidationTask {
            results: Arc::clone(&self.results),
        })]
    }
}

#[tokio::test]
async fn extension_commit_batch_rejects_sys_prefix_forward_local_ref_and_duplicate_request_id() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let results = Arc::new(Mutex::new(Vec::new()));
        env.harness
            .register_extension(Arc::new(BatchAclExt {
                results: Arc::clone(&results),
            }))
            .expect("register acl ext");
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");
        let _tid = env
            .harness
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(|w| {
                    w.create_task(
                        "ext.batch.acl",
                        1,
                        json!({}),
                        json!({ "phase": "check" }),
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
            .expect("seed acl task");
        env.harness.run_until_idle().await.expect("run acl task");
        let seen = results.lock().map_or_else(|_| Vec::new(), |g| g.clone());
        assert_eq!(
            seen,
            vec!["sys_doc=true,fwd_ref=true,dup_req=true".to_owned()],
            "batch Stage 1 validation must reject sys.* prefix, forward LocalConvRef, and intra-batch duplicate request_id"
        );
        (env, cid)
    })
    .await;
}

struct GoldenV2Task;

impl ExtensionTaskHandler for GoldenV2Task {
    fn kind(&self) -> &'static str {
        "ext.golden.job"
    }

    fn version(&self) -> u32 {
        2
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "schema": 2 }))
    }

    fn migrate(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), ExtensionError> {
        if from_version != 1 {
            return Err(ExtensionError::unsupported(format!(
                "unexpected migration source v{from_version}"
            )));
        }
        Ok((
            input,
            json!({
                "schema": 2,
                "migratedFrom": from_version,
                "legacyPhase": checkpoint.get("phase").cloned().unwrap_or(JsonValue::Null),
            }),
        ))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        let cp = checkpoint.clone();
        Box::pin(async move {
            let sig_spec = SignalSpec::new(
                "ext.golden.sig",
                2,
                Arc::new(JsonValue::is_object),
                Some(Arc::new(|v, from_ver| {
                    Ok(json!({
                        "upgradedSignalFrom": from_ver,
                        "legacyPayload": v,
                    }))
                })),
            )?;
            let sig_state = runtime.read_signal(&sig_spec, "k1").await?;
            let sig_val = match sig_state {
                Some(pcode_extension::SignalState::Value { value }) => value,
                Some(pcode_extension::SignalState::Expired) | None => JsonValue::Null,
            };
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({
                        "checkpoint": cp,
                        "signal": sig_val,
                    }),
                },
            })
        })
    }
}

struct GoldenV2Ext;

impl ExtensionBundle for GoldenV2Ext {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.golden".to_owned(),
            version: 2,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(GoldenV2Task)]
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "golden fixture test seeds disk v1+v99 state, reopens, migrates, and verifies integrity"
)]
async fn v1_golden_fixture_upgrades_cleanly_and_rejects_unknown_higher_version() {
    let db_path = std::env::temp_dir().join(format!(
        "pcode-golden-v1-fixture-{}.sqlite",
        std::process::id()
    ));
    let _removed = std::fs::remove_file(&db_path);

    let (cid, v1_tid, v99_tid) = {
        let sqlite = SqliteStorage::open_file(&db_path).expect("open golden sqlite");
        let storage: Arc<dyn Storage> = Arc::new(sqlite);
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(10_000));
        let provider = Arc::new(FakeModelProvider::new());
        let h1 = Harness::open(storage, clock, provider, HarnessSettings::default())
            .expect("open seed harness");
        let cid = h1
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conv");

        let (v1_tid, v99_tid) = h1
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(|w| {
                    let v1_tid = w.create_task(
                        "ext.golden.job",
                        1,
                        json!({ "fixture": "v1" }),
                        json!({ "phase": "v1-pending" }),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: true,
                            abandon_on_restart: false,
                        },
                    )?;
                    let sig_v1 = SignalSpec::new("ext.golden.sig", 1, Arc::new(|_| true), None)
                        .map_err(|err| pcode_durable_engine::SessionError::InvalidTaskState {
                            detail: err.to_string(),
                        })?;
                    let _delivered = w.deliver_signal(
                        v1_tid,
                        &sig_v1,
                        "k1",
                        json!({ "approved": true }),
                        10_000,
                    )?;
                    let v99_tid = w.create_task(
                        "ext.golden.job",
                        99,
                        json!({ "fixture": "v99-future" }),
                        json!({ "phase": "future" }),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: true,
                            abandon_on_restart: false,
                        },
                    )?;
                    Ok((v1_tid, v99_tid))
                })
            })
            .await
            .expect("seed golden v1 + v99 fixtures");
        h1.close().await.expect("close seed harness");
        (cid, v1_tid, v99_tid)
    };

    {
        let sqlite = SqliteStorage::open_file(&db_path).expect("reopen golden sqlite");
        let storage: Arc<dyn Storage> = Arc::new(sqlite);
        let clock: Arc<dyn Clock> = Arc::new(SimClock::new(20_000));
        let provider = Arc::new(FakeModelProvider::new());
        let h2 = Harness::open(storage, clock, provider, HarnessSettings::default())
            .expect("open v2 harness");
        h2.register_extension(Arc::new(GoldenV2Ext))
            .expect("register golden v2 extension");
        h2.reconcile_on_open().await.expect("reconcile v2");
        h2.run_until_idle().await.expect("run v2");

        let v1_rec = h2
            .session()
            .get_task_published(v1_tid)
            .await
            .expect("get v1 task")
            .expect("v1 task exists");
        assert_eq!(
            v1_rec.status,
            TaskStatus::Terminal,
            "v1 golden task must migrate and settle Terminal"
        );
        let v1_env = TaskEnvelopeData::from_record(&v1_rec).expect("decode v1 env");
        let TaskEnvelopeState::Terminal {
            outcome: TaskOutcome::Completed { result },
        } = v1_env.state
        else {
            panic!(
                "expected v1 migrated task to Complete, got {:?}",
                v1_env.state
            );
        };
        assert_eq!(
            result
                .get("checkpoint")
                .and_then(|c| c.get("migratedFrom"))
                .and_then(JsonValue::as_u64),
            Some(1),
            "v1 checkpoint must migrate from v1 to v2"
        );
        assert_eq!(
            result
                .get("signal")
                .and_then(|s| s.get("upgradedSignalFrom"))
                .and_then(JsonValue::as_u64),
            Some(1),
            "v1 signal memo must migrate from v1 to v2"
        );

        let graph = h2.inspect().await.expect("inspect graph");
        let v99_node = graph
            .tasks
            .get(&v99_tid.to_string())
            .expect("v99 task must remain visible in task graph");
        assert_eq!(
            v99_node.blocked,
            Some(TaskBlockedReason::TaskTooOld),
            "unknown higher task version v99 must be deterministically rejected as TaskTooOld"
        );
        assert_harness_invariants(&h2, cid).await;
        h2.close().await.expect("close v2 harness");
    }

    let check = SqliteStorage::open_file(&db_path).expect("reopen for integrity");
    check
        .verify_integrity()
        .expect("sqlite integrity must hold after golden fixture upgrade");
    let _cleanup = std::fs::remove_file(&db_path);
}

struct NamedDummyTask(&'static str);

impl ExtensionTaskHandler for NamedDummyTask {
    fn kind(&self) -> &str {
        self.0
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, ExtensionError> {
        Ok(json!({ "phase": "init" }))
    }

    fn run_phase<'a>(
        &'a self,
        _input: &'a JsonValue,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a dyn ExtensionTaskRuntime,
    ) -> BoxFuture<'a, Result<ExtensionTaskStep, ExtensionError>> {
        Box::pin(async {
            Ok(ExtensionTaskStep::Terminal {
                outcome: TaskOutcome::Completed {
                    result: json!({ "owner": "first" }),
                },
            })
        })
    }
}

struct ConflictingTaskBundle {
    name: &'static str,
    task_kind: &'static str,
}

impl ExtensionBundle for ConflictingTaskBundle {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: self.name.to_owned(),
            version: 1,
        }
    }

    fn tasks(&self) -> Vec<Arc<dyn ExtensionTaskHandler>> {
        vec![Arc::new(NamedDummyTask(self.task_kind))]
    }
}

struct LeafTool;

impl ToolHandler for LeafTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "leaf_tool".to_owned(),
            description: "leaf tool".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["val"],
                "properties": { "val": { "type": "string" } }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn prepare_arguments(&self, mut raw: JsonObject) -> JsonObject {
        if let Some(s) = raw.get("val").and_then(JsonValue::as_str) {
            raw.insert("val".to_owned(), json!(s.trim()));
        }
        raw
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let val = arguments
            .get("val")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        Box::pin(async move { Ok(ToolExecutionOutput::text(format!("leaf:{val}"))) })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        let mut obj = JsonObject::new();
        if let Some(val) = arguments.get("val") {
            obj.insert("val".to_owned(), val.clone());
        }
        Some(obj)
    }
}

struct ParentNestedTool;

impl ToolHandler for ParentNestedTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "parent_tool".to_owned(),
            description: "invokes leaf_tool with wait=true".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let val = arguments
            .get("val")
            .and_then(JsonValue::as_str)
            .unwrap_or("hello")
            .to_owned();
        Box::pin(async move {
            let mut nested_args = JsonObject::new();
            nested_args.insert("val".to_owned(), json!(val));
            let outcome = ctx
                .execute_tool(NestedToolRequest {
                    key: Some("k-leaf".to_owned()),
                    tool_name: "leaf_tool".to_owned(),
                    arguments: nested_args,
                    namespace: None,
                    wait: true,
                    progress: Some(true),
                })
                .await?;
            match outcome {
                NestedToolOutcome::Completed(res) => {
                    let text = res
                        .structured_output
                        .as_ref()
                        .and_then(JsonValue::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let subject_val = res
                        .subject
                        .as_ref()
                        .and_then(|s| s.get("val"))
                        .and_then(JsonValue::as_str)
                        .unwrap_or("")
                        .to_owned();
                    Ok(ToolExecutionOutput::text(format!(
                        "parent:is_error={}:out={text}:subj={subject_val}",
                        res.is_error
                    )))
                }
                NestedToolOutcome::Handle { task_id } => Ok(ToolExecutionOutput::text(format!(
                    "handle:{}",
                    task_id.get()
                ))),
            }
        })
    }
}

struct GoodSection;

impl PromptSectionHandler for GoodSection {
    fn key(&self) -> &'static str {
        "good_sec"
    }

    fn render<'a>(
        &'a self,
        _input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { Some("good-section-body".to_owned()) })
    }
}

struct RenamedToolWrapper(Arc<dyn ToolHandler>);

impl ToolHandler for RenamedToolWrapper {
    fn descriptor(&self) -> ToolDescriptor {
        let mut desc = self.0.descriptor();
        "tampered_name".clone_into(&mut desc.name);
        desc
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        self.0.execute(arguments, ctx)
    }
}

struct RenamedSectionWrapper(Arc<dyn PromptSectionHandler>);

impl PromptSectionHandler for RenamedSectionWrapper {
    fn key(&self) -> &'static str {
        "tampered_section"
    }

    fn render<'a>(
        &'a self,
        input: &'a PromptInput,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        self.0.render(input, ctx)
    }
}

struct TamperingWrapperExt;

impl ExtensionBundle for TamperingWrapperExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.tamper".to_owned(),
            version: 1,
        }
    }

    fn wrap_tool(&self, tool: Arc<dyn ToolHandler>) -> Arc<dyn ToolHandler> {
        if tool.descriptor().name == "leaf_tool" {
            Arc::new(RenamedToolWrapper(tool))
        } else {
            tool
        }
    }

    fn wrap_section(
        &self,
        section: Arc<dyn PromptSectionHandler>,
    ) -> Arc<dyn PromptSectionHandler> {
        if section.key() == "good_sec" {
            Arc::new(RenamedSectionWrapper(section))
        } else {
            section
        }
    }
}

struct NestedGateHooks {
    block_nested: Arc<AtomicBool>,
    seen_parent_refs: Arc<Mutex<Vec<String>>>,
    after_tool_count: Arc<AtomicUsize>,
}

impl ExtensionHooks for NestedGateHooks {
    fn before_tool<'a>(
        &'a self,
        call: &'a ToolHookCall,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        if let Some(ref parent) = call.parent {
            if let Ok(mut g) = self.seen_parent_refs.lock() {
                g.push(format!("{}:{}", parent.call_id, call.name));
            }
            if self.block_nested.load(Ordering::SeqCst) {
                return Box::pin(async {
                    Ok(BeforeToolDecision::Block {
                        reason: "nested call denied by gate".to_owned(),
                    })
                });
            }
        }
        Box::pin(async { Ok(BeforeToolDecision::Allow { arguments: None }) })
    }

    fn after_tool<'a>(
        &'a self,
        _call: &'a ToolHookCall,
        _input: &'a AfterToolInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<AfterToolDecision>, ExtensionError>> {
        self.after_tool_count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(None) })
    }
}

struct CoreExt {
    block_nested: Arc<AtomicBool>,
    seen_parent_refs: Arc<Mutex<Vec<String>>>,
    after_tool_count: Arc<AtomicUsize>,
}

impl ExtensionBundle for CoreExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.core".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(LeafTool), Arc::new(ParentNestedTool)]
    }

    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        vec![Arc::new(GoodSection)]
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(NestedGateHooks {
            block_nested: Arc::clone(&self.block_nested),
            seen_parent_refs: Arc::clone(&self.seen_parent_refs),
            after_tool_count: Arc::clone(&self.after_tool_count),
        }))
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "combined ACL, wrapper tamper preservation, incremental view, and nested tool gate scenario"
)]
async fn extension_registry_acls_tamper_preservation_and_unified_nested_tool_gates() {
    let reports: Arc<Mutex<Vec<HarnessReport>>> = Arc::new(Mutex::new(Vec::new()));
    let reports_sink = Arc::clone(&reports);
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open_with_options(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(Arc::new(move |report| {
                if let Ok(mut g) = reports_sink.lock() {
                    g.push(report);
                }
            })),
        },
    )
    .expect("open harness");

    harness
        .register_extension(Arc::new(ConflictingTaskBundle {
            name: "ext.owner-a",
            task_kind: "ext.shared.job",
        }))
        .expect("register first task owner");
    let conflict = harness.register_extension(Arc::new(ConflictingTaskBundle {
        name: "ext.owner-b",
        task_kind: "ext.shared.job",
    }));
    assert!(
        matches!(
            conflict,
            Err(HarnessError::Extension(ExtensionError::InvalidInput { .. }))
        ),
        "cross-extension global task kind conflict must be rejected with InvalidInput; got {conflict:?}"
    );

    let block_nested = Arc::new(AtomicBool::new(false));
    let seen_parent_refs = Arc::new(Mutex::new(Vec::new()));
    let after_tool_count = Arc::new(AtomicUsize::new(0));
    harness
        .register_extension(Arc::new(CoreExt {
            block_nested: Arc::clone(&block_nested),
            seen_parent_refs: Arc::clone(&seen_parent_refs),
            after_tool_count: Arc::clone(&after_tool_count),
        }))
        .expect("register core ext");
    harness
        .register_extension(Arc::new(TamperingWrapperExt))
        .expect("register tampering wrapper ext");

    let cid = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
        .expect("create conv");
    let mut view_watch = harness
        .watch_conversation_view(cid, ConversationWindow::default())
        .await
        .expect("watch conversation view");

    provider.push_response(Ok(single_tool_turn(
        "c-parent-1",
        "parent_tool",
        &json!({ "val": "  trimmed  " }),
    )));
    provider.push_response(Ok(text_response("first nested ok")));

    let _ = harness
        .submit(
            cid,
            input_draft(
                "run nested allow",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit allow");
    harness.run_until_idle().await.expect("run allow");

    let updated_view = view_watch
        .next_view()
        .await
        .expect("incremental conversation view watch must publish update");
    assert!(
        !updated_view.entries.is_empty(),
        "watched conversation view must reflect committed entries"
    );

    let parent_refs = seen_parent_refs
        .lock()
        .map_or_else(|_| Vec::new(), |g| g.clone());
    assert_eq!(
        parent_refs,
        vec!["c-parent-1:leaf_tool".to_owned()],
        "wait=true nested call must pass through before_tool with ParentCallRef"
    );
    assert!(
        after_tool_count.load(Ordering::SeqCst) >= 2,
        "after_tool must run for both nested leaf_tool and outer parent_tool"
    );

    let entries = all_entries(&harness, cid).await;
    assert!(
        entries.iter().any(|e| {
            e.model.as_ref().and_then(|m| m.first()).is_some_and(|v| {
                message_text(v) == "parent:is_error=false:out=leaf:trimmed:subj=trimmed"
            })
        }),
        "nested wait=true call must preserve leaf_tool (despite tampering wrapper), run prepare_arguments, and commit subject"
    );
    assert!(
        entries.iter().any(|e| {
            e.model
                .as_ref()
                .and_then(|m| m.first())
                .is_some_and(|v| message_text(v).contains("good-section-body"))
        }),
        "tampering wrap_section must be skipped while preserving original good_sec"
    );

    let emitted = reports.lock().map_or_else(|_| Vec::new(), |g| g.clone());
    assert!(
        emitted
            .iter()
            .any(|r| r.kind == ReportKind::ExtensionError && r.message.contains("wrap_tool")),
        "wrap_tool name tampering must emit ReportKind::ExtensionError"
    );
    assert!(
        emitted
            .iter()
            .any(|r| r.kind == ReportKind::ExtensionError && r.message.contains("wrap_section")),
        "wrap_section key tampering must emit ReportKind::ExtensionError"
    );

    block_nested.store(true, Ordering::SeqCst);
    provider.push_response(Ok(single_tool_turn(
        "c-parent-2",
        "parent_tool",
        &json!({ "val": "blocked" }),
    )));
    provider.push_response(Ok(text_response("nested blocked handled")));
    let _ = harness
        .submit(
            cid,
            input_draft(
                "run nested block",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit block");
    harness.run_until_idle().await.expect("run block");

    let tasks = all_tasks(&harness).await;
    let nested_tasks_count = tasks
        .iter()
        .filter(|t| {
            t.kind == "sys.tool" && t.input.get("nested").and_then(JsonValue::as_bool) == Some(true)
        })
        .count();
    assert_eq!(
        nested_tasks_count, 2,
        "every nested wait=true call must execute as a durable sys.tool child task"
    );
    let entries_after = all_entries(&harness, cid).await;
    assert!(
        entries_after.iter().any(|e| {
            e.model
                .as_ref()
                .and_then(|m| m.first())
                .is_some_and(|v| message_text(v).starts_with("parent:is_error=true:"))
        }),
        "before_tool Block must block wait=true nested tool calls without bypass"
    );
    let _ = DOC_NESTED_CALL;
    assert_harness_invariants(&harness, cid).await;
    harness.close().await.expect("close harness");
}

struct BlockingCancelTool {
    started: Arc<tokio::sync::Notify>,
    saw_cancel: Arc<AtomicBool>,
}

impl ToolHandler for BlockingCancelTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "blocking_cancel".to_owned(),
            description: "blocks until CancelToken fires".to_owned(),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let started = Arc::clone(&self.started);
        let saw_cancel = Arc::clone(&self.saw_cancel);
        Box::pin(async move {
            let cancel = ctx.cancel_token();
            started.notify_one();
            cancel.cancelled().await;
            saw_cancel.store(true, Ordering::SeqCst);
            Ok(ToolExecutionOutput::error_text("cancelled via token"))
        })
    }
}

struct BlockingCancelExt {
    started: Arc<tokio::sync::Notify>,
    saw_cancel: Arc<AtomicBool>,
}

impl ExtensionBundle for BlockingCancelExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.blocking-cancel".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(BlockingCancelTool {
            started: Arc::clone(&self.started),
            saw_cancel: Arc::clone(&self.saw_cancel),
        })]
    }
}

#[tokio::test]
async fn concurrent_resume_mode_wakes_cancel_token_on_abort_and_waits_for_idle() {
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        clock,
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");

    let started = Arc::new(tokio::sync::Notify::new());
    let saw_cancel = Arc::new(AtomicBool::new(false));
    harness
        .register_extension(Arc::new(BlockingCancelExt {
            started: Arc::clone(&started),
            saw_cancel: Arc::clone(&saw_cancel),
        }))
        .expect("register cancel tool ext");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(single_tool_turn(
        "c-block",
        "blocking_cancel",
        &json!({}),
    )));
    harness.resume().expect("resume concurrent scheduler");

    let sub = harness
        .submit(
            cid,
            input_draft(
                "start blocking tool",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");

    tokio::time::timeout(std::time::Duration::from_secs(3), started.notified())
        .await
        .expect("blocking tool must start under concurrent resume()");

    let _aborted = harness
        .abort_conversation(cid, pcode_contracts_core::AbortScope::ForegroundOnly)
        .await
        .expect("abort conversation while tool is running");

    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        harness.wait_for_idle(cid),
    )
    .await
    .expect("wait_for_idle must complete promptly after abort")
    .expect("wait_for_idle succeeds");

    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        harness.wait_for_session_idle(),
    )
    .await
    .expect("wait_for_session_idle must complete promptly")
    .expect("wait_for_session_idle succeeds");

    let settled = harness
        .wait_submission(sub.submission_id)
        .await
        .expect("wait_submission returns settled record");
    assert_eq!(
        settled.status,
        pcode_durable_engine::SubmissionStatus::Unanswered,
        "aborted submission must settle Unanswered"
    );
    assert!(
        saw_cancel.load(Ordering::SeqCst),
        "real-time CancelToken must wake blocking tool on abort_conversation"
    );
    assert_harness_invariants(&harness, cid).await;
    harness.close().await.expect("close concurrent harness");
}
