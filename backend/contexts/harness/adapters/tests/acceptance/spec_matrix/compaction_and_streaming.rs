use super::{
    CountingStorage, ScriptedBehavior, ScriptedProvider, StrictReporter, bind_matrix_case,
    router_with,
};
use crate::support::{SqliteStorage, all_entries, input_draft, text_response};
use pcode_backend_core::SimClock;
use pcode_contracts_core::BoxFuture;
use pcode_durable_core::{
    ConversationOwnership, EntryRecord, Storage, SubmissionStatus, TaskStatus,
};
use pcode_extension::{
    ExtensionBundle, ExtensionMetadata, HookContext, PromptInput, PromptSectionHandler,
};
use pcode_harness_adapters::{Harness, HarnessHostOptions};
use pcode_harness_domain::{ENTRY_COMPACTION, ENTRY_SYSTEM, ModelMessage};
use pcode_harness_public::{
    AgentPatch, CompactionReason, CompactionResult, CompactionSettings, FieldPatch,
    HarnessSettings, OnAbortPolicy, WhenBusy,
};
use pcode_model::{ModelProviderError, ModelRef, ModelStreamEvent};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[tokio::test]
async fn stream_chunks_incur_zero_sql_reads_during_deferred_window() {
    bind_matrix_case("HARNESS-L1-STREAM-ZERO-SQL-READS");
    let sqlite: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let (storage, reads) = CountingStorage::new(sqlite);
    let clock = Arc::new(SimClock::new(1_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            stream_persist_within_ms: 10_000,
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let stream_reads = Arc::new(AtomicUsize::new(usize::MAX));
    let chunks: Vec<ModelStreamEvent> = (0..12)
        .map(|i| ModelStreamEvent::TextDelta {
            delta: format!("tok-{i} "),
        })
        .collect();
    provider.push(ScriptedBehavior::StreamChunks {
        chunks,
        final_response: text_response(
            "tok-0 tok-1 tok-2 tok-3 tok-4 tok-5 tok-6 tok-7 tok-8 tok-9 tok-10 tok-11 ",
        ),
        reads: Arc::clone(&reads),
        delta_reads: Arc::clone(&stream_reads),
    });

    let cid = harness.root().await.expect("root");
    let sub = harness
        .submit(
            cid,
            input_draft(
                "stream now",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");
    let settled = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(sub.submission_id),
    )
    .await
    .expect("wait timeout")
    .expect("wait submission");
    assert_eq!(settled.status, SubmissionStatus::Done);
    assert_eq!(
        stream_reads.load(Ordering::SeqCst),
        0,
        "warm streaming chunks within deferred window must incur zero underlying Storage reads"
    );

    harness.close().await.expect("close");
}

struct DynamicSectionExt {
    version: u32,
    text: String,
}

struct DynamicSection {
    text: String,
}

impl PromptSectionHandler for DynamicSection {
    fn key(&self) -> &'static str {
        "dynamic_rules"
    }

    fn render<'a>(
        &'a self,
        _input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        let t = self.text.clone();
        Box::pin(async move { Some(t) })
    }
}

impl ExtensionBundle for DynamicSectionExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.dyn-section".to_owned(),
            version: self.version,
        }
    }

    fn sections(&self) -> Vec<Arc<dyn PromptSectionHandler>> {
        vec![Arc::new(DynamicSection {
            text: self.text.clone(),
        })]
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Prepare threshold compaction accounts for pending PromptDiff and avoids duplicate sys.system fields"
)]
async fn prepare_accounts_for_pending_prompt_diff_and_omits_duplicate_system_fields() {
    bind_matrix_case("HARNESS-L3-PREPARE-PROMPT-DIFF-THRESHOLD");
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(4_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            compaction: CompactionSettings {
                enabled: true,
                keep_recent_tokens: 5,
                threshold_tokens: Some(400),
                ..CompactionSettings::default()
            },
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    harness
        .register_extension(Arc::new(DynamicSectionExt {
            version: 1,
            text: "tiny".to_owned(),
        }))
        .expect("register small section");

    let cid = harness.root().await.expect("root");
    provider.push_response(Ok(text_response("first short reply")));
    let s1 = harness
        .submit(
            cid,
            input_draft(
                "first short msg",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s1");
    let _d1 = harness
        .wait_submission(s1.submission_id)
        .await
        .expect("wait s1");
    harness.wait_for_idle(cid).await.expect("idle s1");

    provider.push_response(Ok(text_response("second short reply")));
    let s2 = harness
        .submit(
            cid,
            input_draft(
                "second short msg",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s2");
    let _d2 = harness
        .wait_submission(s2.submission_id)
        .await
        .expect("wait s2");
    harness.wait_for_idle(cid).await.expect("idle s2");

    let entries_before = all_entries(&harness, cid).await;
    assert!(
        !entries_before.iter().any(|e| e.kind == ENTRY_COMPACTION),
        "short context alone must not trigger threshold compaction"
    );

    let _woken = harness
        .reload_extension(Arc::new(DynamicSectionExt {
            version: 2,
            text: "S".repeat(4_000),
        }))
        .await
        .expect("reload with huge section");

    provider.push_response(Ok(text_response("compacted summary")));
    provider.push_response(Ok(text_response("reply after diff-triggered compaction")));
    let s3 = harness
        .submit(
            cid,
            input_draft("trigger", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s3");
    let d3 = tokio::time::timeout(
        Duration::from_secs(5),
        harness.wait_submission(s3.submission_id),
    )
    .await
    .expect("wait s3 timeout")
    .expect("wait s3");
    assert_eq!(d3.status, SubmissionStatus::Done);

    let entries = all_entries(&harness, cid).await;
    assert!(
        entries.iter().any(|e| e.kind == ENTRY_COMPACTION),
        "pending PromptDiff tokens must be counted when evaluating threshold compaction"
    );

    let sys_entries: Vec<&EntryRecord> =
        entries.iter().filter(|e| e.kind == ENTRY_SYSTEM).collect();
    assert_ne!(
        sys_entries,
        Vec::<&EntryRecord>::new(),
        "expected at least one sys.system entry"
    );
    for entry in sys_entries {
        assert!(
            entry.data.is_none(),
            "sys.system entry must not store duplicate PromptDiff in entry.data: {:?}",
            entry.data
        );
        for raw in entry.model.as_deref().unwrap_or(&[]) {
            if let Ok(ModelMessage::System(sys)) = ModelMessage::from_json(raw) {
                assert_eq!(
                    sys.content, "",
                    "SystemMessage.content must remain empty when sections carry prompt text"
                );
            }
        }
    }

    harness.close().await.expect("close");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Select locks model and thinking_level across agent mutation and retry, and wraps summary tag"
)]
async fn compaction_locks_select_model_and_thinking_level_and_wraps_summary_tag() {
    bind_matrix_case("HARNESS-L3-COMPACTION-LOCKED-MODEL-SUMMARY");
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(5_000));
    let provider = ScriptedProvider::new(128_000);
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        Arc::<SimClock>::clone(&clock),
        router_with(Arc::clone(&provider)),
        HarnessSettings {
            compaction: CompactionSettings {
                keep_recent_tokens: 10,
                threshold_tokens: None,
                ..CompactionSettings::default()
            },
            retry: pcode_harness_public::RetrySettings {
                max_retries: 2,
                base_delay_ms: 500,
                max_delay_ms: 2_000,
            },
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let model_a = ModelRef::try_new("default", "model-a").expect("model-a");
    let model_b = ModelRef::try_new("default", "model-b").expect("model-b");
    let cid = harness
        .create_conversation(
            ConversationOwnership::Ownerless,
            Some(AgentPatch {
                model: FieldPatch::Set(model_a.clone()),
                thinking_level: FieldPatch::Set("high".to_owned()),
                ..AgentPatch::default()
            }),
        )
        .await
        .expect("create conv");

    provider.push_response(Ok(text_response(&"old-answer ".repeat(30))));
    let _s1 = harness
        .submit(
            cid,
            input_draft(
                &"old-question ".repeat(30),
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit s1");
    harness.run_until_idle().await.expect("run s1");
    provider.push_response(Ok(text_response("short latest")));
    let _s2 = harness
        .submit(
            cid,
            input_draft("latest", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit s2");
    harness.run_until_idle().await.expect("run s2");

    provider.push_response(Err(ModelProviderError::Retryable {
        detail: "temporary 429".to_owned(),
    }));
    provider.push_response(Ok(text_response("concise history summary")));

    let entries_before_compact = all_entries(&harness, cid).await;
    let comp_tid = harness
        .compact(cid, CompactionReason::Manual, None)
        .await
        .expect("start manual compaction");
    harness
        .run_until_idle()
        .await
        .expect("park compaction in retry sleep");
    let rec = harness
        .session()
        .get_task_published(comp_tid)
        .await
        .expect("get comp task")
        .expect("comp task exists");
    assert_eq!(
        rec.status,
        TaskStatus::Sleeping,
        "compaction must park Sleeping after Retryable error (entries={}, reqs={}, state={:?})",
        entries_before_compact.len(),
        provider.recorded_requests().len(),
        rec.state_data
    );

    harness
        .configure_agent(
            cid,
            AgentPatch {
                model: FieldPatch::Set(model_b.clone()),
                thinking_level: FieldPatch::Set("low".to_owned()),
                ..AgentPatch::default()
            },
        )
        .await
        .expect("mutate agent after Select");

    clock.advance_ms(600);
    let outcome = tokio::time::timeout(Duration::from_secs(5), harness.wait_for_task(comp_tid))
        .await
        .expect("compaction timeout")
        .expect("wait compaction");
    let pcode_durable_core::TaskOutcome::Completed { result } = outcome else {
        panic!("expected compaction completed, got {outcome:?}");
    };
    let reqs = provider.recorded_requests();
    let parsed: CompactionResult = serde_json::from_value(result).expect("decode CompactionResult");
    assert!(
        parsed.entry_id.is_some(),
        "expected compaction entry_id, got {parsed:?}, recorded_requests_len={}",
        reqs.len()
    );
    let entry_id = parsed.entry_id.expect("compaction entry_id");
    let last_req = reqs.last().expect("summarize retry request");
    assert_eq!(
        last_req.model, model_a,
        "compaction Summarize must use model locked during Select, not mutated model_b"
    );
    assert_eq!(
        last_req.thinking_level.as_deref(),
        Some("high"),
        "compaction Summarize must use thinking_level locked during Select"
    );

    let comp_entry = harness
        .session()
        .get_entry(entry_id)
        .await
        .expect("get compaction entry")
        .expect("compaction entry exists");
    let msg_json = comp_entry
        .model
        .as_ref()
        .and_then(|m| m.first())
        .expect("compaction message present");
    let Ok(ModelMessage::User(user_msg)) = ModelMessage::from_json(msg_json) else {
        panic!("compaction entry must contain a user message");
    };
    let text = user_msg.text_content();
    assert!(
        text.starts_with("<summary>") && text.ends_with("</summary>"),
        "compaction summary must be wrapped in <summary>...</summary>, got: {text}"
    );

    harness.close().await.expect("close");
}
