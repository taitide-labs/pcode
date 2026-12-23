use pcode_backend_core::SimClock;
use pcode_backend_runtime::{BackendRuntime, SqliteStorage, wire_models};
use pcode_durable_engine::{ConversationId, SubmissionId, SubmissionStatus};
use pcode_harness_adapters::FakeModelProvider;
use pcode_harness_public::{HarnessSettings, SubmitDraft};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelMessage, ModelProvider,
    ModelResponse, ModelRouter, ModelUsage,
};
use std::path::Path;
use std::sync::Arc;

fn ok_reply(text: &str) -> ModelResponse {
    ModelResponse {
        message: AssistantMessage {
            api: "fake-api".to_owned(),
            provider: "default".to_owned(),
            model: "model".to_owned(),
            content: vec![AssistantContentBlock::text(text)],
            usage: ModelUsage {
                input_tokens: 8,
                output_tokens: 4,
                total_tokens: 12,
                ..ModelUsage::default()
            },
            stop_reason: AssistantStopReason::Stop,
            thinking_level: None,
            deferred: None,
            error_message: None,
            duration_ms: None,
        },
    }
}

#[expect(
    clippy::expect_used,
    reason = "integration test helper fails loudly on unexpected sqlite runtime errors"
)]
async fn write_and_close_disk_session(db_path: &Path) -> (ConversationId, SubmissionId) {
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    provider.push_response(Ok(ok_reply("persisted across close")));
    let router = ModelRouter::new();
    let runtime = BackendRuntime::open_sqlite(db_path, clock, router, HarnessSettings::default())
        .expect("open disk sqlite runtime");
    let dyn_provider: Arc<dyn ModelProvider> = provider;
    wire_models(runtime.harness(), [("default".to_owned(), dyn_provider)]).expect("wire provider");
    runtime
        .harness()
        .reconcile_on_open()
        .await
        .expect("reconcile on open");

    let cid = runtime.harness().root().await.expect("create root");
    let outcome = runtime
        .harness()
        .submit(cid, SubmitDraft::input_text("hello disk"))
        .await
        .expect("submit input");
    let settled = runtime
        .harness()
        .wait_submission(outcome.submission_id)
        .await
        .expect("wait submission");
    assert_eq!(
        settled.status,
        SubmissionStatus::Done,
        "submission must settle Done before close"
    );
    runtime.close().await.expect("close runtime cleanly");
    (cid, outcome.submission_id)
}

#[tokio::test]
async fn sqlite_disk_open_close_reopen_preserves_state_and_enforces_read_only() {
    let db_path = std::env::temp_dir().join(format!(
        "pcode-backend-runtime-lifecycle-{}.sqlite",
        std::process::id()
    ));
    let _removed = std::fs::remove_file(&db_path);

    let (cid, sub_id) = write_and_close_disk_session(&db_path).await;

    let clock = Arc::new(SimClock::new(20_000));
    let provider = Arc::new(FakeModelProvider::new());
    let ro_runtime = BackendRuntime::open_sqlite(
        &db_path,
        clock,
        provider,
        HarnessSettings {
            read_only: true,
            ..HarnessSettings::default()
        },
    )
    .expect("reopen read-only disk sqlite runtime");
    ro_runtime
        .harness()
        .reconcile_on_open()
        .await
        .expect("read-only reconcile is no-op");
    let wake = ro_runtime
        .harness()
        .wake()
        .await
        .expect("read-only wake succeeds");
    assert!(!wake.active, "read-only wake must not report active");
    assert!(
        ro_runtime.harness().resume().is_err(),
        "read-only resume must fail"
    );

    let sub = ro_runtime
        .harness()
        .session()
        .get_submission(sub_id)
        .await
        .expect("read persisted submission")
        .expect("submission must exist after reopen");
    assert_eq!(
        sub.status,
        SubmissionStatus::Done,
        "persisted submission status must survive reopen"
    );
    let ctx = ro_runtime
        .harness()
        .context(cid, None)
        .await
        .expect("derive persisted context");
    assert!(
        ctx.messages.iter().any(|m| {
            ModelMessage::from_json(m).is_ok_and(|typed| match typed {
                ModelMessage::Assistant(a) => a.text_content() == "persisted across close",
                ModelMessage::System(_)
                | ModelMessage::User(_)
                | ModelMessage::ToolResult(_)
                | _ => false,
            })
        }),
        "assistant reply must survive disk close and reopen"
    );
    ro_runtime.close().await.expect("close read-only runtime");

    let check_storage = SqliteStorage::open_file(&db_path).expect("reopen sqlite for integrity");
    check_storage
        .verify_integrity()
        .expect("sqlite integrity check must pass after close and reopen");
    let _cleanup = std::fs::remove_file(&db_path);
}
