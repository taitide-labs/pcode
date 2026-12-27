use super::{StrictReporter, bind_matrix_case};
use crate::support::{SqliteStorage, input_draft, read_live_state, text_response};
use pcode_backend_core::SimClock;
use pcode_contracts_core::BoxFuture;
use pcode_delta::JsonValue;
use pcode_durable_core::{Storage, SubmissionStatus};
use pcode_harness_adapters::{Harness, HarnessHostOptions, ModelRouter};
use pcode_harness_domain::{DOC_LIVE, DeferredHandle};
use pcode_harness_public::{
    ConversationView, ConversationWindow, HarnessSettings, OnAbortPolicy, WhenBusy,
};
use pcode_model::{
    DeferredPollOutcome, ModelCallOptions, ModelInfo, ModelInputModality, ModelProvider,
    ModelProviderError, ModelRequest, ModelResponse, ModelStreamEvent, ModelStreamSink,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

fn live_generation_text(view: &ConversationView) -> String {
    view.docs
        .get(DOC_LIVE)
        .and_then(|obj| obj.get("generationMessage"))
        .and_then(|msg| msg.get("blocks"))
        .and_then(JsonValue::as_array)
        .and_then(|blocks| blocks.first())
        .and_then(|b| b.get("text"))
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_owned()
}

struct PacedDeferredStreamProvider {
    clock: Arc<SimClock>,
    chunk_count: usize,
    frame_acked: Arc<Notify>,
}

impl ModelProvider for PacedDeferredStreamProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        Some(ModelInfo {
            api: "fake-api".to_owned(),
            provider: "default".to_owned(),
            model_id: model_id.to_owned(),
            context_window: 128_000,
            max_output_tokens: 4_096,
            supports_reasoning: false,
            input_modalities: vec![ModelInputModality::Text],
        })
    }

    fn complete<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async { Ok(text_response("unused")) })
    }

    fn complete_streaming<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
        sink: ModelStreamSink,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let clock = Arc::clone(&self.clock);
        let chunk_count = self.chunk_count;
        let frame_acked = Arc::clone(&self.frame_acked);
        Box::pin(async move {
            let mut full = String::new();
            for i in 0..chunk_count {
                use std::fmt::Write as _;
                let delta = format!("f{i}-");
                write!(full, "{delta}").expect("append expected token");
                if i % 2 == 1 {
                    clock.advance_ms(32);
                    let ack = frame_acked.notified();
                    sink(ModelStreamEvent::TextDelta {
                        content_index: 0,
                        delta,
                    })
                    .await;
                    tokio::time::timeout(Duration::from_secs(5), ack)
                        .await
                        .expect("ConversationViewWatch must observe deferred stream frame");
                } else {
                    sink(ModelStreamEvent::TextDelta {
                        content_index: 0,
                        delta,
                    })
                    .await;
                }
            }
            Ok(text_response(&full))
        })
    }

    fn fetch_deferred<'a>(
        &'a self,
        _handle: &'a DeferredHandle,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<DeferredPollOutcome, ModelProviderError>> {
        Box::pin(async { Err(ModelProviderError::unsupported("no deferred")) })
    }
}

#[tokio::test]
async fn conversation_view_watch_receives_realtime_deferred_stream_frames() {
    bind_matrix_case("HARNESS-L3-CONVERSATION-VIEW-DEFERRED-STREAM");
    let storage: Arc<dyn Storage> =
        Arc::new(SqliteStorage::open_in_memory().expect("open in-memory sqlite"));
    let clock = Arc::new(SimClock::new(2_000));
    let frame_count = 16usize;
    let frame_acked = Arc::new(Notify::new());
    let router = ModelRouter::new();
    let _prev = router
        .register(
            "default",
            Arc::new(PacedDeferredStreamProvider {
                clock: Arc::clone(&clock),
                chunk_count: frame_count,
                frame_acked: Arc::clone(&frame_acked),
            }),
        )
        .expect("register paced streaming provider");
    let reporter = StrictReporter::strict();
    let harness = Harness::open_with_options(
        storage,
        clock,
        router,
        HarnessSettings {
            stream_persist_within_ms: 60_000,
            ..HarnessSettings::default()
        },
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");

    let cid = harness.root().await.expect("root");
    let mut watch = harness
        .watch_conversation_view(cid, ConversationWindow::default())
        .await
        .expect("open view watch");

    let sub = harness
        .submit(
            cid,
            input_draft(
                "stream deferred",
                None,
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await
        .expect("submit");

    let mut observed_non_empty_texts = Vec::new();
    let mut settled = false;
    while !settled {
        tokio::select! {
            view_res = watch.next_view() => {
                match view_res {
                    Ok(view) => {
                        let txt = live_generation_text(&view);
                        if !txt.is_empty() && observed_non_empty_texts.last() != Some(&txt) {
                            observed_non_empty_texts.push(txt);
                            frame_acked.notify_waiters();
                        }
                    }
                    Err(_) => break,
                }
            }
            sub_res = harness.wait_submission(sub.submission_id) => {
                let done = sub_res.expect("wait submission");
                assert_eq!(done.status, SubmissionStatus::Done, "submission must succeed");
                settled = true;
            }
        }
    }
    while let Some(res) = watch.try_next_view() {
        let view = res.expect("drain watch frame ok");
        let txt = live_generation_text(&view);
        if !txt.is_empty() && observed_non_empty_texts.last() != Some(&txt) {
            observed_non_empty_texts.push(txt);
        }
    }
    watch.stop();

    let expected_frames = frame_count / 2;
    assert!(
        observed_non_empty_texts.len() >= expected_frames,
        "ConversationViewWatch must deliver all {expected_frames} progressive Deferred frames (saw {}: {observed_non_empty_texts:?})",
        observed_non_empty_texts.len()
    );
    assert!(
        read_live_state(&harness, cid)
            .await
            .generation_message
            .is_none(),
        "live generation message must clear once settled"
    );
    harness.close().await.expect("close harness");
}
