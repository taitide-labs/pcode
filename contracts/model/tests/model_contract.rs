use pcode_contracts_core::{BoxFuture, CancelToken};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, CacheRetention, DeferredHandle,
    ModelCallOptions, ModelCost, ModelInfo, ModelInputModality, ModelMessage, ModelProvider,
    ModelProviderError, ModelRef, ModelRequest, ModelResponse, ModelRouter, ModelStreamEvent,
    ModelToolDeclaration, ModelUsage, PicoUsd, SystemMessage, ThinkingBlock, ToolCallBlock,
    ToolResultContentBlock, ToolResultMessage, UserContentBlock,
};
use serde_json::json;
use std::sync::{Arc, Mutex};

fn assert_send_sync<T: Send + Sync>() {}

struct StubProvider {
    info: ModelInfo,
    tag: String,
    captured_payload: Arc<Mutex<Option<JsonValue>>>,
}

impl ModelProvider for StubProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        if model_id == self.info.model_id {
            Some(self.info.clone())
        } else {
            None
        }
    }

    fn complete<'a>(
        &'a self,
        request: &'a ModelRequest,
        options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            if options.cancel.is_cancelled() {
                return Err(ModelProviderError::Cancelled);
            }
            let wire = json!({
                "model": request.model.model_id(),
                "tag": self.tag,
            });
            let final_payload = match options.on_payload {
                Some(ref transform) => transform(&self.info, wire).await?,
                None => wire,
            };
            if let Ok(mut guard) = self.captured_payload.lock() {
                *guard = Some(final_payload);
            }
            Ok(ModelResponse {
                message: AssistantMessage {
                    api: self.info.api.clone(),
                    provider: self.info.provider.clone(),
                    model: self.info.model_id.clone(),
                    content: vec![
                        AssistantContentBlock::thinking("reasoning step"),
                        AssistantContentBlock::text(format!("reply-from-{}", self.tag)),
                    ],
                    usage: ModelUsage {
                        input_tokens: 100,
                        output_tokens: 25,
                        cache_read_tokens: 40,
                        cache_write_tokens: 10,
                        cache_write_1h_tokens: Some(5),
                        reasoning_tokens: Some(12),
                        total_tokens: 175,
                        cost: ModelCost {
                            input: PicoUsd::from_pico(1_000_000_000),
                            output: PicoUsd::from_pico(2_000_000_000),
                            cache_read: PicoUsd::from_pico(100_000_000),
                            cache_write: PicoUsd::from_pico(200_000_000),
                            total: PicoUsd::from_pico(3_300_000_000),
                            total_from_provider: true,
                        },
                    },
                    stop_reason: AssistantStopReason::Stop,
                    thinking_level: Some("medium".to_owned()),
                    deferred: None,
                    error_message: None,
                    duration_ms: Some(42),
                },
            })
        })
    }
}

#[test]
fn model_messages_roundtrip_all_four_block_types_and_preserve_order() {
    let sys = ModelMessage::System(SystemMessage {
        content: "base prompt".to_owned(),
        sections: vec![
            ("zeta".to_owned(), Some("first".to_owned())),
            ("alpha".to_owned(), Some("second".to_owned())),
            ("removed".to_owned(), None),
        ],
        tools_added: vec![ModelToolDeclaration {
            name: "read".to_owned(),
            description: "Read a file".to_owned(),
            parameters_schema: json!({ "type": "object" }),
        }],
        tools_removed: vec!["legacy".to_owned()],
    });
    let sys_json = sys.to_json().expect("serialize system message");
    assert_eq!(
        ModelMessage::from_json(&sys_json).expect("deserialize system message"),
        sys
    );

    let user = ModelMessage::user(vec![
        UserContentBlock::text("inspect image"),
        UserContentBlock::image("aGVsbG8=", "image/png"),
    ]);
    let user_json = user.to_json().expect("serialize user message");
    assert_eq!(
        ModelMessage::from_json(&user_json).expect("deserialize user message"),
        user
    );

    let mut args = JsonObject::new();
    args.insert("path".to_owned(), JsonValue::String("README.md".to_owned()));
    let assistant = ModelMessage::assistant(AssistantMessage {
        api: "anthropic-messages".to_owned(),
        provider: "anthropic".to_owned(),
        model: "claude-sonnet".to_owned(),
        content: vec![
            AssistantContentBlock::Thinking(ThinkingBlock {
                thinking: "plan".to_owned(),
                thinking_signature: Some("sig-1".to_owned()),
                redacted: false,
            }),
            AssistantContentBlock::text("calling read"),
            AssistantContentBlock::tool_call("call-1", "read", args),
        ],
        usage: ModelUsage::default(),
        stop_reason: AssistantStopReason::ToolUse,
        thinking_level: Some("high".to_owned()),
        deferred: Some(DeferredHandle {
            provider: "anthropic".to_owned(),
            model_id: "claude-sonnet".to_owned(),
            api: "anthropic-messages".to_owned(),
            id: "batch-1".to_owned(),
            expires_at: Some(9_999),
            poll_after_ms: Some(1_000),
            data: None,
        }),
        error_message: None,
        duration_ms: Some(120),
    });
    let assistant_json = assistant.to_json().expect("serialize assistant");
    assert_eq!(
        ModelMessage::from_json(&assistant_json).expect("deserialize assistant"),
        assistant
    );

    let tool_res = ModelMessage::ToolResult(ToolResultMessage {
        tool_call_id: "call-1".to_owned(),
        tool_name: "read".to_owned(),
        content: vec![
            ToolResultContentBlock::text("file contents"),
            ToolResultContentBlock::image("imgdata", "image/jpeg"),
        ],
        details: Some(json!({ "bytes": 13 })),
        usage: None,
        is_error: false,
        duration_ms: Some(5),
    });
    let tool_json = tool_res.to_json().expect("serialize tool result");
    assert_eq!(
        ModelMessage::from_json(&tool_json).expect("deserialize tool result"),
        tool_res
    );
}

#[test]
fn assistant_message_excludes_missing_model_identity_or_failed_stop_reason() {
    let missing_model = AssistantMessage {
        model: String::new(),
        stop_reason: AssistantStopReason::Stop,
        ..AssistantMessage::default()
    };
    assert!(
        missing_model.is_excluded_from_context(),
        "empty model identity must be excluded from context"
    );

    let aborted = AssistantMessage {
        model: "claude-sonnet".to_owned(),
        stop_reason: AssistantStopReason::Aborted,
        ..AssistantMessage::default()
    };
    assert!(
        aborted.is_excluded_from_context(),
        "Aborted stop reason must be excluded from context"
    );

    let error_msg = AssistantMessage {
        model: "claude-sonnet".to_owned(),
        stop_reason: AssistantStopReason::Error,
        ..AssistantMessage::default()
    };
    assert!(
        error_msg.is_excluded_from_context(),
        "Error stop reason must be excluded from context"
    );

    let deferred = AssistantMessage {
        model: "claude-sonnet".to_owned(),
        stop_reason: AssistantStopReason::Deferred,
        ..AssistantMessage::default()
    };
    assert!(
        deferred.is_excluded_from_context(),
        "Deferred stop reason must be excluded from context"
    );

    let valid = AssistantMessage {
        model: "claude-sonnet".to_owned(),
        stop_reason: AssistantStopReason::Stop,
        ..AssistantMessage::default()
    };
    assert!(
        !valid.is_excluded_from_context(),
        "valid model with Stop reason must stay in context"
    );
}

#[test]
fn model_ref_parse_and_usage_accumulation_work() {
    let parsed = ModelRef::parse("anthropic/claude-sonnet").expect("valid ref");
    assert_eq!(parsed.provider(), "anthropic");
    assert_eq!(parsed.model_id(), "claude-sonnet");
    assert_eq!(parsed.to_string(), "anthropic/claude-sonnet");
    assert_eq!(ModelRef::parse("no-slash"), None);
    assert_eq!(ModelRef::parse("/missing-provider"), None);
    assert_eq!(ModelRef::parse("missing-model/"), None);

    let mut total = ModelUsage::default();
    total += ModelUsage {
        input_tokens: 10,
        output_tokens: 20,
        cache_read_tokens: 3,
        cache_write_tokens: 4,
        cache_write_1h_tokens: Some(2),
        reasoning_tokens: Some(7),
        total_tokens: 37,
        cost: ModelCost {
            input: PicoUsd::from_pico(1_000_000_000_000),
            output: PicoUsd::from_pico(2_000_000_000_000),
            cache_read: PicoUsd::from_pico(100_000_000_000),
            cache_write: PicoUsd::from_pico(200_000_000_000),
            total: PicoUsd::from_pico(3_300_000_000_000),
            total_from_provider: true,
        },
    };
    assert!(
        total.cost.total_from_provider,
        "default zero accumulator must inherit total_from_provider from first provider cost"
    );
    total += ModelUsage {
        input_tokens: 5,
        output_tokens: 6,
        cache_read_tokens: 1,
        cache_write_tokens: 2,
        cache_write_1h_tokens: None,
        reasoning_tokens: Some(3),
        total_tokens: 14,
        cost: ModelCost::default(),
    };
    assert_eq!(total.input_tokens, 15, "input_tokens sum");
    assert_eq!(total.output_tokens, 26, "output_tokens sum");
    assert_eq!(total.cache_write_1h_tokens, Some(2), "1h cache sum");
    assert_eq!(total.reasoning_tokens, Some(10), "reasoning sum");
    assert_eq!(total.total_tokens, 51, "total_tokens sum");
    assert!(
        total.cost.total_from_provider,
        "adding default zero cost must preserve total_from_provider"
    );

    total += ModelUsage {
        cost: ModelCost {
            input: PicoUsd::from_pico(200_000_000_000),
            output: PicoUsd::from_pico(300_000_000_000),
            cache_read: PicoUsd::ZERO,
            cache_write: PicoUsd::ZERO,
            total: PicoUsd::from_pico(500_000_000_000),
            total_from_provider: true,
        },
        ..ModelUsage::default()
    };
    assert!(
        total.cost.total_from_provider,
        "summing two provider costs must keep total_from_provider true"
    );

    total += ModelUsage {
        cost: ModelCost {
            input: PicoUsd::from_pico(100_000_000_000),
            output: PicoUsd::from_pico(100_000_000_000),
            cache_read: PicoUsd::ZERO,
            cache_write: PicoUsd::ZERO,
            total: PicoUsd::from_pico(200_000_000_000),
            total_from_provider: false,
        },
        ..ModelUsage::default()
    };
    assert!(
        !total.cost.total_from_provider,
        "mixing non-zero computed cost must clear total_from_provider"
    );

    let mut zero_plus_zero = ModelCost::default();
    zero_plus_zero += ModelCost::default();
    assert!(
        !zero_plus_zero.total_from_provider,
        "zero plus zero remains false"
    );

    let mut computed = ModelCost {
        total: PicoUsd::from_pico(1_000_000_000_000),
        total_from_provider: false,
        ..ModelCost::default()
    };
    computed += ModelCost {
        total: PicoUsd::from_pico(2_000_000_000_000),
        total_from_provider: true,
        ..ModelCost::default()
    };
    assert!(
        !computed.total_from_provider,
        "computed cost plus provider cost remains false"
    );
}

fn stub_model_info() -> ModelInfo {
    ModelInfo {
        api: "anthropic-messages".to_owned(),
        provider: "anthropic".to_owned(),
        model_id: "claude".to_owned(),
        context_window: 200_000,
        max_output_tokens: 8_192,
        supports_reasoning: true,
        input_modalities: vec![ModelInputModality::Text, ModelInputModality::Image],
    }
}

fn recording_sink(events: &Arc<Mutex<Vec<ModelStreamEvent>>>) -> pcode_model::ModelStreamSink {
    let sink_events = Arc::clone(events);
    Arc::new(move |ev| {
        let sink_events = Arc::clone(&sink_events);
        Box::pin(async move {
            if let Ok(mut guard) = sink_events.lock() {
                guard.push(ev);
            }
        })
    })
}

fn stub_provider(
    info: ModelInfo,
    tag: &str,
    captured: &Arc<Mutex<Option<JsonValue>>>,
) -> Arc<StubProvider> {
    Arc::new(StubProvider {
        info,
        tag: tag.to_owned(),
        captured_payload: Arc::clone(captured),
    })
}

#[tokio::test]
async fn model_router_supports_dynamic_register_override_streaming_and_on_payload() {
    assert_send_sync::<ModelRouter>();

    let router = ModelRouter::new();
    let info = stub_model_info();
    let model_ref = info.model_ref().expect("valid model_ref");
    let captured = Arc::new(Mutex::new(None));

    let prev = router
        .register("anthropic", stub_provider(info.clone(), "v1", &captured))
        .expect("register v1");
    assert!(prev.is_none(), "initial register must return None");
    assert_eq!(
        router.model_info(&model_ref).expect("model_info"),
        Some(info.clone()),
        "registered model_info mismatch"
    );
    let replaced = router
        .register("anthropic", stub_provider(info, "v2", &captured))
        .expect("override with v2");
    assert!(
        replaced.is_some(),
        "override register must return previous provider"
    );

    let mut req = ModelRequest::new(model_ref.clone(), vec![ModelMessage::user_text("hi")]);
    req.cache_retention = Some(CacheRetention::Short);
    let opts = ModelCallOptions {
        cancel: CancelToken::never(),
        on_payload: Some(Arc::new(|model_info, mut payload| {
            let api = model_info.api.clone();
            Box::pin(async move {
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert("injectedApi".to_owned(), JsonValue::String(api));
                }
                Ok(payload)
            })
        })),
    };

    let events = Arc::new(Mutex::new(Vec::new()));
    let response = router
        .complete_streaming(&req, &opts, recording_sink(&events))
        .await
        .expect("streaming completion succeeds");

    assert_eq!(
        response.message.text_content(),
        "reply-from-v2",
        "override provider must handle request"
    );
    let observed_payload = captured
        .lock()
        .expect("lock captured payload")
        .clone()
        .expect("payload captured");
    assert_eq!(
        observed_payload
            .get("injectedApi")
            .and_then(JsonValue::as_str),
        Some("anthropic-messages"),
        "on_payload transform must mutate wire payload"
    );
    assert_eq!(
        events.lock().expect("lock events").clone(),
        vec![
            ModelStreamEvent::ThinkingDelta {
                content_index: 0,
                delta: "reasoning step".to_owned()
            },
            ModelStreamEvent::ThinkingEnd { content_index: 0 },
            ModelStreamEvent::TextDelta {
                content_index: 1,
                delta: "reply-from-v2".to_owned()
            },
            ModelStreamEvent::TextEnd { content_index: 1 },
        ],
        "default complete_streaming must emit indexed delta and end events"
    );
    assert!(
        router
            .unregister("anthropic")
            .expect("unregister")
            .is_some(),
        "unregister must return removed provider"
    );
    assert!(
        matches!(
            router.resolve(&model_ref),
            Err(ModelProviderError::ProviderNotFound { .. })
        ),
        "unregistered provider must fail resolve"
    );
}

struct EmptyTextProvider(ModelInfo);

impl ModelProvider for EmptyTextProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        (model_id == self.0.model_id).then(|| self.0.clone())
    }

    fn complete<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        Box::pin(async move {
            Ok(ModelResponse {
                message: AssistantMessage {
                    model: self.0.model_id.clone(),
                    content: vec![AssistantContentBlock::text("")],
                    stop_reason: AssistantStopReason::Stop,
                    ..AssistantMessage::default()
                },
            })
        })
    }
}

#[test]
fn assistant_stop_reasons_parse_and_roundtrip_exactly() {
    let reasons = [
        ("pending", AssistantStopReason::Pending),
        ("stop", AssistantStopReason::Stop),
        ("toolUse", AssistantStopReason::ToolUse),
        ("length", AssistantStopReason::Length),
        ("aborted", AssistantStopReason::Aborted),
        ("error", AssistantStopReason::Error),
        ("deferred", AssistantStopReason::Deferred),
    ];
    for (raw, variant) in reasons {
        assert_eq!(AssistantStopReason::parse(raw), Some(variant));
        assert_eq!(variant.as_str(), raw);
    }
    assert_eq!(AssistantStopReason::parse("unknown"), None);
}

#[test]
fn message_block_and_predicate_helpers_are_exact() {
    assert_eq!(UserContentBlock::text("hello").as_text(), Some("hello"));
    assert_eq!(UserContentBlock::image("aa", "image/png").as_text(), None);
    assert_eq!(
        pcode_model::UserMessage::text("user body").text_content(),
        "user body"
    );

    let mut args = JsonObject::new();
    args.insert("x".to_owned(), json!(1));
    let call_block = AssistantContentBlock::tool_call("c1", "tool_a", args);
    assert_eq!(call_block.as_tool_call().map(|c| c.id.as_str()), Some("c1"));
    assert!(AssistantContentBlock::text("t").as_tool_call().is_none());

    let amsg_with_call = AssistantMessage {
        model: "m".to_owned(),
        content: vec![AssistantContentBlock::text("hi"), call_block],
        stop_reason: AssistantStopReason::ToolUse,
        ..AssistantMessage::default()
    };
    assert!(amsg_with_call.has_tool_calls());
    assert_eq!(amsg_with_call.tool_calls().count(), 1);

    let amsg_no_call = AssistantMessage {
        model: "m".to_owned(),
        content: vec![AssistantContentBlock::text("hi")],
        stop_reason: AssistantStopReason::Stop,
        ..AssistantMessage::default()
    };
    assert!(!amsg_no_call.has_tool_calls());
    assert_eq!(amsg_no_call.tool_calls().count(), 0);

    assert_eq!(ToolResultContentBlock::text("ok").as_text(), Some("ok"));
    assert_eq!(
        ToolResultContentBlock::image("bb", "image/png").as_text(),
        None
    );
    assert_eq!(
        ToolResultMessage::text("c1", "tool_a", "output", false).text_content(),
        "output"
    );

    let sys = ModelMessage::system_text("sys prompt");
    assert!(sys.is_system());
    assert!(!sys.is_pending_prompt());
    assert_eq!(
        sys,
        ModelMessage::System(SystemMessage {
            content: "sys prompt".to_owned(),
            sections: Vec::new(),
            tools_added: Vec::new(),
            tools_removed: Vec::new(),
        })
    );
    let user_m = ModelMessage::user_text("q");
    assert!(user_m.is_pending_prompt());
    assert!(!user_m.is_system());
    assert!(!ModelMessage::assistant(amsg_no_call).is_pending_prompt());
}

#[test]
fn pico_usd_arithmetic_and_model_ref_qualified_name_handle_boundaries() {
    let mref = ModelRef::parse("openai/gpt-5").expect("valid ref");
    assert_eq!(
        mref.qualified_name(),
        "openai/gpt-5",
        "qualified name mismatch"
    );

    assert_eq!(
        PicoUsd::from_usd_f64(f64::NAN),
        None,
        "NaN must be rejected"
    );
    assert_eq!(
        PicoUsd::from_usd_f64(-1.0),
        None,
        "negative USD must be rejected"
    );
    assert_eq!(
        PicoUsd::from_usd_f64(f64::INFINITY),
        None,
        "infinity must be rejected"
    );
    assert_eq!(
        PicoUsd::from_usd_f64(1e20),
        None,
        "overflow USD must be rejected"
    );
    assert_eq!(
        PicoUsd::from_usd_f64(1.5),
        Some(PicoUsd::from_pico(1_500_000_000_000)),
        "1.5 USD conversion mismatch"
    );
    let a = PicoUsd::from_pico(10);
    let b = PicoUsd::from_pico(25);
    assert_eq!(
        a.checked_add(b),
        Some(PicoUsd::from_pico(35)),
        "checked_add sum mismatch"
    );
    assert_eq!(
        PicoUsd::from_pico(u64::MAX).checked_add(a),
        None,
        "checked_add must return None on overflow"
    );
    assert_eq!(a + b, PicoUsd::from_pico(35), "Add sum mismatch");
}

struct MixedBlocksProvider {
    info: ModelInfo,
    content: Vec<AssistantContentBlock>,
}

impl ModelProvider for MixedBlocksProvider {
    fn model_info(&self, model_id: &str) -> Option<ModelInfo> {
        (model_id == self.info.model_id).then(|| self.info.clone())
    }

    fn complete<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _options: &'a ModelCallOptions,
    ) -> BoxFuture<'a, Result<ModelResponse, ModelProviderError>> {
        let content = self.content.clone();
        Box::pin(async move {
            Ok(ModelResponse {
                message: AssistantMessage {
                    api: self.info.api.clone(),
                    provider: self.info.provider.clone(),
                    model: self.info.model_id.clone(),
                    content,
                    stop_reason: AssistantStopReason::ToolUse,
                    ..AssistantMessage::default()
                },
            })
        })
    }
}

#[tokio::test]
async fn complete_streaming_default_fallback_emits_indexed_events_for_mixed_blocks() {
    let info = stub_model_info();
    let mut tool_args = JsonObject::new();
    tool_args.insert("path".to_owned(), json!("src/lib.rs"));
    tool_args.insert("line".to_owned(), json!(42));
    tool_args.insert("nested".to_owned(), json!({ "recursive": true }));

    let provider = MixedBlocksProvider {
        info: info.clone(),
        content: vec![
            AssistantContentBlock::text("let me check"),
            AssistantContentBlock::Thinking(ThinkingBlock {
                thinking: "need to read file".to_owned(),
                thinking_signature: Some("sig-abc".to_owned()),
                redacted: false,
            }),
            AssistantContentBlock::ToolCall(ToolCallBlock::new(
                "call-99",
                "read_file",
                tool_args.clone(),
            )),
        ],
    };

    let req = ModelRequest::new(
        info.model_ref().expect("valid ref"),
        vec![ModelMessage::user_text("inspect")],
    );
    let events = Arc::new(Mutex::new(Vec::new()));
    let _resp = provider
        .complete_streaming(&req, &ModelCallOptions::default(), recording_sink(&events))
        .await
        .expect("default complete_streaming succeeds");

    let recorded = events.lock().expect("lock events").clone();
    assert_eq!(recorded.len(), 8, "expected 8 events for 3 mixed blocks");
    assert_eq!(
        recorded.get(0..6),
        Some(
            [
                ModelStreamEvent::TextDelta {
                    content_index: 0,
                    delta: "let me check".to_owned(),
                },
                ModelStreamEvent::TextEnd { content_index: 0 },
                ModelStreamEvent::ThinkingDelta {
                    content_index: 1,
                    delta: "need to read file".to_owned(),
                },
                ModelStreamEvent::ThinkingSignature {
                    content_index: 1,
                    signature: "sig-abc".to_owned(),
                },
                ModelStreamEvent::ThinkingEnd { content_index: 1 },
                ModelStreamEvent::ToolCallStart {
                    content_index: 2,
                    id: "call-99".to_owned(),
                    name: "read_file".to_owned(),
                },
            ]
            .as_slice()
        ),
        "events 0..6 must match indexed text, thinking, and tool call start sequence"
    );
    match recorded.get(6) {
        Some(ModelStreamEvent::ToolCallDelta {
            content_index,
            id,
            arguments_delta,
        }) => {
            assert_eq!(*content_index, 2, "ToolCallDelta content_index mismatch");
            assert_eq!(id, "call-99", "ToolCallDelta id mismatch");
            let parsed_args: JsonObject =
                serde_json::from_str(arguments_delta).expect("arguments_delta must be valid JSON");
            assert_eq!(
                parsed_args, tool_args,
                "ToolCallDelta JSON must match call.arguments"
            );
        }
        other => panic!("expected ToolCallDelta at event 6, got {other:?}"),
    }
    assert_eq!(
        recorded.get(7),
        Some(&ModelStreamEvent::ToolCallEnd {
            content_index: 2,
            id: "call-99".to_owned(),
        }),
        "event 7 must be ToolCallEnd at index 2"
    );
}

#[tokio::test]
async fn complete_streaming_skips_empty_thinking_delta_but_emits_signature_and_end() {
    let info = stub_model_info();
    let provider = MixedBlocksProvider {
        info: info.clone(),
        content: vec![AssistantContentBlock::Thinking(ThinkingBlock {
            thinking: String::new(),
            thinking_signature: Some("redacted-sig".to_owned()),
            redacted: true,
        })],
    };
    let req = ModelRequest::new(
        info.model_ref().expect("valid ref"),
        vec![ModelMessage::user_text("think")],
    );
    let events = Arc::new(Mutex::new(Vec::new()));
    let ev_sink = Arc::clone(&events);
    let _resp = provider
        .complete_streaming(
            &req,
            &ModelCallOptions::default(),
            Arc::new(move |ev| {
                let ev_sink = Arc::clone(&ev_sink);
                Box::pin(async move {
                    if let Ok(mut guard) = ev_sink.lock() {
                        guard.push(ev);
                    }
                })
            }),
        )
        .await
        .expect("streaming redacted thinking succeeds");

    assert_eq!(
        events.lock().expect("lock events").clone(),
        vec![
            ModelStreamEvent::ThinkingSignature {
                content_index: 0,
                signature: "redacted-sig".to_owned(),
            },
            ModelStreamEvent::ThinkingEnd { content_index: 0 },
        ],
        "empty thinking must skip ThinkingDelta while preserving signature and end"
    );
}

#[test]
fn model_stream_event_roundtrips_all_eight_variants() {
    let variants = [
        (
            ModelStreamEvent::TextDelta {
                content_index: 0,
                delta: "hi".to_owned(),
            },
            "textDelta",
        ),
        (ModelStreamEvent::TextEnd { content_index: 0 }, "textEnd"),
        (
            ModelStreamEvent::ThinkingDelta {
                content_index: 1,
                delta: "plan".to_owned(),
            },
            "thinkingDelta",
        ),
        (
            ModelStreamEvent::ThinkingSignature {
                content_index: 1,
                signature: "sig".to_owned(),
            },
            "thinkingSignature",
        ),
        (
            ModelStreamEvent::ThinkingEnd { content_index: 1 },
            "thinkingEnd",
        ),
        (
            ModelStreamEvent::ToolCallStart {
                content_index: 2,
                id: "c1".to_owned(),
                name: "bash".to_owned(),
            },
            "toolCallStart",
        ),
        (
            ModelStreamEvent::ToolCallDelta {
                content_index: 2,
                id: "c1".to_owned(),
                arguments_delta: r#"{"cmd":"pwd"}"#.to_owned(),
            },
            "toolCallDelta",
        ),
        (
            ModelStreamEvent::ToolCallEnd {
                content_index: 2,
                id: "c1".to_owned(),
            },
            "toolCallEnd",
        ),
    ];

    for (event, expected_tag) in variants {
        let encoded = serde_json::to_value(&event).expect("serialize ModelStreamEvent");
        assert_eq!(
            encoded.get("type").and_then(JsonValue::as_str),
            Some(expected_tag),
            "ModelStreamEvent wire type tag mismatch for {expected_tag}"
        );
        let decoded: ModelStreamEvent =
            serde_json::from_value(encoded).expect("deserialize ModelStreamEvent");
        assert_eq!(
            decoded, event,
            "ModelStreamEvent serde roundtrip mismatch for {expected_tag}"
        );
    }
}

#[tokio::test]
async fn router_lists_providers_skips_empty_stream_chunks_and_errors_on_missing_deferred() {
    let router = ModelRouter::new();
    let info = stub_model_info();
    let _prev = router
        .register("anthropic", Arc::new(EmptyTextProvider(info.clone())))
        .expect("register");
    assert_eq!(
        router.registered_providers().expect("providers"),
        vec!["anthropic".to_owned()]
    );
    let events = Arc::new(Mutex::new(Vec::new()));
    let ev_sink = Arc::clone(&events);
    let req = ModelRequest::new(
        info.model_ref().expect("ref"),
        vec![ModelMessage::user_text("q")],
    );
    let _resp = router
        .complete_streaming(
            &req,
            &ModelCallOptions::default(),
            Arc::new(move |ev| {
                let ev_sink = Arc::clone(&ev_sink);
                Box::pin(async move {
                    if let Ok(mut g) = ev_sink.lock() {
                        g.push(ev);
                    }
                })
            }),
        )
        .await
        .expect("stream empty text");
    assert_eq!(
        events.lock().expect("lock").clone(),
        vec![ModelStreamEvent::TextEnd { content_index: 0 }],
        "empty text block must skip TextDelta and still emit TextEnd"
    );

    let missing_handle = DeferredHandle {
        provider: "missing".to_owned(),
        model_id: "m".to_owned(),
        api: String::new(),
        id: "d1".to_owned(),
        expires_at: None,
        poll_after_ms: None,
        data: None,
    };
    assert!(matches!(
        router
            .cancel_deferred(&missing_handle, &ModelCallOptions::default())
            .await,
        Err(ModelProviderError::ProviderNotFound { .. })
    ));
}
