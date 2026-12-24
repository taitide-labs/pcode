use pcode_contracts_core::{BoxFuture, CancelToken};
use pcode_delta::{JsonObject, JsonValue};
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, CacheRetention, DeferredHandle,
    ModelCallOptions, ModelCost, ModelInfo, ModelInputModality, ModelMessage, ModelProvider,
    ModelProviderError, ModelRef, ModelRequest, ModelResponse, ModelRouter, ModelStreamEvent,
    ModelToolDeclaration, ModelUsage, ParsedMessage, PicoUsd, SystemMessage, ThinkingBlock,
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
fn parsed_message_excludes_assistant_without_model_identity_or_failed_stop_reason() {
    let missing_model = AssistantMessage {
        model: String::new(),
        stop_reason: AssistantStopReason::Stop,
        ..AssistantMessage::default()
    };
    assert!(missing_model.is_excluded_from_context());
    assert!(
        ParsedMessage::from_message(&ModelMessage::assistant(missing_model))
            .is_excluded_assistant()
    );

    let aborted = AssistantMessage {
        model: "claude-sonnet".to_owned(),
        stop_reason: AssistantStopReason::Aborted,
        ..AssistantMessage::default()
    };
    assert!(aborted.is_excluded_from_context());
    assert!(ParsedMessage::from_message(&ModelMessage::assistant(aborted)).is_excluded_assistant());

    let valid = AssistantMessage {
        model: "claude-sonnet".to_owned(),
        stop_reason: AssistantStopReason::Stop,
        ..AssistantMessage::default()
    };
    assert!(!valid.is_excluded_from_context());
    assert!(!ParsedMessage::from_message(&ModelMessage::assistant(valid)).is_excluded_assistant());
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

#[tokio::test]
async fn model_router_supports_dynamic_register_override_streaming_and_on_payload() {
    assert_send_sync::<ModelRouter>();

    let router = ModelRouter::new();
    let info = stub_model_info();
    let model_ref = info.model_ref().expect("valid model_ref");
    let captured = Arc::new(Mutex::new(None));

    let v1 = Arc::new(StubProvider {
        info: info.clone(),
        tag: "v1".to_owned(),
        captured_payload: Arc::clone(&captured),
    });
    assert!(
        router
            .register("anthropic", v1)
            .expect("register v1")
            .is_none()
    );
    assert_eq!(
        router.model_info(&model_ref).expect("model_info"),
        Some(info.clone())
    );

    let v2 = Arc::new(StubProvider {
        info,
        tag: "v2".to_owned(),
        captured_payload: Arc::clone(&captured),
    });
    assert!(
        router
            .register("anthropic", v2)
            .expect("override with v2")
            .is_some()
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
    let sink_events = Arc::clone(&events);
    let response = router
        .complete_streaming(
            &req,
            &opts,
            Arc::new(move |ev| {
                let sink_events = Arc::clone(&sink_events);
                Box::pin(async move {
                    if let Ok(mut guard) = sink_events.lock() {
                        guard.push(ev);
                    }
                })
            }),
        )
        .await
        .expect("streaming completion succeeds");

    assert_eq!(response.message.text_content(), "reply-from-v2");
    let observed_payload = captured
        .lock()
        .expect("lock captured payload")
        .clone()
        .expect("payload captured");
    assert_eq!(
        observed_payload
            .get("injectedApi")
            .and_then(JsonValue::as_str),
        Some("anthropic-messages")
    );

    let recorded_events = events.lock().expect("lock events").clone();
    assert_eq!(
        recorded_events,
        vec![
            ModelStreamEvent::ThinkingDelta {
                delta: "reasoning step".to_owned()
            },
            ModelStreamEvent::TextDelta {
                delta: "reply-from-v2".to_owned()
            },
        ]
    );

    assert!(
        router
            .unregister("anthropic")
            .expect("unregister")
            .is_some()
    );
    assert!(matches!(
        router.resolve(&model_ref),
        Err(ModelProviderError::ProviderNotFound { .. })
    ));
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
fn parsed_message_and_pico_usd_arithmetic_handle_boundaries() {
    let raw_asst_empty_model = json!({
        "role": "assistant",
        "model": "",
        "stopReason": "stop",
        "content": [{"type": "toolCall", "id": "id1", "name": "n1"}]
    });
    assert!(ParsedMessage::parse(&raw_asst_empty_model).is_excluded_assistant());
    let raw_asst_non_tool = json!({
        "role": "assistant",
        "model": "claude",
        "stopReason": "stop",
        "content": [{"type": "text", "text": "hello"}]
    });
    assert!(!ParsedMessage::parse(&raw_asst_non_tool).is_excluded_assistant());
    if let ParsedMessage::Assistant { tool_calls, .. } = ParsedMessage::parse(&raw_asst_non_tool) {
        assert_eq!(tool_calls, []);
    } else {
        panic!("expected assistant");
    }

    let mref = ModelRef::parse("openai/gpt-5").expect("valid ref");
    assert_eq!(mref.qualified_name(), "openai/gpt-5");

    assert_eq!(PicoUsd::from_usd_f64(f64::NAN), None);
    assert_eq!(PicoUsd::from_usd_f64(-1.0), None);
    assert_eq!(PicoUsd::from_usd_f64(f64::INFINITY), None);
    assert_eq!(PicoUsd::from_usd_f64(1e20), None);
    assert_eq!(
        PicoUsd::from_usd_f64(1.5),
        Some(PicoUsd::from_pico(1_500_000_000_000))
    );
    let a = PicoUsd::from_pico(10);
    let b = PicoUsd::from_pico(25);
    assert_eq!(a.checked_add(b), Some(PicoUsd::from_pico(35)));
    assert_eq!(PicoUsd::from_pico(u64::MAX).checked_add(a), None);
    assert_eq!(a + b, PicoUsd::from_pico(35));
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
    assert_eq!(events.lock().expect("lock").len(), 0);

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
