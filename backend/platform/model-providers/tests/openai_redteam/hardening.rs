use pcode_delta::JsonValue;
use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, CacheRetention, ModelMessage,
    ModelProvider, ModelProviderError, ModelProviderErrorKind, ModelRef, ModelRequest,
    ModelResponse, ModelStreamEvent, ModelUsage, SystemMessage, ThinkingBlock,
    ToolResultContentBlock, ToolResultMessage,
};
use pcode_model_providers::{
    MaxTokensField, ModelPricing, ModelPricingRates, OpenAiChatCompletionsProvider, OpenAiCompat,
    OpenAiConfig,
};
use reqwest::Url;
use tokio::net::TcpListener;

use crate::helpers::{
    default_options, extract_http_body, recording_sink, serve_http_error, serve_sse_once,
};

#[test]
fn compat_matrix_url_preservation_debug_redaction_and_pricing()
-> Result<(), Box<dyn std::error::Error>> {
    let openai = Url::parse("https://api.openai.com/v1")?;
    let compat_o3 = OpenAiCompat::for_endpoint(&openai, "o3");
    let deepseek = Url::parse("https://api.deepseek.com/v1")?;
    let compat_ds = OpenAiCompat::for_endpoint(&deepseek, "deepseek-reasoner");
    let config = OpenAiConfig::new(
        "https://user:pass@my-azure.openai.azure.com/openai/deployments/d1?api-version=2026-01-01",
        Some("sk-secret".to_owned()),
        "openai/gpt-6-luna",
    )?;
    assert_compat_and_pricing(compat_o3, compat_ds, &config);
    Ok(())
}

fn assert_compat_and_pricing(
    compat_o3: OpenAiCompat,
    compat_ds: OpenAiCompat,
    config: &OpenAiConfig,
) {
    assert_eq!(
        compat_o3.max_tokens_field,
        MaxTokensField::MaxCompletionTokens,
        "official OpenAI must use max_completion_tokens"
    );
    assert!(
        compat_o3.supports_developer_role,
        "o3 on OpenAI uses developer role"
    );
    assert!(
        compat_o3.supports_prompt_cache_key,
        "OpenAI supports prompt_cache_key"
    );
    assert!(
        !compat_o3.replay_reasoning_content,
        "OpenAI drops raw reasoning_content"
    );

    assert_eq!(
        compat_ds.max_tokens_field,
        MaxTokensField::MaxTokens,
        "DeepSeek uses legacy max_tokens"
    );
    assert!(
        !compat_ds.supports_developer_role,
        "DeepSeek uses system role"
    );
    assert!(
        compat_ds.replay_reasoning_content,
        "DeepSeek replays reasoning_content"
    );

    assert_eq!(
        config.chat_completions_url().query(),
        Some("api-version=2026-01-01"),
        "chat_completions_url must preserve query string"
    );
    assert_eq!(
        config.responses_url().query(),
        Some("api-version=2026-01-01"),
        "responses_url must preserve query string"
    );
    let debug = format!("{config:?}");
    assert!(!debug.contains("sk-secret"), "Debug must redact api_key");
    assert!(!debug.contains("pass"), "Debug must redact URL password");
    assert!(
        !debug.contains("2026-01-01"),
        "Debug must redact URL query string: {debug}"
    );

    let pricing =
        ModelPricing::from_pico_per_mtok(2_000_000_000_000, 10_000_000_000_000, 200_000_000_000, 0)
            .with_long_context(
                272_000,
                ModelPricingRates::new(4_000_000_000_000, 15_000_000_000_000, 400_000_000_000, 0),
            );
    let short_cost = pricing.compute_cost(&ModelUsage {
        input_tokens: 1_000,
        output_tokens: 500,
        cache_read_tokens: 1_000,
        ..ModelUsage::default()
    });
    assert_eq!(
        short_cost.total.as_pico(),
        2_000_000_000 + 5_000_000_000 + 200_000_000,
        "standard tier exact integer PicoUsd cost"
    );
    let long_cost = pricing.compute_cost(&ModelUsage {
        input_tokens: 300_000,
        output_tokens: 1_000,
        ..ModelUsage::default()
    });
    assert_eq!(
        long_cost.total.as_pico(),
        1_200_000_000_000 + 15_000_000_000,
        "long-context tier must activate above 272K input tokens"
    );
}

#[tokio::test]
async fn chat_completions_request_hardening_and_tool_images()
-> Result<(), Box<dyn std::error::Error>> {
    let sse = concat!(
        "data: {\"id\":\"c1\",\"model\":\"o3\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}\n\n",
        "data: [DONE]\n\n"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sse_once(listener, sse.to_owned()));

    let compat = OpenAiCompat {
        max_tokens_field: MaxTokensField::MaxCompletionTokens,
        supports_developer_role: true,
        supports_stream_options: false,
        supports_reasoning_effort: true,
        supports_prompt_cache_key: true,
        supports_long_cache_retention: true,
        replay_reasoning_content: true,
        supports_store: false,
    };
    let config = OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/o3")?
        .with_compat(compat)
        .with_supports_reasoning(true)
        .with_pricing(ModelPricing::from_pico_per_mtok(
            1_000_000_000_000,
            1_000_000_000_000,
            0,
            0,
        ));
    let provider = OpenAiChatCompletionsProvider::new(config)?;
    let request = build_hardening_request()?;

    let (_events, sink) = recording_sink();
    let resp = provider
        .complete_streaming(&request, &default_options(), sink)
        .await?;
    let raw_req = server.await??;
    let body = extract_http_body(&raw_req);
    let json: serde_json::Value = serde_json::from_str(body)?;

    assert_hardening_wire(&resp, body, &json);
    Ok(())
}

fn build_hardening_request() -> Result<ModelRequest, Box<dyn std::error::Error>> {
    let mut request = ModelRequest::new(
        ModelRef::try_new("openai", "o3")?,
        vec![
            ModelMessage::System(SystemMessage {
                content: "Sys.".to_owned(),
                sections: vec![("OLD_A".to_owned(), None)],
                tools_added: Vec::new(),
                tools_removed: Vec::new(),
            }),
            ModelMessage::Assistant(AssistantMessage {
                api: "openai-completions".to_owned(),
                provider: "openai".to_owned(),
                model: "o3".to_owned(),
                content: vec![
                    AssistantContentBlock::Thinking(ThinkingBlock::new("ds_thought")),
                    AssistantContentBlock::text("let me check"),
                ],
                usage: ModelUsage::default(),
                stop_reason: AssistantStopReason::Stop,
                thinking_level: None,
                deferred: None,
                error_message: None,
                duration_ms: None,
            }),
            ModelMessage::ToolResult(ToolResultMessage {
                tool_call_id: "call_img".to_owned(),
                tool_name: "shot".to_owned(),
                content: vec![
                    ToolResultContentBlock::text("captured"),
                    ToolResultContentBlock::image("QUJD", "image/png"),
                ],
                details: None,
                usage: None,
                is_error: false,
                duration_ms: None,
            }),
            ModelMessage::user_text("what do you see?"),
        ],
    );
    request.max_tokens = Some(128);
    request.temperature = Some(0.9);
    request.thinking_level = Some("medium".to_owned());
    request.session_id = Some("sess-123".to_owned());
    request.cache_retention = Some(CacheRetention::Long);
    request
        .sampling_params
        .insert("max_completion_tokens".to_owned(), JsonValue::from(256));
    Ok(request)
}

fn assert_hardening_wire(resp: &ModelResponse, body: &str, json: &serde_json::Value) {
    assert_eq!(
        resp.message.usage.cost.total.as_pico(),
        12_000_000,
        "custom pricing must calculate PicoUsd cost"
    );
    assert!(
        json.get("max_tokens").is_none(),
        "must not emit deprecated max_tokens"
    );
    assert_eq!(
        json.get("max_completion_tokens")
            .and_then(serde_json::Value::as_u64),
        Some(256),
        "sampling_params must override max_completion_tokens"
    );
    assert!(
        json.get("stream_options").is_none(),
        "supports_stream_options=false must omit field"
    );
    assert_eq!(
        json.get("reasoning_effort")
            .and_then(serde_json::Value::as_str),
        Some("medium"),
        "thinking_level must map to reasoning_effort"
    );
    assert_eq!(
        json.get("prompt_cache_key")
            .and_then(serde_json::Value::as_str),
        Some("sess-123"),
        "session_id must map to prompt_cache_key"
    );
    assert_eq!(
        json.get("prompt_cache_retention")
            .and_then(serde_json::Value::as_str),
        Some("24h"),
        "Long cache retention must send 24h"
    );
    assert_eq!(
        json.pointer("/messages/0/role")
            .and_then(serde_json::Value::as_str),
        Some("developer"),
        "developer role must be emitted when enabled"
    );
    assert!(
        body.contains("Removed system prompt section \\\"OLD_A\\\"."),
        "removed system section must render explicitly"
    );
    assert_eq!(
        json.pointer("/messages/1/reasoning_content")
            .and_then(serde_json::Value::as_str),
        Some("ds_thought"),
        "replay_reasoning_content must preserve reasoning_content"
    );
    assert_eq!(
        json.pointer("/messages/3/role")
            .and_then(serde_json::Value::as_str),
        Some("user"),
        "tool result image must emit follow-up user message"
    );
    assert!(
        body.contains("data:image/png;base64,QUJD"),
        "tool result image URI must be preserved"
    );
}

#[tokio::test]
async fn stream_resilience_interleaved_blocks_nulls_tool_dedup_and_eof()
-> Result<(), Box<dyn std::error::Error>> {
    let interleaved_sse = concat!(
        "data: \n\n",
        "data: {\"id\":\"c1\",\"choices\":null}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think1 \"},\"finish_reason\":null},{\"index\":1,\"delta\":{\"content\":\"IGNORE_CHOICE_1\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer1 \"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think2\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":null,\"id\":\"call_x\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"a\\\":\"}}]},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"id\":\"call_x\",\"function\":{\"name\":\"read\",\"arguments\":\"1}\"}}]},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":null,\"completion_tokens\":4,\"total_tokens\":4}}\n\n",
        "data: [DONE]\n\n"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sse_once(listener, interleaved_sse.to_owned()));
    let provider = OpenAiChatCompletionsProvider::new(OpenAiConfig::new(
        format!("http://{addr}/v1"),
        None,
        "openai/gpt-4o-mini",
    )?)?;
    let req = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-4o-mini")?,
        vec![ModelMessage::user_text("test")],
    );
    let (events, sink) = recording_sink();
    let resp = provider
        .complete_streaming(&req, &default_options(), sink)
        .await?;
    server.await??;

    let ended_indices: Vec<usize> = events
        .lock()
        .map_err(|err| format!("lock: {err}"))?
        .iter()
        .filter_map(|ev| match ev {
            ModelStreamEvent::ThinkingEnd { content_index }
            | ModelStreamEvent::TextEnd { content_index }
            | ModelStreamEvent::ToolCallEnd { content_index, .. } => Some(*content_index),
            ModelStreamEvent::TextDelta { .. }
            | ModelStreamEvent::ThinkingDelta { .. }
            | ModelStreamEvent::ThinkingSignature { .. }
            | ModelStreamEvent::ToolCallStart { .. }
            | ModelStreamEvent::ToolCallDelta { .. }
            | _ => None,
        })
        .collect();
    assert_interleaved_stream(&resp, &ended_indices);
    assert_eof_and_error_streams(&req).await?;
    Ok(())
}

fn assert_interleaved_stream(resp: &ModelResponse, ended_indices: &[usize]) {
    assert_eq!(
        resp.message.content.len(),
        4,
        "interleaved Thinking->Text->Thinking->ToolCall must produce 4 distinct blocks: {:?}",
        resp.message.content
    );
    assert_eq!(
        resp.message.stop_reason,
        AssistantStopReason::ToolUse,
        "finish_reason stop with tool_calls must force ToolUse"
    );
    assert!(
        !resp.message.text_content().contains("IGNORE_CHOICE_1"),
        "choices[1] must be ignored"
    );
    let tc = resp
        .message
        .content
        .get(3)
        .and_then(AssistantContentBlock::as_tool_call);
    assert!(
        tc.is_some_and(|c| c.name == "read" && c.arguments.get("a") == Some(&JsonValue::from(1))),
        "repeated tool name must not concatenate and null index must key by id: {tc:?}"
    );
    assert_eq!(
        ended_indices,
        &[0, 1, 2, 3],
        "each interleaved block must close before opening the next"
    );
}

fn assert_retryable_label(res: &Result<ModelResponse, ModelProviderError>, label: &str) {
    assert!(
        res.as_ref()
            .is_err_and(|e| e.kind() == ModelProviderErrorKind::Retryable),
        "{label}: expected Retryable, got: {res:?}"
    );
}

async fn assert_eof_and_error_streams(
    req: &ModelRequest,
) -> Result<(), Box<dyn std::error::Error>> {
    let cases = [
        (
            "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n",
            "premature EOF before usage and [DONE]",
        ),
        (
            "data: [DONE]\n\n",
            "empty [DONE] without finish_reason or content",
        ),
        (
            "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"error\"}]}\n\ndata: [DONE]\n\n",
            "finish_reason error must be Retryable",
        ),
        (
            "event: error\ndata: {\"error\":{\"code\":\"server_error\",\"message\":\"boom\"}}\n\n",
            "event: error must be Retryable",
        ),
    ];

    for (sse, label) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(serve_sse_once(listener, sse.to_owned()));
        let provider = OpenAiChatCompletionsProvider::new(OpenAiConfig::new(
            format!("http://{addr}/v1"),
            None,
            "openai/gpt-4o-mini",
        )?)?;
        let (_events, sink) = recording_sink();
        let res = provider
            .complete_streaming(req, &default_options(), sink)
            .await;
        server.await??;
        assert_retryable_label(&res, label);
    }
    Ok(())
}

fn assert_error_kind(err: &ModelProviderError, expected: ModelProviderErrorKind, ctx: &str) {
    assert_eq!(err.kind(), expected, "{ctx}: got {err:?}");
}

fn assert_404_variants(model_404: &ModelProviderError, route_404: &ModelProviderError) {
    assert!(
        matches!(model_404, ModelProviderError::ModelNotFound { .. }),
        "model_not_found 404 must map to ModelNotFound, got: {model_404:?}"
    );
    assert!(
        matches!(route_404, ModelProviderError::Fatal { .. }),
        "non-model 404 must map to Fatal, got: {route_404:?}"
    );
}

fn assert_silent_overflow(res: &Result<ModelResponse, ModelProviderError>) {
    assert!(
        res.as_ref()
            .is_err_and(|e| e.kind() == ModelProviderErrorKind::ContextOverflow),
        "silent overflow (input_tokens > context_window) must return ContextOverflow, got: {res:?}"
    );
}

#[tokio::test]
async fn error_classification_overflow_patterns_quota_429_and_404()
-> Result<(), Box<dyn std::error::Error>> {
    let overflow_messages = [
        "Your input exceeds the context window of this model",
        "context_length_exceeded",
        "This model's maximum context length is 128000 tokens",
        "prompt is too long: 213462 tokens > 200000 maximum",
        "Prompt too long",
        "Prompt exceeds max length",
        "input is too long for requested model",
        "The input token count (1196265) exceeds the maximum number of tokens allowed (1048575)",
        "This model's maximum prompt length is 131072 but the request contains 537812 tokens",
        "Please reduce the length of the messages or completion",
        "Input length 265330 exceeds the maximum allowed input length of 262144 tokens.",
        "The input (5000 tokens) is longer than the model's context length (4096 tokens).",
        "the request exceeds the available context size, try increasing it",
        "tokens to keep from the initial prompt is greater than the context length",
        "prompt token count of 100000 exceeds the limit of 64000",
        "invalid params, context window exceeds limit",
        "Your request exceeded model token limit: 32000 (requested: 40000)",
        "Prompt has 50000 tokens, but the configured context size is 32000 tokens",
        "Prompt contains 50000 tokens ... too large for model with 32000 maximum context length",
        "model_context_window_exceeded",
        "Range of input length should be [1, 131072]",
        "decoded body exceeds 50331648 bytes",
        "request_too_large",
        "Context Window exceeded for given call",
        "token limit exceeded",
    ];
    for msg in overflow_messages {
        let body = format!("{{\"error\":{{\"message\":\"{msg}\"}}}}");
        let err = send_error_status("400 Bad Request", &body).await?;
        assert_error_kind(&err, ModelProviderErrorKind::ContextOverflow, msg);
    }

    let empty_413 = send_error_status("413 Payload Too Large", "").await?;
    assert_error_kind(
        &empty_413,
        ModelProviderErrorKind::ContextOverflow,
        "empty HTTP 413",
    );
    let tpm_400 = send_error_status(
        "400 Bad Request",
        "{\"error\":{\"message\":\"ThrottlingException: Too many tokens per minute, please wait before trying again\"}}",
    )
    .await?;
    assert_error_kind(
        &tpm_400,
        ModelProviderErrorKind::Fatal,
        "TPM rate-limit exclusion",
    );

    for quota_body in [
        "{\"error\":{\"code\":\"insufficient_quota\",\"message\":\"You exceeded your current quota\"}}",
        "{\"error\":{\"code\":\"billing_hard_limit_reached\",\"message\":\"billing limit\"}}",
        "{\"error\":{\"message\":\"Your credit balance is too low\"}}",
        "{\"error\":{\"code\":\"1308\",\"message\":\"usage limit reached\"}}",
    ] {
        let err = send_error_status("429 Too Many Requests", quota_body).await?;
        assert_error_kind(&err, ModelProviderErrorKind::Fatal, quota_body);
    }

    let model_404 = send_error_status(
        "404 Not Found",
        "{\"error\":{\"code\":\"model_not_found\"}}",
    )
    .await?;
    let route_404 = send_error_status(
        "404 Not Found",
        "{\"error\":{\"message\":\"endpoint not found\"}}",
    )
    .await?;
    assert_404_variants(&model_404, &route_404);

    let silent_sse = concat!(
        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":200,\"completion_tokens\":10,\"total_tokens\":210}}\n\n",
        "data: [DONE]\n\n"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(serve_sse_once(listener, silent_sse.to_owned()));
    let provider = OpenAiChatCompletionsProvider::new(
        OpenAiConfig::new(format!("http://{addr}/v1"), None, "openai/gpt-4o-mini")?
            .with_context_window(100),
    )?;
    let req = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-4o-mini")?,
        vec![ModelMessage::user_text("hi")],
    );
    let (_events, sink) = recording_sink();
    let silent_res = provider
        .complete_streaming(&req, &default_options(), sink)
        .await;
    server.await??;
    assert_silent_overflow(&silent_res);
    Ok(())
}

async fn send_error_status(
    status: &str,
    body: &str,
) -> Result<ModelProviderError, Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let status_owned = status.to_owned();
    let body_owned = body.to_owned();
    let server =
        tokio::spawn(
            async move { serve_http_error(listener, &status_owned, "", &body_owned).await },
        );
    let provider = OpenAiChatCompletionsProvider::new(OpenAiConfig::new(
        format!("http://{addr}/v1"),
        None,
        "openai/gpt-4o-mini",
    )?)?;
    let req = ModelRequest::new(
        ModelRef::try_new("openai", "gpt-4o-mini")?,
        vec![ModelMessage::user_text("hi")],
    );
    let (_events, sink) = recording_sink();
    let result = provider
        .complete_streaming(&req, &default_options(), sink)
        .await;
    server.await??;
    result
        .err()
        .ok_or_else(|| format!("expected error for HTTP {status}").into())
}
