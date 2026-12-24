use pcode_model::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, ModelCost, ModelMessage,
    ModelProviderError, ModelProviderErrorKind, ModelRef, ModelRefError, ModelUsage, PICO_PER_USD,
    PicoUsd,
};
use serde_json::json;

fn assert_eq_trait<T: Eq>() {}

#[test]
fn model_ref_rejects_empty_nul_and_slash_in_provider_across_all_entry_points() {
    assert_eq!(
        ModelRef::try_new("", "claude-3"),
        Err(ModelRefError::EmptyProvider)
    );
    assert_eq!(
        ModelRef::try_new("   ", "claude-3"),
        Err(ModelRefError::EmptyProvider)
    );
    assert_eq!(
        ModelRef::try_new("anthropic", ""),
        Err(ModelRefError::EmptyModelId)
    );
    assert_eq!(
        ModelRef::try_new("anthropic", "  \t "),
        Err(ModelRefError::EmptyModelId)
    );
    assert_eq!(
        ModelRef::try_new("anth\0ropic", "claude-3"),
        Err(ModelRefError::ContainsNul)
    );
    assert_eq!(
        ModelRef::try_new("anthropic", "claude\0-3"),
        Err(ModelRefError::ContainsNul)
    );
    assert_eq!(
        ModelRef::try_new("a/b", "claude-3"),
        Err(ModelRefError::InvalidProviderSeparator {
            provider: "a/b".to_owned(),
        })
    );

    let invalid_raws = [
        "",
        "no-slash",
        "/model",
        "provider/",
        "   /model",
        "provider/   ",
        "prov\0/model",
        "prov/mod\0el",
    ];
    for raw in invalid_raws {
        assert_eq!(
            ModelRef::parse(raw),
            None,
            "ModelRef::parse must reject `{raw:?}`"
        );
    }

    let valid = ModelRef::parse("openrouter/anthropic/claude-3.7-sonnet")
        .expect("slash in model_id after first '/' is allowed");
    assert_eq!(valid.provider(), "openrouter");
    assert_eq!(valid.model_id(), "anthropic/claude-3.7-sonnet");

    let invalid_json = [
        json!({ "provider": "", "modelId": "m" }),
        json!({ "provider": "p", "modelId": "" }),
        json!({ "provider": "p\0", "modelId": "m" }),
        json!({ "provider": "p", "modelId": "m\0" }),
        json!({ "provider": "a/b", "modelId": "m" }),
    ];
    for payload in invalid_json {
        assert!(
            serde_json::from_value::<ModelRef>(payload.clone()).is_err(),
            "Deserialize must reject {payload}"
        );
    }
}

#[test]
fn pico_usd_preserves_sub_nanodollar_precision_and_drift_free_accumulation() {
    assert_eq!(PICO_PER_USD, 1_000_000_000_000);

    let per_token = PicoUsd::from_usd_f64(0.025 / 1_000_000.0)
        .expect("0.025 USD per 1M tokens converts cleanly");
    assert_eq!(
        per_token.as_pico(),
        25_000,
        "$0.025 / 1M tokens equals exactly 25,000 pico-USD per token without truncation"
    );

    let sub_nanodollar = PicoUsd::from_usd_f64(0.000_025 / 1_000_000.0)
        .expect("0.000025 USD per 1M tokens converts cleanly");
    assert_eq!(
        sub_nanodollar.as_pico(),
        25,
        "$0.000025 / 1M tokens equals exactly 25 pico-USD per token without sub-nanodollar truncation"
    );

    let mut total = PicoUsd::ZERO;
    for _ in 0..1_000_000 {
        total += per_token;
    }
    assert_eq!(
        total.as_pico(),
        25_000_000_000,
        "1M tokens at 25,000 pico-USD must equal exactly $0.025 with zero drift"
    );

    assert_eq!(
        PicoUsd::from_pico(u64::MAX).checked_add(PicoUsd::from_pico(1)),
        None
    );
    assert_eq!(
        PicoUsd::from_pico(u64::MAX).saturating_add(PicoUsd::from_pico(1)),
        PicoUsd::from_pico(u64::MAX)
    );
}

#[test]
fn pico_usd_from_usd_f64_rejects_nan_infinity_negative_and_overflow() {
    let invalid = [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        -0.000_000_000_001,
        -1.0,
        1.0e10,
    ];
    for value in invalid {
        assert_eq!(
            PicoUsd::from_usd_f64(value),
            None,
            "from_usd_f64 must reject {value}"
        );
    }
    assert_eq!(
        PicoUsd::from_usd_f64(0.0),
        Some(PicoUsd::ZERO),
        "0.0 USD must map to ZERO"
    );
}

#[test]
fn model_provider_error_kind_and_detail_cover_all_variants() {
    let cases = [
        (
            ModelProviderError::Cancelled,
            ModelProviderErrorKind::Cancelled,
            None,
        ),
        (
            ModelProviderError::ProviderNotFound {
                provider: "openai".to_owned(),
            },
            ModelProviderErrorKind::MissingModel,
            None,
        ),
        (
            ModelProviderError::ModelNotFound {
                provider: "openai".to_owned(),
                model_id: "gpt-x".to_owned(),
            },
            ModelProviderErrorKind::MissingModel,
            None,
        ),
        (
            ModelProviderError::context_overflow("too long"),
            ModelProviderErrorKind::ContextOverflow,
            Some("too long"),
        ),
        (
            ModelProviderError::retryable("429"),
            ModelProviderErrorKind::Retryable,
            Some("429"),
        ),
        (
            ModelProviderError::fatal("bad key"),
            ModelProviderErrorKind::Fatal,
            Some("bad key"),
        ),
        (
            ModelProviderError::unsupported("no stream"),
            ModelProviderErrorKind::Fatal,
            Some("no stream"),
        ),
        (
            ModelProviderError::LockPoisoned {
                detail: "poisoned".to_owned(),
            },
            ModelProviderErrorKind::Fatal,
            Some("poisoned"),
        ),
        (
            ModelProviderError::InvalidModelRef(ModelRefError::EmptyProvider),
            ModelProviderErrorKind::Fatal,
            None,
        ),
    ];

    for (err, expected_kind, expected_detail) in cases {
        assert_eq!(
            err.kind(),
            expected_kind,
            "unexpected ModelProviderErrorKind for {err}"
        );
        assert_eq!(err.detail(), expected_detail, "unexpected detail for {err}");
    }
}

#[test]
fn model_cost_usage_and_message_implement_exact_eq_and_roundtrip_json() {
    assert_eq_trait::<PicoUsd>();
    assert_eq_trait::<ModelCost>();
    assert_eq_trait::<ModelUsage>();
    assert_eq_trait::<ModelMessage>();

    let usage_step = ModelUsage {
        input_tokens: 1_000,
        output_tokens: 200,
        cache_read_tokens: 500,
        cache_write_tokens: 0,
        cache_write_1h_tokens: None,
        reasoning_tokens: Some(50),
        total_tokens: 1_700,
        cost: ModelCost {
            input: PicoUsd::from_pico(3_000_000),
            output: PicoUsd::from_pico(1_500_000),
            cache_read: PicoUsd::from_pico(12_500),
            cache_write: PicoUsd::ZERO,
            total: PicoUsd::from_pico(4_512_500),
            total_from_provider: true,
        },
    };
    let mut acc = ModelUsage::default();
    for _ in 0..10 {
        acc += usage_step;
    }
    assert_eq!(acc.cost.cache_read.as_pico(), 125_000);
    assert_eq!(acc.cost.total.as_pico(), 45_125_000);
    assert!(acc.cost.total_from_provider);

    let msg = ModelMessage::Assistant(AssistantMessage {
        api: "messages".to_owned(),
        provider: "anthropic".to_owned(),
        model: "claude".to_owned(),
        content: vec![AssistantContentBlock::text("ok")],
        usage: acc,
        stop_reason: AssistantStopReason::Stop,
        thinking_level: None,
        deferred: None,
        error_message: None,
        duration_ms: Some(12),
    });
    let encoded = msg.to_json().expect("serialize assistant message");
    let decoded = ModelMessage::from_json(&encoded).expect("deserialize assistant message");
    assert_eq!(decoded, msg);

    let encoded_pico = serde_json::to_value(PicoUsd::from_pico(25)).expect("serialize PicoUsd");
    assert_eq!(encoded_pico, json!(25));
}
