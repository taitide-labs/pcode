use pcode_contracts_core::{EntryId, SelectionFilter, SubmissionId};
use pcode_harness_public::{
    AgentPatch, AgentState, CompactionOverride, CompactionSettings, ConversationWindow, FieldPatch,
    HarnessSettings, InboxItem, ModelRef, ModelUsage, OnAbortPolicy, PublicContractError,
    SubmitDraft, UsageState, UserContentBlock,
};
use std::collections::BTreeMap;
use std::num::NonZeroU32;

#[test]
fn conversation_window_enforces_bounds_on_try_new_and_deserialize() {
    assert!(matches!(
        ConversationWindow::try_new(None, 0, 10),
        Err(PublicContractError::InvalidConversationWindow { min: 0, max: 10 })
    ));
    assert!(matches!(
        ConversationWindow::try_new(None, 20, 10),
        Err(PublicContractError::InvalidConversationWindow { min: 20, max: 10 })
    ));

    let valid = ConversationWindow::try_new(EntryId::new(3), 10, 50).expect("valid window");
    assert_eq!(valid.from(), EntryId::new(3));
    assert_eq!(valid.min(), 10);
    assert_eq!(valid.max(), 50);

    let encoded = serde_json::to_string(&valid).expect("serialize window");
    assert_eq!(
        serde_json::from_str::<ConversationWindow>(&encoded).expect("deserialize valid window"),
        valid
    );

    assert!(
        serde_json::from_str::<ConversationWindow>(r#"{"from":null,"min":0,"max":10}"#).is_err(),
        "min == 0 must fail deserialize"
    );
    assert!(
        serde_json::from_str::<ConversationWindow>(r#"{"from":null,"min":15,"max":5}"#).is_err(),
        "max < min must fail deserialize"
    );
}

#[test]
fn agent_patch_merges_fields_and_distinguishes_absent_null_and_value() {
    let mut parent = AgentState {
        model: Some(ModelRef::try_new("anthropic", "claude").expect("valid ref")),
        extensions: Some(SelectionFilter::exact(vec!["core".to_owned()])),
        cwd: Some("/workspace".to_owned()),
        max_turns: NonZeroU32::new(10),
        instructions: Some("be concise".to_owned()),
        ..AgentState::default()
    };

    let patch: AgentPatch =
        serde_json::from_str(r#"{"cwd":"/sub","instructions":null,"maxTurns":4}"#)
            .expect("deserialize json patch");
    assert_eq!(patch.model, FieldPatch::Unchanged);
    assert_eq!(patch.cwd, FieldPatch::Set("/sub".to_owned()));
    assert_eq!(patch.instructions, FieldPatch::Clear);
    assert_eq!(
        patch.max_turns,
        FieldPatch::Set(NonZeroU32::new(4).expect("4"))
    );

    patch.apply_to(&mut parent);
    assert_eq!(
        parent.model,
        Some(ModelRef::try_new("anthropic", "claude").expect("valid ref"))
    );
    assert_eq!(parent.cwd.as_deref(), Some("/sub"));
    assert_eq!(parent.instructions, None);
    assert_eq!(parent.max_turns, NonZeroU32::new(4));
}

#[test]
fn resolve_compaction_honors_four_layer_precedence_and_conv_disable() {
    let model = ModelRef::try_new("anthropic", "claude").expect("valid ref");
    let mut settings = HarnessSettings::default();
    settings.compaction.model_overrides.insert(
        model.qualified_name(),
        CompactionOverride {
            enabled: Some(true),
            reserve_tokens: Some(32_000),
            keep_recent_tokens: None,
            background_tokens: Some(4_000),
            threshold_tokens: None,
        },
    );

    let mut conv_overrides = BTreeMap::new();
    conv_overrides.insert(
        model.qualified_name(),
        CompactionOverride {
            enabled: None,
            reserve_tokens: Some(8_000),
            keep_recent_tokens: None,
            background_tokens: None,
            threshold_tokens: None,
        },
    );

    let agent = AgentState {
        compaction: Some(CompactionSettings {
            enabled: false,
            reserve_tokens: 12_000,
            keep_recent_tokens: 15_000,
            background_tokens: 1_000,
            threshold_tokens: None,
            model_overrides: conv_overrides,
        }),
        ..AgentState::default()
    };

    let resolved = settings.resolve_compaction(&agent, &model);
    assert!(!resolved.enabled);
    assert_eq!(resolved.reserve_tokens, 8_000);
    assert_eq!(resolved.keep_recent_tokens, 15_000);
    assert_eq!(resolved.background_tokens, 4_000);
}

#[test]
fn usage_state_accumulates_models_tools_and_merges() {
    let mut a = UsageState::default();
    a.record_model(
        "anthropic/claude",
        ModelUsage {
            input_tokens: 100,
            output_tokens: 50,
            total_tokens: 150,
            ..ModelUsage::default()
        },
    );
    a.record_tool(
        "search",
        ModelUsage {
            input_tokens: 20,
            output_tokens: 10,
            total_tokens: 30,
            ..ModelUsage::default()
        },
    );

    let mut b = UsageState::default();
    b.record_model(
        "anthropic/claude",
        ModelUsage {
            input_tokens: 40,
            output_tokens: 10,
            total_tokens: 50,
            ..ModelUsage::default()
        },
    );
    a.merge(&b);

    let model_usage = a.models.get("anthropic/claude").expect("model usage");
    assert_eq!(model_usage.input_tokens, 140);
    assert_eq!(model_usage.output_tokens, 60);
    let tool_usage = a.tools.get("search").expect("tool usage");
    assert_eq!(tool_usage.total_tokens, 30);
}

#[test]
fn submit_draft_and_inbox_item_carry_multimodal_user_content() {
    let draft = SubmitDraft::input_text("hello");
    assert!(matches!(draft, SubmitDraft::Input { ref content, .. } if content.len() == 1));

    let item = InboxItem::Steer {
        id: SubmissionId::new(1).expect("sub id"),
        content: vec![
            UserContentBlock::text("look"),
            UserContentBlock::image("YWJj", "image/png"),
        ],
        entry_kind: None,
        entry_data: None,
        on_abort: OnAbortPolicy::Keep,
    };
    let encoded = serde_json::to_string(&item).expect("serialize inbox item");
    assert_eq!(
        serde_json::from_str::<InboxItem>(&encoded).expect("deserialize inbox item"),
        item
    );
}
