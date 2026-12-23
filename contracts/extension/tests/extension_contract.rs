use pcode_contracts_core::{
    BoxFuture, ContractError, ConversationId, DocumentAddress, DocumentScopeKey, EntryId,
    SignalKey, TaskId, ToolExecutionMode,
};
use pcode_delta::JsonObject;
use pcode_extension::{
    AgentPatch, BatchConversationTarget, CompositeParkGuard, ExtensionCommitBatch, ExtensionError,
    ExtensionSubmitDraft, ExtensionWriteOp, HookContext, LocalConvRef, ModelProviderError,
    OutputRetain, ParentCallRef, PromptInput, PromptSectionHandler, ReplayPolicy, RunAnswerReason,
    RunCut, RunEnd, RunSummary, ToolCaller, ToolControl, ToolDescriptor, ToolDiagnostic,
    ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolHookCall, ToolOutputLimits,
    ToolPark,
};
use serde_json::json;
use std::error::Error;

struct DefaultSection {
    key: String,
}

impl PromptSectionHandler for DefaultSection {
    fn key(&self) -> &str {
        &self.key
    }

    fn render<'a>(
        &'a self,
        _input: &'a PromptInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(async { Some("body".to_owned()) })
    }
}

struct DefaultTool;

impl ToolHandler for DefaultTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "echo".to_owned(),
            description: "Echo input".to_owned(),
            parameters_schema: json!({ "type": "object" }),
            replay_policy: ReplayPolicy::Safe,
            execution_mode: Some(ToolExecutionMode::Sequential),
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(4096),
                max_lines: Some(200),
                retain: OutputRetain::Tail,
            }),
            deferred: true,
            namespace: Some("util".to_owned()),
            structured_output_schema: Some(json!({ "type": "string" })),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a dyn ToolExecutionContext,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Ok(ToolExecutionOutput::text("ok")) })
    }
}

#[test]
fn composite_park_guard_blocks_forged_park_from_outer_wrapper() {
    let guard = CompositeParkGuard::new();
    let forged = ToolExecutionOutput::Park(ToolPark::Sleep {
        checkpoint: json!({}),
        until: Some(1_000),
        signals: Vec::new(),
    });
    assert!(
        matches!(
            guard.validate_outer(forged.clone()),
            Err(ExtensionError::Unsupported { .. })
        ),
        "outer wrapper must not forge ToolPark when inner tool did not park"
    );

    let recorded = guard.record_inner(forged);
    assert!(guard.validate_outer(recorded).is_ok());

    let normal = ToolExecutionOutput::Result {
        output: None,
        structured_output: None,
        details: None,
        diagnostics: vec![ToolDiagnostic::info("note", None)],
        usage: None,
        is_error: false,
        control: ToolControl::default(),
    };
    assert!(guard.validate_outer(normal).is_ok());
}

#[test]
fn extension_error_preserves_structured_variants_and_sources() {
    let contract_err = SignalKey::new("", "k").expect_err("empty signal name fails");
    let from_contract: ExtensionError = contract_err.into();
    assert!(matches!(
        from_contract,
        ExtensionError::Contract(ContractError::InvalidSignalSpec { .. })
    ));
    assert!(from_contract.source().is_some());

    let model_err = ModelProviderError::Cancelled;
    let from_model: ExtensionError = model_err.into();
    assert!(matches!(
        from_model,
        ExtensionError::Model(ModelProviderError::Cancelled)
    ));
    assert!(from_model.source().is_some());

    let json_err =
        serde_json::from_str::<serde_json::Value>("{invalid").expect_err("invalid json fails");
    let from_json: ExtensionError = json_err.into();
    assert!(matches!(from_json, ExtensionError::Serialization { .. }));

    assert!(matches!(
        ExtensionError::invalid_input("bad arg"),
        ExtensionError::InvalidInput { .. }
    ));
    assert!(matches!(
        ExtensionError::unavailable("missing tool"),
        ExtensionError::Unavailable { .. }
    ));
    assert!(matches!(
        ExtensionError::unsupported("cannot park"),
        ExtensionError::Unsupported { .. }
    ));
    assert!(matches!(
        ExtensionError::execution("boom"),
        ExtensionError::Execution { .. }
    ));
}

#[test]
fn tool_descriptor_defaults_and_strips_metadata_for_model_declaration() {
    let desc = ToolDescriptor::default();
    assert_eq!(desc.replay_policy, ReplayPolicy::Unsafe);
    assert_eq!(desc.callers, vec![ToolCaller::Model, ToolCaller::Tools]);
    assert!(!desc.deferred);
    assert_eq!(desc.namespace, None);
    assert_eq!(desc.execution_mode, None);
    assert_eq!(desc.output_limits, None);

    let tool = DefaultTool;
    let rich = tool.descriptor();
    let decl = rich.to_model_declaration();
    let serialized = serde_json::to_value(&decl).expect("serialize declaration");
    let obj = serialized.as_object().expect("declaration is object");
    assert_eq!(obj.len(), 3);
    assert_eq!(decl.name, "echo");
    assert_eq!(decl.description, "Echo input");

    let mut raw = JsonObject::new();
    raw.insert("k".to_owned(), json!("v"));
    assert_eq!(tool.prepare_arguments(raw.clone()), raw);
    assert_eq!(tool.subject(&raw, None), None);
}

#[test]
fn prompt_section_handler_defaults_to_tagged_true() {
    let section = DefaultSection {
        key: "env".to_owned(),
    };
    assert_eq!(section.key(), "env");
    assert!(section.tagged());
}

#[test]
fn extension_commit_batch_tracks_local_conv_refs_and_roundtrips() {
    let mut batch = ExtensionCommitBatch::new();
    assert!(batch.is_empty());

    let conv_a = batch.create_owned_conversation(None, None);
    let conv_b = batch.create_owned_conversation(
        Some(AgentPatch::default()),
        Some(ExtensionSubmitDraft::input_text("start")),
    );
    assert_eq!(conv_a, LocalConvRef(0));
    assert_eq!(conv_b, LocalConvRef(1));

    batch.admit_submission(conv_a, ExtensionSubmitDraft::input_text("follow"));
    batch.upsert_custom_doc(
        DocumentAddress {
            kind: "ext.state".to_owned(),
            scope: DocumentScopeKey::Conversation(ConversationId::new(1).expect("cid")),
            key: None,
        },
        JsonObject::new(),
    );

    assert_eq!(batch.ops.len(), 4);
    assert!(matches!(
        batch.ops.get(2),
        Some(ExtensionWriteOp::AdmitSubmission {
            conversation: BatchConversationTarget::Created(LocalConvRef(0)),
            ..
        })
    ));

    let encoded = serde_json::to_string(&batch).expect("serialize batch");
    assert_eq!(
        serde_json::from_str::<ExtensionCommitBatch>(&encoded).expect("deserialize batch"),
        batch
    );
}

#[test]
fn tool_hook_call_and_run_end_roundtrip() {
    let task_id = TaskId::new(7).expect("task id");
    let call = ToolHookCall {
        id: "c1/nested".to_owned(),
        name: "bash".to_owned(),
        arguments: JsonObject::new(),
        parent: Some(ParentCallRef {
            task_id,
            call_id: "c1".to_owned(),
        }),
    };
    let call_json = serde_json::to_string(&call).expect("serialize hook call");
    assert_eq!(
        serde_json::from_str::<ToolHookCall>(&call_json).expect("deserialize hook call"),
        call
    );

    let e1 = EntryId::new(1).expect("e1");
    let e2 = EntryId::new(2).expect("e2");
    let run_end = RunEnd::Answered {
        task_id,
        summary: RunSummary {
            reason: RunAnswerReason::Terminate,
            first: e1,
            answer: e2,
            last: e2,
        },
        cut: Some(RunCut::Aborted),
    };
    let run_end_json = serde_json::to_string(&run_end).expect("serialize run end");
    assert_eq!(
        serde_json::from_str::<RunEnd>(&run_end_json).expect("deserialize run end"),
        run_end
    );
}
