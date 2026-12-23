use pcode_contracts_core::{
    BoxFuture, ConversationId, DocumentAddress, EntryId, EntryPageQuery, EntryRecord, Page, TaskId,
};
use pcode_delta::JsonObject;
use pcode_extension::{
    AgentPatch, AgentState, ExtensionError, ExtensionHooks, FieldPatch, ModelRef, RunAnswerReason,
    RunEnd, RunEndContext, RunSummary,
};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};

#[test]
fn field_patch_unchanged_errors_standalone_while_agent_patch_omits_unchanged_and_clears_null() {
    let standalone: FieldPatch<String> = FieldPatch::Unchanged;
    let err = serde_json::to_value(&standalone)
        .expect_err("serializing FieldPatch::Unchanged standalone must fail");
    assert!(
        err.to_string().contains("Unchanged"),
        "error should explain Unchanged prohibition, got: {err}"
    );

    let clear_json = serde_json::to_value(FieldPatch::<String>::Clear)
        .expect("FieldPatch::Clear serializes as null");
    assert_eq!(clear_json, json!(null));

    let set_json = serde_json::to_value(FieldPatch::Set("value".to_owned()))
        .expect("FieldPatch::Set serializes inner value");
    assert_eq!(set_json, json!("value"));

    let model = ModelRef::try_new("anthropic", "claude").expect("valid model ref");
    let patch = AgentPatch {
        model: FieldPatch::Set(model.clone()),
        cwd: FieldPatch::Clear,
        ..AgentPatch::default()
    };
    let encoded = serde_json::to_value(&patch).expect("serialize AgentPatch");
    assert_eq!(
        encoded,
        json!({
            "model": { "provider": "anthropic", "modelId": "claude" },
            "cwd": null,
        }),
        "unchanged fields must be omitted and Clear serialized as null"
    );

    let decoded: AgentPatch = serde_json::from_value(encoded).expect("deserialize AgentPatch");
    assert_eq!(decoded, patch);

    let mut state = AgentState {
        cwd: Some("/old".to_owned()),
        instructions: Some("keep-me".to_owned()),
        ..AgentState::default()
    };
    decoded.apply_to(&mut state);
    assert_eq!(state.model, Some(model));
    assert_eq!(state.cwd, None);
    assert_eq!(state.instructions.as_deref(), Some("keep-me"));
}

struct StubRunEndContext {
    conv_id: ConversationId,
    now_ms: u64,
    queried: Arc<AtomicBool>,
}

impl RunEndContext for StubRunEndContext {
    fn conversation_id(&self) -> ConversationId {
        self.conv_id
    }

    fn now_ms(&self) -> u64 {
        self.now_ms
    }

    fn snapshot_doc<'a>(
        &'a self,
        _address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, ExtensionError>> {
        let queried = Arc::clone(&self.queried);
        Box::pin(async move {
            queried.store(true, Ordering::SeqCst);
            Ok(None)
        })
    }

    fn get_entry(
        &self,
        _entry_id: EntryId,
    ) -> BoxFuture<'_, Result<Option<EntryRecord>, ExtensionError>> {
        Box::pin(async { Ok(None) })
    }

    fn list_entries<'a>(
        &'a self,
        _query: &'a EntryPageQuery,
    ) -> BoxFuture<'a, Result<Page<EntryRecord>, ExtensionError>> {
        Box::pin(async {
            Ok(Page {
                items: Vec::new(),
                next: None,
            })
        })
    }
}

struct AsyncRunEndHook {
    observed_now: Arc<AtomicBool>,
}

impl ExtensionHooks for AsyncRunEndHook {
    fn on_run_end<'a>(
        &'a self,
        _end: &'a RunEnd,
        ctx: &'a dyn RunEndContext,
    ) -> BoxFuture<'a, Result<(), ExtensionError>> {
        let observed_now = Arc::clone(&self.observed_now);
        Box::pin(async move {
            let addr = DocumentAddress {
                kind: "app.state".to_owned(),
                scope: pcode_contracts_core::DocumentScopeKey::Conversation(ctx.conversation_id()),
                key: None,
            };
            let _snap = ctx.snapshot_doc(&addr).await?;
            observed_now.store(ctx.now_ms() == 42_000, Ordering::SeqCst);
            Ok(())
        })
    }
}

#[test]
fn on_run_end_returns_box_future_and_awaits_run_end_context() {
    let queried = Arc::new(AtomicBool::new(false));
    let observed_now = Arc::new(AtomicBool::new(false));
    let hook = AsyncRunEndHook {
        observed_now: Arc::clone(&observed_now),
    };
    let ctx = StubRunEndContext {
        conv_id: ConversationId::new(1).expect("valid conv id"),
        now_ms: 42_000,
        queried: Arc::clone(&queried),
    };
    let end = RunEnd::Answered {
        task_id: TaskId::new(1).expect("valid task id"),
        summary: RunSummary {
            reason: RunAnswerReason::Answer,
            first: EntryId::new(1).expect("valid entry id"),
            answer: EntryId::new(2).expect("valid entry id"),
            last: EntryId::new(2).expect("valid entry id"),
        },
        cut: None,
    };

    let mut fut: BoxFuture<'_, Result<(), ExtensionError>> = hook.on_run_end(&end, &ctx);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let poll = fut.as_mut().poll(&mut cx);
    assert!(
        matches!(poll, Poll::Ready(Ok(()))),
        "expected Ready(Ok(())), got {poll:?}"
    );
    assert!(queried.load(Ordering::SeqCst));
    assert!(observed_now.load(Ordering::SeqCst));
}
