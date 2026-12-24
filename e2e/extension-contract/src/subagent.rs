use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    AbortScope, BoxFuture, ConversationId, EntryId, EntryPageQuery, ExtensionBundle,
    ExtensionError, ExtensionMetadata, ExtensionSubmitDraft, HookContext, OnAbortPolicy,
    ReplayPolicy, ScanOrder, SignalKey, SignalSpec, SignalState, SubmissionNotify, ToolControl,
    ToolDescriptor, ToolExecutionContext, ToolExecutionOutput, ToolHandler, ToolPark,
    ToolWrapContext, WhenBusy, WhenIdle,
};
use pcode_model::{AssistantStopReason, ModelMessage, ToolResultContentBlock, UserContentBlock};
use serde_json::json;
use std::sync::Arc;

#[derive(Debug)]
pub struct SubagentExtension;

impl SubagentExtension {
    pub const SIGNAL_STEER: &'static str = "subagent.steer";
    pub const SIGNAL_ABORT: &'static str = "subagent.abort";
    pub const SIGNAL_CTRL_KEY: &'static str = "ctrl";
}

struct SubagentTool;

struct SubagentCheckpoint {
    child_cid: ConversationId,
    active_notify_key: String,
    turn: u64,
    steered: bool,
}

impl SubagentCheckpoint {
    fn parse(value: &JsonValue) -> Result<Self, ExtensionError> {
        let raw_cid = value
            .get("childConversationId")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| ExtensionError::invalid_input("missing childConversationId"))?;
        let child_cid = ConversationId::new(raw_cid)
            .ok_or_else(|| ExtensionError::invalid_input("invalid childConversationId"))?;
        let active_notify_key = value
            .get("activeNotifyKey")
            .and_then(JsonValue::as_str)
            .unwrap_or("turn-1")
            .to_owned();
        let turn = value.get("turn").and_then(JsonValue::as_u64).unwrap_or(1);
        let steered = value
            .get("steered")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        Ok(Self {
            child_cid,
            active_notify_key,
            turn,
            steered,
        })
    }

    fn to_json(&self) -> JsonValue {
        json!({
            "childConversationId": self.child_cid.get(),
            "activeNotifyKey": self.active_notify_key,
            "turn": self.turn,
            "steered": self.steered,
        })
    }
}

fn any_signal_spec(name: &str) -> Result<SignalSpec, ExtensionError> {
    SignalSpec::new(name, 1, Arc::new(|_| true), None)
        .map_err(|err| ExtensionError::invalid_input(err.to_string()))
}

fn signal_key(name: &str, key: &str) -> Result<SignalKey, ExtensionError> {
    SignalKey::new(name, key).map_err(|err| ExtensionError::invalid_input(err.to_string()))
}

fn extract_answer_entry_id(signal: &SignalState) -> Option<EntryId> {
    match signal {
        SignalState::Value { value } => value
            .get("answerEntryId")
            .and_then(JsonValue::as_u64)
            .and_then(EntryId::new),
        SignalState::Expired => None,
    }
}

fn extract_assistant_text_from_entry(entry: &pcode_extension::EntryRecord) -> Option<String> {
    let messages = entry.model.as_ref()?;
    for msg in messages.iter().rev() {
        if let ModelMessage::Assistant(assistant) = msg
            && matches!(
                assistant.stop_reason,
                AssistantStopReason::Stop | AssistantStopReason::Length
            )
        {
            let text = assistant.text_content();
            if !text.is_empty() {
                return Some(text);
            }
        }
    }
    None
}

async fn read_final_assistant_reply(
    ctx: &ToolExecutionContext<'_>,
    child_cid: ConversationId,
    preferred_entry_id: Option<EntryId>,
) -> Result<Option<String>, ExtensionError> {
    let query = EntryPageQuery {
        min_entry_id: None,
        max_entry_id: None,
        order: ScanOrder::Descending,
        limit: 100,
        cursor: None,
    };
    let page = ctx.conversation_entries(child_cid, &query).await?;
    if let Some(target_eid) = preferred_entry_id
        && let Some(entry) = page.items.iter().find(|e| e.id == target_eid)
        && let Some(text) = extract_assistant_text_from_entry(entry)
    {
        return Ok(Some(text));
    }
    for entry in &page.items {
        if let Some(text) = extract_assistant_text_from_entry(entry) {
            return Ok(Some(text));
        }
    }
    Ok(None)
}

fn build_submit_draft(
    prompt: String,
    when_busy: WhenBusy,
    task_id: pcode_extension::TaskId,
    notify_key: String,
) -> ExtensionSubmitDraft {
    ExtensionSubmitDraft::Input {
        content: vec![UserContentBlock::text(prompt)],
        request_id: None,
        when_busy,
        when_idle: WhenIdle::Start,
        on_abort: OnAbortPolicy::Withdraw,
        entry_kind: None,
        entry_data: None,
        notify: Some(SubmissionNotify {
            task_id,
            key: notify_key,
        }),
    }
}

fn build_sleep_park(
    cp: &SubagentCheckpoint,
    ctx: &ToolExecutionContext<'_>,
) -> Result<ToolExecutionOutput, ExtensionError> {
    let mut signals = vec![
        signal_key("sys.submission-settled", &cp.active_notify_key)?,
        signal_key(
            SubagentExtension::SIGNAL_ABORT,
            SubagentExtension::SIGNAL_CTRL_KEY,
        )?,
    ];
    if !cp.steered {
        signals.push(signal_key(
            SubagentExtension::SIGNAL_STEER,
            SubagentExtension::SIGNAL_CTRL_KEY,
        )?);
    }
    Ok(ToolExecutionOutput::Park(ctx.park(ToolPark::Sleep {
        checkpoint: cp.to_json(),
        until: None,
        signals,
    })))
}

async fn handle_abort_signal(
    cp: &SubagentCheckpoint,
    ctx: &ToolExecutionContext<'_>,
) -> Result<Option<ToolExecutionOutput>, ExtensionError> {
    let abort_spec = any_signal_spec(SubagentExtension::SIGNAL_ABORT)?;
    if ctx
        .read_signal(&abort_spec, SubagentExtension::SIGNAL_CTRL_KEY)
        .await?
        .is_none()
    {
        return Ok(None);
    }
    ctx.abort_conversation(cp.child_cid, AbortScope::ForegroundOnly)
        .await?;
    ctx.wait_for_idle(cp.child_cid).await?;
    let last_reply = read_final_assistant_reply(ctx, cp.child_cid, None).await?;
    Ok(Some(ToolExecutionOutput::Result {
        output: Some(vec![ToolResultContentBlock::text("subagent aborted")]),
        structured_output: None,
        details: Some(json!({
            "childConversationId": cp.child_cid.get(),
            "status": "aborted",
            "turns": cp.turn,
            "steered": cp.steered,
            "lastReply": last_reply,
        })),
        diagnostics: Vec::new(),
        usage: None,
        is_error: false,
        control: ToolControl::default(),
    }))
}

async fn handle_steer_signal(
    cp: &SubagentCheckpoint,
    ctx: &ToolExecutionContext<'_>,
) -> Result<Option<ToolExecutionOutput>, ExtensionError> {
    if cp.steered {
        return Ok(None);
    }
    let steer_spec = any_signal_spec(SubagentExtension::SIGNAL_STEER)?;
    let Some(SignalState::Value { value }) = ctx
        .read_signal(&steer_spec, SubagentExtension::SIGNAL_CTRL_KEY)
        .await?
    else {
        return Ok(None);
    };
    let steer_text = value
        .get("text")
        .and_then(JsonValue::as_str)
        .unwrap_or("continue")
        .to_owned();
    let notify_key = "turn-steer".to_owned();
    let _sub = ctx
        .submit(
            cp.child_cid,
            build_submit_draft(
                steer_text,
                WhenBusy::Steer,
                ctx.task_id(),
                notify_key.clone(),
            ),
        )
        .await?;
    let next_cp = SubagentCheckpoint {
        child_cid: cp.child_cid,
        active_notify_key: notify_key,
        turn: cp.turn.saturating_add(1),
        steered: true,
    };
    Ok(Some(build_sleep_park(&next_cp, ctx)?))
}

async fn handle_resumed_subagent(
    arguments: &JsonObject,
    cp: SubagentCheckpoint,
    ctx: &ToolExecutionContext<'_>,
) -> Result<ToolExecutionOutput, ExtensionError> {
    if let Some(aborted) = handle_abort_signal(&cp, ctx).await? {
        return Ok(aborted);
    }
    if let Some(steered) = handle_steer_signal(&cp, ctx).await? {
        return Ok(steered);
    }

    let settled_spec = any_signal_spec("sys.submission-settled")?;
    let Some(settled_sig) = ctx
        .read_signal(&settled_spec, &cp.active_notify_key)
        .await?
    else {
        return build_sleep_park(&cp, ctx);
    };

    if cp.turn == 1
        && !cp.steered
        && let Some(follow_up) = arguments.get("followUpPrompt").and_then(JsonValue::as_str)
    {
        let notify_key = "turn-2".to_owned();
        let _sub = ctx
            .submit(
                cp.child_cid,
                build_submit_draft(
                    follow_up.to_owned(),
                    WhenBusy::FollowUp,
                    ctx.task_id(),
                    notify_key.clone(),
                ),
            )
            .await?;
        let next_cp = SubagentCheckpoint {
            child_cid: cp.child_cid,
            active_notify_key: notify_key,
            turn: 2,
            steered: false,
        };
        return build_sleep_park(&next_cp, ctx);
    }

    let answer_eid = extract_answer_entry_id(&settled_sig);
    let reply = read_final_assistant_reply(ctx, cp.child_cid, answer_eid)
        .await?
        .ok_or_else(|| {
            ExtensionError::execution("child conversation settled without assistant reply entry")
        })?;
    Ok(ToolExecutionOutput::Result {
        output: Some(vec![ToolResultContentBlock::text(reply)]),
        structured_output: None,
        details: Some(json!({
            "childConversationId": cp.child_cid.get(),
            "status": "completed",
            "turns": cp.turn,
            "steered": cp.steered,
        })),
        diagnostics: Vec::new(),
        usage: None,
        is_error: false,
        control: ToolControl::default(),
    })
}

impl ToolHandler for SubagentTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "subagent".to_owned(),
            description: "Delegates a multi-turn subtask to a durable child conversation"
                .to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["prompt"],
                "properties": {
                    "prompt": { "type": "string" },
                    "followUpPrompt": { "type": "string" },
                    "conversationId": { "type": "integer" }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async move {
            if let Some(raw_cp) = ctx.checkpoint() {
                let cp = SubagentCheckpoint::parse(raw_cp)?;
                return handle_resumed_subagent(arguments, cp, ctx).await;
            }

            let prompt = arguments
                .get("prompt")
                .and_then(JsonValue::as_str)
                .unwrap_or("")
                .to_owned();
            let child_cid = match arguments
                .get("conversationId")
                .and_then(JsonValue::as_u64)
                .and_then(ConversationId::new)
            {
                Some(existing) => existing,
                None => ctx.create_owned_conversation(None).await?,
            };
            let notify_key = "turn-1".to_owned();
            let _sub = ctx
                .submit(
                    child_cid,
                    build_submit_draft(
                        prompt,
                        WhenBusy::FollowUp,
                        ctx.task_id(),
                        notify_key.clone(),
                    ),
                )
                .await?;
            let cp = SubagentCheckpoint {
                child_cid,
                active_notify_key: notify_key,
                turn: 1,
                steered: false,
            };
            build_sleep_park(&cp, ctx)
        })
    }
}

impl ExtensionBundle for SubagentExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "subagent".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(SubagentTool)]
    }
}
