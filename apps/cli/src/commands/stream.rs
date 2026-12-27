use std::collections::BTreeSet;
use std::io::Write;

use pcode_contracts_core::{ConversationId, TaskId};
use pcode_harness_domain::{LiveState, RunFailure, ToolSlotStatus};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::args::OutputMode;
use crate::commands::{CliError, write_json_line};

#[derive(Debug, Serialize)]
struct TextDeltaEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    conversation_id: u64,
    delta: &'a str,
}

#[derive(Debug, Serialize)]
struct ToolStartEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    conversation_id: u64,
    call_id: &'a str,
    tool_name: &'a str,
}

#[derive(Debug, Serialize)]
struct ToolEndEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    conversation_id: u64,
    call_id: &'a str,
    tool_name: &'a str,
}

#[derive(Debug)]
pub(crate) struct LiveStreamTracker {
    mode: OutputMode,
    conversation_id: ConversationId,
    streamed_text_len: usize,
    emitted_tool_starts: BTreeSet<String>,
    emitted_tool_ends: BTreeSet<String>,
    baseline_failure_task: Option<TaskId>,
    latest_failure: Option<RunFailure>,
    pub(crate) wrote_any_text: bool,
    pub(crate) last_char_newline: bool,
}

impl LiveStreamTracker {
    pub(crate) fn new(
        mode: OutputMode,
        conversation_id: ConversationId,
        initial_live: &Map<String, Value>,
    ) -> Self {
        let initial_state = decode_live_state(initial_live);
        let baseline_failure_task = initial_state
            .as_ref()
            .and_then(|state| state.run_failure.as_ref().map(|f| f.task_id));
        Self {
            mode,
            conversation_id,
            streamed_text_len: 0,
            emitted_tool_starts: BTreeSet::new(),
            emitted_tool_ends: BTreeSet::new(),
            baseline_failure_task,
            latest_failure: None,
            wrote_any_text: false,
            last_char_newline: true,
        }
    }

    pub(crate) fn on_frame(
        &mut self,
        doc: &Map<String, Value>,
        stdout: &mut dyn Write,
    ) -> Result<(), CliError> {
        let Some(live) = decode_live_state(doc) else {
            return Ok(());
        };
        if let Some(ref failure) = live.run_failure
            && self.baseline_failure_task != Some(failure.task_id)
        {
            self.latest_failure = Some(failure.clone());
        }
        self.emit_text_delta(&live, stdout)?;
        self.emit_tool_events(&live, stdout)?;
        Ok(())
    }

    pub(crate) fn latest_failure_detail(
        &self,
        fallback_doc: Option<&Map<String, Value>>,
    ) -> Option<String> {
        if let Some(ref failure) = self.latest_failure {
            return Some(format_run_failure(failure));
        }
        let doc = fallback_doc?;
        let state = decode_live_state(doc)?;
        let failure = state.run_failure?;
        if self.baseline_failure_task == Some(failure.task_id) {
            return None;
        }
        Some(format_run_failure(&failure))
    }

    fn emit_text_delta(
        &mut self,
        live: &LiveState,
        stdout: &mut dyn Write,
    ) -> Result<(), CliError> {
        let Some(ref msg) = live.generation_message else {
            self.streamed_text_len = 0;
            return Ok(());
        };
        let text = msg.text_content();
        if text.is_empty() {
            return Ok(());
        }
        if text.len() < self.streamed_text_len || !text.is_char_boundary(self.streamed_text_len) {
            self.streamed_text_len = 0;
        }
        let Some(delta) = text.get(self.streamed_text_len..) else {
            return Ok(());
        };
        if delta.is_empty() {
            return Ok(());
        }
        self.streamed_text_len = text.len();
        self.wrote_any_text = true;
        self.last_char_newline = delta.ends_with('\n');
        match self.mode {
            OutputMode::Text => {
                stdout.write_all(delta.as_bytes())?;
                stdout.flush()?;
            }
            OutputMode::Json => {
                write_json_line(
                    stdout,
                    &TextDeltaEvent {
                        event_type: "text_delta",
                        conversation_id: self.conversation_id.get(),
                        delta,
                    },
                )?;
            }
        }
        Ok(())
    }

    fn emit_tool_events(
        &mut self,
        live: &LiveState,
        stdout: &mut dyn Write,
    ) -> Result<(), CliError> {
        if self.mode != OutputMode::Json {
            return Ok(());
        }
        for slot in &live.tools {
            let active = matches!(
                slot.status,
                ToolSlotStatus::Running | ToolSlotStatus::Sleeping | ToolSlotStatus::Waiting
            );
            let done = slot.status == ToolSlotStatus::Done;
            if (active || done) && self.emitted_tool_starts.insert(slot.call_id.clone()) {
                write_json_line(
                    stdout,
                    &ToolStartEvent {
                        event_type: "tool_start",
                        conversation_id: self.conversation_id.get(),
                        call_id: &slot.call_id,
                        tool_name: &slot.tool_name,
                    },
                )?;
            }
            if done && self.emitted_tool_ends.insert(slot.call_id.clone()) {
                write_json_line(
                    stdout,
                    &ToolEndEvent {
                        event_type: "tool_end",
                        conversation_id: self.conversation_id.get(),
                        call_id: &slot.call_id,
                        tool_name: &slot.tool_name,
                    },
                )?;
            }
        }
        Ok(())
    }
}

pub(crate) fn decode_live_state(doc: &Map<String, Value>) -> Option<LiveState> {
    let val = Value::Object(doc.clone());
    serde_json::from_value(val).ok()
}

pub(crate) fn format_run_failure(failure: &RunFailure) -> String {
    match failure.detail {
        Some(ref detail) if !detail.trim().is_empty() => {
            format!("{}: {}", failure.reason.as_str(), detail.trim())
        }
        Some(_) | None => failure.reason.as_str().to_owned(),
    }
}
