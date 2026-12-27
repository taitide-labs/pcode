use std::io::Write;

use pcode_contracts_core::{ConversationId, EntryId, EntryRecord, ModelMessage, SubmissionStatus};
use pcode_harness_public::UsageState;
use serde::Serialize;

use crate::args::OutputMode;
use crate::commands::{CliError, write_json_line};

#[derive(Debug, Serialize)]
pub(crate) struct SessionStartedEvent<'a> {
    #[serde(rename = "type")]
    pub(crate) event_type: &'static str,
    pub(crate) conversation_id: u64,
    pub(crate) model: String,
    pub(crate) cwd: &'a str,
    pub(crate) trusted: bool,
    pub(crate) read_only: bool,
    pub(crate) resumed: bool,
}

#[derive(Debug, Serialize)]
struct AssistantMessageEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    conversation_id: u64,
    text: &'a str,
}

#[derive(Debug, Serialize)]
struct TurnCompletedEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    conversation_id: u64,
    submission_id: u64,
    status: &'static str,
    usage: &'a UsageState,
    text: Option<&'a str>,
    error: Option<&'a str>,
}

pub(crate) struct TurnSummary<'a> {
    pub(crate) mode: OutputMode,
    pub(crate) conversation_id: ConversationId,
    pub(crate) submission_id: u64,
    pub(crate) status: SubmissionStatus,
    pub(crate) usage: &'a UsageState,
    pub(crate) assistant_text: Option<&'a str>,
    pub(crate) error_detail: Option<&'a str>,
    pub(crate) wrote_streamed_text: bool,
    pub(crate) last_char_newline: bool,
}

pub(crate) fn extract_latest_assistant_text(
    entries: &[EntryRecord],
    after_entry_id: Option<EntryId>,
) -> Option<String> {
    for entry in entries.iter().rev() {
        if let Some(boundary) = after_entry_id
            && entry.id <= boundary
        {
            continue;
        }
        if entry.kind != "sys.assistant" {
            continue;
        }
        let Some(ref messages) = entry.model else {
            continue;
        };
        let mut combined = String::new();
        for message in messages {
            if let ModelMessage::Assistant(assistant) = message {
                combined.push_str(&assistant.text_content());
            }
        }
        if !combined.is_empty() {
            return Some(combined);
        }
    }
    None
}

pub(crate) fn emit_turn_output(
    summary: &TurnSummary<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<(), CliError> {
    let unanswered = summary.status == SubmissionStatus::Unanswered;

    match summary.mode {
        OutputMode::Text => {
            if summary.wrote_streamed_text {
                if !summary.last_char_newline {
                    stdout.write_all(b"\n")?;
                }
                stdout.flush()?;
            } else if let Some(text) = summary.assistant_text {
                stdout.write_all(text.as_bytes())?;
                if !text.ends_with('\n') {
                    stdout.write_all(b"\n")?;
                }
                stdout.flush()?;
            }
            if let Some(detail) = summary.error_detail {
                writeln!(stderr, "error: {detail}")?;
                stderr.flush()?;
            }
        }
        OutputMode::Json => {
            if let Some(text) = summary.assistant_text {
                write_json_line(
                    stdout,
                    &AssistantMessageEvent {
                        event_type: "assistant_message",
                        conversation_id: summary.conversation_id.get(),
                        text,
                    },
                )?;
            }
            write_json_line(
                stdout,
                &TurnCompletedEvent {
                    event_type: "turn_completed",
                    conversation_id: summary.conversation_id.get(),
                    submission_id: summary.submission_id,
                    status: summary.status.as_str(),
                    usage: summary.usage,
                    text: summary.assistant_text,
                    error: summary.error_detail,
                },
            )?;
        }
    }

    if unanswered {
        Err(CliError::SubmissionUnanswered {
            submission_id: summary.submission_id,
            detail: summary
                .error_detail
                .unwrap_or("submission settled as unanswered")
                .to_owned(),
        })
    } else {
        Ok(())
    }
}
