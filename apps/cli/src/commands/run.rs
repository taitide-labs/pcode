use std::env;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use pcode_backend_runtime::{BackendRuntime, SystemClock, wire_extensions, wire_models};
use pcode_coding_std::{CodingStdConfig, CodingStdExtension, ProjectTrustGate};
use pcode_contracts_core::{ConversationId, EntryId, EntryRecord, ModelMessage, SubmissionStatus};
use pcode_extension::{AgentPatch, ExtensionBundle, FieldPatch};
use pcode_harness_adapters::Harness;
use pcode_harness_public::{ConversationWindow, HarnessSettings, SubmitDraft, UsageState};
use pcode_model::{ModelProvider, ModelRef, ModelRouter};
use pcode_model_providers::{
    DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL, OpenAiChatCompletionsProvider, OpenAiConfig,
    OpenAiConfigError,
};
use serde::Serialize;

use crate::args::{CliArgs, OutputMode, usage_text};
use crate::commands::{CliError, write_json_line};

const DEFAULT_SESSION_DB_REL: &str = ".pcode/session.sqlite";
const ENV_API_KEY: &str = "OPENAI_API_KEY";
const ENV_BASE_URL: &str = "OPENAI_BASE_URL";

#[derive(Debug, Serialize)]
struct SessionStartedEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    conversation_id: u64,
    model: String,
    cwd: &'a str,
    trusted: bool,
    resumed: bool,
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

struct TurnPlan<'a> {
    args: &'a CliArgs,
    prompt: &'a str,
    provider: Arc<dyn ModelProvider>,
    extension: Arc<dyn ExtensionBundle>,
    model_ref: &'a ModelRef,
    canonical_cwd: &'a str,
    trusted: bool,
}

struct TurnSummary<'a> {
    mode: OutputMode,
    conversation_id: ConversationId,
    submission_id: u64,
    status: SubmissionStatus,
    usage: &'a UsageState,
    assistant_text: Option<&'a str>,
}

pub async fn run_with_io(
    args: &CliArgs,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<(), CliError> {
    if args.help {
        stdout.write_all(usage_text().as_bytes())?;
        stdout.flush()?;
        return Ok(());
    }
    let openai_config = resolve_openai_config(args.model.as_deref())?;
    run_with_openai_config_and_io(args, openai_config, stdout, stderr).await
}

pub async fn run_with_openai_config_and_io(
    args: &CliArgs,
    openai_config: OpenAiConfig,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<(), CliError> {
    if args.help {
        stdout.write_all(usage_text().as_bytes())?;
        stdout.flush()?;
        return Ok(());
    }
    let Some(ref prompt) = args.prompt else {
        return Err(CliError::MissingPrompt);
    };
    if prompt.trim().is_empty() {
        return Err(CliError::MissingPrompt);
    }

    let model_ref = openai_config.default_model().clone();
    let provider: Arc<dyn ModelProvider> =
        Arc::new(OpenAiChatCompletionsProvider::new(openai_config)?);

    let coding_cfg =
        CodingStdConfig::new(&args.cwd).with_include_context_files(!args.no_context_files);
    let coding_ext = Arc::new(CodingStdExtension::new(coding_cfg)?);
    let canonical_cwd = coding_ext.env().root().to_string_lossy().into_owned();
    let trusted = ProjectTrustGate::from_env(args.trust)
        .evaluate(coding_ext.env().root())
        .is_trusted();

    let runtime = open_runtime(args, &coding_ext, &model_ref)?;
    let extension: Arc<dyn ExtensionBundle> = coding_ext;
    let plan = TurnPlan {
        args,
        prompt,
        provider,
        extension,
        model_ref: &model_ref,
        canonical_cwd: &canonical_cwd,
        trusted,
    };
    let run_res = execute_turn(&runtime, plan, stdout, stderr).await;
    let close_res = runtime.close().await;
    match run_res {
        Ok(()) => Ok(close_res?),
        Err(err) => Err(err),
    }
}

fn open_runtime(
    args: &CliArgs,
    coding_ext: &CodingStdExtension,
    model_ref: &ModelRef,
) -> Result<BackendRuntime, CliError> {
    let settings = HarnessSettings {
        default_model: model_ref.clone(),
        ..HarnessSettings::default()
    };
    let clock = Arc::new(SystemClock);
    if args.no_session {
        return Ok(BackendRuntime::open_in_memory(
            clock,
            ModelRouter::new(),
            settings,
        )?);
    }
    let db_path = args
        .db
        .clone()
        .unwrap_or_else(|| coding_ext.env().root().join(DEFAULT_SESSION_DB_REL));
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|source| CliError::SessionDir {
            path: PathBuf::from(parent),
            source,
        })?;
    }
    Ok(BackendRuntime::open_sqlite(
        &db_path,
        clock,
        ModelRouter::new(),
        settings,
    )?)
}

async fn execute_turn(
    runtime: &BackendRuntime,
    plan: TurnPlan<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<(), CliError> {
    let harness = runtime.harness();
    harness.reconcile_on_open().await?;
    wire_models(
        harness,
        [(plan.model_ref.provider().to_owned(), plan.provider)],
    )?;
    wire_extensions(harness, [plan.extension])?;

    let (conversation_id, resumed) = resolve_conversation(harness, plan.args).await?;
    let patch = AgentPatch {
        model: FieldPatch::Set(plan.model_ref.clone()),
        cwd: FieldPatch::Set(plan.canonical_cwd.to_owned()),
        max_tokens: plan
            .args
            .max_tokens
            .map_or(FieldPatch::Unchanged, FieldPatch::Set),
        temperature: plan
            .args
            .temperature
            .map_or(FieldPatch::Unchanged, FieldPatch::Set),
        ..AgentPatch::default()
    };
    harness.configure_agent(conversation_id, patch).await?;

    if plan.args.mode == OutputMode::Json {
        write_json_line(
            stdout,
            &SessionStartedEvent {
                event_type: "session_started",
                conversation_id: conversation_id.get(),
                model: plan.model_ref.qualified_name(),
                cwd: plan.canonical_cwd,
                trusted: plan.trusted,
                resumed,
            },
        )?;
    }

    let pre_submit_last_entry = harness
        .conversation_view(conversation_id, ConversationWindow::default())
        .await?
        .entries
        .last()
        .map(|entry| entry.id);

    let submit_outcome = harness
        .submit(conversation_id, SubmitDraft::input_text(plan.prompt))
        .await?;
    let settled = harness
        .wait_submission(submit_outcome.submission_id)
        .await?;
    harness.wait_for_idle(conversation_id).await?;

    let view = harness
        .conversation_view(conversation_id, ConversationWindow::default())
        .await?;
    let usage = harness.usage(conversation_id).await?;
    let after_entry_id = submit_outcome.entry_id.or(pre_submit_last_entry);
    let assistant_text = if settled.status == SubmissionStatus::Done {
        extract_latest_assistant_text(&view.entries, after_entry_id)
    } else {
        None
    };

    emit_turn_output(
        &TurnSummary {
            mode: plan.args.mode,
            conversation_id,
            submission_id: settled.id.get(),
            status: settled.status,
            usage: &usage,
            assistant_text: assistant_text.as_deref(),
        },
        stdout,
        stderr,
    )
}

async fn resolve_conversation(
    harness: &Harness,
    args: &CliArgs,
) -> Result<(ConversationId, bool), CliError> {
    if let Some(target_id) = args.resume {
        let found = harness
            .session()
            .get_conversation(target_id)
            .await
            .map_err(pcode_harness_domain::HarnessError::Session)?;
        if found.is_none() {
            return Err(CliError::ConversationNotFound { id: target_id });
        }
        return Ok((target_id, true));
    }
    if args.continue_latest {
        let conversations = harness
            .session()
            .scan_all_conversations()
            .await
            .map_err(pcode_harness_domain::HarnessError::Session)?;
        let latest_root = conversations
            .into_iter()
            .filter(|rec| rec.parent.is_none() && rec.owner.is_none())
            .map(|rec| rec.id)
            .max();
        let Some(target_id) = latest_root else {
            return Err(CliError::NoConversationToContinue);
        };
        return Ok((target_id, true));
    }
    let root_id = harness.root().await?;
    Ok((root_id, false))
}

fn resolve_openai_config(model_override: Option<&str>) -> Result<OpenAiConfig, OpenAiConfigError> {
    let Some(model) = model_override else {
        return OpenAiConfig::from_env();
    };
    let base_url = match env::var(ENV_BASE_URL) {
        Ok(val) => val,
        Err(env::VarError::NotPresent) => DEFAULT_OPENAI_BASE_URL.to_owned(),
        Err(env::VarError::NotUnicode(_)) => return Err(OpenAiConfigError::InvalidBaseUrlEncoding),
    };
    let api_key = match env::var(ENV_API_KEY) {
        Ok(val) => {
            let trimmed = val.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_owned())
            }
        }
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => return Err(OpenAiConfigError::InvalidApiKeyEncoding),
    };
    let chosen_model = if model.trim().is_empty() {
        DEFAULT_OPENAI_MODEL
    } else {
        model
    };
    OpenAiConfig::new(base_url, api_key, chosen_model)
}

fn extract_latest_assistant_text(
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

fn emit_turn_output(
    summary: &TurnSummary<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<(), CliError> {
    let unanswered = summary.status == SubmissionStatus::Unanswered;
    let error_msg = unanswered.then_some("submission settled as unanswered");

    match summary.mode {
        OutputMode::Text => {
            if let Some(text) = summary.assistant_text {
                stdout.write_all(text.as_bytes())?;
                if !text.ends_with('\n') {
                    stdout.write_all(b"\n")?;
                }
                stdout.flush()?;
            }
            if unanswered {
                stderr.write_all(b"error: submission settled as unanswered\n")?;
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
                    error: error_msg,
                },
            )?;
        }
    }

    if unanswered {
        Err(CliError::SubmissionUnanswered {
            submission_id: summary.submission_id,
        })
    } else {
        Ok(())
    }
}
