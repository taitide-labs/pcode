use std::env;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use pcode_backend_runtime::{BackendRuntime, SystemClock, wire_extensions, wire_models};
use pcode_coding_std::{
    CodingStdConfig, CodingStdExtension, ProjectTrustGate, READ_ONLY_TOOL_NAMES,
};
use pcode_contracts_core::{
    AbortScope, ConversationId, ConversationOwnership, SelectionFilter, SubmissionId,
    SubmissionStatus,
};
use pcode_durable_engine::{DocumentWatch, SubmissionRecord, WatchEnd};
use pcode_extension::{AgentPatch, ExtensionBundle, FieldPatch};
use pcode_harness_adapters::Harness;
use pcode_harness_domain::DOC_LIVE;
use pcode_harness_public::{ConversationWindow, HarnessSettings, SubmitDraft};
use pcode_model::{ModelProvider, ModelRef, ModelRouter};
use pcode_model_providers::{
    DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL, OpenAiApiMode, OpenAiConfig, OpenAiConfigError,
    OpenAiProvider,
};

use crate::args::{CliArgs, OutputMode, usage_text};
use crate::commands::output::{
    SessionStartedEvent, TurnSummary, emit_turn_output, extract_latest_assistant_text,
};
use crate::commands::stream::LiveStreamTracker;
use crate::commands::{CliError, write_json_line};

const DEFAULT_SESSION_DB_REL: &str = ".pcode/session.sqlite";
const ENV_API_KEY: &str = "OPENAI_API_KEY";
const ENV_API_MODE: &str = "PCODE_OPENAI_API";
const ENV_BASE_URL: &str = "OPENAI_BASE_URL";

const DEFAULT_SYSTEM_PROMPT: &str = "\
You are a concise, thorough software engineering agent working inside the user's repository. \
Inspect files before editing, make minimal targeted changes, verify with tools when helpful, \
and report exact results clearly.";

const DEFAULT_READ_ONLY_SYSTEM_PROMPT: &str = "\
You are a read-only software engineering agent analyzing an untrusted repository. \
You may inspect files using read, grep, find, and ls only. File edits and shell execution are disabled.";

struct TurnPlan<'a> {
    args: &'a CliArgs,
    prompt: &'a str,
    provider: Arc<dyn ModelProvider>,
    extension: Arc<dyn ExtensionBundle>,
    model_ref: &'a ModelRef,
    canonical_cwd: &'a str,
    trusted: bool,
    read_only: bool,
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
    let openai_config = resolve_openai_config(args.model.as_deref(), args.api_mode)?;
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

    let effective_config = match args.api_mode {
        Some(mode) => openai_config.with_api_mode(mode),
        None => openai_config,
    };
    let model_ref = effective_config.default_model().clone();
    let provider: Arc<dyn ModelProvider> = Arc::new(OpenAiProvider::new(effective_config)?);

    let trust_gate = ProjectTrustGate::from_env(args.trust || args.trust_save);
    let canonical_path = std::fs::canonicalize(&args.cwd).map_err(|source| {
        pcode_coding_std::LocalExecutionEnvError::InvalidWorkspaceRoot {
            path: args.cwd.clone(),
            source,
        }
    })?;
    if args.trust_save {
        trust_gate.record_trust(&canonical_path)?;
    }
    let trusted = trust_gate.evaluate(&canonical_path).is_trusted();
    let read_only = !trusted;

    if !trusted {
        let _ignored = writeln!(
            stderr,
            "warning: workspace `{}` is untrusted; running in read-only mode (AGENTS.md disabled, bash/write/edit blocked). Pass --trust or --trust-save to enable full tools.",
            canonical_path.display()
        );
        let _ignored = stderr.flush();
    }

    let coding_cfg = CodingStdConfig::new(&canonical_path)
        .with_include_context_files(trusted && !args.no_context_files)
        .with_read_only(read_only);
    let coding_ext = Arc::new(CodingStdExtension::new(coding_cfg)?);
    let canonical_cwd = coding_ext.env().root().to_string_lossy().into_owned();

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
        read_only,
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
    wire_models(
        harness,
        [(
            plan.model_ref.provider().to_owned(),
            Arc::clone(&plan.provider),
        )],
    )?;
    wire_extensions(harness, [Arc::clone(&plan.extension)])?;
    harness.reconcile_on_open().await?;

    let (conversation_id, resumed) = resolve_conversation(harness, plan.args).await?;
    harness
        .configure_agent(conversation_id, build_agent_patch(&plan))
        .await?;

    if plan.args.mode == OutputMode::Json {
        write_json_line(
            stdout,
            &SessionStartedEvent {
                event_type: "session_started",
                conversation_id: conversation_id.get(),
                model: plan.model_ref.qualified_name(),
                cwd: plan.canonical_cwd,
                trusted: plan.trusted,
                read_only: plan.read_only,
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

    let mut live_watch = harness.watch_live(conversation_id).await?;
    let mut tracker = LiveStreamTracker::new(plan.args.mode, conversation_id, live_watch.value());

    let submit_outcome = harness
        .submit(conversation_id, SubmitDraft::input_text(plan.prompt))
        .await?;

    let settled = await_submission_with_streaming(
        harness,
        conversation_id,
        submit_outcome.submission_id,
        &mut live_watch,
        &mut tracker,
        stdout,
    )
    .await?;
    drain_remaining_frames(&mut live_watch, &mut tracker, stdout)?;
    harness.wait_for_idle(conversation_id).await?;
    drain_remaining_frames(&mut live_watch, &mut tracker, stdout)?;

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
    let error_detail = if settled.status == SubmissionStatus::Unanswered {
        Some(
            tracker
                .latest_failure_detail(view.docs.get(DOC_LIVE))
                .unwrap_or_else(|| "submission settled as unanswered".to_owned()),
        )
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
            error_detail: error_detail.as_deref(),
            wrote_streamed_text: tracker.wrote_any_text,
            last_char_newline: tracker.last_char_newline,
        },
        stdout,
        stderr,
    )
}

fn build_agent_patch(plan: &TurnPlan<'_>) -> AgentPatch {
    let default_prompt = if plan.read_only {
        DEFAULT_READ_ONLY_SYSTEM_PROMPT
    } else {
        DEFAULT_SYSTEM_PROMPT
    };
    let instructions = plan
        .args
        .system_prompt
        .as_deref()
        .unwrap_or(default_prompt)
        .to_owned();
    let tools = if plan.read_only {
        FieldPatch::Set(SelectionFilter::Exact(
            READ_ONLY_TOOL_NAMES
                .iter()
                .map(|name| (*name).to_owned())
                .collect(),
        ))
    } else {
        FieldPatch::Clear
    };
    AgentPatch {
        model: FieldPatch::Set(plan.model_ref.clone()),
        cwd: FieldPatch::Set(plan.canonical_cwd.to_owned()),
        instructions: FieldPatch::Set(instructions),
        tools,
        thinking_level: plan
            .args
            .thinking
            .as_ref()
            .map_or(FieldPatch::Unchanged, |lvl| FieldPatch::Set(lvl.clone())),
        max_tokens: plan
            .args
            .max_tokens
            .map_or(FieldPatch::Unchanged, FieldPatch::Set),
        temperature: plan
            .args
            .temperature
            .map_or(FieldPatch::Unchanged, FieldPatch::Set),
        ..AgentPatch::default()
    }
}

async fn await_submission_with_streaming(
    harness: &Harness,
    conversation_id: ConversationId,
    submission_id: SubmissionId,
    live_watch: &mut DocumentWatch,
    tracker: &mut LiveStreamTracker,
    stdout: &mut dyn Write,
) -> Result<SubmissionRecord, CliError> {
    let wait_fut = harness.wait_submission(submission_id);
    tokio::pin!(wait_fut);
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    let mut watch_active = true;

    loop {
        tokio::select! {
            settled = &mut wait_fut => {
                return Ok(settled?);
            }
            _signal = &mut ctrl_c => {
                let _aborted = harness
                    .abort_conversation(conversation_id, AbortScope::IncludeBackground)
                    .await;
                return Err(CliError::Interrupted);
            }
            frame_res = live_watch.next_frame(), if watch_active => {
                match frame_res {
                    Ok(frame) => {
                        tracker.on_frame(&frame.value, stdout)?;
                    }
                    Err(WatchEnd::Lagged) => {
                        if let Ok(new_watch) = harness.watch_live(conversation_id).await {
                            *live_watch = new_watch;
                            tracker.on_frame(live_watch.value(), stdout)?;
                        } else {
                            watch_active = false;
                        }
                    }
                    Err(WatchEnd::Stopped | WatchEnd::Ended | WatchEnd::Failed { .. }) => {
                        watch_active = false;
                    }
                }
            }
        }
    }
}

fn drain_remaining_frames(
    live_watch: &mut DocumentWatch,
    tracker: &mut LiveStreamTracker,
    stdout: &mut dyn Write,
) -> Result<(), CliError> {
    while let Some(Ok(frame)) = live_watch.try_next_frame() {
        tracker.on_frame(&frame.value, stdout)?;
    }
    Ok(())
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
    let fresh_id = harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await?;
    Ok((fresh_id, false))
}

fn resolve_openai_config(
    model_override: Option<&str>,
    api_mode_override: Option<OpenAiApiMode>,
) -> Result<OpenAiConfig, CliError> {
    let config = resolve_openai_base_config(model_override)?;
    if let Some(mode) = api_mode_override {
        return Ok(config.with_api_mode(mode));
    }
    match env::var(ENV_API_MODE) {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(config);
            }
            let mode = match trimmed {
                "responses" => OpenAiApiMode::Responses,
                "completions" => OpenAiApiMode::Completions,
                other => {
                    return Err(CliError::InvalidArgs {
                        detail: format!(
                            "invalid `{ENV_API_MODE}` value `{other}`; expected `responses` or `completions`"
                        ),
                    });
                }
            };
            Ok(config.with_api_mode(mode))
        }
        Err(env::VarError::NotPresent) => Ok(config),
        Err(env::VarError::NotUnicode(_)) => Err(CliError::InvalidArgs {
            detail: format!("`{ENV_API_MODE}` must be valid UTF-8"),
        }),
    }
}

fn resolve_openai_base_config(
    model_override: Option<&str>,
) -> Result<OpenAiConfig, OpenAiConfigError> {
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
