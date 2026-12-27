use std::ffi::OsString;
use std::path::PathBuf;

use pcode_contracts_core::ConversationId;
use pcode_extension::SamplingTemperature;
use pcode_model_providers::OpenAiApiMode;

use crate::commands::CliError;

const USAGE: &str = "\
Usage: pcode-cli [OPTIONS] [PROMPT]

Options:
  -p, --print <PROMPT>         Prompt to execute headlessly (use `-` to read from stdin)
      --mode <text|json>       Output format (default: text)
      --cwd <DIR>              Workspace root directory (default: current directory)
      --db <PATH>              SQLite session database path (default: <cwd>/.pcode/session.sqlite)
      --no-session             Run with an ephemeral in-memory session
      --resume <ID>            Resume an existing conversation ID
      --continue               Continue the most recent root conversation
      --model <REF>            Model identifier (overrides PCODE_MODEL)
      --api <MODE>             OpenAI API mode: responses or completions (overrides PCODE_OPENAI_API)
      --system-prompt <TEXT>   Override default coding system prompt
      --thinking <LEVEL>       Thinking/reasoning level (e.g. low, medium, high)
      --max-tokens <N>         Maximum output tokens per turn
      --temperature <F>        Sampling temperature
      --trust                  Mark the project directory trusted for this run
      --trust-save             Trust and persist the directory in the trust ledger
      --no-context-files       Disable AGENTS.md / CLAUDE.md discovery
  -h, --help                   Show this help text
";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[expect(clippy::exhaustive_enums, reason = "closed two-way CLI output format")]
pub enum OutputMode {
    #[default]
    Text,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat CLI flags mirroring command-line switches"
)]
pub struct CliArgs {
    pub prompt: Option<String>,
    pub mode: OutputMode,
    pub cwd: PathBuf,
    pub db: Option<PathBuf>,
    pub no_session: bool,
    pub resume: Option<ConversationId>,
    pub continue_latest: bool,
    pub model: Option<String>,
    pub api_mode: Option<OpenAiApiMode>,
    pub system_prompt: Option<String>,
    pub thinking: Option<String>,
    pub max_tokens: Option<usize>,
    pub temperature: Option<SamplingTemperature>,
    pub trust: bool,
    pub trust_save: bool,
    pub no_context_files: bool,
    pub help: bool,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            prompt: None,
            mode: OutputMode::Text,
            cwd: PathBuf::from("."),
            db: None,
            no_session: false,
            resume: None,
            continue_latest: false,
            model: None,
            api_mode: None,
            system_prompt: None,
            thinking: None,
            max_tokens: None,
            temperature: None,
            trust: false,
            trust_save: false,
            no_context_files: false,
            help: false,
        }
    }
}

#[must_use]
pub const fn usage_text() -> &'static str {
    USAGE
}

pub fn parse_args<I, S>(iter: I) -> Result<CliArgs, CliError>
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let mut args = CliArgs::default();
    let mut iter = iter.into_iter().map(Into::into);
    let mut positional = Vec::new();
    let mut stop_flags = false;

    while let Some(raw) = iter.next() {
        if stop_flags {
            positional.push(os_to_string(raw, "prompt")?);
            continue;
        }
        let flag = os_to_string(raw, "argument")?;
        if flag == "--" {
            stop_flags = true;
            continue;
        }
        if flag == "-" {
            positional.push(flag);
            continue;
        }
        let (name, inline_val) = split_long_flag(&flag);
        if apply_flag(&mut args, name, inline_val, &mut iter)? {
            continue;
        }
        if flag.starts_with('-') {
            return Err(CliError::InvalidArgs {
                detail: format!("unknown flag `{flag}`"),
            });
        }
        positional.push(flag);
    }

    if args.prompt.is_none() && !positional.is_empty() {
        args.prompt = Some(positional.join(" "));
    } else if !positional.is_empty() {
        return Err(CliError::InvalidArgs {
            detail: "cannot pass both --print and positional prompt arguments".to_owned(),
        });
    }

    validate_args(&args)?;
    Ok(args)
}

fn split_long_flag(flag: &str) -> (&str, Option<&str>) {
    if flag.starts_with("--")
        && let Some((name, val)) = flag.split_once('=')
    {
        return (name, Some(val));
    }
    (flag, None)
}

fn apply_flag(
    args: &mut CliArgs,
    name: &str,
    inline_val: Option<&str>,
    iter: &mut impl Iterator<Item = OsString>,
) -> Result<bool, CliError> {
    match name {
        "-h" | "--help" => {
            ensure_no_inline_value(name, inline_val)?;
            args.help = true;
        }
        "--no-session" => {
            ensure_no_inline_value(name, inline_val)?;
            args.no_session = true;
        }
        "--continue" => {
            ensure_no_inline_value(name, inline_val)?;
            args.continue_latest = true;
        }
        "--trust" => {
            ensure_no_inline_value(name, inline_val)?;
            args.trust = true;
        }
        "--trust-save" => {
            ensure_no_inline_value(name, inline_val)?;
            args.trust_save = true;
            args.trust = true;
        }
        "--no-context-files" => {
            ensure_no_inline_value(name, inline_val)?;
            args.no_context_files = true;
        }
        "-p" | "--print" => {
            args.prompt = Some(take_value(iter, inline_val, "--print")?);
        }
        "--mode" => {
            let value = take_value(iter, inline_val, "--mode")?;
            args.mode = parse_mode(&value)?;
        }
        "--cwd" => {
            args.cwd = PathBuf::from(take_value(iter, inline_val, "--cwd")?);
        }
        "--db" => {
            args.db = Some(PathBuf::from(take_value(iter, inline_val, "--db")?));
        }
        "--resume" => {
            let value = take_value(iter, inline_val, "--resume")?;
            args.resume = Some(parse_conversation_id(&value)?);
        }
        "--model" => {
            args.model = Some(take_value(iter, inline_val, "--model")?);
        }
        "--api" => {
            let value = take_value(iter, inline_val, "--api")?;
            args.api_mode = Some(parse_api_mode(&value)?);
        }
        "--system-prompt" => {
            args.system_prompt = Some(take_value(iter, inline_val, "--system-prompt")?);
        }
        "--thinking" => {
            args.thinking = Some(take_value(iter, inline_val, "--thinking")?);
        }
        "--max-tokens" => {
            let value = take_value(iter, inline_val, "--max-tokens")?;
            args.max_tokens = Some(parse_max_tokens(&value)?);
        }
        "--temperature" => {
            let value = take_value(iter, inline_val, "--temperature")?;
            args.temperature = Some(parse_temperature(&value)?);
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn ensure_no_inline_value(flag: &str, inline_val: Option<&str>) -> Result<(), CliError> {
    if inline_val.is_some() {
        return Err(CliError::InvalidArgs {
            detail: format!("flag `{flag}` does not take a value"),
        });
    }
    Ok(())
}

fn take_value(
    iter: &mut impl Iterator<Item = OsString>,
    inline_val: Option<&str>,
    flag: &str,
) -> Result<String, CliError> {
    if let Some(val) = inline_val {
        return Ok(val.to_owned());
    }
    let raw = iter.next().ok_or_else(|| CliError::InvalidArgs {
        detail: format!("missing value for `{flag}`"),
    })?;
    os_to_string(raw, flag)
}

fn validate_args(args: &CliArgs) -> Result<(), CliError> {
    if args.resume.is_some() && args.continue_latest {
        return Err(CliError::InvalidArgs {
            detail: "`--resume` and `--continue` are mutually exclusive".to_owned(),
        });
    }
    if args.no_session && (args.resume.is_some() || args.continue_latest || args.db.is_some()) {
        return Err(CliError::InvalidArgs {
            detail: "`--no-session` cannot be combined with `--db`, `--resume`, or `--continue`"
                .to_owned(),
        });
    }
    Ok(())
}

fn os_to_string(raw: OsString, label: &str) -> Result<String, CliError> {
    raw.into_string()
        .map_err(|_non_utf8| CliError::InvalidArgs {
            detail: format!("`{label}` must be valid UTF-8"),
        })
}

fn parse_mode(raw: &str) -> Result<OutputMode, CliError> {
    match raw {
        "text" => Ok(OutputMode::Text),
        "json" => Ok(OutputMode::Json),
        other => Err(CliError::InvalidArgs {
            detail: format!("invalid output mode `{other}`; expected `text` or `json`"),
        }),
    }
}

fn parse_api_mode(raw: &str) -> Result<OpenAiApiMode, CliError> {
    match raw {
        "responses" => Ok(OpenAiApiMode::Responses),
        "completions" => Ok(OpenAiApiMode::Completions),
        other => Err(CliError::InvalidArgs {
            detail: format!(
                "invalid `--api` mode `{other}`; expected `responses` or `completions`"
            ),
        }),
    }
}

fn parse_conversation_id(raw: &str) -> Result<ConversationId, CliError> {
    let parsed: u64 = raw.parse().map_err(|err| CliError::InvalidArgs {
        detail: format!("invalid conversation ID `{raw}`: {err}"),
    })?;
    ConversationId::new(parsed).ok_or_else(|| CliError::InvalidArgs {
        detail: format!("conversation ID must be positive, got `{raw}`"),
    })
}

fn parse_max_tokens(raw: &str) -> Result<usize, CliError> {
    let parsed: usize = raw.parse().map_err(|err| CliError::InvalidArgs {
        detail: format!("invalid `--max-tokens` value `{raw}`: {err}"),
    })?;
    if parsed == 0 {
        return Err(CliError::InvalidArgs {
            detail: "`--max-tokens` must be greater than 0".to_owned(),
        });
    }
    Ok(parsed)
}

fn parse_temperature(raw: &str) -> Result<SamplingTemperature, CliError> {
    let parsed: f64 = raw.parse().map_err(|err| CliError::InvalidArgs {
        detail: format!("invalid `--temperature` value `{raw}`: {err}"),
    })?;
    SamplingTemperature::try_new(parsed).ok_or_else(|| CliError::InvalidArgs {
        detail: "`--temperature` must be finite".to_owned(),
    })
}
