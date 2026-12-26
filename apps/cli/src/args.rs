use std::ffi::OsString;
use std::path::PathBuf;

use pcode_contracts_core::ConversationId;
use pcode_extension::SamplingTemperature;

use crate::commands::CliError;

const USAGE: &str = "\
Usage: pcode-cli [OPTIONS] [PROMPT]

Options:
  -p, --print <PROMPT>    Prompt to execute headlessly
      --mode <text|json>  Output format (default: text)
      --cwd <DIR>         Workspace root directory (default: current directory)
      --db <PATH>         SQLite session database path (default: <cwd>/.pcode/session.sqlite)
      --no-session        Run with an ephemeral in-memory session
      --resume <ID>       Resume an existing conversation ID
      --continue          Continue the most recent root conversation
      --model <REF>       Model identifier (overrides PCODE_MODEL)
      --max-tokens <N>    Maximum output tokens per turn
      --temperature <F>   Sampling temperature
      --trust             Mark the project directory trusted for this run
      --no-context-files  Disable AGENTS.md / CLAUDE.md discovery
  -h, --help              Show this help text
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
    pub max_tokens: Option<usize>,
    pub temperature: Option<SamplingTemperature>,
    pub trust: bool,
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
            max_tokens: None,
            temperature: None,
            trust: false,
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
        match flag.as_str() {
            "-h" | "--help" => {
                args.help = true;
            }
            "--no-session" => {
                args.no_session = true;
            }
            "--continue" => {
                args.continue_latest = true;
            }
            "--trust" => {
                args.trust = true;
            }
            "--no-context-files" => {
                args.no_context_files = true;
            }
            "-p" | "--print" => {
                let value = next_value(&mut iter, "--print")?;
                args.prompt = Some(value);
            }
            "--mode" => {
                let value = next_value(&mut iter, "--mode")?;
                args.mode = parse_mode(&value)?;
            }
            "--cwd" => {
                let value = next_value(&mut iter, "--cwd")?;
                args.cwd = PathBuf::from(value);
            }
            "--db" => {
                let value = next_value(&mut iter, "--db")?;
                args.db = Some(PathBuf::from(value));
            }
            "--resume" => {
                let value = next_value(&mut iter, "--resume")?;
                args.resume = Some(parse_conversation_id(&value)?);
            }
            "--model" => {
                let value = next_value(&mut iter, "--model")?;
                args.model = Some(value);
            }
            "--max-tokens" => {
                let value = next_value(&mut iter, "--max-tokens")?;
                args.max_tokens = Some(parse_max_tokens(&value)?);
            }
            "--temperature" => {
                let value = next_value(&mut iter, "--temperature")?;
                args.temperature = Some(parse_temperature(&value)?);
            }
            other if other.starts_with('-') => {
                return Err(CliError::InvalidArgs {
                    detail: format!("unknown flag `{other}`"),
                });
            }
            _ => {
                positional.push(flag);
            }
        }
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

fn next_value(iter: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<String, CliError> {
    let raw = iter.next().ok_or_else(|| CliError::InvalidArgs {
        detail: format!("missing value for `{flag}`"),
    })?;
    os_to_string(raw, flag)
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
