use std::env;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use pcode_model::{ModelInputModality, ModelRef, ModelRefError};
use reqwest::Url;
use reqwest::header::HeaderValue;
use thiserror::Error;

use crate::compat::{
    OpenAiApiMode, OpenAiCompat, default_api_mode_for_url, is_known_reasoning_model,
};
use crate::pricing::ModelPricing;

pub const DEFAULT_OPENAI_API: &str = "openai-completions";
pub const DEFAULT_OPENAI_RESPONSES_API: &str = "openai-responses";
pub const DEFAULT_OPENAI_PROVIDER: &str = "openai";
pub const DEFAULT_OPENAI_BASE_URL: &str = "https://api.openai.com/v1";
pub const DEFAULT_OPENAI_MODEL: &str = "gpt-6-luna";
pub const DEFAULT_OPENAI_CONTEXT_WINDOW: usize = 272_000;
pub const DEFAULT_OPENAI_MAX_OUTPUT_TOKENS: usize = 128_000;
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

const ENV_API_KEY: &str = "OPENAI_API_KEY";
const ENV_BASE_URL: &str = "OPENAI_BASE_URL";
const ENV_MODEL: &str = "PCODE_MODEL";

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum OpenAiConfigError {
    #[error("invalid OpenAI base URL `{url}`: {detail}")]
    InvalidBaseUrl { url: String, detail: String },

    #[error("insecure non-loopback OpenAI base URL `{url}`: HTTPS is required")]
    InsecureBaseUrl { url: String },

    #[error("OPENAI_API_KEY is required for non-loopback endpoint `{url}`")]
    MissingApiKey { url: String },

    #[error("OPENAI_API_KEY environment variable contains invalid UTF-8")]
    InvalidApiKeyEncoding,

    #[error("OPENAI_BASE_URL environment variable contains invalid UTF-8")]
    InvalidBaseUrlEncoding,

    #[error("PCODE_MODEL environment variable contains invalid UTF-8")]
    InvalidModelEncoding,

    #[error("API key contains invalid HTTP header characters")]
    InvalidApiKeyHeader,

    #[error("API key must be non-empty when explicitly provided")]
    EmptyApiKey,

    #[error("invalid model identifier `{raw}`: {source}")]
    InvalidModel {
        raw: String,
        #[source]
        source: ModelRefError,
    },

    #[error("failed to construct HTTP client: {detail}")]
    ClientBuild { detail: String },
}

#[derive(Clone)]
pub struct OpenAiConfig {
    api_key: Option<String>,
    base_url: Url,
    default_model: ModelRef,
    api_mode: OpenAiApiMode,
    compat: Option<OpenAiCompat>,
    pricing: Option<ModelPricing>,
    context_window: usize,
    max_output_tokens: usize,
    supports_reasoning: bool,
    input_modalities: Vec<ModelInputModality>,
    connect_timeout: Duration,
    request_timeout: Duration,
}

impl OpenAiConfig {
    pub fn from_env() -> Result<Self, OpenAiConfigError> {
        let base_url = read_optional_env(ENV_BASE_URL, OpenAiConfigError::InvalidBaseUrlEncoding)?
            .unwrap_or_else(|| DEFAULT_OPENAI_BASE_URL.to_owned());
        let api_key = read_optional_env(ENV_API_KEY, OpenAiConfigError::InvalidApiKeyEncoding)?
            .and_then(|raw| {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_owned())
                }
            });
        let model = read_optional_env(ENV_MODEL, OpenAiConfigError::InvalidModelEncoding)?
            .unwrap_or_else(|| DEFAULT_OPENAI_MODEL.to_owned());

        Self::new(base_url, api_key, model)
    }

    pub fn new(
        base_url: impl AsRef<str>,
        api_key: Option<String>,
        default_model: impl AsRef<str>,
    ) -> Result<Self, OpenAiConfigError> {
        let parsed_url = parse_and_validate_base_url(base_url.as_ref())?;
        let loopback = is_loopback_host(&parsed_url);
        let validated_key = validate_api_key(api_key, &parsed_url, loopback)?;
        let parsed_model = parse_model_ref(default_model.as_ref())?;
        let api_mode = default_api_mode_for_url(&parsed_url);
        let supports_reasoning = is_known_reasoning_model(parsed_model.model_id());

        Ok(Self {
            api_key: validated_key,
            base_url: parsed_url,
            default_model: parsed_model,
            api_mode,
            compat: None,
            pricing: None,
            context_window: DEFAULT_OPENAI_CONTEXT_WINDOW,
            max_output_tokens: DEFAULT_OPENAI_MAX_OUTPUT_TOKENS,
            supports_reasoning,
            input_modalities: vec![ModelInputModality::Text, ModelInputModality::Image],
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        })
    }

    #[must_use]
    pub const fn with_api_mode(mut self, api_mode: OpenAiApiMode) -> Self {
        self.api_mode = api_mode;
        self
    }

    #[must_use]
    pub const fn with_compat(mut self, compat: OpenAiCompat) -> Self {
        self.compat = Some(compat);
        self
    }

    #[must_use]
    pub const fn with_pricing(mut self, pricing: ModelPricing) -> Self {
        self.pricing = Some(pricing);
        self
    }

    #[must_use]
    pub const fn with_context_window(mut self, context_window: usize) -> Self {
        self.context_window = context_window;
        self
    }

    #[must_use]
    pub const fn with_max_output_tokens(mut self, max_output_tokens: usize) -> Self {
        self.max_output_tokens = max_output_tokens;
        self
    }

    #[must_use]
    pub const fn with_supports_reasoning(mut self, supports_reasoning: bool) -> Self {
        self.supports_reasoning = supports_reasoning;
        self
    }

    #[must_use]
    pub fn with_input_modalities(mut self, input_modalities: Vec<ModelInputModality>) -> Self {
        self.input_modalities = input_modalities;
        self
    }

    #[must_use]
    pub const fn with_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }

    #[must_use]
    pub const fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.request_timeout = request_timeout;
        self
    }

    #[must_use]
    pub const fn base_url(&self) -> &Url {
        &self.base_url
    }

    #[must_use]
    pub const fn has_api_key(&self) -> bool {
        self.api_key.is_some()
    }

    #[must_use]
    pub const fn default_model(&self) -> &ModelRef {
        &self.default_model
    }

    #[must_use]
    pub const fn api_mode(&self) -> OpenAiApiMode {
        self.api_mode
    }

    #[must_use]
    pub const fn compat(&self) -> Option<OpenAiCompat> {
        self.compat
    }

    #[must_use]
    pub fn effective_compat(&self, model_id: &str) -> OpenAiCompat {
        self.compat
            .unwrap_or_else(|| OpenAiCompat::for_endpoint(&self.base_url, model_id))
    }

    #[must_use]
    pub const fn pricing(&self) -> Option<ModelPricing> {
        self.pricing
    }

    #[must_use]
    pub fn effective_pricing(&self, model_id: &str) -> Option<ModelPricing> {
        self.pricing
            .or_else(|| ModelPricing::for_openai_model(model_id))
    }

    #[must_use]
    pub const fn context_window(&self) -> usize {
        self.context_window
    }

    #[must_use]
    pub const fn max_output_tokens(&self) -> usize {
        self.max_output_tokens
    }

    #[must_use]
    pub const fn supports_reasoning(&self) -> bool {
        self.supports_reasoning
    }

    #[must_use]
    pub fn input_modalities(&self) -> &[ModelInputModality] {
        &self.input_modalities
    }

    #[must_use]
    pub const fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    #[must_use]
    pub const fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    #[must_use]
    pub fn chat_completions_url(&self) -> Url {
        self.join_endpoint_url("/chat/completions")
    }

    #[must_use]
    pub fn responses_url(&self) -> Url {
        self.join_endpoint_url("/responses")
    }

    fn join_endpoint_url(&self, suffix: &str) -> Url {
        let mut path = self.base_url.path().trim_end_matches('/').to_owned();
        path.push_str(suffix);
        let mut url = self.base_url.clone();
        url.set_path(&path);
        url.set_fragment(None);
        url
    }

    pub(crate) fn api_key(&self) -> Option<&str> {
        self.api_key.as_deref()
    }
}

impl fmt::Debug for OpenAiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiConfig")
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field("base_url", &redact_url_for_debug(&self.base_url))
            .field("default_model", &self.default_model)
            .field("api_mode", &self.api_mode)
            .field("compat", &self.compat)
            .field("pricing", &self.pricing)
            .field("context_window", &self.context_window)
            .field("max_output_tokens", &self.max_output_tokens)
            .field("supports_reasoning", &self.supports_reasoning)
            .field("input_modalities", &self.input_modalities)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .finish()
    }
}

pub(crate) fn redact_url_for_debug(url: &Url) -> String {
    let mut redacted = url.clone();
    if !redacted.username().is_empty() || redacted.password().is_some() {
        let _ignored_user = redacted.set_username("REDACTED");
        let _ignored_pass = redacted.set_password(Some("REDACTED"));
    }
    if redacted.query().is_some() {
        redacted.set_query(Some("[REDACTED]"));
    }
    redacted.set_fragment(None);
    redacted.into()
}

fn read_optional_env(
    name: &str,
    encoding_err: OpenAiConfigError,
) -> Result<Option<String>, OpenAiConfigError> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(encoding_err),
    }
}

fn parse_and_validate_base_url(raw: &str) -> Result<Url, OpenAiConfigError> {
    let trimmed = raw.trim();
    let url = Url::parse(trimmed).map_err(|err| OpenAiConfigError::InvalidBaseUrl {
        url: redact_raw_url(raw),
        detail: err.to_string(),
    })?;
    if url.host().is_none() {
        return Err(OpenAiConfigError::InvalidBaseUrl {
            url: redact_url_for_debug(&url),
            detail: "URL must include a host".to_owned(),
        });
    }
    match url.scheme() {
        "https" => Ok(url),
        "http" if is_loopback_host(&url) => Ok(url),
        "http" => Err(OpenAiConfigError::InsecureBaseUrl {
            url: redact_url_for_debug(&url),
        }),
        other => Err(OpenAiConfigError::InvalidBaseUrl {
            url: redact_url_for_debug(&url),
            detail: format!("unsupported URL scheme `{other}`"),
        }),
    }
}

fn redact_raw_url(raw: &str) -> String {
    match Url::parse(raw.trim()) {
        Ok(url) => redact_url_for_debug(&url),
        Err(_) => "<unparsable-url>".to_owned(),
    }
}

fn is_loopback_host(url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if host.parse::<Ipv4Addr>().is_ok_and(|ip| ip.is_loopback()) {
        return true;
    }
    let ipv6_candidate = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host);
    ipv6_candidate
        .parse::<Ipv6Addr>()
        .is_ok_and(|ip| ip.is_loopback())
}

fn validate_api_key(
    api_key: Option<String>,
    url: &Url,
    is_loopback: bool,
) -> Result<Option<String>, OpenAiConfigError> {
    match api_key {
        None if is_loopback => Ok(None),
        None => Err(OpenAiConfigError::MissingApiKey {
            url: redact_url_for_debug(url),
        }),
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(OpenAiConfigError::EmptyApiKey);
            }
            let bearer = format!("Bearer {trimmed}");
            if HeaderValue::from_str(&bearer).is_err() {
                return Err(OpenAiConfigError::InvalidApiKeyHeader);
            }
            Ok(Some(trimmed.to_owned()))
        }
    }
}

fn parse_model_ref(raw: &str) -> Result<ModelRef, OpenAiConfigError> {
    let trimmed = raw.trim();
    if let Some((provider, model_id)) = trimmed.split_once('/') {
        ModelRef::try_new(provider, model_id).map_err(|source| OpenAiConfigError::InvalidModel {
            raw: raw.to_owned(),
            source,
        })
    } else {
        ModelRef::try_new(DEFAULT_OPENAI_PROVIDER, trimmed).map_err(|source| {
            OpenAiConfigError::InvalidModel {
                raw: raw.to_owned(),
                source,
            }
        })
    }
}
