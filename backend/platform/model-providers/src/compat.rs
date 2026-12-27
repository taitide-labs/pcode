use reqwest::Url;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum OpenAiApiMode {
    #[default]
    Responses,
    Completions,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MaxTokensField {
    #[default]
    MaxCompletionTokens,
    MaxTokens,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "explicit endpoint capability flags mirror wire compatibility matrix"
)]
pub struct OpenAiCompat {
    pub max_tokens_field: MaxTokensField,
    pub supports_developer_role: bool,
    pub supports_stream_options: bool,
    pub supports_reasoning_effort: bool,
    pub supports_prompt_cache_key: bool,
    pub supports_long_cache_retention: bool,
    pub replay_reasoning_content: bool,
    pub supports_store: bool,
}

impl Default for OpenAiCompat {
    fn default() -> Self {
        Self {
            max_tokens_field: MaxTokensField::MaxCompletionTokens,
            supports_developer_role: false,
            supports_stream_options: true,
            supports_reasoning_effort: true,
            supports_prompt_cache_key: false,
            supports_long_cache_retention: false,
            replay_reasoning_content: false,
            supports_store: false,
        }
    }
}

impl OpenAiCompat {
    #[must_use]
    pub fn for_endpoint(base_url: &Url, model_id: &str) -> Self {
        let host = base_url.host_str().unwrap_or_default().to_ascii_lowercase();
        let query = base_url.query().unwrap_or_default().to_ascii_lowercase();
        let model = model_id.to_ascii_lowercase();

        let flags = EndpointFlags::detect(&host, &query, &model);
        let max_tokens_field = if flags.uses_legacy_max_tokens() {
            MaxTokensField::MaxTokens
        } else {
            MaxTokensField::MaxCompletionTokens
        };
        let is_reasoning_model = is_known_reasoning_model(model_id);

        Self {
            max_tokens_field,
            supports_developer_role: flags.is_official_openai_like() && is_reasoning_model,
            supports_stream_options: true,
            supports_reasoning_effort: flags.supports_reasoning_effort(),
            supports_prompt_cache_key: flags.is_official_openai_like(),
            supports_long_cache_retention: flags.is_official_openai_like(),
            replay_reasoning_content: flags.replays_reasoning_content(),
            supports_store: flags.supports_store(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "internal endpoint classification flags derived once from host/query/model"
)]
struct EndpointFlags {
    is_openai: bool,
    is_azure: bool,
    is_openrouter: bool,
    is_deepseek: bool,
    is_moonshot: bool,
    is_zai: bool,
    is_together: bool,
    is_nvidia: bool,
    is_chutes: bool,
    is_cf_ai_gateway: bool,
    is_cf_workers_ai: bool,
    is_ant_ling: bool,
    is_xai: bool,
    is_cerebras: bool,
    is_opencode: bool,
}

impl EndpointFlags {
    fn detect(host: &str, query: &str, model: &str) -> Self {
        Self {
            is_openai: host == "api.openai.com" || host.ends_with(".api.openai.com"),
            is_azure: host.ends_with(".openai.azure.com")
                || host.ends_with(".cognitiveservices.azure.com")
                || query.contains("api-version="),
            is_openrouter: host == "openrouter.ai" || host.ends_with(".openrouter.ai"),
            is_deepseek: host.contains("deepseek.com") || model.starts_with("deepseek-"),
            is_moonshot: host.contains("api.moonshot.") || model.starts_with("kimi-"),
            is_zai: host.contains("api.z.ai") || host.contains("open.bigmodel.cn"),
            is_together: host.contains("api.together.ai") || host.contains("api.together.xyz"),
            is_nvidia: host.contains("integrate.api.nvidia.com"),
            is_chutes: host.contains("chutes.ai"),
            is_cf_ai_gateway: host.contains("gateway.ai.cloudflare.com"),
            is_cf_workers_ai: host.contains("api.cloudflare.com"),
            is_ant_ling: host.contains("api.ant-ling.com"),
            is_xai: host.contains("api.x.ai"),
            is_cerebras: host.contains("cerebras.ai"),
            is_opencode: host.contains("opencode.ai"),
        }
    }

    const fn is_official_openai_like(self) -> bool {
        self.is_openai || self.is_azure
    }

    const fn uses_legacy_max_tokens(self) -> bool {
        self.is_chutes
            || self.is_deepseek
            || self.is_moonshot
            || self.is_cf_ai_gateway
            || self.is_together
            || self.is_nvidia
            || self.is_ant_ling
            || self.is_zai
    }

    const fn supports_reasoning_effort(self) -> bool {
        !(self.is_xai
            || self.is_zai
            || self.is_moonshot
            || self.is_together
            || self.is_cf_ai_gateway
            || self.is_nvidia
            || self.is_ant_ling)
    }

    const fn replays_reasoning_content(self) -> bool {
        self.is_deepseek || self.is_moonshot
    }

    const fn supports_store(self) -> bool {
        let non_standard = self.is_nvidia
            || self.is_cerebras
            || self.is_xai
            || self.is_together
            || self.is_chutes
            || self.is_deepseek
            || self.is_zai
            || self.is_moonshot
            || self.is_opencode
            || self.is_cf_workers_ai
            || self.is_cf_ai_gateway
            || self.is_ant_ling;
        !non_standard && (self.is_openai || self.is_azure || self.is_openrouter)
    }
}

#[must_use]
pub(crate) fn default_api_mode_for_url(base_url: &Url) -> OpenAiApiMode {
    let host = base_url.host_str().unwrap_or_default().to_ascii_lowercase();
    if host == "api.openai.com" || host.ends_with(".api.openai.com") {
        OpenAiApiMode::Responses
    } else {
        OpenAiApiMode::Completions
    }
}

#[must_use]
pub fn is_known_reasoning_model(model_id: &str) -> bool {
    let lower = model_id.to_ascii_lowercase();
    let id = lower.rsplit('/').next().unwrap_or(lower.as_str());
    id.starts_with("o1")
        || id.starts_with("o3")
        || id.starts_with("o4")
        || id.starts_with("gpt-5")
        || id.starts_with("gpt-6")
        || id.starts_with("deepseek-r")
        || id.starts_with("deepseek-reasoner")
        || id.starts_with("kimi-k2-thinking")
}
