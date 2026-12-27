use pcode_model::{ModelCost, ModelUsage, PicoUsd};

const TOKENS_PER_MTOK: u128 = 1_000_000;
const HALF_MTOK: u128 = 500_000;
const OPENAI_LONG_CONTEXT_THRESHOLD: u64 = 272_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ModelPricingRates {
    pub input_pico_per_mtok: u64,
    pub output_pico_per_mtok: u64,
    pub cache_read_pico_per_mtok: u64,
    pub cache_write_pico_per_mtok: u64,
}

impl ModelPricingRates {
    #[must_use]
    pub const fn new(
        input_pico_per_mtok: u64,
        output_pico_per_mtok: u64,
        cache_read_pico_per_mtok: u64,
        cache_write_pico_per_mtok: u64,
    ) -> Self {
        Self {
            input_pico_per_mtok,
            output_pico_per_mtok,
            cache_read_pico_per_mtok,
            cache_write_pico_per_mtok,
        }
    }

    #[must_use]
    pub fn compute_cost(&self, usage: &ModelUsage) -> ModelCost {
        let input = token_cost(usage.input_tokens, self.input_pico_per_mtok);
        let output = token_cost(usage.output_tokens, self.output_pico_per_mtok);
        let cache_read = token_cost(usage.cache_read_tokens, self.cache_read_pico_per_mtok);
        let cache_write = token_cost(usage.cache_write_tokens, self.cache_write_pico_per_mtok);
        let total = input
            .checked_add(output)
            .and_then(|acc| acc.checked_add(cache_read))
            .and_then(|acc| acc.checked_add(cache_write))
            .unwrap_or_else(|| {
                input
                    .saturating_add(output)
                    .saturating_add(cache_read)
                    .saturating_add(cache_write)
            });

        ModelCost {
            input,
            output,
            cache_read,
            cache_write,
            total,
            total_from_provider: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ModelPricing {
    pub standard: ModelPricingRates,
    pub long_context_threshold: Option<u64>,
    pub long_context: Option<ModelPricingRates>,
}

impl ModelPricing {
    #[must_use]
    pub const fn from_pico_per_mtok(
        input_pico_per_mtok: u64,
        output_pico_per_mtok: u64,
        cache_read_pico_per_mtok: u64,
        cache_write_pico_per_mtok: u64,
    ) -> Self {
        Self {
            standard: ModelPricingRates::new(
                input_pico_per_mtok,
                output_pico_per_mtok,
                cache_read_pico_per_mtok,
                cache_write_pico_per_mtok,
            ),
            long_context_threshold: None,
            long_context: None,
        }
    }

    #[must_use]
    pub const fn with_long_context(
        mut self,
        threshold_tokens: u64,
        rates: ModelPricingRates,
    ) -> Self {
        self.long_context_threshold = Some(threshold_tokens);
        self.long_context = Some(rates);
        self
    }

    #[must_use]
    pub fn compute_cost(&self, usage: &ModelUsage) -> ModelCost {
        let total_input = usage
            .input_tokens
            .saturating_add(usage.cache_read_tokens)
            .saturating_add(usage.cache_write_tokens);
        let rates = match (self.long_context_threshold, self.long_context) {
            (Some(threshold), Some(tier)) if total_input > threshold => tier,
            _ => self.standard,
        };
        rates.compute_cost(usage)
    }

    #[must_use]
    pub fn for_openai_model(model_id: &str) -> Option<Self> {
        let lower = model_id.to_ascii_lowercase();
        let id = lower.rsplit('/').next().unwrap_or(lower.as_str());
        let standard = match id {
            "gpt-5.6-luna" => openai_rates(
                200_000_000_000,
                1_200_000_000_000,
                20_000_000_000,
                250_000_000_000,
            ),
            "gpt-5.6-terra" => openai_rates(
                2_000_000_000_000,
                12_000_000_000_000,
                200_000_000_000,
                2_500_000_000_000,
            ),
            "gpt-5.6-sol" => openai_rates(
                4_000_000_000_000,
                20_000_000_000_000,
                400_000_000_000,
                5_000_000_000_000,
            ),
            "gpt-6-luna" => openai_rates(
                100_000_000_000,
                500_000_000_000,
                10_000_000_000,
                125_000_000_000,
            ),
            "gpt-6-sol" => openai_rates(
                2_000_000_000_000,
                10_000_000_000_000,
                200_000_000_000,
                2_500_000_000_000,
            ),
            "gpt-6-astra" => openai_rates(
                10_000_000_000_000,
                50_000_000_000_000,
                1_000_000_000_000,
                12_500_000_000_000,
            ),
            "gpt-6.1-terra" => openai_rates(
                1_000_000_000_000,
                5_000_000_000_000,
                50_000_000_000,
                1_250_000_000_000,
            ),
            "gpt-6.1-sol" | "gpt-6.2-sol" => openai_rates(
                2_000_000_000_000,
                10_000_000_000_000,
                100_000_000_000,
                2_500_000_000_000,
            ),
            "gpt-6.2-astra" | "gpt-6.3-astra" => openai_rates(
                8_000_000_000_000,
                40_000_000_000_000,
                400_000_000_000,
                10_000_000_000_000,
            ),
            _ => return None,
        };
        let long_context = ModelPricingRates::new(
            standard.input_pico_per_mtok.saturating_mul(2),
            standard
                .output_pico_per_mtok
                .saturating_mul(3)
                .checked_div(2)
                .unwrap_or(u64::MAX),
            standard.cache_read_pico_per_mtok.saturating_mul(2),
            standard.cache_write_pico_per_mtok.saturating_mul(2),
        );
        Some(Self {
            standard,
            long_context_threshold: Some(OPENAI_LONG_CONTEXT_THRESHOLD),
            long_context: Some(long_context),
        })
    }
}

const fn openai_rates(
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
) -> ModelPricingRates {
    ModelPricingRates::new(input, output, cache_read, cache_write)
}

fn token_cost(tokens: u64, pico_per_mtok: u64) -> PicoUsd {
    let Some(product) = u128::from(tokens).checked_mul(u128::from(pico_per_mtok)) else {
        return PicoUsd::from_pico(u64::MAX);
    };
    let rounded = product
        .saturating_add(HALF_MTOK)
        .checked_div(TOKENS_PER_MTOK)
        .unwrap_or(0);
    PicoUsd::from_pico(u64::try_from(rounded).unwrap_or(u64::MAX))
}
