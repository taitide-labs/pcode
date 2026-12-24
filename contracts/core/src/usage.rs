use serde::{Deserialize, Serialize};
use std::ops::{Add, AddAssign};

/// Number of pico-USD units in one US dollar (`10^12`).
pub const PICO_PER_USD: u64 = 1_000_000_000_000;

/// Fixed-point cost in pico-USD (`10^-12` USD), avoiding floating-point drift and
/// sub-nanodollar truncation for low-cost cached token reads.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct PicoUsd(u64);

impl PicoUsd {
    /// Zero cost.
    pub const ZERO: Self = Self(0);

    /// Constructs a fixed-point cost from raw pico-USD units.
    #[must_use]
    pub const fn from_pico(pico: u64) -> Self {
        Self(pico)
    }

    /// Returns the raw pico-USD integer value.
    #[must_use]
    pub const fn as_pico(self) -> u64 {
        self.0
    }

    /// Returns `true` when the cost is zero.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// Converts a non-negative finite USD floating-point value to pico-USD, rounding to the
    /// nearest pico-USD. Returns `None` for negative, non-finite, or overflowing values.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        clippy::as_conversions,
        reason = "checked finite non-negative range guard bounds conversion into u64"
    )]
    pub fn from_usd_f64(usd: f64) -> Option<Self> {
        if !usd.is_finite() || usd < 0.0 {
            return None;
        }
        let scaled = (usd * (PICO_PER_USD as f64)).round();
        if !scaled.is_finite() || scaled < 0.0 || scaled >= (u64::MAX as f64) {
            return None;
        }
        Some(Self(scaled as u64))
    }

    /// Checked addition returning `None` on `u64` overflow.
    #[must_use]
    pub const fn checked_add(self, rhs: Self) -> Option<Self> {
        match self.0.checked_add(rhs.0) {
            Some(sum) => Some(Self(sum)),
            None => None,
        }
    }

    /// Saturating addition clamping at `u64::MAX`.
    #[must_use]
    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self(self.0.saturating_add(rhs.0))
    }
}

impl Add for PicoUsd {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        self.saturating_add(rhs)
    }
}

impl AddAssign for PicoUsd {
    fn add_assign(&mut self, rhs: Self) {
        self.0 = self.0.saturating_add(rhs.0);
    }
}

/// Token cost breakdown for a model response or aggregated usage ledger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCost {
    /// Prompt input token cost.
    #[serde(default)]
    pub input: PicoUsd,
    /// Generated output token cost.
    #[serde(default)]
    pub output: PicoUsd,
    /// Prompt cache read token cost.
    #[serde(default)]
    pub cache_read: PicoUsd,
    /// Prompt cache write token cost.
    #[serde(default)]
    pub cache_write: PicoUsd,
    /// Total request cost.
    #[serde(default)]
    pub total: PicoUsd,
    /// Indicates whether `total` was directly reported by the upstream provider.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub total_from_provider: bool,
}

impl ModelCost {
    /// Returns `true` when every cost component is zero (ignoring `total_from_provider`).
    #[must_use]
    pub const fn is_zero(&self) -> bool {
        self.input.is_zero()
            && self.output.is_zero()
            && self.cache_read.is_zero()
            && self.cache_write.is_zero()
            && self.total.is_zero()
    }

    const fn is_default_zero(&self) -> bool {
        self.is_zero() && !self.total_from_provider
    }
}

impl AddAssign for ModelCost {
    fn add_assign(&mut self, other: Self) {
        let self_zero = self.is_default_zero();
        let other_zero = other.is_default_zero();
        self.input += other.input;
        self.output += other.output;
        self.cache_read += other.cache_read;
        self.cache_write += other.cache_write;
        self.total += other.total;
        self.total_from_provider = if self_zero {
            other.total_from_provider
        } else if other_zero {
            self.total_from_provider
        } else {
            self.total_from_provider && other.total_from_provider
        };
    }
}

/// Token counts and fixed-point [`ModelCost`] for a model or tool invocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelUsage {
    /// Non-cached input tokens.
    #[serde(default)]
    pub input_tokens: u64,
    /// Output tokens generated.
    #[serde(default)]
    pub output_tokens: u64,
    /// Input tokens served from prompt cache.
    #[serde(default)]
    pub cache_read_tokens: u64,
    /// Input tokens written into prompt cache.
    #[serde(default)]
    pub cache_write_tokens: u64,
    /// Optional 1-hour TTL cache write tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h_tokens: Option<u64>,
    /// Optional reasoning/thinking token count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
    /// Total billed tokens.
    #[serde(default)]
    pub total_tokens: u64,
    /// Fixed-point cost breakdown.
    #[serde(default)]
    pub cost: ModelCost,
}

impl ModelUsage {
    /// Returns `true` when all token counters and cost components are zero.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        let cache_1h_zero = match self.cache_write_1h_tokens {
            Some(v) => v == 0,
            None => true,
        };
        let reasoning_zero = match self.reasoning_tokens {
            Some(v) => v == 0,
            None => true,
        };
        self.input_tokens == 0
            && self.output_tokens == 0
            && self.cache_read_tokens == 0
            && self.cache_write_tokens == 0
            && self.total_tokens == 0
            && cache_1h_zero
            && reasoning_zero
            && self.cost.is_zero()
    }
}

impl AddAssign for ModelUsage {
    fn add_assign(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.cache_read_tokens = self
            .cache_read_tokens
            .saturating_add(other.cache_read_tokens);
        self.cache_write_tokens = self
            .cache_write_tokens
            .saturating_add(other.cache_write_tokens);
        if let Some(other_1h) = other.cache_write_1h_tokens {
            self.cache_write_1h_tokens = Some(
                self.cache_write_1h_tokens
                    .unwrap_or(0)
                    .saturating_add(other_1h),
            );
        }
        if let Some(other_reasoning) = other.reasoning_tokens {
            self.reasoning_tokens = Some(
                self.reasoning_tokens
                    .unwrap_or(0)
                    .saturating_add(other_reasoning),
            );
        }
        self.total_tokens = self.total_tokens.saturating_add(other.total_tokens);
        self.cost += other.cost;
    }
}
