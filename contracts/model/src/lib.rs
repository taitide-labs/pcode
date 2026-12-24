//! Orthogonal zero-I/O model protocol contract: four-block multimodal messages,
//! validated model references, fixed-point [`PicoUsd`] cost accounting, and dynamic routing.

#![deny(clippy::exhaustive_enums)]

mod error;
#[cfg(kani)]
mod kani_proofs;
mod provider;
mod router;

pub use error::{ModelProviderError, ModelProviderErrorKind, ModelRefError};
pub use pcode_contracts_core::{
    AssistantContentBlock, AssistantMessage, AssistantStopReason, BoxFuture, CancelToken,
    DeferredHandle, ImageBlock, MessageRole, ModelCost, ModelMessage, ModelToolDeclaration,
    ModelUsage, PICO_PER_USD, PicoUsd, SystemMessage, TextBlock, ThinkingBlock, ToolCallBlock,
    ToolCallRef, ToolResultContentBlock, ToolResultMessage, UserContentBlock, UserMessage,
};
pub use provider::{
    CacheRetention, DeferredPollOutcome, DeferredRequest, DeferredWindow, ModelCallOptions,
    ModelInfo, ModelInputModality, ModelProvider, ModelRef, ModelRequest, ModelResponse,
    ModelStreamEvent, ModelStreamSink, PayloadTransformFn, ThinkingBudgets,
};
pub use router::ModelRouter;
