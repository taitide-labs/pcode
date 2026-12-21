//! Error types for delta path safety, operation validation, replay, and wire decoding.

use thiserror::Error;

/// Errors returned by delta construction, replay, tracking, and wire codec operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DeltaError {
    /// A path contains a reserved prototype-chain segment such as `__proto__`.
    #[error("unsafe path segment: {segment}")]
    UnsafePathSegment { segment: String },

    /// A non-empty path was required by an operation (`s`/`d`/`a`/`t`) but an empty path was given.
    #[error("operation requires a non-empty path")]
    EmptyPath,

    /// An array index exceeded the dense append bound (`index > len`) or was out of bounds.
    #[error("array index {index} out of bounds for length {len}")]
    IndexOutOfBounds { index: usize, len: usize },

    /// A path could not be resolved against the current JSON structure.
    #[error("unresolvable path: {detail}")]
    UnresolvablePath { detail: String },

    /// An operation targeted a container or leaf of an incompatible JSON type.
    #[error("incompatible target type: expected {expected}")]
    TypeMismatch { expected: &'static str },

    /// A permutation vector was not a valid bijection over `0..len`.
    #[error("invalid permutation: {detail}")]
    InvalidPermutation { detail: String },

    /// A wire operation stream contained malformed shape, unknown verb, or unknown path reference.
    #[error("invalid wire operation: {detail}")]
    InvalidWireOp { detail: String },

    /// A prepared change could not be adopted because it was stale, aborted, or belonged to another tracker.
    #[error("invalid tracker adoption: {detail}")]
    InvalidAdoption { detail: &'static str },
}
