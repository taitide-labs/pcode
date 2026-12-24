use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum DeltaError {
    #[error("unsafe path segment: {segment}")]
    UnsafePathSegment { segment: String },

    #[error("operation requires a non-empty path")]
    EmptyPath,

    #[error("array index {index} out of bounds for length {len}")]
    IndexOutOfBounds { index: usize, len: usize },

    #[error("unresolvable path: {detail}")]
    UnresolvablePath { detail: String },

    #[error("incompatible target type: expected {expected}")]
    TypeMismatch { expected: &'static str },

    #[error("invalid permutation: {detail}")]
    InvalidPermutation { detail: String },

    #[error("invalid wire operation: {detail}")]
    InvalidWireOp { detail: String },

    #[error("invalid tracker adoption: {detail}")]
    InvalidAdoption { detail: &'static str },

    #[error("invalid streaming json input: {detail}")]
    InvalidStreamingJson { detail: String },
}
