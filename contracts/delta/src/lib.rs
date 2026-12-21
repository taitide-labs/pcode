//! Zero-dependency immutable JSON revision tracking and delta operation protocol.

mod apply;
mod diff;
mod error;
#[cfg(kani)]
mod kani_proofs;
mod op;
mod path;
mod pending;
#[cfg(test)]
mod tests;
mod tracker;
mod wire;

pub use apply::{apply, apply_immutable, apply_immutable_batches};
pub use diff::{diff_revisions, overlap};
pub use error::DeltaError;
pub use op::{Op, Permutation, is_base, is_replace, op_at};
pub use path::{NonEmptyPath, Path, RESERVED_SEGMENTS, Segment};
pub use pending::{MAX_PENDING_OPS, PendingOps, PendingTake};
pub use tracker::{Change, Prepared, Tracker, track};
pub use wire::{Decoder, Encoder, PathRef, WireOp};

/// Strict JSON value alias shared across storage, kernel, and clients.
pub type JsonValue = serde_json::Value;

/// Strict JSON object map alias.
pub type JsonObject = serde_json::Map<String, JsonValue>;

/// Returns true when the value is null, bool, number, or string.
#[must_use]
pub fn is_primitive(value: &JsonValue) -> bool {
    !value.is_object() && !value.is_array()
}
