//! Immutable strict-JSON delta protocol: seven atomic operations, streaming [`Tracker`],
//! bounded slow-consumer folding ([`PendingOps`]), and optional path-dictionary wire codec.

mod apply;
mod diff;
mod error;
mod op;
mod path;
mod pending;
mod streaming_json;
mod tracker;
mod wire;

pub use apply::{apply, apply_immutable, apply_immutable_batches};
pub use diff::{diff_revisions, overlap};
pub use error::DeltaError;
pub use op::{Op, Permutation, is_base, is_replace, op_at};
pub use path::{NonEmptyPath, Path, PathKey, RESERVED_SEGMENTS, Segment};
pub use pending::{MAX_PENDING_OPS, PendingOps, PendingTake};
pub use streaming_json::{
    DEFAULT_MAX_STREAMING_JSON_BYTES, DEFAULT_MAX_STREAMING_JSON_DEPTH, StreamingJsonParser,
};
pub use tracker::{Change, Prepared, Tracker, track};
pub use wire::{Decoder, Encoder, PathRef, WireOp};

pub type JsonValue = serde_json::Value;

pub type JsonObject = serde_json::Map<String, JsonValue>;

#[must_use]
pub fn is_primitive(value: &JsonValue) -> bool {
    !value.is_object() && !value.is_array()
}

#[cfg(kani)]
mod kani_proofs {
    use super::{MAX_PENDING_OPS, PathKey, RESERVED_SEGMENTS};

    #[kani::proof]
    fn reserved_segments_are_always_rejected_by_path_key() {
        let idx: usize = kani::any();
        kani::assume(idx < RESERVED_SEGMENTS.len());
        let reserved = RESERVED_SEGMENTS[idx];
        assert!(PathKey::try_new(reserved).is_err());
    }

    #[kani::proof]
    fn max_pending_ops_is_positive() {
        const {
            assert!(MAX_PENDING_OPS > 0);
        }
    }
}
