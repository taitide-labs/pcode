//! Strongly-typed non-zero identifiers and strictly monotonic commit sequence numbers.

use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(NonZeroU64);

        impl $name {
            /// Constructs an identifier from a raw non-zero integer, returning `None` for zero.
            #[must_use]
            pub const fn new(raw: u64) -> Option<Self> {
                match NonZeroU64::new(raw) {
                    Some(value) => Some(Self(value)),
                    None => None,
                }
            }

            /// Returns the underlying non-zero `u64`.
            #[must_use]
            pub const fn get(self) -> u64 {
                self.0.get()
            }

            /// Returns the next strictly greater identifier, saturating at `u64::MAX`.
            #[must_use]
            pub const fn next(self) -> Self {
                match NonZeroU64::new(self.0.get().saturating_add(1)) {
                    Some(value) => Self(value),
                    None => self,
                }
            }
        }
    };
}

define_id!(
    /// Unique identifier for a conversation transcript scope.
    ConversationId
);

define_id!(
    /// Unique immutable identifier for a transcript entry.
    EntryId
);

define_id!(
    /// Unique identifier for a durable task record.
    TaskId
);

define_id!(
    /// Unique identifier for a submission record.
    SubmissionId
);

define_id!(
    /// Unique identifier for a persisted document incarnation.
    DocumentId
);

define_id!(
    /// Strictly increasing logical commit sequence number.
    Seq
);

/// Well-known identifier of the root conversation (`id = 1`).
pub const ROOT_CONVERSATION_ID: ConversationId = match ConversationId::new(1) {
    Some(id) => id,
    None => unreachable!(),
};
