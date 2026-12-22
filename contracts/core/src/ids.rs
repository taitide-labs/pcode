use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(NonZeroU64);

        impl $name {
            #[must_use]
            pub const fn new(raw: u64) -> Option<Self> {
                match NonZeroU64::new(raw) {
                    Some(value) => Some(Self(value)),
                    None => None,
                }
            }

            #[must_use]
            pub const fn get(self) -> u64 {
                self.0.get()
            }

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

define_id!(ConversationId);

define_id!(EntryId);

define_id!(TaskId);

define_id!(SubmissionId);

define_id!(DocumentId);

define_id!(Seq);

pub const ROOT_CONVERSATION_ID: ConversationId = match ConversationId::new(1) {
    Some(id) => id,
    None => unreachable!(),
};
