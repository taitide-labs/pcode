use serde::{Deserialize, Serialize};
use std::fmt;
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
            pub const fn checked_next(self) -> Option<Self> {
                match self.0.checked_add(1) {
                    Some(value) => Some(Self(value)),
                    None => None,
                }
            }
        }

        impl From<NonZeroU64> for $name {
            fn from(value: NonZeroU64) -> Self {
                Self(value)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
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

#[cfg(kani)]
mod kani_proofs {
    use super::Seq;

    #[kani::proof]
    fn seq_checked_next_is_strictly_increasing_or_none_at_max() {
        let raw: u64 = kani::any();
        if let Some(seq) = Seq::new(raw) {
            match seq.checked_next() {
                Some(next) => {
                    assert!(next > seq);
                    assert_eq!(next.get(), raw + 1);
                }
                None => assert_eq!(raw, u64::MAX),
            }
        } else {
            assert_eq!(raw, 0);
        }
    }
}
