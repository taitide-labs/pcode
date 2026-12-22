//! CQRS write slices grouped by responsibility (lifecycle, submission/inbox, compaction).

mod compaction;
mod lifecycle;
mod submit;

pub use self::compaction::{spawn_compaction_in_tx, start_compaction};
pub use self::lifecycle::{
    abort_conversation, configure_agent, create_conversation, fork_conversation, reset_conversation,
};
pub use self::submit::{
    AbortSubmissionResult, BoundaryApplied, BoundaryParams, abort_submission, apply_boundary_in_tx,
    submit,
};
pub(crate) use self::submit::{AdmitContext, admit_write_in_tx};
