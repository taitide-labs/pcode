//! CQRS zero-replay read slices and incremental observation watches (`spec.md §9`).

mod views;
mod watch;

pub use self::views::{conversation_usage, conversation_view, derived_context, task_graph};
pub use self::watch::{watch_conversation_doc, watch_live};
