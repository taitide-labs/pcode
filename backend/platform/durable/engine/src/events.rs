use std::sync::Arc;

use pcode_durable_core::TaskId;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DurableEvent {
    MigrationFailed {
        task_id: TaskId,
        task_kind: String,
        from_version: u32,
        to_version: u32,
        detail: String,
    },
    TaskOutdated {
        task_id: TaskId,
        task_kind: String,
        task_version: u32,
        handler_version: u32,
    },
    StorageFailed {
        operation: String,
        detail: String,
    },
}

pub trait DurableEventSink: Send + Sync + std::fmt::Debug {
    fn emit(&self, event: DurableEvent);
}

pub(crate) fn emit_durable_event(sink: Option<&Arc<dyn DurableEventSink>>, event: DurableEvent) {
    if let Some(sink) = sink {
        sink.emit(event);
    }
}
