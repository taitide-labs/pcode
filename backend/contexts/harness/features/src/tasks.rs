//! Three built-in durable tasks (`pi.generation`, `pi.tool`, `pi.compaction`, `spec.md §8`).

use pcode_delta::JsonValue;
use pcode_harness_domain::{TASK_COMPACTION, TASK_GENERATION, TASK_TOOL};
use pcode_harness_public::HarnessSettings;
use pcode_session::{
    BoxFuture, Session, SessionError, TaskHandler, TaskRecord, TaskRuntime, WakeReason,
};
use serde_json::json;
use std::sync::Arc;

use crate::{ExtensionRegistry, ModelProvider};

/// Built-in `pi.generation` v3 task handler (`spec.md §8.3, §8.5`).
pub struct GenerationTaskHandler {
    session: Arc<Session>,
    provider: Arc<dyn ModelProvider>,
    extensions: ExtensionRegistry,
    settings: HarnessSettings,
}

impl std::fmt::Debug for GenerationTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationTaskHandler")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl GenerationTaskHandler {
    /// Creates a `pi.generation` handler wired to `session`, `provider`, `extensions`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
        provider: Arc<dyn ModelProvider>,
        extensions: ExtensionRegistry,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            session,
            provider,
            extensions,
            settings,
        }
    }
}

impl TaskHandler for GenerationTaskHandler {
    fn kind(&self) -> &str {
        TASK_GENERATION
    }

    fn version(&self) -> u32 {
        3
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "phase": "prepare", "attempt": 0 }))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let _unused = (&self.session, &self.provider, &self.extensions);
        Box::pin(async {
            Err(SessionError::InvalidTaskState {
                detail: "pi.generation not implemented".to_owned(),
            })
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async {
            Err(SessionError::InvalidTaskState {
                detail: "pi.generation abort not implemented".to_owned(),
            })
        })
    }
}

/// Built-in `pi.tool` v5 task handler (`spec.md §8.4`, `harness:INV-03, INV-04`).
pub struct ToolTaskHandler {
    session: Arc<Session>,
    extensions: ExtensionRegistry,
    settings: HarnessSettings,
}

impl std::fmt::Debug for ToolTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolTaskHandler")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl ToolTaskHandler {
    /// Creates a `pi.tool` handler wired to `session`, `extensions`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
        extensions: ExtensionRegistry,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            session,
            extensions,
            settings,
        }
    }
}

impl TaskHandler for ToolTaskHandler {
    fn kind(&self) -> &str {
        TASK_TOOL
    }

    fn version(&self) -> u32 {
        5
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "phase": "call" }))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let _unused = (&self.session, &self.extensions);
        Box::pin(async {
            Err(SessionError::InvalidTaskState {
                detail: "pi.tool not implemented".to_owned(),
            })
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async {
            Err(SessionError::InvalidTaskState {
                detail: "pi.tool abort not implemented".to_owned(),
            })
        })
    }
}

/// Built-in `pi.compaction` v1 task handler (`spec.md §8.7`, `harness:INV-05, INV-07`).
pub struct CompactionTaskHandler {
    session: Arc<Session>,
    provider: Arc<dyn ModelProvider>,
    settings: HarnessSettings,
}

impl std::fmt::Debug for CompactionTaskHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionTaskHandler")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl CompactionTaskHandler {
    /// Creates a `pi.compaction` handler wired to `session`, `provider`, and `settings`.
    #[must_use]
    pub fn new(
        session: Arc<Session>,
        provider: Arc<dyn ModelProvider>,
        settings: HarnessSettings,
    ) -> Self {
        Self {
            session,
            provider,
            settings,
        }
    }
}

impl TaskHandler for CompactionTaskHandler {
    fn kind(&self) -> &str {
        TASK_COMPACTION
    }

    fn version(&self) -> u32 {
        1
    }

    fn initial_checkpoint(&self, _input: &JsonValue) -> Result<JsonValue, SessionError> {
        Ok(json!({ "phase": "select" }))
    }

    fn run_phase<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _wake: Option<&'a WakeReason>,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let _unused = (&self.session, &self.provider);
        Box::pin(async {
            Err(SessionError::InvalidTaskState {
                detail: "pi.compaction not implemented".to_owned(),
            })
        })
    }

    fn run_abort<'a>(
        &'a self,
        _task: &'a TaskRecord,
        _checkpoint: &'a JsonValue,
        _runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        Box::pin(async {
            Err(SessionError::InvalidTaskState {
                detail: "pi.compaction abort not implemented".to_owned(),
            })
        })
    }
}
