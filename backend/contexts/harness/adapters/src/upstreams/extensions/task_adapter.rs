use pcode_delta::JsonValue;
use pcode_durable_engine::{
    BoxFuture, CommitOptions, NextTaskState, Session, SessionError, TaskHandler, TaskRecord,
    TaskRuntime, WakeReason,
};
use pcode_extension::ExtensionTaskHandler;
use pcode_harness_features::Reporter;
use pcode_harness_public::HarnessSettings;
use pcode_model::ModelRouter;
use std::sync::Arc;

use super::ExtensionRegistry;
use super::commit_batch::convert_task_step;
use super::hook_ctx::{ScopedContextConfig, ScopedTaskContext};

pub(super) struct ExtensionTaskAdapter {
    pub(super) extension_name: String,
    pub(super) inner: Arc<dyn ExtensionTaskHandler>,
    pub(super) session: Session,
    pub(super) settings: HarnessSettings,
    pub(super) extensions: ExtensionRegistry,
    pub(super) reporter: Reporter,
    pub(super) models: Option<ModelRouter>,
}

impl TaskHandler for ExtensionTaskAdapter {
    fn kind(&self) -> &str {
        self.inner.kind()
    }

    fn version(&self) -> u32 {
        self.inner.version()
    }

    fn initial_checkpoint(&self, input: &JsonValue) -> Result<JsonValue, SessionError> {
        self.inner
            .initial_checkpoint(input)
            .map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })
    }

    fn migrate(
        &self,
        input: JsonValue,
        checkpoint: JsonValue,
        from_version: u32,
    ) -> Result<(JsonValue, JsonValue), SessionError> {
        self.inner
            .migrate(input, checkpoint, from_version)
            .map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })
    }

    fn run_phase<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        wake: Option<&'a WakeReason>,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let handler = Arc::clone(&self.inner);
        let session = self.session.clone();
        let settings = self.settings.clone();
        let extensions = self.extensions.clone();
        let reporter = self.reporter.clone();
        let models = self.models.clone();
        let ext_name = self.extension_name.clone();
        Box::pin(async move {
            let is_root = pcode_harness_features::doc_ops::is_root_conversation(
                &session,
                runtime.conversation_id(),
            )
            .await
            .unwrap_or(true);
            let ctx = ScopedTaskContext::new(
                session,
                settings,
                extensions,
                reporter,
                models,
                runtime,
                ScopedContextConfig {
                    wake: wake.cloned(),
                    checkpoint: Some(checkpoint.clone()),
                    extension_name: Some(ext_name),
                    is_root_conversation: Some(is_root),
                    ..ScopedContextConfig::default()
                },
            );
            let step = handler
                .run_phase(&task.input, checkpoint, wake, &ctx)
                .await
                .map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
            if ctx.has_committed_state() {
                return Ok(());
            }
            let next_state =
                convert_task_step(step).map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
            runtime
                .commit(CommitOptions::default(), move |_w, _cur| {
                    Ok(Some(next_state))
                })
                .await
        })
    }

    fn run_abort<'a>(
        &'a self,
        task: &'a TaskRecord,
        checkpoint: &'a JsonValue,
        runtime: &'a TaskRuntime,
    ) -> BoxFuture<'a, Result<(), SessionError>> {
        let handler = Arc::clone(&self.inner);
        let session = self.session.clone();
        let settings = self.settings.clone();
        let extensions = self.extensions.clone();
        let reporter = self.reporter.clone();
        let models = self.models.clone();
        let ext_name = self.extension_name.clone();
        Box::pin(async move {
            let is_root = pcode_harness_features::doc_ops::is_root_conversation(
                &session,
                runtime.conversation_id(),
            )
            .await
            .unwrap_or(true);
            let ctx = ScopedTaskContext::new(
                session,
                settings,
                extensions,
                reporter,
                models,
                runtime,
                ScopedContextConfig {
                    checkpoint: Some(checkpoint.clone()),
                    extension_name: Some(ext_name),
                    is_root_conversation: Some(is_root),
                    ..ScopedContextConfig::default()
                },
            );
            let outcome = handler
                .run_abort(&task.input, checkpoint, &ctx)
                .await
                .map_err(|err| SessionError::InvalidTaskState {
                    detail: err.to_string(),
                })?;
            if ctx.has_committed_state() {
                return Ok(());
            }
            runtime
                .commit(CommitOptions::default(), move |_w, _cur| {
                    Ok(Some(NextTaskState::Terminal { outcome }))
                })
                .await
        })
    }
}
