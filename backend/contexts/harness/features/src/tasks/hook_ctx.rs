//! Scoped [`HookContext`], [`ToolExecutionContext`], and [`ExtensionTaskRuntime`] implementations
//! bridging `contracts/extension` with `Session` and `TaskRuntime`.

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{ExtensionTaskRuntime, HookContext, ToolExecutionContext};
use pcode_harness_domain::{LiveState, live_doc_spec};
use pcode_harness_public::{
    AgentState, HarnessSettings, OnAbortPolicy, SubmissionNotify, SubmitDraft, WhenBusy, WhenIdle,
};
use pcode_session::{
    BoxFuture, ConversationId, ConversationOwner, ConversationOwnership, DocumentAddress, Session,
    SignalSpec, SignalState, SubmissionId, TaskId, TaskRuntime, WakeReason,
};
use std::sync::Arc;

use crate::commands;
use crate::doc_ops::mutate_doc_in_tx;

pub(crate) struct ScopedTaskContext<'a> {
    pub(crate) session: Arc<Session>,
    pub(crate) settings: HarnessSettings,
    pub(crate) runtime: &'a TaskRuntime,
    pub(crate) call_id: String,
    pub(crate) wake: Option<WakeReason>,
    pub(crate) checkpoint: Option<JsonValue>,
}

impl HookContext for ScopedTaskContext<'_> {
    fn conversation_id(&self) -> ConversationId {
        self.runtime.conversation_id()
    }

    fn task_id(&self) -> TaskId {
        self.runtime.task_id()
    }

    fn now_ms(&self) -> u64 {
        self.runtime.now_ms()
    }

    fn read_signal<'a>(
        &'a self,
        spec: &'a SignalSpec,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<SignalState>, String>> {
        Box::pin(async move {
            self.runtime
                .read_signal(spec, key)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn memo_put<'a>(
        &'a self,
        name: &'a str,
        candidate: JsonValue,
    ) -> BoxFuture<'a, Result<JsonValue, String>> {
        Box::pin(async move {
            self.runtime
                .memo_put(name, candidate)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn snapshot_doc<'a>(
        &'a self,
        address: &'a DocumentAddress,
    ) -> BoxFuture<'a, Result<Option<Arc<JsonObject>>, String>> {
        Box::pin(async move {
            self.runtime
                .snapshot_doc(address)
                .await
                .map_err(|e| e.to_string())
        })
    }
}

impl ToolExecutionContext for ScopedTaskContext<'_> {
    fn call_id(&self) -> &str {
        &self.call_id
    }

    fn wake(&self) -> Option<&WakeReason> {
        self.wake.as_ref()
    }

    fn checkpoint(&self) -> Option<&JsonValue> {
        self.checkpoint.as_ref()
    }

    fn is_cancelled(&self) -> bool {
        self.runtime.is_cancelled()
    }

    fn report_output<'a>(&'a self, chunk: String) -> BoxFuture<'a, Result<(), String>> {
        let cid = self.runtime.conversation_id();
        let tid = self.runtime.task_id();
        let within_ms = self.settings.stream_persist_within_ms;
        Box::pin(async move {
            self.runtime
                .commit_deferred(within_ms, move |w, _cur| {
                    mutate_doc_in_tx::<LiveState, _, _>(w, cid, &live_doc_spec(), |live| {
                        for slot in &mut live.tools {
                            if slot.task_id == Some(tid) {
                                slot.output.push_str(&chunk);
                            }
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|err| err.to_string())
        })
    }

    fn create_owned_conversation<'a>(
        &'a self,
        agent_patch: Option<JsonObject>,
    ) -> BoxFuture<'a, Result<ConversationId, String>> {
        let session = Arc::clone(&self.session);
        let owner = ConversationOwner {
            conversation_id: self.runtime.conversation_id(),
            task_id: self.runtime.task_id(),
        };
        Box::pin(async move {
            let agent = match agent_patch {
                Some(obj) => serde_json::from_value::<AgentState>(JsonValue::Object(obj)).ok(),
                None => None,
            };
            commands::create_conversation(&session, ConversationOwnership::Task(owner), agent)
                .await
                .map_err(|err| err.to_string())
        })
    }

    fn submit_input<'a>(
        &'a self,
        target_conversation_id: ConversationId,
        content: String,
        notify_key: Option<String>,
    ) -> BoxFuture<'a, Result<SubmissionId, String>> {
        let session = Arc::clone(&self.session);
        let settings = self.settings.clone();
        let notify = notify_key.map(|key| SubmissionNotify {
            task_id: self.runtime.task_id(),
            key,
        });
        Box::pin(async move {
            let outcome = commands::submit(
                &session,
                &settings,
                target_conversation_id,
                SubmitDraft::Input {
                    content,
                    request_id: None,
                    when_busy: WhenBusy::FollowUp,
                    when_idle: WhenIdle::Start,
                    on_abort: OnAbortPolicy::Keep,
                    entry_kind: None,
                    entry_data: None,
                    notify,
                },
            )
            .await
            .map_err(|err| err.to_string())?;
            Ok(outcome.submission_id)
        })
    }
}

impl ExtensionTaskRuntime for ScopedTaskContext<'_> {
    fn memo_get<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Option<JsonValue>, String>> {
        Box::pin(async move { self.runtime.memo_get(name).await.map_err(|e| e.to_string()) })
    }

    fn submit_steer<'a>(&'a self, content: String) -> BoxFuture<'a, Result<SubmissionId, String>> {
        let session = Arc::clone(&self.session);
        let settings = self.settings.clone();
        let cid = self.runtime.conversation_id();
        Box::pin(async move {
            let outcome = commands::submit(
                &session,
                &settings,
                cid,
                SubmitDraft::Input {
                    content,
                    request_id: None,
                    when_busy: WhenBusy::Steer,
                    when_idle: WhenIdle::Start,
                    on_abort: OnAbortPolicy::Withdraw,
                    entry_kind: None,
                    entry_data: None,
                    notify: None,
                },
            )
            .await
            .map_err(|err| err.to_string())?;
            Ok(outcome.submission_id)
        })
    }
}
