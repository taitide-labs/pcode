use super::{AbortSubmissionResult, ConversationViewWatch, Harness};
use pcode_contracts_core::AbortScope;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    ConversationId, ConversationOwnership, DocumentWatch, EntryId, SessionError,
    SignalDeliveryResult, SignalSpec, StorageWrite, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskId, TaskOutcome, Wake, WatchEnd,
};
use pcode_harness_domain::{DerivedContext, HarnessError, UsageState};
use pcode_harness_features::{commands, queries, streams};
use pcode_harness_public::{
    AgentPatch, AgentState, CompactionReason, ConversationAbortResult, ConversationView,
    ConversationWindow, SubmitDraft, SubmitOutcome, TaskGraph,
};
use std::sync::Arc;

impl Harness {
    pub async fn root(&self) -> Result<ConversationId, HarnessError> {
        let hook = Arc::new(self.extensions.clone());
        commands::ensure_root_conversation_with_hook(&self.session, Some(hook)).await
    }

    pub async fn inspect(&self) -> Result<TaskGraph, HarnessError> {
        self.task_graph().await
    }

    pub async fn wait_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<SubmissionRecord, HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        let mut commits = self.session.observe_commits()?;
        let Some(rec) = self.session.get_submission(submission_id).await? else {
            return Err(HarnessError::Session(SessionError::SubmissionNotFound {
                id: submission_id,
            }));
        };
        if matches!(
            rec.status,
            SubmissionStatus::Done | SubmissionStatus::Unanswered
        ) {
            return Ok(rec);
        }

        if !self.session.is_read_only() && !self.scheduler.is_running() {
            self.scheduler.resume()?;
        }

        loop {
            match commits.next_commit().await {
                Ok(publication) => {
                    for write in &publication.writes {
                        if let StorageWrite::Submission { value } = write
                            && value.id == submission_id
                            && matches!(
                                value.status,
                                SubmissionStatus::Done | SubmissionStatus::Unanswered
                            )
                        {
                            return Ok(value.clone());
                        }
                    }
                }
                Err(WatchEnd::Lagged) => {
                    commits = self.session.observe_commits()?;
                    let Some(latest) = self.session.get_submission(submission_id).await? else {
                        return Err(HarnessError::Session(SessionError::SubmissionNotFound {
                            id: submission_id,
                        }));
                    };
                    if matches!(
                        latest.status,
                        SubmissionStatus::Done | SubmissionStatus::Unanswered
                    ) {
                        return Ok(latest);
                    }
                }
                Err(WatchEnd::Ended | WatchEnd::Stopped) => {
                    return Err(HarnessError::Session(SessionError::SessionClosed));
                }
                Err(WatchEnd::Failed { .. }) => {
                    return Err(HarnessError::Session(SessionError::SessionFailed));
                }
            }
        }
    }

    pub async fn abort_submission(
        &self,
        submission_id: SubmissionId,
    ) -> Result<AbortSubmissionResult, HarnessError> {
        self.ensure_writable()?;
        commands::abort_submission(&self.session, submission_id).await
    }

    pub async fn create_conversation(
        &self,
        ownership: ConversationOwnership,
        agent_patch: Option<AgentPatch>,
    ) -> Result<ConversationId, HarnessError> {
        self.ensure_writable()?;
        let hook = Arc::new(self.extensions.clone());
        commands::create_conversation_with_hook(&self.session, ownership, agent_patch, Some(hook))
            .await
    }

    pub async fn fork_conversation(
        &self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, HarnessError> {
        self.ensure_writable()?;
        let hook = Arc::new(self.extensions.clone());
        commands::fork_conversation_with_hook(
            &self.session,
            parent_id,
            at_entry_id,
            ownership,
            Some(hook),
        )
        .await
    }

    pub async fn configure_agent(
        &self,
        conversation_id: ConversationId,
        patch: AgentPatch,
    ) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        commands::configure_agent(&self.session, conversation_id, patch).await
    }

    pub async fn set_agent_state(
        &self,
        conversation_id: ConversationId,
        agent: AgentState,
    ) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        commands::set_agent_state(&self.session, conversation_id, agent).await
    }

    pub async fn submit(
        &self,
        conversation_id: ConversationId,
        draft: SubmitDraft,
    ) -> Result<SubmitOutcome, HarnessError> {
        self.ensure_writable()?;
        commands::submit(&self.session, &self.settings, conversation_id, draft).await
    }

    pub async fn abort_conversation(
        &self,
        conversation_id: ConversationId,
        scope: AbortScope,
    ) -> Result<ConversationAbortResult, HarnessError> {
        self.ensure_writable()?;
        commands::abort_conversation(&self.scheduler, conversation_id, scope).await
    }

    pub async fn wait_for_idle(&self, conversation_id: ConversationId) -> Result<(), HarnessError> {
        self.wait_for_idle_with_scope(conversation_id, AbortScope::ForegroundOnly)
            .await
    }

    pub async fn wait_for_idle_with_scope(
        &self,
        conversation_id: ConversationId,
        scope: AbortScope,
    ) -> Result<(), HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        commands::wait_for_conversation_idle(&self.scheduler, conversation_id, scope).await?;
        self.run_end.drain_conversation(conversation_id).await;
        Ok(())
    }

    pub async fn wait_for_session_idle(&self) -> Result<(), HarnessError> {
        self.wait_for_session_idle_with_scope(AbortScope::ForegroundOnly)
            .await
    }

    pub async fn wait_for_session_idle_with_scope(
        &self,
        scope: AbortScope,
    ) -> Result<(), HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        commands::wait_for_session_idle(&self.scheduler, scope).await?;
        self.run_end.drain_all().await;
        Ok(())
    }

    pub async fn compact(
        &self,
        conversation_id: ConversationId,
        reason: CompactionReason,
        instructions: Option<String>,
    ) -> Result<TaskId, HarnessError> {
        self.ensure_writable()?;
        commands::start_compaction(&self.session, conversation_id, reason, instructions).await
    }

    pub async fn reset(
        &self,
        conversation_id: ConversationId,
        handoff: Option<String>,
    ) -> Result<SubmitOutcome, HarnessError> {
        self.ensure_writable()?;
        commands::reset_conversation(&self.session, &self.settings, conversation_id, handoff).await
    }

    pub async fn deliver_signal(
        &self,
        task_id: TaskId,
        spec: &SignalSpec,
        key: &str,
        value: JsonValue,
    ) -> Result<SignalDeliveryResult, HarnessError> {
        self.ensure_writable()?;
        Ok(self
            .scheduler()
            .deliver_signal(task_id, spec, key, value)
            .await?)
    }

    pub async fn run_until_idle(&self) -> Result<(), HarnessError> {
        self.ensure_writable()?;
        let _woken = self.flush_pending_gate_wakes().await?;
        self.scheduler.run_until_idle().await?;
        self.run_end.drain_all().await;
        Ok(())
    }

    pub async fn wait_for_task(&self, task_id: TaskId) -> Result<TaskOutcome, HarnessError> {
        let _woken = self.flush_pending_gate_wakes().await?;
        Ok(self.scheduler.wait_for_task(task_id).await?)
    }

    pub async fn wake(&self) -> Result<Wake, HarnessError> {
        if self.session.is_read_only() {
            return Ok(Wake {
                active: false,
                at: None,
            });
        }
        let _woken = self.flush_pending_gate_wakes().await?;
        Ok(self.scheduler.wake().await?)
    }

    pub async fn conversation_view(
        &self,
        conversation_id: ConversationId,
        window: ConversationWindow,
    ) -> Result<ConversationView, HarnessError> {
        queries::conversation_view(&self.session, conversation_id, window).await
    }

    pub async fn watch_conversation_view(
        &self,
        conversation_id: ConversationId,
        window: ConversationWindow,
    ) -> Result<ConversationViewWatch, HarnessError> {
        streams::watch_conversation_view(&self.session, conversation_id, window).await
    }

    pub async fn watch_live(
        &self,
        conversation_id: ConversationId,
    ) -> Result<DocumentWatch, HarnessError> {
        streams::watch_live(&self.session, conversation_id).await
    }

    pub async fn watch_conversation_doc(
        &self,
        conversation_id: ConversationId,
        kind: &str,
    ) -> Result<DocumentWatch, HarnessError> {
        streams::watch_conversation_doc(&self.session, conversation_id, kind).await
    }

    pub async fn task_graph(&self) -> Result<TaskGraph, HarnessError> {
        queries::task_graph(&self.session, self.scheduler.registry()).await
    }

    pub async fn context(
        &self,
        conversation_id: ConversationId,
        at: Option<EntryId>,
    ) -> Result<DerivedContext, HarnessError> {
        queries::derived_context_cached(&self.context_cache, conversation_id, at).await
    }

    pub async fn usage(&self, conversation_id: ConversationId) -> Result<UsageState, HarnessError> {
        queries::conversation_usage(&self.session, conversation_id).await
    }

    pub async fn session_usage(&self) -> Result<UsageState, HarnessError> {
        queries::session_usage(&self.session).await
    }
}
