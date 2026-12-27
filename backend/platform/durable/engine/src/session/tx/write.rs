use pcode_delta::JsonValue;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::{
    ConversationId, ConversationOwnership, ConversationRecord, DocumentId, EntryDraft, EntryHead,
    EntryId, EntryRecord, ROOT_CONVERSATION_ID, SessionError, StorageRefusal, StorageWrite,
    SubmissionId, SubmissionRecord, TaskId, TaskRecord,
};

use super::super::state::StagedAction;
use super::{CommitDecision, WriteTx};

impl WriteTx<'_> {
    pub(super) fn alloc_global_id(&mut self) -> Option<u64> {
        let max_existing = self
            .counters
            .last_conversation_id
            .max(self.counters.last_entry_id)
            .max(self.counters.last_task_id)
            .max(self.counters.last_submission_id)
            .max(self.counters.last_document_id)
            .max(ROOT_CONVERSATION_ID.get());
        let next = max_existing.checked_add(1)?;
        self.counters.last_conversation_id = next;
        self.counters.last_entry_id = next;
        self.counters.last_task_id = next;
        self.counters.last_submission_id = next;
        self.counters.last_document_id = next;
        Some(next)
    }

    pub(super) fn alloc_conv_id(&mut self) -> Result<ConversationId, SessionError> {
        self.alloc_global_id()
            .and_then(ConversationId::new)
            .ok_or_else(|| {
                SessionError::Refused(StorageRefusal::InvalidReference {
                    detail: "conversation id overflow".to_owned(),
                })
            })
    }

    fn alloc_entry_id(&mut self) -> Result<EntryId, SessionError> {
        self.alloc_global_id()
            .and_then(EntryId::new)
            .ok_or_else(|| {
                SessionError::Refused(StorageRefusal::InvalidReference {
                    detail: "entry id overflow".to_owned(),
                })
            })
    }

    pub(super) fn alloc_doc_id(&mut self) -> Result<DocumentId, SessionError> {
        self.alloc_global_id()
            .and_then(DocumentId::new)
            .ok_or_else(|| {
                SessionError::Refused(StorageRefusal::InvalidReference {
                    detail: "document id overflow".to_owned(),
                })
            })
    }

    fn alloc_task_id(&mut self) -> Result<TaskId, SessionError> {
        self.alloc_global_id().and_then(TaskId::new).ok_or_else(|| {
            SessionError::Refused(StorageRefusal::InvalidReference {
                detail: "task id overflow".to_owned(),
            })
        })
    }

    pub(super) fn conversation_exists(&mut self, id: ConversationId) -> Result<bool, SessionError> {
        if self.staged_convs.contains_key(&id)
            || self.ws.conversations.contains_key(&id)
            || self.prefetched.conversations.contains_key(&id)
        {
            return Ok(true);
        }
        if let Some(conv) = self.storage.get_conversation(id)? {
            self.prefetched.conversations.insert(id, conv);
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn validate_live_conversation_owner(
        &self,
        owner: &crate::ConversationOwner,
    ) -> Result<(), SessionError> {
        let Some(task) = self.candidate_task(owner.task_id)? else {
            return Err(SessionError::InvalidOwner {
                detail: format!("owner task {} does not exist", owner.task_id.get()),
            });
        };
        if task.conversation_id != owner.conversation_id {
            return Err(SessionError::InvalidOwner {
                detail: "owner task does not belong to owner conversation".to_owned(),
            });
        }
        if task.abort_requested
            || matches!(
                task.status(),
                crate::TaskStatus::Completing | crate::TaskStatus::Terminal
            )
        {
            return Err(SessionError::InvalidOwner {
                detail: format!(
                    "owner task {} is completing, terminal, or abort-marked",
                    owner.task_id.get()
                ),
            });
        }
        Ok(())
    }

    pub fn create_root_conversation(&mut self) -> Result<ConversationRecord, SessionError> {
        let id = ROOT_CONVERSATION_ID;
        if self.conversation_exists(id)? {
            return Err(SessionError::Refused(
                StorageRefusal::DuplicateConversationId { id },
            ));
        }
        if id.get() > self.counters.last_conversation_id {
            self.counters.last_conversation_id = id.get();
        }
        let record = ConversationRecord {
            id,
            parent: None,
            owner: None,
            root_conversation_id: None,
        };
        self.staged_convs.insert(id, record.clone());
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Conversation {
                value: record.clone(),
            }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(record)
    }

    pub fn create_conversation(
        &mut self,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, SessionError> {
        let owner = match ownership {
            ConversationOwnership::Ownerless => None,
            ConversationOwnership::Task(owner) => {
                self.validate_live_conversation_owner(&owner)?;
                Some(owner)
            }
        };
        let root_conversation_id = owner.as_ref().map(|o| {
            self.staged_convs
                .get(&o.conversation_id)
                .or_else(|| self.ws.conversations.get(&o.conversation_id))
                .or_else(|| self.prefetched.conversations.get(&o.conversation_id))
                .map_or(o.conversation_id, ConversationRecord::effective_root_id)
        });
        let id = self.alloc_conv_id()?;
        let record = ConversationRecord {
            id,
            parent: None,
            owner,
            root_conversation_id,
        };
        self.staged_convs.insert(id, record.clone());
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Conversation { value: record }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(id)
    }

    pub fn append_entry(
        &mut self,
        conversation_id: ConversationId,
        draft: EntryDraft,
    ) -> Result<EntryId, SessionError> {
        if !self.conversation_exists(conversation_id)? {
            return Err(SessionError::ConversationNotFound {
                id: conversation_id,
            });
        }
        let id = self.alloc_entry_id()?;
        let head = match draft.head {
            Some(EntryHead::Entry(target)) => Some(target),
            Some(EntryHead::SelfEntry) => Some(id),
            None => None,
        };
        let record = EntryRecord {
            id,
            conversation_id,
            kind: draft.kind,
            model: draft.model,
            data: draft.data,
            head,
            edits: draft.edits,
            by_task_id: draft.by_task_id,
        };
        self.staged_entries.insert(id, record.clone());
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Entry { value: record }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(id)
    }

    pub fn latest_active_head(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, SessionError> {
        let mut best: Option<(EntryId, EntryId)> = None;
        for entry in self.staged_entries.values() {
            if entry.conversation_id == conversation_id
                && let Some(head) = entry.head
                && best.is_none_or(|(eid, _)| entry.id > eid)
            {
                best = Some((entry.id, head));
            }
        }
        if let Some((_, head)) = best {
            return Ok(Some(head));
        }
        Ok(self
            .ws
            .conv_latest_head
            .get(&conversation_id)
            .or_else(|| self.prefetched.conv_heads.get(&conversation_id))
            .copied()
            .flatten())
    }

    pub fn candidate_task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        if let Some(staged) = self.staged_tasks.get(&id) {
            return Ok(Some(staged.clone()));
        }
        if let Some(overlay) = self.ws.group_overlay.tasks.get(&id) {
            return Ok(Some(overlay.clone()));
        }
        if let Some(live) = self.ws.live_tasks.get(&id) {
            return Ok(Some(live.clone()));
        }
        Ok(self.prefetched.tasks.get(&id).cloned())
    }

    pub fn collect_candidate_tasks(&self) -> Result<Vec<TaskRecord>, SessionError> {
        let mut by_id: BTreeMap<TaskId, TaskRecord> = self.ws.live_tasks.clone();
        for (id, task) in &self.prefetched.tasks {
            by_id.entry(*id).or_insert_with(|| task.clone());
        }
        for (id, task) in &self.ws.group_overlay.tasks {
            by_id.insert(*id, task.clone());
        }
        for (id, task) in &self.staged_tasks {
            by_id.insert(*id, task.clone());
        }
        Ok(by_id.into_values().collect())
    }

    pub fn collect_candidate_conversations(&self) -> Result<Vec<ConversationRecord>, SessionError> {
        let mut by_id: BTreeMap<ConversationId, ConversationRecord> = self.ws.conversations.clone();
        for (id, conv) in &self.prefetched.conversations {
            by_id.entry(*id).or_insert_with(|| conv.clone());
        }
        for (id, conv) in &self.staged_convs {
            by_id.insert(*id, conv.clone());
        }
        Ok(by_id.into_values().collect())
    }

    pub(crate) fn collect_active_conversations_for_tasks(
        &self,
        tasks: &[TaskRecord],
        extra_seed: Option<ConversationId>,
    ) -> Vec<ConversationRecord> {
        let seeds = tasks
            .iter()
            .map(|task| task.conversation_id)
            .chain(extra_seed);
        let ids = super::super::state::collect_reachable_conversation_ids(seeds, |cid| {
            self.staged_convs
                .get(&cid)
                .or_else(|| self.ws.conversations.get(&cid))
                .or_else(|| self.prefetched.conversations.get(&cid))
                .cloned()
        });
        ids.into_iter()
            .filter_map(|cid| {
                self.staged_convs
                    .get(&cid)
                    .or_else(|| self.ws.conversations.get(&cid))
                    .or_else(|| self.prefetched.conversations.get(&cid))
                    .cloned()
            })
            .collect()
    }

    pub(crate) fn failed_terminal_wait_targets(&self) -> &BTreeSet<TaskId> {
        &self.ws.failed_terminal_wait_targets
    }

    pub(crate) fn record_failed_terminal_wait_target(&mut self, id: TaskId) {
        self.extra_failed_terminal_wait_targets.insert(id);
    }

    pub(crate) fn finish<R>(self, output: R) -> CommitDecision<R> {
        CommitDecision {
            output,
            actions: self.actions,
            touched_deferred_ids: self.touched_deferred_ids,
            touched_deferred_addrs: self.touched_deferred_addrs,
            next_counters: self.counters,
            prefetched_conversations: self.prefetched.conversations,
            prefetched_conv_heads: self.prefetched.conv_heads,
            prefetched_docs: self.prefetched.docs_by_id,
            prefetched_entries: self.prefetched.entries,
            extra_failed_terminal_wait_targets: self.extra_failed_terminal_wait_targets,
        }
    }

    pub fn create_task(
        &mut self,
        kind: impl Into<String>,
        version: u32,
        input: JsonValue,
        initial_checkpoint: JsonValue,
        options: &crate::TaskCreateOptions,
    ) -> Result<TaskId, SessionError> {
        if !self.conversation_exists(options.conversation_id)? {
            return Err(SessionError::ConversationNotFound {
                id: options.conversation_id,
            });
        }
        let owner_task_id = match options.ownership {
            crate::TaskOwnership::Conversation => None,
            crate::TaskOwnership::Task(owner_id) => {
                if options.background {
                    return Err(SessionError::InvalidOwner {
                        detail: "task-owned tasks cannot be background".to_owned(),
                    });
                }
                let Some(owner) = self.candidate_task(owner_id)? else {
                    return Err(SessionError::InvalidOwner {
                        detail: format!("owner task {} does not exist", owner_id.get()),
                    });
                };
                if owner.conversation_id != options.conversation_id {
                    return Err(SessionError::InvalidOwner {
                        detail: "owner task must belong to the same conversation".to_owned(),
                    });
                }
                if owner.abort_requested
                    || matches!(
                        owner.status(),
                        crate::TaskStatus::Completing | crate::TaskStatus::Terminal
                    )
                {
                    return Err(SessionError::InvalidOwner {
                        detail: format!(
                            "owner task {} is completing, terminal, or abort-marked",
                            owner_id.get()
                        ),
                    });
                }
                Some(owner_id)
            }
        };

        let id = self.alloc_task_id()?;
        let record = TaskRecord {
            id,
            conversation_id: options.conversation_id,
            kind: kind.into(),
            version,
            input,
            envelope: crate::TaskEnvelopeState::Pending {
                checkpoint: initial_checkpoint,
                wake: None,
            },
            memos: Arc::default(),
            abort_reason: None,
            abandon_on_restart: options.abandon_on_restart,
            owner_task_id,
            background: options.background,
            abort_requested: false,
            restarts: 0,
            started_at: None,
            ended_at: None,
        };
        self.upsert_task(record)?;
        Ok(id)
    }

    pub fn deliver_signal(
        &mut self,
        task_id: TaskId,
        spec: &crate::SignalSpec,
        key: &str,
        value: JsonValue,
        now_ms: u64,
    ) -> Result<crate::SignalDeliveryResult, SessionError> {
        let Some(mut record) = self.candidate_task(task_id)? else {
            return Ok(crate::SignalDeliveryResult::NotFound);
        };
        if record.abort_requested
            || matches!(
                record.status(),
                crate::TaskStatus::Completing | crate::TaskStatus::Terminal
            )
        {
            return Ok(crate::SignalDeliveryResult::Closed);
        }
        if key.is_empty() || !spec.is_valid(&value) {
            return Ok(crate::SignalDeliveryResult::Invalid);
        }

        match record.get_signal_memo(spec.name(), key)? {
            Some(crate::SignalMemoEntry::Value { .. }) => {
                return Ok(crate::SignalDeliveryResult::Duplicate);
            }
            Some(crate::SignalMemoEntry::Expired) => {
                return Ok(crate::SignalDeliveryResult::Closed);
            }
            None => {}
        }

        if let crate::TaskEnvelopeState::Sleeping {
            until: Some(deadline),
            ref signals,
            ..
        } = record.envelope
            && now_ms >= deadline
            && signals
                .iter()
                .any(|sig| sig.signal() == spec.name() && sig.key() == key)
        {
            record.set_signal_memo(spec.name(), key, &crate::SignalMemoEntry::Expired)?;
            self.upsert_task(record)?;
            return Ok(crate::SignalDeliveryResult::Closed);
        }

        record.set_signal_memo(
            spec.name(),
            key,
            &crate::SignalMemoEntry::Value {
                version: spec.version(),
                value,
                consumed: false,
            },
        )?;
        self.upsert_task(record)?;
        Ok(crate::SignalDeliveryResult::Delivered)
    }

    pub fn upsert_task(&mut self, record: TaskRecord) -> Result<(), SessionError> {
        if record.id.get() > self.counters.last_task_id {
            self.counters.last_task_id = record.id.get();
        }
        self.staged_tasks.insert(record.id, record.clone());
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Task { value: record }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(())
    }

    pub fn alloc_submission_id(&mut self) -> Result<SubmissionId, SessionError> {
        self.alloc_global_id()
            .and_then(SubmissionId::new)
            .ok_or_else(|| {
                SessionError::Refused(StorageRefusal::InvalidReference {
                    detail: "submission id overflow".to_owned(),
                })
            })
    }

    pub fn read_candidate_submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        if let Some(staged) = self.staged_submissions.get(&id) {
            return Ok(Some(staged.clone()));
        }
        if let Some(overlay) = self.ws.group_overlay.submissions.get(&id) {
            return Ok(Some(overlay.clone()));
        }
        if let Some(active) = self.ws.active_submissions.get(&id) {
            return Ok(Some(active.clone()));
        }
        Ok(self.prefetched.submissions.get(&id).cloned())
    }

    pub fn upsert_submission(&mut self, record: SubmissionRecord) -> Result<(), SessionError> {
        if record.id.get() > self.counters.last_submission_id {
            self.counters.last_submission_id = record.id.get();
        }
        self.staged_submissions.insert(record.id, record.clone());
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Submission { value: record }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(())
    }
}
