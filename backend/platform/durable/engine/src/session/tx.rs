use pcode_delta::{Change, JsonValue, Tracker};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::{
    ConversationDocPolicy, ConversationId, ConversationOwnership, ConversationParent,
    ConversationQuery, ConversationRecord, Cursor, DocumentAddress, DocumentContent,
    DocumentCreate, DocumentId, DocumentPoint, DocumentQuery, DocumentScope, DocumentScopeKey,
    DocumentScopeKind, DocumentSpec, EntryDraft, EntryHead, EntryId, EntryQuery, EntryRecord,
    LatestForkPolicy, Page, ROOT_CONVERSATION_ID, RewindableForkPolicy, ScanOrder, SessionError,
    StorageCounters, StorageRefusal, StorageWrite, StoredDocument, SubmissionId, SubmissionRecord,
    TaskId, TaskRecord, TouchKey, WatchFrame, visible_entries,
};

use super::state::{CachedDoc, DocWatchUpdate, SessionInner, StagedAction, StagedDocChange};

pub struct CommitDecision<R> {
    pub(super) output: R,
    pub(super) actions: Vec<StagedAction>,
    pub(super) touched_keys: BTreeSet<TouchKey>,
    pub(super) next_counters: StorageCounters,
}

impl<R: std::fmt::Debug> std::fmt::Debug for CommitDecision<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitDecision")
            .field("output", &self.output)
            .field("action_count", &self.actions.len())
            .finish_non_exhaustive()
    }
}

impl<R> CommitDecision<R> {
    pub(super) fn is_deferred_eligible(&self) -> bool {
        !self.actions.is_empty()
            && self.actions.iter().all(|action| match action {
                StagedAction::DocChange(change) => {
                    !change.created_in_same_tx && change.scope.allows_deferred()
                }
                StagedAction::Direct { .. } => false,
            })
    }
}

pub struct ReadTx<'tx> {
    inner: &'tx SessionInner,
    read_touched: Mutex<BTreeSet<TouchKey>>,
}

impl std::fmt::Debug for ReadTx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadTx").finish_non_exhaustive()
    }
}

impl<'tx> ReadTx<'tx> {
    pub(super) const fn new(inner: &'tx SessionInner) -> Self {
        Self {
            inner,
            read_touched: Mutex::new(BTreeSet::new()),
        }
    }

    fn record_touch(&self, key: TouchKey) {
        if let Ok(mut guard) = self.read_touched.lock() {
            guard.insert(key);
        }
    }

    fn take_read_touched(self) -> BTreeSet<TouchKey> {
        self.read_touched.into_inner().unwrap_or_default()
    }

    pub async fn conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, SessionError> {
        self.inner.wait_for_key(&TouchKey::Conversation(id)).await?;
        self.inner
            .run_storage(move |s| s.get_conversation(id))
            .await
    }

    pub async fn entry(&self, id: EntryId) -> Result<Option<EntryRecord>, SessionError> {
        self.inner.wait_for_key(&TouchKey::Entry(id)).await?;
        self.inner.run_storage(move |s| s.get_entry(id)).await
    }

    pub async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, SessionError> {
        self.inner
            .wait_for_key(&TouchKey::ConversationTail(query.conversation_id))
            .await?;
        let q = query.clone();
        self.inner
            .run_storage(move |s| s.scan_entries(&q, limit, cursor))
            .await
    }

    pub async fn latest_active_head(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, SessionError> {
        self.inner
            .wait_for_key(&TouchKey::ConversationTail(conversation_id))
            .await?;
        self.inner
            .run_storage(move |s| {
                let mut cursor = None;
                loop {
                    let page = s.scan_entries(
                        &EntryQuery {
                            conversation_id,
                            min_entry_id: None,
                            max_entry_id: None,
                            order: ScanOrder::Descending,
                        },
                        128,
                        cursor,
                    )?;
                    for entry in &page.items {
                        if let Some(head) = entry.head {
                            return Ok(Some(head));
                        }
                    }
                    match page.next {
                        Some(next) => cursor = Some(next),
                        None => return Ok(None),
                    }
                }
            })
            .await
    }

    pub async fn task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        self.inner.wait_for_key(&TouchKey::Task(id)).await?;
        self.inner.run_storage(move |s| s.get_task(id)).await
    }

    pub async fn submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        self.inner.wait_for_key(&TouchKey::Submission(id)).await?;
        self.inner.run_storage(move |s| s.get_submission(id)).await
    }

    pub async fn submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        let req_owned = request_id.to_owned();
        self.inner
            .wait_for_key(&TouchKey::RequestId(conversation_id, req_owned.clone()))
            .await?;
        self.inner
            .run_storage(move |s| s.get_submission_by_request_id(conversation_id, &req_owned))
            .await
    }

    pub async fn find_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<StoredDocument>, SessionError> {
        let touch = TouchKey::DocumentAddress(address.clone());
        self.inner.wait_for_key(&touch).await?;
        self.record_touch(touch);
        let deferred_val = {
            let guard = self.inner.lock_state()?;
            guard.check_open()?;
            guard
                .deferred_by_addr
                .get(address)
                .and_then(|id| guard.deferred_docs.get(id))
                .map(|d| (d.id, d.version, Arc::clone(&d.current_value)))
        };
        let addr_owned = address.clone();
        let mut stored = self
            .inner
            .run_storage(move |s| s.find_document_by_address(&addr_owned, DocumentPoint::Current))
            .await?;
        if let (Some(doc), Some((def_id, def_ver, def_val))) = (&mut stored, deferred_val)
            && doc.record.id == def_id
        {
            doc.version = def_ver;
            doc.value.clone_from(&(*def_val));
        }
        Ok(stored)
    }

    pub fn write<R, F>(self, f: F) -> Result<CommitDecision<R>, SessionError>
    where
        F: FnOnce(&mut WriteTx<'tx>) -> Result<R, SessionError>,
    {
        let inner = self.inner;
        let touched_keys = self.take_read_touched();
        let counters = {
            let guard = inner.lock_state()?;
            guard.check_open()?;
            guard.counters
        };
        let mut writer = WriteTx {
            inner,
            counters,
            actions: Vec::new(),
            touched_keys,
            staged_convs: BTreeMap::new(),
            staged_entries: BTreeMap::new(),
            staged_tasks: BTreeMap::new(),
            staged_submissions: BTreeMap::new(),
            staged_docs: BTreeMap::new(),
            created_docs: BTreeSet::new(),
            copied_sources: BTreeSet::new(),
            mutated_docs: BTreeSet::new(),
        };
        let output = f(&mut writer)?;
        Ok(CommitDecision {
            output,
            actions: writer.actions,
            touched_keys: writer.touched_keys,
            next_counters: writer.counters,
        })
    }

    #[must_use]
    pub fn read_only<R>(self, output: R) -> CommitDecision<R> {
        let inner = self.inner;
        let touched_keys = self.take_read_touched();
        let counters = inner
            .state
            .lock()
            .map_or_else(|_| StorageCounters::default(), |g| g.counters);
        CommitDecision {
            output,
            actions: Vec::new(),
            touched_keys,
            next_counters: counters,
        }
    }
}

pub struct WriteTx<'tx> {
    inner: &'tx SessionInner,
    counters: StorageCounters,
    actions: Vec<StagedAction>,
    touched_keys: BTreeSet<TouchKey>,
    staged_convs: BTreeMap<ConversationId, ConversationRecord>,
    staged_entries: BTreeMap<EntryId, EntryRecord>,
    staged_tasks: BTreeMap<TaskId, TaskRecord>,
    staged_submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    staged_docs: BTreeMap<DocumentId, CachedDoc>,
    created_docs: BTreeSet<DocumentId>,
    copied_sources: BTreeSet<DocumentId>,
    mutated_docs: BTreeSet<DocumentId>,
}

impl std::fmt::Debug for WriteTx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteTx")
            .field("staged_actions", &self.actions.len())
            .finish_non_exhaustive()
    }
}

fn scope_matches_spec(spec: &DocumentSpec, scope: &DocumentScope) -> bool {
    match (spec.scope_kind, scope) {
        (DocumentScopeKind::Session, DocumentScope::Session)
        | (DocumentScopeKind::Task, DocumentScope::Task { .. }) => true,
        (DocumentScopeKind::Conversation(expected), DocumentScope::Conversation { policy, .. }) => {
            expected == *policy
        }
        (
            DocumentScopeKind::Session,
            DocumentScope::Conversation { .. } | DocumentScope::Task { .. },
        )
        | (
            DocumentScopeKind::Conversation(_),
            DocumentScope::Session | DocumentScope::Task { .. },
        )
        | (DocumentScopeKind::Task, DocumentScope::Session | DocumentScope::Conversation { .. }) => {
            false
        }
    }
}

fn doc_should_copy_on_fork(scope: &DocumentScope) -> Option<bool> {
    match scope {
        DocumentScope::Conversation { policy, .. } => match policy {
            ConversationDocPolicy::Latest {
                fork: LatestForkPolicy::Current,
            }
            | ConversationDocPolicy::Rewindable {
                fork: RewindableForkPolicy::Current,
            } => Some(false),
            ConversationDocPolicy::Rewindable {
                fork: RewindableForkPolicy::AsOf,
            } => Some(true),
            ConversationDocPolicy::Latest {
                fork: LatestForkPolicy::Initial,
            }
            | ConversationDocPolicy::Rewindable {
                fork: RewindableForkPolicy::Initial,
            } => None,
        },
        DocumentScope::Session | DocumentScope::Task { .. } => None,
    }
}

impl WriteTx<'_> {
    fn alloc_global_id(&mut self) -> Option<u64> {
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

    fn alloc_conv_id(&mut self) -> Result<ConversationId, SessionError> {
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

    fn alloc_doc_id(&mut self) -> Result<DocumentId, SessionError> {
        self.alloc_global_id()
            .and_then(DocumentId::new)
            .ok_or_else(|| {
                SessionError::Refused(StorageRefusal::InvalidReference {
                    detail: "document id overflow".to_owned(),
                })
            })
    }

    fn conversation_exists(&self, id: ConversationId) -> Result<bool, SessionError> {
        if self.staged_convs.contains_key(&id) {
            return Ok(true);
        }
        Ok(self.inner.storage.get_conversation(id)?.is_some())
    }

    fn resolve_doc(&self, id: DocumentId) -> Result<CachedDoc, SessionError> {
        if let Some(staged) = self.staged_docs.get(&id) {
            return Ok(staged.clone());
        }
        {
            let guard = self.inner.lock_state()?;
            if let Some(deferred) = guard.deferred_docs.get(&id)
                && let Some(cached) = guard.doc_cache.get(&id)
            {
                let mut cloned = cached.clone();
                cloned.value = Arc::clone(&deferred.current_value);
                return Ok(cloned);
            }
            if let Some(cached) = guard.doc_cache.get(&id) {
                return Ok(cached.clone());
            }
        }
        let Some(stored) = self
            .inner
            .storage
            .get_document(id, DocumentPoint::Current)?
        else {
            return Err(SessionError::Refused(StorageRefusal::DocumentNotFound {
                id,
            }));
        };
        Ok(CachedDoc {
            address: stored.record.address(),
            scope: stored.record.scope,
            version: stored.version,
            value: Arc::new(stored.value),
            deltas_since_base: stored.deltas_since_base,
            retired: stored.record.retired_at.is_some(),
            last_accessed_ms: self.inner.options.clock.now_ms(),
        })
    }

    fn collect_all_conversations(&self) -> Result<Vec<ConversationRecord>, SessionError> {
        let mut by_id: BTreeMap<ConversationId, ConversationRecord> = BTreeMap::new();
        let mut cursor = None;
        loop {
            let page = self.inner.storage.scan_conversations(
                &ConversationQuery::default(),
                256,
                cursor,
            )?;
            for conv in page.items {
                by_id.insert(conv.id, conv);
            }
            match page.next {
                Some(next_cur) => cursor = Some(next_cur),
                None => break,
            }
        }
        for (id, conv) in &self.staged_convs {
            by_id.insert(*id, conv.clone());
        }
        Ok(by_id.into_values().collect())
    }

    fn collect_entries_for_chain(
        &self,
        convs: &[ConversationRecord],
        start: ConversationId,
    ) -> Result<Vec<EntryRecord>, SessionError> {
        let conv_map: BTreeMap<ConversationId, &ConversationRecord> =
            convs.iter().map(|c| (c.id, c)).collect();
        let mut chain_ids = Vec::new();
        let mut visited = BTreeSet::new();
        let mut cur = start;
        while visited.insert(cur) {
            chain_ids.push(cur);
            if let Some(conv) = conv_map.get(&cur)
                && let Some(ref parent) = conv.parent
            {
                cur = parent.conversation_id;
            } else {
                break;
            }
        }

        let mut all_entries = Vec::new();
        for cid in chain_ids {
            let mut cursor = None;
            loop {
                let page = self.inner.storage.scan_entries(
                    &EntryQuery {
                        conversation_id: cid,
                        min_entry_id: None,
                        max_entry_id: None,
                        order: ScanOrder::Ascending,
                    },
                    256,
                    cursor,
                )?;
                all_entries.extend(page.items);
                match page.next {
                    Some(next_cur) => cursor = Some(next_cur),
                    None => break,
                }
            }
        }
        for entry in self.staged_entries.values() {
            all_entries.push(entry.clone());
        }
        Ok(all_entries)
    }

    fn validate_live_conversation_owner(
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
                task.status,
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
        };
        self.staged_convs.insert(id, record.clone());
        self.touched_keys.insert(TouchKey::Conversation(id));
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
        let id = self.alloc_conv_id()?;
        let record = ConversationRecord {
            id,
            parent: None,
            owner,
        };
        self.staged_convs.insert(id, record.clone());
        self.touched_keys.insert(TouchKey::Conversation(id));
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Conversation { value: record }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(id)
    }

    pub fn fork_conversation(
        &mut self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
        ownership: ConversationOwnership,
    ) -> Result<ConversationId, SessionError> {
        if !self.conversation_exists(parent_id)? {
            return Err(SessionError::ConversationNotFound { id: parent_id });
        }
        let owner = match ownership {
            ConversationOwnership::Ownerless => None,
            ConversationOwnership::Task(owner) => {
                self.validate_live_conversation_owner(&owner)?;
                Some(owner)
            }
        };

        let convs = self.collect_all_conversations()?;
        let entries = self.collect_entries_for_chain(&convs, parent_id)?;
        let visible = visible_entries(parent_id, &convs, &entries);
        if !visible.iter().any(|e| e.id == at_entry_id) {
            return Err(SessionError::InvalidForkPoint {
                conversation_id: parent_id,
                entry_id: at_entry_id,
            });
        }

        let as_of_point = match self.inner.storage.get_entry_seq(at_entry_id)? {
            Some(seq) => DocumentPoint::At(seq),
            None => DocumentPoint::Current,
        };

        let child_id = self.alloc_conv_id()?;
        let record = ConversationRecord {
            id: child_id,
            parent: Some(ConversationParent {
                conversation_id: parent_id,
                at: at_entry_id,
            }),
            owner,
        };
        self.staged_convs.insert(child_id, record.clone());
        self.touched_keys.insert(TouchKey::Conversation(child_id));
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Conversation { value: record }),
            cache_insert: None,
            watch_update: None,
        });

        self.copy_fork_documents(parent_id, child_id, as_of_point)?;
        Ok(child_id)
    }

    fn copy_fork_documents(
        &mut self,
        parent_id: ConversationId,
        child_id: ConversationId,
        as_of_point: DocumentPoint,
    ) -> Result<(), SessionError> {
        let current_docs = self.inner.storage.query_documents(&DocumentQuery {
            scope: DocumentScopeKey::Conversation(parent_id),
            at: DocumentPoint::Current,
            kind: None,
        })?;
        for doc in current_docs {
            if doc_should_copy_on_fork(&doc.record.scope) == Some(false) {
                self.stage_doc_copy(&doc, child_id, DocumentPoint::Current)?;
            }
        }

        let as_of_docs = self.inner.storage.query_documents(&DocumentQuery {
            scope: DocumentScopeKey::Conversation(parent_id),
            at: as_of_point,
            kind: None,
        })?;
        for doc in as_of_docs {
            if doc_should_copy_on_fork(&doc.record.scope) == Some(true) {
                self.stage_doc_copy(&doc, child_id, as_of_point)?;
            }
        }
        Ok(())
    }

    fn stage_doc_copy(
        &mut self,
        source: &StoredDocument,
        child_id: ConversationId,
        at: DocumentPoint,
    ) -> Result<(), SessionError> {
        let DocumentScope::Conversation { policy, .. } = source.record.scope else {
            return Ok(());
        };
        let new_id = self.alloc_doc_id()?;
        let new_scope = DocumentScope::Conversation {
            conversation_id: child_id,
            policy,
        };
        let create = DocumentCreate {
            id: new_id,
            kind: source.record.kind.clone(),
            key: source.record.key.clone(),
            scope: new_scope.clone(),
        };
        let addr = create.address();
        if self.mutated_docs.contains(&source.record.id)
            || self.created_docs.contains(&source.record.id)
        {
            return Err(SessionError::Refused(StorageRefusal::InvalidReference {
                detail: format!(
                    "cannot copy and mutate source document {} in the same transaction",
                    source.record.id.get()
                ),
            }));
        }
        self.copied_sources.insert(source.record.id);
        let cached = CachedDoc {
            address: addr.clone(),
            scope: new_scope,
            version: source.version,
            value: Arc::new(source.value.clone()),
            deltas_since_base: 0,
            retired: false,
            last_accessed_ms: self.inner.options.clock.now_ms(),
        };
        self.staged_docs.insert(new_id, cached.clone());
        self.created_docs.insert(new_id);
        self.touched_keys.insert(TouchKey::DocumentId(new_id));
        self.touched_keys.insert(TouchKey::DocumentAddress(addr));
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::DocumentCopy {
                record: create,
                source_id: source.record.id,
                at,
            }),
            cache_insert: Some((new_id, cached)),
            watch_update: None,
        });
        Ok(())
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
        self.touched_keys.insert(TouchKey::Entry(id));
        self.touched_keys
            .insert(TouchKey::ConversationTail(conversation_id));
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Entry { value: record }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(id)
    }

    fn alloc_task_id(&mut self) -> Result<TaskId, SessionError> {
        self.alloc_global_id().and_then(TaskId::new).ok_or_else(|| {
            SessionError::Refused(StorageRefusal::InvalidReference {
                detail: "task id overflow".to_owned(),
            })
        })
    }

    pub fn candidate_task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        if let Some(staged) = self.staged_tasks.get(&id) {
            return Ok(Some(staged.clone()));
        }
        Ok(self.inner.storage.get_task(id)?)
    }

    pub fn collect_candidate_tasks(&self) -> Result<Vec<TaskRecord>, SessionError> {
        let mut by_id: BTreeMap<TaskId, TaskRecord> = BTreeMap::new();
        let mut cursor = None;
        loop {
            let page = self
                .inner
                .storage
                .scan_tasks(&crate::TaskQuery::default(), 256, cursor)?;
            for task in page.items {
                by_id.insert(task.id, task);
            }
            match page.next {
                Some(next_cur) => cursor = Some(next_cur),
                None => break,
            }
        }
        for (id, task) in &self.staged_tasks {
            by_id.insert(*id, task.clone());
        }
        Ok(by_id.into_values().collect())
    }

    pub fn collect_candidate_conversations(&self) -> Result<Vec<ConversationRecord>, SessionError> {
        self.collect_all_conversations()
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
                        owner.status,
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
        let envelope = crate::TaskEnvelopeData {
            state: crate::TaskEnvelopeState::Pending {
                checkpoint: initial_checkpoint,
                wake: None,
            },
            memos: BTreeMap::new(),
            abort_reason: None,
            abandon_on_restart: options.abandon_on_restart,
        };
        let mut record = TaskRecord {
            id,
            conversation_id: options.conversation_id,
            kind: kind.into(),
            version,
            input,
            status: crate::TaskStatus::Pending,
            state_data: JsonValue::Null,
            owner_task_id,
            background: options.background,
            abort_requested: false,
            restarts: 0,
            started_at: None,
            ended_at: None,
        };
        envelope.write_into(&mut record)?;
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
                record.status,
                crate::TaskStatus::Completing | crate::TaskStatus::Terminal
            )
        {
            return Ok(crate::SignalDeliveryResult::Closed);
        }
        if key.is_empty() || !spec.is_valid(&value) {
            return Ok(crate::SignalDeliveryResult::Invalid);
        }

        let mut env = crate::TaskEnvelopeData::from_record(&record)?;
        match env.get_signal_memo(spec.name(), key)? {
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
        } = env.state
            && now_ms >= deadline
            && signals
                .iter()
                .any(|sig| sig.signal() == spec.name() && sig.key() == key)
        {
            env.set_signal_memo(spec.name(), key, &crate::SignalMemoEntry::Expired)?;
            env.write_into(&mut record)?;
            self.upsert_task(record)?;
            return Ok(crate::SignalDeliveryResult::Closed);
        }

        env.set_signal_memo(
            spec.name(),
            key,
            &crate::SignalMemoEntry::Value {
                version: spec.version(),
                value,
                consumed: false,
            },
        )?;
        env.write_into(&mut record)?;
        self.upsert_task(record)?;
        Ok(crate::SignalDeliveryResult::Delivered)
    }

    pub fn retire_task_docs(&mut self, task_id: TaskId) -> Result<usize, SessionError> {
        let mut to_retire = BTreeSet::new();
        let stored_docs = self.inner.storage.query_documents(&DocumentQuery {
            scope: DocumentScopeKey::Task(task_id),
            at: DocumentPoint::Current,
            kind: None,
        })?;
        for doc in stored_docs {
            to_retire.insert(doc.record.id);
        }
        for (doc_id, cached) in &self.staged_docs {
            if cached.address.scope == DocumentScopeKey::Task(task_id) {
                if cached.retired {
                    let _removed = to_retire.remove(doc_id);
                } else {
                    to_retire.insert(*doc_id);
                }
            }
        }
        let count = to_retire.len();
        for doc_id in to_retire {
            self.retire_doc(doc_id)?;
        }
        Ok(count)
    }

    pub fn upsert_task(&mut self, record: TaskRecord) -> Result<(), SessionError> {
        if record.id.get() > self.counters.last_task_id {
            self.counters.last_task_id = record.id.get();
        }
        self.staged_tasks.insert(record.id, record.clone());
        self.touched_keys.insert(TouchKey::Task(record.id));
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

    pub fn find_doc_id(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<DocumentId>, SessionError> {
        for (doc_id, cached) in self.staged_docs.iter().rev() {
            if cached.address == *address {
                return Ok(if cached.retired { None } else { Some(*doc_id) });
            }
        }
        Ok(self
            .inner
            .storage
            .find_document_by_address(address, DocumentPoint::Current)?
            .map(|d| d.record.id))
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
        let mut cursor = None;
        loop {
            let page = self.inner.storage.scan_entries(
                &EntryQuery {
                    conversation_id,
                    min_entry_id: None,
                    max_entry_id: None,
                    order: ScanOrder::Descending,
                },
                128,
                cursor,
            )?;
            for entry in &page.items {
                if let Some(head) = entry.head {
                    if best.is_none_or(|(eid, _)| entry.id > eid) {
                        best = Some((entry.id, head));
                    }
                    return Ok(best.map(|(_, h)| h));
                }
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        Ok(best.map(|(_, h)| h))
    }

    pub fn read_candidate_doc(
        &mut self,
        address: &DocumentAddress,
    ) -> Result<Option<pcode_delta::JsonObject>, SessionError> {
        self.touched_keys
            .insert(TouchKey::DocumentAddress(address.clone()));
        for cached in self.staged_docs.values().rev() {
            if cached.address == *address {
                return Ok(if cached.retired {
                    None
                } else {
                    Some((*cached.value).clone())
                });
            }
        }
        {
            let guard = self.inner.lock_state()?;
            if let Some(doc_id) = guard.deferred_by_addr.get(address)
                && let Some(deferred) = guard.deferred_docs.get(doc_id)
            {
                return Ok(Some((*deferred.current_value).clone()));
            }
        }
        Ok(self
            .inner
            .storage
            .find_document_by_address(address, DocumentPoint::Current)?
            .map(|d| d.value))
    }

    pub fn read_candidate_submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        if let Some(staged) = self.staged_submissions.get(&id) {
            return Ok(Some(staged.clone()));
        }
        Ok(self.inner.storage.get_submission(id)?)
    }

    pub fn upsert_submission(&mut self, record: SubmissionRecord) -> Result<(), SessionError> {
        if record.id.get() > self.counters.last_submission_id {
            self.counters.last_submission_id = record.id.get();
        }
        self.staged_submissions.insert(record.id, record.clone());
        self.touched_keys.insert(TouchKey::Submission(record.id));
        if let Some(ref req_id) = record.request_id {
            self.touched_keys
                .insert(TouchKey::RequestId(record.conversation_id, req_id.clone()));
        }
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Submission { value: record }),
            cache_insert: None,
            watch_update: None,
        });
        Ok(())
    }

    pub fn create_doc(
        &mut self,
        spec: &DocumentSpec,
        scope: DocumentScope,
        key: Option<String>,
    ) -> Result<DocumentId, SessionError> {
        if !scope_matches_spec(spec, &scope) {
            return Err(SessionError::DocumentMismatch {
                kind: spec.kind.clone(),
            });
        }
        if spec.kind.is_empty() || spec.kind.contains('\0') {
            return Err(SessionError::DocumentMismatch {
                kind: spec.kind.clone(),
            });
        }
        if key
            .as_deref()
            .is_some_and(|k| k.is_empty() || k.contains('\0'))
        {
            return Err(SessionError::DocumentMismatch {
                kind: spec.kind.clone(),
            });
        }
        let id = self.alloc_doc_id()?;
        let create = DocumentCreate {
            id,
            kind: spec.kind.clone(),
            key,
            scope: scope.clone(),
        };
        let addr = create.address();
        let initial_arc = Arc::new(spec.initial.clone());
        let cached = CachedDoc {
            address: addr.clone(),
            scope,
            version: spec.version,
            value: Arc::clone(&initial_arc),
            deltas_since_base: 0,
            retired: false,
            last_accessed_ms: self.inner.options.clock.now_ms(),
        };
        self.staged_docs.insert(id, cached.clone());
        self.created_docs.insert(id);
        self.touched_keys.insert(TouchKey::DocumentId(id));
        self.touched_keys.insert(TouchKey::DocumentAddress(addr));
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::DocumentCreate {
                record: create,
                content: DocumentContent::Base {
                    version: spec.version,
                    value: (*initial_arc).clone(),
                },
            }),
            cache_insert: Some((id, cached)),
            watch_update: None,
        });
        Ok(id)
    }

    pub fn change_doc<F>(
        &mut self,
        id: DocumentId,
        spec: &DocumentSpec,
        edit: F,
    ) -> Result<(), SessionError>
    where
        F: FnOnce(&mut Change<'_>) -> Result<(), SessionError>,
    {
        if self.copied_sources.contains(&id) {
            return Err(SessionError::Refused(StorageRefusal::InvalidReference {
                detail: format!(
                    "cannot mutate document {} copied as fork source in the same transaction",
                    id.get()
                ),
            }));
        }
        self.mutated_docs.insert(id);
        let doc = self.resolve_doc(id)?;
        if doc.retired {
            return Err(SessionError::Refused(StorageRefusal::DocumentRetired {
                id,
            }));
        }
        if doc.address.kind != spec.kind || !scope_matches_spec(spec, &doc.scope) {
            return Err(SessionError::DocumentMismatch {
                kind: spec.kind.clone(),
            });
        }

        self.touched_keys.insert(TouchKey::DocumentId(id));
        self.touched_keys
            .insert(TouchKey::DocumentAddress(doc.address.clone()));

        let tracker = Tracker::new(JsonValue::Object((*doc.value).clone()));
        let mut draft = tracker.begin_change();
        edit(&mut draft)?;
        let prepared = draft.prepare();
        if prepared.ops().is_empty() && doc.version == spec.version {
            return Ok(());
        }

        let (next_val, ops) = prepared.into_value_and_ops();
        let JsonValue::Object(next_obj) = next_val else {
            return Err(SessionError::DocumentMismatch {
                kind: spec.kind.clone(),
            });
        };
        let next_arc = Arc::new(next_obj);

        let mut updated_cache = doc.clone();
        updated_cache.version = spec.version;
        updated_cache.value = Arc::clone(&next_arc);
        self.staged_docs.insert(id, updated_cache);

        self.actions.push(StagedAction::DocChange(StagedDocChange {
            id,
            address: doc.address,
            scope: doc.scope,
            version: spec.version,
            next_value: next_arc,
            ops,
            deltas_since_base: doc.deltas_since_base,
            checkpoint_when: Arc::clone(&spec.checkpoint_when),
            created_in_same_tx: self.created_docs.contains(&id),
        }));
        Ok(())
    }

    pub fn retire_doc(&mut self, id: DocumentId) -> Result<(), SessionError> {
        if self.copied_sources.contains(&id) {
            return Err(SessionError::Refused(StorageRefusal::InvalidReference {
                detail: format!(
                    "cannot retire document {} copied as fork source in the same transaction",
                    id.get()
                ),
            }));
        }
        self.mutated_docs.insert(id);
        let mut doc = self.resolve_doc(id)?;
        if doc.retired {
            return Err(SessionError::Refused(StorageRefusal::DocumentRetired {
                id,
            }));
        }
        doc.retired = true;
        let last_value = Arc::clone(&doc.value);
        let address = doc.address.clone();
        self.staged_docs.insert(id, doc.clone());
        self.touched_keys.insert(TouchKey::DocumentId(id));
        self.touched_keys
            .insert(TouchKey::DocumentAddress(address.clone()));
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::DocumentRetire { id }),
            cache_insert: Some((id, doc)),
            watch_update: Some(DocWatchUpdate {
                address,
                frame: WatchFrame {
                    value: last_value,
                    ops: Vec::new(),
                    retired: true,
                },
            }),
        });
        Ok(())
    }
}
