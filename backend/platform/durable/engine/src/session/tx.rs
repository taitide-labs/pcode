use pcode_delta::{Change, JsonValue, Tracker};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::{
    ConversationDocPolicy, ConversationId, ConversationOwnership, ConversationParent,
    ConversationRecord, Cursor, DocumentAddress, DocumentContent, DocumentCreate, DocumentId,
    DocumentPoint, DocumentQuery, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec,
    EntryDraft, EntryHead, EntryId, EntryQuery, EntryRecord, LatestForkPolicy, Page,
    ROOT_CONVERSATION_ID, RewindableForkPolicy, Seq, SessionError, Storage, StorageCounters,
    StorageRefusal, StorageWrite, StoredDocument, SubmissionId, SubmissionRecord, TaskId,
    TaskRecord, WatchFrame,
};

use super::state::{DocWatchUpdate, HotDoc, StagedAction, StagedDocChange, WorkingSet};

#[derive(Default)]
pub(super) struct PrefetchedReads {
    pub(super) tasks: BTreeMap<TaskId, TaskRecord>,
    pub(super) submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    pub(super) docs_by_id: BTreeMap<DocumentId, HotDoc>,
    pub(super) docs_by_addr: BTreeMap<DocumentAddress, Option<DocumentId>>,
    pub(super) entries: BTreeMap<EntryId, (ConversationId, Option<Seq>)>,
    pub(super) fork_as_of_docs: BTreeMap<(ConversationId, Seq), Vec<StoredDocument>>,
    pub(super) fork_current_docs: BTreeMap<ConversationId, Vec<StoredDocument>>,
    pub(super) touched_deferred_ids: BTreeSet<DocumentId>,
    pub(super) touched_deferred_addrs: BTreeSet<DocumentAddress>,
}

pub struct CommitDecision<R> {
    pub(super) output: R,
    pub(super) actions: Vec<StagedAction>,
    pub(super) touched_deferred_ids: BTreeSet<DocumentId>,
    pub(super) touched_deferred_addrs: BTreeSet<DocumentAddress>,
    pub(super) next_counters: StorageCounters,
    pub(super) prefetched_docs: BTreeMap<DocumentId, HotDoc>,
    pub(super) prefetched_entries: BTreeMap<EntryId, (ConversationId, Option<Seq>)>,
    pub(super) extra_failed_terminal_wait_targets: BTreeSet<TaskId>,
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
    ws: &'tx WorkingSet,
    storage: &'tx dyn Storage,
    now_ms: u64,
    read_only_session: bool,
    cache: Mutex<PrefetchedReads>,
}

impl std::fmt::Debug for ReadTx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadTx").finish_non_exhaustive()
    }
}

impl<'tx> ReadTx<'tx> {
    pub(super) fn new(
        ws: &'tx WorkingSet,
        storage: &'tx dyn Storage,
        now_ms: u64,
        read_only_session: bool,
    ) -> Self {
        Self {
            ws,
            storage,
            now_ms,
            read_only_session,
            cache: Mutex::new(PrefetchedReads::default()),
        }
    }

    fn take_cache(self) -> PrefetchedReads {
        self.cache.into_inner().unwrap_or_default()
    }

    pub fn conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, SessionError> {
        if !self.read_only_session {
            return Ok(self.ws.conversations.get(&id).cloned());
        }
        Ok(self.storage.get_conversation(id)?)
    }

    pub fn entry(&self, id: EntryId) -> Result<Option<EntryRecord>, SessionError> {
        let entry = self.storage.get_entry(id)?;
        if let Some(ref rec) = entry {
            let seq = self.storage.get_entry_seq(id)?;
            if let Ok(mut cache) = self.cache.lock() {
                cache.entries.insert(id, (rec.conversation_id, seq));
            }
        }
        Ok(entry)
    }

    pub fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, SessionError> {
        Ok(self.storage.scan_entries(query, limit, cursor)?)
    }

    pub fn latest_active_head(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, SessionError> {
        if !self.read_only_session
            && let Some(head) = self.ws.conv_latest_head.get(&conversation_id)
        {
            return Ok(*head);
        }
        Ok(self.storage.latest_active_head(conversation_id)?)
    }

    pub fn task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        if !self.read_only_session
            && let Some(task) = self.ws.live_tasks.get(&id)
        {
            return Ok(Some(task.clone()));
        }
        let loaded = self.storage.get_task(id)?;
        if let Some(ref rec) = loaded
            && let Ok(mut cache) = self.cache.lock()
        {
            cache.tasks.insert(id, rec.clone());
        }
        Ok(loaded)
    }

    pub fn submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, SessionError> {
        if !self.read_only_session
            && let Some(sub) = self.ws.active_submissions.get(&id)
        {
            return Ok(Some(sub.clone()));
        }
        let loaded = self.storage.get_submission(id)?;
        if let Some(ref rec) = loaded
            && let Ok(mut cache) = self.cache.lock()
        {
            cache.submissions.insert(id, rec.clone());
        }
        Ok(loaded)
    }

    pub fn submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        if !self.read_only_session {
            for sub in self.ws.active_submissions.values() {
                if sub.conversation_id == conversation_id
                    && sub.request_id.as_deref() == Some(request_id)
                {
                    return Ok(Some(sub.clone()));
                }
            }
        }
        let loaded = self
            .storage
            .get_submission_by_request_id(conversation_id, request_id)?;
        if let Some(ref rec) = loaded
            && let Ok(mut cache) = self.cache.lock()
        {
            cache.submissions.insert(rec.id, rec.clone());
        }
        Ok(loaded)
    }

    pub fn find_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<StoredDocument>, SessionError> {
        if let Ok(mut cache) = self.cache.lock() {
            cache.touched_deferred_addrs.insert(address.clone());
        }
        if !self.read_only_session {
            if let Some(doc_id) = self.ws.deferred_by_addr.get(address)
                && let Some(deferred) = self.ws.deferred.get(doc_id)
                && let Some(hot) = self.ws.hot_docs.get(doc_id)
            {
                if let Ok(mut cache) = self.cache.lock() {
                    cache.touched_deferred_ids.insert(*doc_id);
                }
                let mut stored = hot.to_stored();
                stored.version = deferred.version;
                stored.value.clone_from(&deferred.current_value);
                return Ok(Some(stored));
            }
            if let Some(mapped) = self.ws.addr_index.get(address) {
                match mapped {
                    Some(doc_id) => {
                        if let Some(hot) = self.ws.hot_docs.get(doc_id) {
                            return Ok((!hot.retired).then(|| hot.to_stored()));
                        }
                    }
                    None => return Ok(None),
                }
            }
        }

        let stored = self
            .storage
            .find_document_by_address(address, DocumentPoint::Current)?;
        if let Ok(mut cache) = self.cache.lock() {
            match &stored {
                Some(doc) => {
                    let hot = HotDoc::from_stored(doc.clone(), self.now_ms);
                    cache.docs_by_addr.insert(address.clone(), Some(hot.id));
                    cache.docs_by_id.insert(hot.id, hot);
                }
                None => {
                    cache.docs_by_addr.insert(address.clone(), None);
                }
            }
        }
        Ok(stored)
    }

    pub fn doc(&self, id: DocumentId) -> Result<Option<StoredDocument>, SessionError> {
        if let Ok(mut cache) = self.cache.lock() {
            cache.touched_deferred_ids.insert(id);
        }
        if !self.read_only_session {
            if let Some(deferred) = self.ws.deferred.get(&id)
                && let Some(hot) = self.ws.hot_docs.get(&id)
            {
                let mut stored = hot.to_stored();
                stored.version = deferred.version;
                stored.value.clone_from(&deferred.current_value);
                return Ok(Some(stored));
            }
            if let Some(hot) = self.ws.hot_docs.get(&id) {
                return Ok((!hot.retired).then(|| hot.to_stored()));
            }
        }

        let stored = self.storage.get_document(id, DocumentPoint::Current)?;
        if let Some(ref doc) = stored
            && let Ok(mut cache) = self.cache.lock()
        {
            let hot = HotDoc::from_stored(doc.clone(), self.now_ms);
            cache.docs_by_addr.insert(hot.address.clone(), Some(hot.id));
            cache.docs_by_id.insert(hot.id, hot);
        }
        Ok(stored)
    }

    pub fn prepare_fork(
        &self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
    ) -> Result<(), SessionError> {
        if let Some(entry) = self.storage.get_entry(at_entry_id)? {
            let seq = self.storage.get_entry_seq(at_entry_id)?;
            if let Ok(mut cache) = self.cache.lock() {
                cache
                    .entries
                    .insert(at_entry_id, (entry.conversation_id, seq));
            }
            let current_docs = self.storage.query_documents(&DocumentQuery {
                scope: DocumentScopeKey::Conversation(parent_id),
                at: DocumentPoint::Current,
                kind: None,
            })?;
            if let Ok(mut cache) = self.cache.lock() {
                cache.fork_current_docs.insert(parent_id, current_docs);
            }
            if let Some(s) = seq {
                let as_of_docs = self.storage.query_documents(&DocumentQuery {
                    scope: DocumentScopeKey::Conversation(parent_id),
                    at: DocumentPoint::At(s),
                    kind: None,
                })?;
                if let Ok(mut cache) = self.cache.lock() {
                    cache.fork_as_of_docs.insert((parent_id, s), as_of_docs);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn into_write_tx(self) -> WriteTx<'tx> {
        let ws = self.ws;
        let now_ms = self.now_ms;
        let counters = ws.counters;
        let prefetched = self.take_cache();
        let touched_deferred_ids = prefetched.touched_deferred_ids.clone();
        let touched_deferred_addrs = prefetched.touched_deferred_addrs.clone();

        WriteTx {
            ws,
            prefetched,
            now_ms,
            counters,
            actions: Vec::new(),
            touched_deferred_ids,
            touched_deferred_addrs,
            staged_convs: BTreeMap::new(),
            staged_entries: BTreeMap::new(),
            staged_tasks: BTreeMap::new(),
            staged_submissions: BTreeMap::new(),
            staged_docs: BTreeMap::new(),
            created_docs: BTreeSet::new(),
            copied_sources: BTreeSet::new(),
            mutated_docs: BTreeSet::new(),
            extra_failed_terminal_wait_targets: BTreeSet::new(),
        }
    }

    pub fn write<R, F>(self, f: F) -> Result<CommitDecision<R>, SessionError>
    where
        F: FnOnce(&mut WriteTx<'tx>) -> Result<R, SessionError>,
    {
        let mut writer = self.into_write_tx();
        let output = f(&mut writer)?;
        Ok(writer.finish(output))
    }

    #[must_use]
    pub fn read_only<R>(self, output: R) -> CommitDecision<R> {
        let counters = self.ws.counters;
        let prefetched = self.take_cache();
        CommitDecision {
            output,
            actions: Vec::new(),
            touched_deferred_ids: prefetched.touched_deferred_ids,
            touched_deferred_addrs: prefetched.touched_deferred_addrs,
            next_counters: counters,
            prefetched_docs: prefetched.docs_by_id,
            prefetched_entries: prefetched.entries,
            extra_failed_terminal_wait_targets: BTreeSet::new(),
        }
    }
}

pub struct WriteTx<'tx> {
    ws: &'tx WorkingSet,
    prefetched: PrefetchedReads,
    now_ms: u64,
    counters: StorageCounters,
    actions: Vec<StagedAction>,
    touched_deferred_ids: BTreeSet<DocumentId>,
    touched_deferred_addrs: BTreeSet<DocumentAddress>,
    staged_convs: BTreeMap<ConversationId, ConversationRecord>,
    staged_entries: BTreeMap<EntryId, EntryRecord>,
    staged_tasks: BTreeMap<TaskId, TaskRecord>,
    staged_submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    staged_docs: BTreeMap<DocumentId, HotDoc>,
    created_docs: BTreeSet<DocumentId>,
    copied_sources: BTreeSet<DocumentId>,
    mutated_docs: BTreeSet<DocumentId>,
    extra_failed_terminal_wait_targets: BTreeSet<TaskId>,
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

    fn conversation_exists(&self, id: ConversationId) -> bool {
        self.staged_convs.contains_key(&id) || self.ws.conversations.contains_key(&id)
    }

    fn resolve_doc(&self, id: DocumentId) -> Result<HotDoc, SessionError> {
        if let Some(staged) = self.staged_docs.get(&id) {
            return Ok(staged.clone());
        }
        if let Some(deferred) = self.ws.deferred.get(&id)
            && let Some(hot) = self.ws.hot_docs.get(&id)
        {
            let mut cloned = hot.clone();
            cloned.value = Arc::clone(&deferred.current_value);
            cloned.version = deferred.version;
            return Ok(cloned);
        }
        if let Some(hot) = self.ws.hot_docs.get(&id) {
            return Ok(hot.clone());
        }
        if let Some(hot) = self.prefetched.docs_by_id.get(&id) {
            return Ok(hot.clone());
        }
        Err(SessionError::Refused(StorageRefusal::DocumentNotFound {
            id,
        }))
    }

    fn entry_visible_in_chain(
        &self,
        parent_id: ConversationId,
        at_entry_id: EntryId,
        entry_conv_id: ConversationId,
    ) -> bool {
        let mut chain: BTreeMap<ConversationId, Option<EntryId>> = BTreeMap::new();
        let mut visited = BTreeSet::new();
        let mut cur_id = parent_id;
        let mut cur_cap: Option<EntryId> = None;

        while visited.insert(cur_id) {
            chain.insert(cur_id, cur_cap);
            let conv = self
                .staged_convs
                .get(&cur_id)
                .or_else(|| self.ws.conversations.get(&cur_id));
            let Some(conv) = conv else {
                break;
            };
            let Some(ref parent) = conv.parent else {
                break;
            };
            cur_cap = Some(match cur_cap {
                Some(existing) => existing.min(parent.at),
                None => parent.at,
            });
            cur_id = parent.conversation_id;
        }

        chain
            .get(&entry_conv_id)
            .is_some_and(|cap| cap.is_none_or(|max_id| at_entry_id <= max_id))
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
        if self.conversation_exists(id) {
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
        if !self.conversation_exists(parent_id) {
            return Err(SessionError::ConversationNotFound { id: parent_id });
        }
        let owner = match ownership {
            ConversationOwnership::Ownerless => None,
            ConversationOwnership::Task(owner) => {
                self.validate_live_conversation_owner(&owner)?;
                Some(owner)
            }
        };

        let entry_info: Option<(ConversationId, Option<Seq>)> =
            if let Some(staged) = self.staged_entries.get(&at_entry_id) {
                Some((staged.conversation_id, None))
            } else if let Some(&(cid, seq)) = self.prefetched.entries.get(&at_entry_id) {
                Some((cid, seq))
            } else {
                self.ws
                    .entry_meta
                    .get(&at_entry_id)
                    .map(|&(cid, seq)| (cid, Some(seq)))
            };

        let Some((entry_conv_id, entry_seq)) = entry_info else {
            return Err(SessionError::InvalidForkPoint {
                conversation_id: parent_id,
                entry_id: at_entry_id,
            });
        };
        if !self.entry_visible_in_chain(parent_id, at_entry_id, entry_conv_id) {
            return Err(SessionError::InvalidForkPoint {
                conversation_id: parent_id,
                entry_id: at_entry_id,
            });
        }

        let as_of_point = match entry_seq {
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
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::Conversation { value: record }),
            cache_insert: None,
            watch_update: None,
        });

        self.copy_fork_documents(parent_id, child_id, as_of_point)?;
        Ok(child_id)
    }

    fn collect_parent_docs_current(&self, parent_id: ConversationId) -> Vec<StoredDocument> {
        let target_scope = DocumentScopeKey::Conversation(parent_id);
        let mut by_id: BTreeMap<DocumentId, StoredDocument> = BTreeMap::new();
        if let Some(prefetched) = self.prefetched.fork_current_docs.get(&parent_id) {
            for doc in prefetched {
                by_id.insert(doc.record.id, doc.clone());
            }
        }
        for (id, hot) in &self.ws.hot_docs {
            if hot.address.scope == target_scope {
                if hot.retired {
                    let _removed = by_id.remove(id);
                } else {
                    let mut stored = hot.to_stored();
                    if let Some(def) = self.ws.deferred.get(id) {
                        stored.version = def.version;
                        stored.value.clone_from(&def.current_value);
                    }
                    by_id.insert(*id, stored);
                }
            }
        }
        for (id, staged) in &self.staged_docs {
            if staged.address.scope == target_scope {
                if staged.retired {
                    let _removed = by_id.remove(id);
                } else {
                    by_id.insert(*id, staged.to_stored());
                }
            }
        }
        by_id.into_values().collect()
    }

    fn collect_parent_docs_as_of(
        &self,
        parent_id: ConversationId,
        as_of_point: DocumentPoint,
    ) -> Vec<(StoredDocument, bool)> {
        if let DocumentPoint::At(seq) = as_of_point
            && let Some(prefetched) = self.prefetched.fork_as_of_docs.get(&(parent_id, seq))
        {
            return prefetched.iter().cloned().map(|doc| (doc, true)).collect();
        }
        let target_scope = DocumentScopeKey::Conversation(parent_id);
        let mut by_id: BTreeMap<DocumentId, HotDoc> = BTreeMap::new();
        for (id, hot) in &self.ws.hot_docs {
            if hot.address.scope == target_scope {
                by_id.insert(*id, hot.clone());
            }
        }
        for (id, staged) in &self.staged_docs {
            if staged.address.scope == target_scope {
                by_id.insert(*id, staged.clone());
            }
        }
        let mut out = Vec::new();
        for hot in by_id.into_values() {
            if let Some((ver, val)) = hot.snapshot_at(as_of_point) {
                let mut stored = hot.to_stored();
                stored.version = ver;
                stored.value.clone_from(&val);
                stored.deltas_since_base = 0;
                out.push((stored, true));
            } else if let DocumentPoint::At(seq) = as_of_point
                && !hot.rewind_history_complete
                && hot.created_at.is_none_or(|c| c <= seq)
                && hot.retired_at.is_none_or(|r| seq < r)
            {
                out.push((hot.to_stored(), false));
            }
        }
        out
    }

    fn copy_fork_documents(
        &mut self,
        parent_id: ConversationId,
        child_id: ConversationId,
        as_of_point: DocumentPoint,
    ) -> Result<(), SessionError> {
        let current_docs = self.collect_parent_docs_current(parent_id);
        for doc in current_docs {
            if doc_should_copy_on_fork(&doc.record.scope) == Some(false) {
                self.stage_doc_copy(&doc, child_id, DocumentPoint::Current, true)?;
            }
        }

        let as_of_docs = self.collect_parent_docs_as_of(parent_id, as_of_point);
        for (doc, cache_value_known) in as_of_docs {
            if doc_should_copy_on_fork(&doc.record.scope) == Some(true) {
                self.stage_doc_copy(&doc, child_id, as_of_point, cache_value_known)?;
            }
        }
        Ok(())
    }

    fn stage_doc_copy(
        &mut self,
        source: &StoredDocument,
        child_id: ConversationId,
        at: DocumentPoint,
        cache_value_known: bool,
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
        self.touched_deferred_ids.insert(source.record.id);
        self.touched_deferred_addrs.insert(source.record.address());
        let cache_insert = if cache_value_known {
            let value_arc = Arc::new(source.value.clone());
            let cached = HotDoc {
                id: new_id,
                address: addr,
                scope: new_scope,
                version: source.version,
                value: value_arc,
                deltas_since_base: 0,
                next_rev_idx: Some(1),
                created_at: None,
                retired_at: None,
                retired: false,
                last_accessed_ms: self.now_ms,
                rewind_history: Vec::new(),
                rewind_history_complete: true,
            };
            self.staged_docs.insert(new_id, cached.clone());
            Some((new_id, cached))
        } else {
            None
        };
        self.created_docs.insert(new_id);
        self.actions.push(StagedAction::Direct {
            write: Box::new(StorageWrite::DocumentCopy {
                record: create,
                source_id: source.record.id,
                at,
            }),
            cache_insert,
            watch_update: None,
        });
        Ok(())
    }

    pub fn append_entry(
        &mut self,
        conversation_id: ConversationId,
        draft: EntryDraft,
    ) -> Result<EntryId, SessionError> {
        if !self.conversation_exists(conversation_id) {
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
        for (id, task) in &self.staged_tasks {
            by_id.insert(*id, task.clone());
        }
        Ok(by_id.into_values().collect())
    }

    pub fn collect_candidate_conversations(&self) -> Result<Vec<ConversationRecord>, SessionError> {
        let mut by_id: BTreeMap<ConversationId, ConversationRecord> = self.ws.conversations.clone();
        for (id, conv) in &self.staged_convs {
            by_id.insert(*id, conv.clone());
        }
        Ok(by_id.into_values().collect())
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
        if !self.conversation_exists(options.conversation_id) {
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
        if let Some(doc_ids) = self.ws.live_task_docs.get(&task_id) {
            for &doc_id in doc_ids {
                to_retire.insert(doc_id);
            }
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
        if let Some(doc_id) = self.ws.deferred_by_addr.get(address) {
            return Ok(Some(*doc_id));
        }
        if let Some(mapped) = self.ws.addr_index.get(address) {
            return Ok(*mapped);
        }
        if let Some(mapped) = self.prefetched.docs_by_addr.get(address) {
            return Ok(*mapped);
        }
        Ok(None)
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
            .copied()
            .flatten())
    }

    pub fn read_candidate_doc(
        &mut self,
        address: &DocumentAddress,
    ) -> Result<Option<pcode_delta::JsonObject>, SessionError> {
        self.touched_deferred_addrs.insert(address.clone());
        for cached in self.staged_docs.values().rev() {
            if cached.address == *address {
                return Ok(if cached.retired {
                    None
                } else {
                    Some((*cached.value).clone())
                });
            }
        }
        if let Some(doc_id) = self.ws.deferred_by_addr.get(address)
            && let Some(deferred) = self.ws.deferred.get(doc_id)
        {
            self.touched_deferred_ids.insert(*doc_id);
            return Ok(Some((*deferred.current_value).clone()));
        }
        if let Some(Some(doc_id)) = self.ws.addr_index.get(address)
            && let Some(hot) = self.ws.hot_docs.get(doc_id)
            && !hot.retired
        {
            return Ok(Some((*hot.value).clone()));
        }
        if let Some(Some(doc_id)) = self.prefetched.docs_by_addr.get(address)
            && let Some(hot) = self.prefetched.docs_by_id.get(doc_id)
            && !hot.retired
        {
            return Ok(Some((*hot.value).clone()));
        }
        Ok(None)
    }

    pub fn read_candidate_submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        if let Some(staged) = self.staged_submissions.get(&id) {
            return Ok(Some(staged.clone()));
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
        let cached = HotDoc {
            id,
            address: addr,
            scope,
            version: spec.version,
            value: Arc::clone(&initial_arc),
            deltas_since_base: 0,
            next_rev_idx: Some(1),
            created_at: None,
            retired_at: None,
            retired: false,
            last_accessed_ms: self.now_ms,
            rewind_history: Vec::new(),
            rewind_history_complete: true,
        };
        self.staged_docs.insert(id, cached.clone());
        self.created_docs.insert(id);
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

        self.touched_deferred_ids.insert(id);
        self.touched_deferred_addrs.insert(doc.address.clone());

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
        updated_cache.last_accessed_ms = self.now_ms;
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
        doc.last_accessed_ms = self.now_ms;
        let last_value = Arc::clone(&doc.value);
        let address = doc.address.clone();
        self.staged_docs.insert(id, doc.clone());
        self.touched_deferred_ids.insert(id);
        self.touched_deferred_addrs.insert(address.clone());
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
