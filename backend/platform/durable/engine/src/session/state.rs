mod docs;
mod overlay;
mod registries;

use pcode_delta::{JsonObject, Op};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::{
    CheckpointFn, ConversationId, ConversationRecord, DocumentAddress, DocumentId, DocumentPoint,
    DocumentQuery, DocumentScope, DocumentScopeKey, EntryId, ROOT_CONVERSATION_ID, Seq,
    SessionError, Storage, StorageCounters, StorageWrite, SubmissionId, SubmissionQuery,
    SubmissionRecord, SubmissionStatus, TaskEnvelopeState, TaskId, TaskQuery, TaskRecord,
    TaskStatus, WatchFrame,
};

pub(super) use self::docs::{DeferredDoc, HotDoc, PublishedDoc, PublishedSnapshot};
pub(super) use self::overlay::{
    GroupOverlay, MAX_CACHED_IDLE_CONVS, MAX_ENTRY_META_ENTRIES, collect_reachable_conversation_ids,
};
pub use self::registries::CloseListenerFn;
pub(super) use self::registries::{SessionInner, SessionShared};

pub(super) const MAX_OUTSTANDING: usize = 256;

pub(super) const LIFECYCLE_OPEN: u8 = 0;
pub(super) const LIFECYCLE_CLOSED: u8 = 1;
pub(super) const LIFECYCLE_POISONED: u8 = 2;

pub(super) struct DocWatchUpdate {
    pub(super) address: DocumentAddress,
    pub(super) frame: WatchFrame,
}

pub(super) struct StagedDocChange {
    pub(super) id: DocumentId,
    pub(super) address: DocumentAddress,
    pub(super) scope: DocumentScope,
    pub(super) version: u32,
    pub(super) next_value: Arc<JsonObject>,
    pub(super) ops: Vec<Op>,
    pub(super) deltas_since_base: usize,
    pub(super) checkpoint_when: CheckpointFn,
    pub(super) created_in_same_tx: bool,
}

pub(super) enum StagedAction {
    Direct {
        write: Box<StorageWrite>,
        cache_insert: Option<(DocumentId, HotDoc)>,
        watch_update: Option<DocWatchUpdate>,
    },
    DocChange(StagedDocChange),
}

pub(super) struct WorkingSet {
    pub(super) counters: StorageCounters,
    pub(super) conversations: BTreeMap<ConversationId, ConversationRecord>,
    pub(super) conv_latest_head: BTreeMap<ConversationId, Option<EntryId>>,
    pub(super) entry_meta: BTreeMap<EntryId, (ConversationId, Seq)>,
    pub(super) live_tasks: BTreeMap<TaskId, TaskRecord>,
    pub(super) failed_terminal_wait_targets: BTreeSet<TaskId>,
    pub(super) live_task_docs: BTreeMap<TaskId, BTreeSet<DocumentId>>,
    pub(super) active_submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    pub(super) hot_docs: BTreeMap<DocumentId, HotDoc>,
    pub(super) addr_index: BTreeMap<DocumentAddress, Option<DocumentId>>,
    pub(super) deferred: BTreeMap<DocumentId, DeferredDoc>,
    pub(super) deferred_by_addr: BTreeMap<DocumentAddress, DocumentId>,
    pub(super) group_overlay: GroupOverlay,
}

struct WarmedDocs {
    hot_docs: BTreeMap<DocumentId, HotDoc>,
    addr_index: BTreeMap<DocumentAddress, Option<DocumentId>>,
    live_task_docs: BTreeMap<TaskId, BTreeSet<DocumentId>>,
}

type WarmedConversations = (
    BTreeMap<ConversationId, ConversationRecord>,
    BTreeMap<ConversationId, Option<EntryId>>,
);

impl WorkingSet {
    fn warm_failed_wait_targets(
        storage: &dyn Storage,
        live_tasks: &BTreeMap<TaskId, TaskRecord>,
    ) -> Result<BTreeSet<TaskId>, SessionError> {
        let mut failed_terminal_wait_targets = BTreeSet::new();
        for task in live_tasks.values() {
            if let TaskEnvelopeState::Waiting {
                ref on,
                policy: crate::JoinPolicy::FailFast,
                ..
            } = task.envelope
            {
                for &target_id in on {
                    if !live_tasks.contains_key(&target_id)
                        && let Some(rec) = storage.get_task(target_id)?
                        && rec.status() == TaskStatus::Terminal
                        && rec
                            .envelope
                            .outcome()
                            .is_some_and(|outcome| !outcome.is_completed())
                    {
                        failed_terminal_wait_targets.insert(target_id);
                    }
                }
            }
        }
        Ok(failed_terminal_wait_targets)
    }

    fn warm_active_docs(
        storage: &dyn Storage,
        conversations: &BTreeMap<ConversationId, ConversationRecord>,
        live_tasks: &BTreeMap<TaskId, TaskRecord>,
        now_ms: u64,
    ) -> Result<WarmedDocs, SessionError> {
        let mut hot_docs = BTreeMap::new();
        let mut addr_index = BTreeMap::new();
        let mut live_task_docs: BTreeMap<TaskId, BTreeSet<DocumentId>> = BTreeMap::new();

        let mut scopes = Vec::with_capacity(
            1usize
                .saturating_add(conversations.len())
                .saturating_add(live_tasks.len()),
        );
        scopes.push(DocumentScopeKey::Session);
        for &cid in conversations.keys() {
            scopes.push(DocumentScopeKey::Conversation(cid));
        }
        for &tid in live_tasks.keys() {
            scopes.push(DocumentScopeKey::Task(tid));
        }
        for scope in scopes {
            let docs = storage.query_documents(&DocumentQuery {
                scope,
                at: DocumentPoint::Current,
                kind: None,
            })?;
            for stored in docs {
                let hot = HotDoc::from_stored(stored, now_ms)?;
                if let DocumentScope::Task { task_id } = hot.scope {
                    live_task_docs.entry(task_id).or_default().insert(hot.id);
                }
                addr_index.insert(hot.address.clone(), Some(hot.id));
                hot_docs.insert(hot.id, hot);
            }
        }
        Ok(WarmedDocs {
            hot_docs,
            addr_index,
            live_task_docs,
        })
    }

    fn warm_active_conversations(
        storage: &dyn Storage,
        live_tasks: &BTreeMap<TaskId, TaskRecord>,
        active_submissions: &BTreeMap<SubmissionId, SubmissionRecord>,
    ) -> Result<WarmedConversations, SessionError> {
        let mut conversations = BTreeMap::new();
        let mut conv_latest_head = BTreeMap::new();
        let mut stack: Vec<ConversationId> = live_tasks
            .values()
            .map(|task| task.conversation_id)
            .chain(active_submissions.values().map(|sub| sub.conversation_id))
            .collect();
        stack.push(ROOT_CONVERSATION_ID);
        let mut visited = BTreeSet::new();

        while let Some(cid) = stack.pop() {
            if !visited.insert(cid) {
                continue;
            }
            if let Some(conv) = storage.get_conversation(cid)? {
                if let Some(ref parent) = conv.parent {
                    stack.push(parent.conversation_id);
                }
                if let Some(ref owner) = conv.owner {
                    stack.push(owner.conversation_id);
                }
                let head = storage.latest_active_head(cid)?;
                conv_latest_head.insert(cid, head);
                conversations.insert(cid, conv);
            }
        }
        Ok((conversations, conv_latest_head))
    }

    pub(super) fn warm_from_storage(
        storage: &dyn Storage,
        now_ms: u64,
    ) -> Result<Self, SessionError> {
        let counters = storage.next_counters()?;
        let mut live_tasks = BTreeMap::new();
        let mut task_cursor = None;
        loop {
            let page = storage.scan_tasks(
                &TaskQuery {
                    exclude_terminal: true,
                    ..TaskQuery::default()
                },
                256,
                task_cursor,
            )?;
            for task in page.items {
                if task.status() != TaskStatus::Terminal {
                    live_tasks.insert(task.id, task);
                }
            }
            match page.next {
                Some(next) => task_cursor = Some(next),
                None => break,
            }
        }

        let failed_terminal_wait_targets = Self::warm_failed_wait_targets(storage, &live_tasks)?;

        let mut active_submissions = BTreeMap::new();
        for status in [SubmissionStatus::Queued, SubmissionStatus::Placed] {
            let mut sub_cursor = None;
            loop {
                let page = storage.scan_submissions(
                    &SubmissionQuery {
                        status: Some(status),
                        ..SubmissionQuery::default()
                    },
                    256,
                    sub_cursor,
                )?;
                for sub in page.items {
                    active_submissions.insert(sub.id, sub);
                }
                match page.next {
                    Some(next) => sub_cursor = Some(next),
                    None => break,
                }
            }
        }

        let (conversations, conv_latest_head) =
            Self::warm_active_conversations(storage, &live_tasks, &active_submissions)?;
        let warmed = Self::warm_active_docs(storage, &conversations, &live_tasks, now_ms)?;

        Ok(Self {
            counters,
            conversations,
            conv_latest_head,
            entry_meta: BTreeMap::new(),
            live_tasks,
            failed_terminal_wait_targets,
            live_task_docs: warmed.live_task_docs,
            active_submissions,
            hot_docs: warmed.hot_docs,
            addr_index: warmed.addr_index,
            deferred: BTreeMap::new(),
            deferred_by_addr: BTreeMap::new(),
            group_overlay: GroupOverlay::default(),
        })
    }

    pub(super) fn record_entry_meta(
        &mut self,
        entry_id: EntryId,
        conv_id: ConversationId,
        seq: Seq,
    ) {
        self.entry_meta.insert(entry_id, (conv_id, seq));
        while self.entry_meta.len() > MAX_ENTRY_META_ENTRIES {
            let _evicted = self.entry_meta.pop_first();
        }
    }

    pub(super) fn evict_idle_conversations(&mut self) -> usize {
        if self.conversations.len() <= MAX_CACHED_IDLE_CONVS {
            return 0;
        }
        let doc_convs = self.hot_docs.values().filter_map(|doc| match doc.scope {
            DocumentScope::Conversation {
                conversation_id, ..
            } => Some(conversation_id),
            DocumentScope::Session | DocumentScope::Task { .. } => None,
        });
        let seeds = self
            .live_tasks
            .values()
            .map(|task| task.conversation_id)
            .chain(
                self.active_submissions
                    .values()
                    .map(|sub| sub.conversation_id),
            )
            .chain(doc_convs)
            .chain(std::iter::once(ROOT_CONVERSATION_ID));
        let keep =
            collect_reachable_conversation_ids(seeds, |cid| self.conversations.get(&cid).cloned());
        let before = self.conversations.len();
        self.conversations.retain(|cid, _| keep.contains(cid));
        self.conv_latest_head.retain(|cid, _| keep.contains(cid));
        before.saturating_sub(self.conversations.len())
    }

    pub(super) fn clear_on_poison(&mut self) {
        self.conversations.clear();
        self.conv_latest_head.clear();
        self.entry_meta.clear();
        self.live_tasks.clear();
        self.failed_terminal_wait_targets.clear();
        self.live_task_docs.clear();
        self.active_submissions.clear();
        self.hot_docs.clear();
        self.addr_index.clear();
        self.deferred.clear();
        self.deferred_by_addr.clear();
        self.group_overlay.clear();
    }

    pub(super) fn earliest_deferred_deadline(&self) -> u64 {
        self.deferred
            .values()
            .map(|doc| doc.deadline_ms)
            .min()
            .unwrap_or(u64::MAX)
    }

    pub(super) fn insert_hot_doc(&mut self, doc: HotDoc) {
        if let DocumentScope::Task { task_id } = doc.scope {
            if doc.retired {
                if let Some(set) = self.live_task_docs.get_mut(&task_id) {
                    let _removed = set.remove(&doc.id);
                }
            } else {
                self.live_task_docs
                    .entry(task_id)
                    .or_default()
                    .insert(doc.id);
            }
        }
        if doc.retired {
            if self.addr_index.get(&doc.address) == Some(&Some(doc.id)) {
                self.addr_index.insert(doc.address.clone(), None);
            }
        } else {
            self.addr_index.insert(doc.address.clone(), Some(doc.id));
        }
        self.hot_docs.insert(doc.id, doc);
    }

    pub(super) fn upsert_task(&mut self, task: TaskRecord) {
        let task_id = task.id;
        if task.status() == TaskStatus::Terminal {
            let non_completed = task
                .envelope
                .outcome()
                .is_some_and(|outcome| !outcome.is_completed());
            drop(self.live_tasks.remove(&task_id));
            drop(self.live_task_docs.remove(&task_id));
            if non_completed && self.is_referenced_by_fail_fast_waiter(task_id) {
                self.failed_terminal_wait_targets.insert(task_id);
            }
        } else {
            self.live_tasks.insert(task_id, task);
            let _removed = self.failed_terminal_wait_targets.remove(&task_id);
        }
        self.prune_failed_terminal_wait_targets();
    }

    pub(super) fn upsert_submission(&mut self, sub: SubmissionRecord) {
        if matches!(
            sub.status,
            SubmissionStatus::Done | SubmissionStatus::Unanswered
        ) {
            drop(self.active_submissions.remove(&sub.id));
        } else {
            self.active_submissions.insert(sub.id, sub);
        }
    }

    pub(super) fn evict_idle_docs(
        &mut self,
        now_ms: u64,
        retention_ms: u64,
        watched_addrs: &BTreeSet<DocumentAddress>,
    ) -> usize {
        if retention_ms == u64::MAX {
            return 0;
        }
        let before = self.hot_docs.len();
        let deferred = &self.deferred;
        let mut evicted_addrs = Vec::new();
        self.hot_docs.retain(|doc_id, cached| {
            if deferred.contains_key(doc_id) {
                return true;
            }
            if watched_addrs.contains(&cached.address) {
                return true;
            }
            let keep = now_ms.saturating_sub(cached.last_accessed_ms) < retention_ms;
            if !keep {
                evicted_addrs.push((cached.address.clone(), *doc_id));
            }
            keep
        });
        for (addr, doc_id) in evicted_addrs {
            if self.addr_index.get(&addr) == Some(&Some(doc_id)) {
                let _removed = self.addr_index.remove(&addr);
            }
        }
        before.saturating_sub(self.hot_docs.len())
    }

    fn is_referenced_by_fail_fast_waiter(&self, target_id: TaskId) -> bool {
        self.live_tasks.values().any(|task| {
            !task.abort_requested
                && matches!(
                    task.envelope,
                    TaskEnvelopeState::Waiting {
                        ref on,
                        policy: crate::JoinPolicy::FailFast,
                        ..
                    } if on.contains(&target_id)
                )
        })
    }

    fn prune_failed_terminal_wait_targets(&mut self) {
        if self.failed_terminal_wait_targets.is_empty() {
            return;
        }
        let mut needed = BTreeSet::new();
        for task in self.live_tasks.values() {
            if task.abort_requested {
                continue;
            }
            if let TaskEnvelopeState::Waiting {
                ref on,
                policy: crate::JoinPolicy::FailFast,
                ..
            } = task.envelope
            {
                for &tid in on {
                    if self.failed_terminal_wait_targets.contains(&tid) {
                        needed.insert(tid);
                    }
                }
            }
        }
        self.failed_terminal_wait_targets = needed;
    }
}
