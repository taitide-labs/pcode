use pcode_delta::{JsonObject, PendingOps};
use rpds::{RedBlackTreeMapSync, RedBlackTreeSetSync};
use std::sync::Arc;

use crate::{
    ActiveTaskGraph, CheckpointFn, ConversationId, ConversationRecord, DocumentAddress, DocumentId,
    DocumentPoint, DocumentScope, EntryId, Seq, SessionError, StoredDocument, TaskId, TaskRecord,
};

use super::WorkingSet;
use super::overlay::{MAX_REWIND_HISTORY_PER_DOC, collect_reachable_conversation_ids};

#[derive(Debug, Clone)]
pub(in super::super) struct HotDoc {
    pub(in super::super) id: DocumentId,
    pub(in super::super) address: DocumentAddress,
    pub(in super::super) scope: DocumentScope,
    pub(in super::super) version: u32,
    pub(in super::super) value: Arc<JsonObject>,
    pub(in super::super) deltas_since_base: usize,
    pub(in super::super) next_rev_idx: Option<u32>,
    pub(in super::super) created_at: Option<Seq>,
    pub(in super::super) retired_at: Option<Seq>,
    pub(in super::super) retired: bool,
    pub(in super::super) last_accessed_ms: u64,
    pub(in super::super) rewind_history: Vec<(Seq, u32, Arc<JsonObject>)>,
    pub(in super::super) rewind_history_complete: bool,
}

impl HotDoc {
    pub(in super::super) fn from_stored(
        stored: StoredDocument,
        now_ms: u64,
    ) -> Result<Self, SessionError> {
        let value_arc = Arc::new(stored.value);
        let address = stored.record.address()?;
        Ok(Self {
            id: stored.record.id,
            address,
            scope: stored.record.scope,
            version: stored.version,
            value: value_arc,
            deltas_since_base: stored.deltas_since_base,
            next_rev_idx: None,
            created_at: Some(stored.record.created_at),
            retired_at: stored.record.retired_at,
            retired: stored.record.retired_at.is_some(),
            last_accessed_ms: now_ms,
            rewind_history: Vec::new(),
            rewind_history_complete: false,
        })
    }

    pub(in super::super) fn to_stored(&self) -> StoredDocument {
        self.to_stored_with_value(self.version, &self.value)
    }

    pub(in super::super) fn to_stored_with_value(
        &self,
        version: u32,
        value: &JsonObject,
    ) -> StoredDocument {
        let fallback_seq = Seq::from(std::num::NonZeroU64::MIN);
        StoredDocument {
            record: crate::DocumentRecord {
                id: self.id,
                kind: self.address.kind().to_owned(),
                key: self.address.key().map(str::to_owned),
                scope: self.scope.clone(),
                created_at: self.created_at.unwrap_or(fallback_seq),
                retired_at: self.retired_at,
            },
            version,
            value: value.clone(),
            deltas_since_base: self.deltas_since_base,
        }
    }

    pub(in super::super) fn push_rewind(&mut self, seq: Seq, version: u32, value: Arc<JsonObject>) {
        if self.rewind_history.len() >= MAX_REWIND_HISTORY_PER_DOC {
            let overflow = self
                .rewind_history
                .len()
                .saturating_add(1)
                .saturating_sub(MAX_REWIND_HISTORY_PER_DOC);
            drop(self.rewind_history.drain(..overflow));
            self.rewind_history_complete = false;
        }
        self.rewind_history.push((seq, version, value));
    }

    pub(in super::super) fn snapshot_at(
        &self,
        at: DocumentPoint,
    ) -> Option<(u32, Arc<JsonObject>)> {
        match at {
            DocumentPoint::Current => {
                (!self.retired).then(|| (self.version, Arc::clone(&self.value)))
            }
            DocumentPoint::At(seq) => {
                if self.created_at.is_some_and(|c| seq < c) {
                    return None;
                }
                if self.retired_at.is_some_and(|r| seq >= r) {
                    return None;
                }
                if !self.rewind_history_complete {
                    return None;
                }
                self.rewind_history
                    .iter()
                    .rev()
                    .find(|(s, _, _)| *s <= seq)
                    .map(|(_, ver, val)| (*ver, Arc::clone(val)))
            }
        }
    }
}

pub(in super::super) struct DeferredDoc {
    pub(in super::super) address: DocumentAddress,
    pub(in super::super) version: u32,
    pub(in super::super) disk_deltas_since_base: usize,
    pub(in super::super) current_value: Arc<JsonObject>,
    pub(in super::super) pending_ops: PendingOps,
    pub(in super::super) checkpoint_when: CheckpointFn,
    pub(in super::super) deadline_ms: u64,
}

#[derive(Debug, Clone)]
pub(in super::super) struct PublishedDoc {
    pub(in super::super) id: DocumentId,
    pub(in super::super) value: Arc<JsonObject>,
}

#[derive(Debug, Clone)]
pub(in super::super) struct PublishedSnapshot {
    pub(in super::super) last_seq: u64,
    pub(in super::super) conversations: RedBlackTreeMapSync<ConversationId, ConversationRecord>,
    pub(in super::super) active_tasks: RedBlackTreeMapSync<TaskId, TaskRecord>,
    pub(in super::super) failed_terminal_wait_targets: RedBlackTreeSetSync<TaskId>,
    pub(in super::super) hot_docs_by_addr: RedBlackTreeMapSync<DocumentAddress, PublishedDoc>,
    pub(in super::super) deferred_overlay: RedBlackTreeMapSync<DocumentAddress, Arc<JsonObject>>,
    pub(in super::super) conv_latest_head: RedBlackTreeMapSync<ConversationId, Option<EntryId>>,
}

impl Default for PublishedSnapshot {
    fn default() -> Self {
        Self {
            last_seq: 0,
            conversations: RedBlackTreeMapSync::new_sync(),
            active_tasks: RedBlackTreeMapSync::new_sync(),
            failed_terminal_wait_targets: RedBlackTreeSetSync::new_sync(),
            hot_docs_by_addr: RedBlackTreeMapSync::new_sync(),
            deferred_overlay: RedBlackTreeMapSync::new_sync(),
            conv_latest_head: RedBlackTreeMapSync::new_sync(),
        }
    }
}

impl PublishedSnapshot {
    pub(in super::super) fn from_working_set(ws: &WorkingSet) -> Self {
        let mut conversations = RedBlackTreeMapSync::new_sync();
        for (&cid, conv) in &ws.conversations {
            conversations.insert_mut(cid, conv.clone());
        }
        let mut active_tasks = RedBlackTreeMapSync::new_sync();
        for (&tid, task) in &ws.live_tasks {
            active_tasks.insert_mut(tid, task.clone());
        }
        let mut failed_terminal_wait_targets = RedBlackTreeSetSync::new_sync();
        for &tid in &ws.failed_terminal_wait_targets {
            failed_terminal_wait_targets.insert_mut(tid);
        }
        let mut hot_docs_by_addr = RedBlackTreeMapSync::new_sync();
        for doc in ws.hot_docs.values() {
            if !doc.retired {
                hot_docs_by_addr.insert_mut(
                    doc.address.clone(),
                    PublishedDoc {
                        id: doc.id,
                        value: Arc::clone(&doc.value),
                    },
                );
            }
        }
        let mut deferred_overlay = RedBlackTreeMapSync::new_sync();
        for def in ws.deferred.values() {
            deferred_overlay.insert_mut(def.address.clone(), Arc::clone(&def.current_value));
        }
        let mut conv_latest_head = RedBlackTreeMapSync::new_sync();
        for (&cid, &head) in &ws.conv_latest_head {
            conv_latest_head.insert_mut(cid, head);
        }
        Self {
            last_seq: ws.counters.last_seq,
            conversations,
            active_tasks,
            failed_terminal_wait_targets,
            hot_docs_by_addr,
            deferred_overlay,
            conv_latest_head,
        }
    }

    pub(in super::super) fn to_active_graph(&self) -> ActiveTaskGraph {
        let active_tasks: Vec<TaskRecord> = self.active_tasks.values().cloned().collect();
        let active_conv_ids = collect_reachable_conversation_ids(
            active_tasks.iter().map(|task| task.conversation_id),
            |cid| self.conversations.get(&cid).cloned(),
        );
        let active_convs: Vec<ConversationRecord> = active_conv_ids
            .into_iter()
            .filter_map(|cid| self.conversations.get(&cid).cloned())
            .collect();
        let mut graph = ActiveTaskGraph::from_records(active_tasks, active_convs);
        for &tid in &self.failed_terminal_wait_targets {
            graph.mark_terminal_non_completed(tid);
        }
        graph
    }
}
