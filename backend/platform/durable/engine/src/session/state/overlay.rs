use std::collections::{BTreeMap, BTreeSet};

use pcode_durable_core::{
    ConversationId, ConversationRecord, Cursor, EntryId, EntryQuery, EntryRecord, Page, ScanOrder,
    SubmissionId, SubmissionRecord, TaskId, TaskRecord,
};

pub(in super::super) const MAX_ENTRY_META_ENTRIES: usize = 65_536;
pub(in super::super) const MAX_REWIND_HISTORY_PER_DOC: usize = 64;
pub(in super::super) const MAX_CACHED_IDLE_CONVS: usize = 256;

#[derive(Debug, Default)]
pub(in super::super) struct GroupOverlay {
    pub(in super::super) submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    pub(in super::super) submissions_by_request: BTreeMap<(ConversationId, String), SubmissionId>,
    pub(in super::super) tasks: BTreeMap<TaskId, TaskRecord>,
    pub(in super::super) entries: BTreeMap<EntryId, EntryRecord>,
}

impl GroupOverlay {
    pub(in super::super) fn clear(&mut self) {
        self.submissions.clear();
        self.submissions_by_request.clear();
        self.tasks.clear();
        self.entries.clear();
    }

    pub(in super::super) fn record_submission(&mut self, sub: &SubmissionRecord) {
        self.submissions.insert(sub.id, sub.clone());
        if let Some(ref req_id) = sub.request_id {
            self.submissions_by_request
                .insert((sub.conversation_id, req_id.clone()), sub.id);
        }
    }

    pub(in super::super) fn record_task(&mut self, task: &TaskRecord) {
        self.tasks.insert(task.id, task.clone());
    }

    pub(in super::super) fn record_entry(&mut self, entry: &EntryRecord) {
        self.entries.insert(entry.id, entry.clone());
    }

    pub(in super::super) fn submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Option<&SubmissionRecord> {
        let key = (conversation_id, request_id.to_owned());
        let id = self.submissions_by_request.get(&key)?;
        self.submissions.get(id)
    }

    pub(in super::super) fn merge_entries_page(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        storage_page: Page<EntryRecord>,
    ) -> Page<EntryRecord> {
        if limit == 0 {
            return Page {
                items: Vec::new(),
                next: None,
            };
        }
        let storage_has_more = storage_page.next.is_some();
        let mut by_id: BTreeMap<EntryId, EntryRecord> = BTreeMap::new();
        for entry in storage_page.items {
            by_id.insert(entry.id, entry);
        }
        for entry in self.entries.values() {
            if entry_matches_query(entry, query, cursor) {
                by_id.insert(entry.id, entry.clone());
            }
        }
        let mut items: Vec<EntryRecord> = match query.order {
            ScanOrder::Ascending => by_id.into_values().collect(),
            ScanOrder::Descending => by_id.into_values().rev().collect(),
        };
        let has_more = items.len() > limit || storage_has_more;
        if items.len() > limit {
            items.truncate(limit);
        }
        let next = if has_more {
            items.last().map(|entry| Cursor(entry.id.get()))
        } else {
            None
        };
        Page { items, next }
    }
}

fn entry_matches_query(entry: &EntryRecord, query: &EntryQuery, cursor: Option<Cursor>) -> bool {
    if entry.conversation_id != query.conversation_id {
        return false;
    }
    if query.min_entry_id.is_some_and(|min_id| entry.id < min_id) {
        return false;
    }
    if query.max_entry_id.is_some_and(|max_id| entry.id > max_id) {
        return false;
    }
    if let Some(cur) = cursor {
        let passes = match query.order {
            ScanOrder::Ascending => entry.id.get() > cur.0,
            ScanOrder::Descending => entry.id.get() < cur.0,
        };
        if !passes {
            return false;
        }
    }
    true
}

pub(in super::super) fn collect_reachable_conversation_ids(
    seeds: impl IntoIterator<Item = ConversationId>,
    mut lookup: impl FnMut(ConversationId) -> Option<ConversationRecord>,
) -> BTreeSet<ConversationId> {
    let mut keep = BTreeSet::new();
    let mut stack: Vec<ConversationId> = seeds.into_iter().collect();
    while let Some(cid) = stack.pop() {
        if !keep.insert(cid) {
            continue;
        }
        if let Some(conv) = lookup(cid) {
            if let Some(ref parent) = conv.parent {
                stack.push(parent.conversation_id);
            }
            if let Some(ref owner) = conv.owner {
                stack.push(owner.conversation_id);
            }
        }
    }
    keep
}
