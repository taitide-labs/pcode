use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ConversationId, ConversationRecord, Cursor, DocumentAddress, DocumentId, DocumentPoint,
    DocumentQuery, DocumentScopeKey, EntryId, EntryQuery, EntryRecord, Page, SessionError, Storage,
    StoredDocument, SubmissionId, SubmissionRecord, TaskId, TaskRecord,
};

use super::super::state::{HotDoc, WorkingSet};
use super::{CommitDecision, PrefetchedReads, ReadTx, WriteTx};

impl<'tx> ReadTx<'tx> {
    pub(in super::super) fn new(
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
            cache: RefCell::new(PrefetchedReads::default()),
        }
    }

    fn take_cache(self) -> PrefetchedReads {
        self.cache.into_inner()
    }

    pub fn conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, SessionError> {
        if !self.read_only_session
            && let Some(conv) = self.ws.conversations.get(&id)
        {
            return Ok(Some(conv.clone()));
        }
        let loaded = self.storage.get_conversation(id)?;
        if let Some(ref rec) = loaded {
            self.cache
                .borrow_mut()
                .conversations
                .insert(id, rec.clone());
        }
        Ok(loaded)
    }

    fn prefetch_conversation_chain(&self, start_id: ConversationId) -> Result<(), SessionError> {
        let mut chain_cursor = Some(start_id);
        let mut visited = BTreeSet::new();
        while let Some(cid) = chain_cursor {
            if !visited.insert(cid) {
                break;
            }
            if let Some(conv) = self.conversation(cid)? {
                chain_cursor = conv.parent.map(|p| p.conversation_id);
            } else {
                break;
            }
        }
        Ok(())
    }

    fn prefetch_cold_conversation_docs(&self, conv_id: ConversationId) -> Result<(), SessionError> {
        let docs = self.storage.query_documents(&DocumentQuery {
            scope: DocumentScopeKey::Conversation(conv_id),
            at: DocumentPoint::Current,
            kind: None,
        })?;
        let mut cache = self.cache.borrow_mut();
        for doc in docs {
            let hot = HotDoc::from_stored(doc, self.now_ms)?;
            cache.docs_by_addr.insert(hot.address.clone(), Some(hot.id));
            cache.docs_by_id.insert(hot.id, hot);
        }
        Ok(())
    }

    pub fn entry(&self, id: EntryId) -> Result<Option<EntryRecord>, SessionError> {
        if !self.read_only_session
            && let Some(rec) = self.ws.group_overlay.entries.get(&id)
        {
            let seq = self.ws.entry_meta.get(&id).map(|&(_, s)| s);
            self.cache
                .borrow_mut()
                .entries
                .insert(id, (rec.conversation_id, seq));
            return Ok(Some(rec.clone()));
        }
        let entry = self.storage.get_entry(id)?;
        if let Some(ref rec) = entry {
            let seq = self.storage.get_entry_seq(id)?;
            self.cache
                .borrow_mut()
                .entries
                .insert(id, (rec.conversation_id, seq));
            if !self.read_only_session && !self.ws.conversations.contains_key(&rec.conversation_id)
            {
                self.prefetch_conversation_chain(rec.conversation_id)?;
                self.prefetch_cold_conversation_docs(rec.conversation_id)?;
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
        let storage_page = self.storage.scan_entries(query, limit, cursor)?;
        if !self.read_only_session && !self.ws.group_overlay.entries.is_empty() {
            return Ok(self.ws.group_overlay.merge_entries_page(
                query,
                limit,
                cursor,
                storage_page,
            ));
        }
        Ok(storage_page)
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
        let head = self.storage.latest_active_head(conversation_id)?;
        self.cache
            .borrow_mut()
            .conv_heads
            .insert(conversation_id, head);
        Ok(head)
    }

    pub fn task(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        if !self.read_only_session {
            if let Some(task) = self.ws.group_overlay.tasks.get(&id) {
                return Ok(Some(task.clone()));
            }
            if let Some(task) = self.ws.live_tasks.get(&id) {
                return Ok(Some(task.clone()));
            }
        }
        let loaded = self.storage.get_task(id)?;
        if let Some(ref rec) = loaded {
            self.cache.borrow_mut().tasks.insert(id, rec.clone());
        }
        Ok(loaded)
    }

    pub fn submission(&self, id: SubmissionId) -> Result<Option<SubmissionRecord>, SessionError> {
        if !self.read_only_session {
            if let Some(sub) = self.ws.group_overlay.submissions.get(&id) {
                return Ok(Some(sub.clone()));
            }
            if let Some(sub) = self.ws.active_submissions.get(&id) {
                return Ok(Some(sub.clone()));
            }
        }
        let loaded = self.storage.get_submission(id)?;
        if let Some(ref rec) = loaded {
            self.cache.borrow_mut().submissions.insert(id, rec.clone());
        }
        Ok(loaded)
    }

    pub fn submission_by_request_id(
        &self,
        conversation_id: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        if !self.read_only_session {
            if let Some(sub) = self
                .ws
                .group_overlay
                .submission_by_request_id(conversation_id, request_id)
            {
                return Ok(Some(sub.clone()));
            }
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
        if let Some(ref rec) = loaded {
            self.cache
                .borrow_mut()
                .submissions
                .insert(rec.id, rec.clone());
        }
        Ok(loaded)
    }

    pub fn find_doc_id(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<DocumentId>, SessionError> {
        if !self.read_only_session {
            if let Some(doc_id) = self.ws.deferred_by_addr.get(address) {
                return Ok(Some(*doc_id));
            }
            if let Some(mapped) = self.ws.addr_index.get(address) {
                return match mapped {
                    Some(doc_id) => Ok(self
                        .ws
                        .hot_docs
                        .get(doc_id)
                        .filter(|hot| !hot.retired)
                        .map(|hot| hot.id)),
                    None => Ok(None),
                };
            }
        }
        let stored = self
            .storage
            .find_document_by_address(address, DocumentPoint::Current)?;
        if let Some(doc) = stored {
            let id = doc.record.id;
            let hot = HotDoc::from_stored(doc, self.now_ms)?;
            let mut cache = self.cache.borrow_mut();
            cache.docs_by_addr.insert(address.clone(), Some(hot.id));
            cache.docs_by_id.insert(hot.id, hot);
            Ok(Some(id))
        } else {
            self.cache
                .borrow_mut()
                .docs_by_addr
                .insert(address.clone(), None);
            Ok(None)
        }
    }

    pub fn find_doc(
        &self,
        address: &DocumentAddress,
    ) -> Result<Option<StoredDocument>, SessionError> {
        self.cache
            .borrow_mut()
            .touched_deferred_addrs
            .insert(address.clone());
        if !self.read_only_session {
            if let Some(doc_id) = self.ws.deferred_by_addr.get(address)
                && let Some(deferred) = self.ws.deferred.get(doc_id)
                && let Some(hot) = self.ws.hot_docs.get(doc_id)
            {
                self.cache.borrow_mut().touched_deferred_ids.insert(*doc_id);
                return Ok(Some(
                    hot.to_stored_with_value(deferred.version, &deferred.current_value),
                ));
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
        match &stored {
            Some(doc) => {
                let hot = HotDoc::from_stored(doc.clone(), self.now_ms)?;
                let mut cache = self.cache.borrow_mut();
                cache.docs_by_addr.insert(address.clone(), Some(hot.id));
                cache.docs_by_id.insert(hot.id, hot);
            }
            None => {
                self.cache
                    .borrow_mut()
                    .docs_by_addr
                    .insert(address.clone(), None);
            }
        }
        Ok(stored)
    }

    pub fn doc(&self, id: DocumentId) -> Result<Option<StoredDocument>, SessionError> {
        self.cache.borrow_mut().touched_deferred_ids.insert(id);
        if !self.read_only_session {
            if let Some(deferred) = self.ws.deferred.get(&id)
                && let Some(hot) = self.ws.hot_docs.get(&id)
            {
                return Ok(Some(
                    hot.to_stored_with_value(deferred.version, &deferred.current_value),
                ));
            }
            if let Some(hot) = self.ws.hot_docs.get(&id) {
                return Ok((!hot.retired).then(|| hot.to_stored()));
            }
        }

        let stored = self.storage.get_document(id, DocumentPoint::Current)?;
        if let Some(ref doc) = stored {
            let hot = HotDoc::from_stored(doc.clone(), self.now_ms)?;
            let mut cache = self.cache.borrow_mut();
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
        self.prefetch_conversation_chain(parent_id)?;
        let entry_opt = if !self.read_only_session
            && let Some(rec) = self.ws.group_overlay.entries.get(&at_entry_id)
        {
            let seq = self.ws.entry_meta.get(&at_entry_id).map(|&(_, s)| s);
            Some((rec.conversation_id, seq))
        } else if let Some(entry) = self.storage.get_entry(at_entry_id)? {
            let seq = self.storage.get_entry_seq(at_entry_id)?;
            Some((entry.conversation_id, seq))
        } else {
            None
        };
        if let Some((entry_conv_id, seq)) = entry_opt {
            self.cache
                .borrow_mut()
                .entries
                .insert(at_entry_id, (entry_conv_id, seq));
            let current_docs = self.storage.query_documents(&DocumentQuery {
                scope: DocumentScopeKey::Conversation(parent_id),
                at: DocumentPoint::Current,
                kind: None,
            })?;
            self.cache
                .borrow_mut()
                .fork_current_docs
                .insert(parent_id, current_docs);
            if let Some(s) = seq {
                let as_of_docs = self.storage.query_documents(&DocumentQuery {
                    scope: DocumentScopeKey::Conversation(parent_id),
                    at: DocumentPoint::At(s),
                    kind: None,
                })?;
                self.cache
                    .borrow_mut()
                    .fork_as_of_docs
                    .insert((parent_id, s), as_of_docs);
            }
        }
        Ok(())
    }

    pub(crate) fn into_write_tx(self) -> WriteTx<'tx> {
        let ws = self.ws;
        let storage = self.storage;
        let now_ms = self.now_ms;
        let counters = ws.counters;
        let prefetched = self.take_cache();
        let touched_deferred_ids = prefetched.touched_deferred_ids.clone();
        let touched_deferred_addrs = prefetched.touched_deferred_addrs.clone();

        WriteTx {
            ws,
            storage,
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
            prefetched_conversations: prefetched.conversations,
            prefetched_conv_heads: prefetched.conv_heads,
            prefetched_docs: prefetched.docs_by_id,
            prefetched_entries: prefetched.entries,
            extra_failed_terminal_wait_targets: BTreeSet::new(),
        }
    }
}
