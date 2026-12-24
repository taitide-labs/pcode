use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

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
