use pcode_delta::{Change, JsonValue, Tracker};
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::{
    DocumentAddress, DocumentContent, DocumentCreate, DocumentId, DocumentScope, DocumentScopeKey,
    DocumentScopeKind, DocumentSpec, SessionError, StorageRefusal, StorageWrite, TaskId,
    WatchFrame,
};

use super::super::state::{DocWatchUpdate, HotDoc, StagedAction, StagedDocChange};
use super::WriteTx;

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

impl WriteTx<'_> {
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
