use pcode_delta::{
    DeltaError, JsonObject, JsonValue, NonEmptyPath, Op, PendingOps, PendingTake, Segment,
    diff_revisions, op_at,
};
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use crate::{
    DocumentAddress, DocumentContent, DocumentCreate, DocumentId, DocumentPoint, DocumentScope,
    DocumentScopeKey, DocumentScopeKind, DocumentSpec, SessionError, StorageRefusal, StorageWrite,
    TaskId, WatchFrame,
};

use super::super::state::{DocWatchUpdate, HotDoc, StagedAction, StagedDocChange};
use super::WriteTx;

const MAX_DELTA_OPS: usize = 4_096;

#[derive(Debug)]
pub struct DocChange<'a> {
    base: &'a JsonObject,
    draft: Option<JsonValue>,
    read_cache: OnceLock<JsonValue>,
    fast_ops: PendingOps,
    dirty_direct: bool,
}

impl<'a> DocChange<'a> {
    fn new(base: &'a JsonObject) -> Self {
        Self {
            base,
            draft: None,
            read_cache: OnceLock::new(),
            fast_ops: PendingOps::new(),
            dirty_direct: false,
        }
    }

    fn ensure_draft_mut(&mut self) -> &mut JsonValue {
        let base = self.base;
        let read_cache = &mut self.read_cache;
        self.draft.get_or_insert_with(|| {
            read_cache
                .take()
                .unwrap_or_else(|| JsonValue::Object(base.clone()))
        })
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&JsonValue> {
        match &self.draft {
            Some(JsonValue::Object(map)) => map.get(key),
            Some(_) => None,
            None => self.read_cache.get().map_or_else(
                || self.base.get(key),
                |value| value.as_object().and_then(|map| map.get(key)),
            ),
        }
    }

    #[must_use]
    pub fn state(&self) -> &JsonValue {
        self.draft.as_ref().unwrap_or_else(|| {
            self.read_cache
                .get_or_init(|| JsonValue::Object(self.base.clone()))
        })
    }

    #[must_use]
    pub fn state_mut(&mut self) -> &mut JsonValue {
        self.dirty_direct = true;
        self.ensure_draft_mut()
    }

    pub fn append_text(&mut self, path: &NonEmptyPath, chunk: &str) -> Result<(), DeltaError> {
        if chunk.is_empty() {
            return Ok(());
        }
        if let Some(ref mut draft) = self.draft {
            apply_append_in_place(draft, path, chunk)?;
        } else if let Some(mut cached) = self.read_cache.take() {
            apply_append_in_place(&mut cached, path, chunk)?;
            self.draft = Some(cached);
        } else {
            let next = clone_object_with_append(self.base, path, chunk)?;
            self.draft = Some(next);
        }
        if !self.dirty_direct {
            self.fast_ops.push_append_text(path, chunk);
        }
        Ok(())
    }

    pub fn apply_ops(&mut self, ops: &[Op]) -> Result<(), DeltaError> {
        if ops.is_empty() {
            return Ok(());
        }
        let base = self
            .draft
            .take()
            .or_else(|| self.read_cache.take())
            .unwrap_or_else(|| JsonValue::Object(self.base.clone()));
        let next = pcode_delta::apply(Some(base), ops)?;
        if !next.is_object() {
            return Err(DeltaError::TypeMismatch { expected: "object" });
        }
        self.draft = Some(next);
        if !self.dirty_direct {
            self.fast_ops.push(ops);
        }
        Ok(())
    }

    fn finish(mut self, kind: &str) -> Result<Option<(JsonObject, Vec<Op>)>, SessionError> {
        let Some(draft) = self.draft.take() else {
            return Ok(None);
        };
        let JsonValue::Object(next_obj) = draft else {
            return Err(SessionError::DocumentMismatch {
                kind: kind.to_owned(),
            });
        };
        let ops = if self.dirty_direct {
            diff_json_objects(self.base, &next_obj)
        } else {
            match self.fast_ops.take() {
                PendingTake::Ops(ops) => ops,
                PendingTake::Replace => vec![Op::ReplaceRoot(JsonValue::Object(next_obj.clone()))],
            }
        };
        Ok(Some((next_obj, ops)))
    }
}

fn clone_object_with_append(
    base: &JsonObject,
    path: &NonEmptyPath,
    chunk: &str,
) -> Result<JsonValue, DeltaError> {
    fn step_map(
        map: &JsonObject,
        key: &str,
        tail: &[Segment],
        chunk: &str,
    ) -> Result<JsonValue, DeltaError> {
        if !map.contains_key(key) {
            return Err(DeltaError::UnresolvablePath {
                detail: format!("missing object key `{key}`"),
            });
        }
        let mut out = JsonObject::new();
        for (k, v) in map {
            let next = if k == key {
                step_val(v, tail, chunk)?
            } else {
                v.clone()
            };
            out.insert(k.clone(), next);
        }
        Ok(JsonValue::Object(out))
    }

    fn step_val(val: &JsonValue, path: &[Segment], chunk: &str) -> Result<JsonValue, DeltaError> {
        let Some((head, tail)) = path.split_first() else {
            let JsonValue::String(existing) = val else {
                return Err(DeltaError::TypeMismatch { expected: "string" });
            };
            let mut combined = String::with_capacity(existing.len().saturating_add(chunk.len()));
            combined.push_str(existing);
            combined.push_str(chunk);
            return Ok(JsonValue::String(combined));
        };
        match (val, head) {
            (JsonValue::Object(map), Segment::Key(k)) => step_map(map, k.as_str(), tail, chunk),
            (JsonValue::Array(arr), Segment::Index(idx)) => {
                let len = arr.len();
                if *idx >= len {
                    return Err(DeltaError::IndexOutOfBounds { index: *idx, len });
                }
                let mut out = Vec::with_capacity(len);
                for (i, v) in arr.iter().enumerate() {
                    out.push(if i == *idx {
                        step_val(v, tail, chunk)?
                    } else {
                        v.clone()
                    });
                }
                Ok(JsonValue::Array(out))
            }
            (JsonValue::Object(_), Segment::Index(_)) => {
                Err(DeltaError::TypeMismatch { expected: "array" })
            }
            (JsonValue::Array(_), Segment::Key(_)) => {
                Err(DeltaError::TypeMismatch { expected: "object" })
            }
            (_, _) => Err(DeltaError::TypeMismatch {
                expected: "object or array",
            }),
        }
    }

    let Segment::Key(k) = path.head() else {
        return Err(DeltaError::TypeMismatch { expected: "array" });
    };
    step_map(base, k.as_str(), path.tail(), chunk)
}

fn apply_append_in_place(
    root: &mut JsonValue,
    path: &NonEmptyPath,
    text: &str,
) -> Result<(), DeltaError> {
    let mut current = root;
    for segment in std::iter::once(path.head()).chain(path.tail().iter()) {
        current = match (current, segment) {
            (JsonValue::Object(map), Segment::Key(key)) => {
                map.get_mut(key.as_str())
                    .ok_or_else(|| DeltaError::UnresolvablePath {
                        detail: format!("missing object key `{key}`"),
                    })?
            }
            (JsonValue::Array(arr), Segment::Index(idx)) => {
                let len = arr.len();
                arr.get_mut(*idx)
                    .ok_or(DeltaError::IndexOutOfBounds { index: *idx, len })?
            }
            (JsonValue::Object(_), Segment::Index(_)) => {
                return Err(DeltaError::TypeMismatch { expected: "array" });
            }
            (JsonValue::Array(_), Segment::Key(_)) => {
                return Err(DeltaError::TypeMismatch { expected: "object" });
            }
            (_, _) => {
                return Err(DeltaError::TypeMismatch {
                    expected: "object or array",
                });
            }
        };
    }
    let JsonValue::String(existing) = current else {
        return Err(DeltaError::TypeMismatch { expected: "string" });
    };
    existing.push_str(text);
    Ok(())
}

fn diff_json_objects(before: &JsonObject, after: &JsonObject) -> Vec<Op> {
    let has_unsafe_key = before
        .keys()
        .any(|key| !after.contains_key(key) && Segment::key(key.clone()).is_err())
        || after
            .iter()
            .any(|(key, val)| before.get(key) != Some(val) && Segment::key(key.clone()).is_err());
    if has_unsafe_key {
        return vec![Op::ReplaceRoot(JsonValue::Object(after.clone()))];
    }
    let mut ops = Vec::new();
    for key in before.keys() {
        if !after.contains_key(key)
            && let Ok(seg) = Segment::key(key.clone())
        {
            ops.push(Op::Delete {
                path: NonEmptyPath::single(seg),
            });
            if ops.len() > MAX_DELTA_OPS {
                return vec![Op::ReplaceRoot(JsonValue::Object(after.clone()))];
            }
        }
    }
    for (key, a_val) in after {
        let Ok(seg) = Segment::key(key.clone()) else {
            continue;
        };
        let prefix = NonEmptyPath::single(seg);
        if let Some(b_val) = before.get(key) {
            for sub_op in diff_revisions(b_val, a_val) {
                ops.push(op_at(&prefix, sub_op));
                if ops.len() > MAX_DELTA_OPS {
                    return vec![Op::ReplaceRoot(JsonValue::Object(after.clone()))];
                }
            }
        } else {
            ops.push(Op::Set {
                path: prefix,
                value: a_val.clone(),
            });
            if ops.len() > MAX_DELTA_OPS {
                return vec![Op::ReplaceRoot(JsonValue::Object(after.clone()))];
            }
        }
    }
    ops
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

impl WriteTx<'_> {
    fn resolve_doc(&mut self, id: DocumentId) -> Result<HotDoc, SessionError> {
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
        if let Some(stored) = self.storage.get_document(id, DocumentPoint::Current)? {
            let hot = HotDoc::from_stored(stored, self.now_ms)?;
            self.prefetched
                .docs_by_addr
                .insert(hot.address.clone(), Some(hot.id));
            self.prefetched.docs_by_id.insert(hot.id, hot.clone());
            return Ok(hot);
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
            if cached.address.scope() == DocumentScopeKey::Task(task_id) {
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
        Ok(self
            .storage
            .find_document_by_address(address, DocumentPoint::Current)?
            .map(|doc| doc.record.id))
    }

    pub fn read_candidate_doc(
        &mut self,
        address: &DocumentAddress,
    ) -> Result<Option<JsonObject>, SessionError> {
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
        if self.prefetched.docs_by_addr.get(address) == Some(&None) {
            return Ok(None);
        }
        if let Some(stored) = self
            .storage
            .find_document_by_address(address, DocumentPoint::Current)?
        {
            let hot = HotDoc::from_stored(stored, self.now_ms)?;
            let value = (*hot.value).clone();
            self.prefetched
                .docs_by_addr
                .insert(address.clone(), Some(hot.id));
            self.prefetched.docs_by_id.insert(hot.id, hot);
            return Ok(Some(value));
        }
        self.prefetched.docs_by_addr.insert(address.clone(), None);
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
        let addr = create.address()?;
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
        F: FnOnce(&mut DocChange<'_>) -> Result<(), SessionError>,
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
        if doc.address.kind() != spec.kind || !scope_matches_spec(spec, &doc.scope) {
            return Err(SessionError::DocumentMismatch {
                kind: spec.kind.clone(),
            });
        }

        self.touched_deferred_ids.insert(id);
        self.touched_deferred_addrs.insert(doc.address.clone());

        let mut draft = DocChange::new(doc.value.as_ref());
        edit(&mut draft)?;
        let (next_arc, ops) = match draft.finish(&spec.kind)? {
            None => {
                if doc.version == spec.version {
                    return Ok(());
                }
                (Arc::clone(&doc.value), Vec::new())
            }
            Some((next_obj, ops)) => {
                if ops.is_empty() && doc.version == spec.version {
                    return Ok(());
                }
                (Arc::new(next_obj), ops)
            }
        };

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
