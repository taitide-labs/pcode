use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::{
    ConversationDocPolicy, ConversationId, ConversationOwnership, ConversationParent,
    ConversationRecord, DocumentCreate, DocumentId, DocumentPoint, DocumentScope, DocumentScopeKey,
    EntryId, LatestForkPolicy, RewindableForkPolicy, Seq, SessionError, StorageRefusal,
    StorageWrite, StoredDocument,
};

use super::super::state::{HotDoc, StagedAction};
use super::WriteTx;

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
                .or_else(|| self.ws.conversations.get(&cur_id))
                .or_else(|| self.prefetched.conversations.get(&cur_id));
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

        let root_id = self
            .staged_convs
            .get(&parent_id)
            .or_else(|| self.ws.conversations.get(&parent_id))
            .or_else(|| self.prefetched.conversations.get(&parent_id))
            .map_or(parent_id, ConversationRecord::effective_root_id);
        let child_id = self.alloc_conv_id()?;
        let record = ConversationRecord {
            id: child_id,
            parent: Some(ConversationParent {
                conversation_id: parent_id,
                at: at_entry_id,
            }),
            owner,
            root_conversation_id: Some(root_id),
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
        for (id, hot) in &self.prefetched.docs_by_id {
            if hot.address.scope() == target_scope && !hot.retired {
                by_id.entry(*id).or_insert_with(|| hot.to_stored());
            }
        }
        for (id, hot) in &self.ws.hot_docs {
            if hot.address.scope() == target_scope {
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
            if staged.address.scope() == target_scope {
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
        for (id, hot) in &self.prefetched.docs_by_id {
            if hot.address.scope() == target_scope {
                by_id.insert(*id, hot.clone());
            }
        }
        for (id, hot) in &self.ws.hot_docs {
            if hot.address.scope() == target_scope {
                by_id.insert(*id, hot.clone());
            }
        }
        for (id, staged) in &self.staged_docs {
            if staged.address.scope() == target_scope {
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
        let addr = create.address()?;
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
        self.touched_deferred_addrs.insert(source.record.address()?);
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
}
