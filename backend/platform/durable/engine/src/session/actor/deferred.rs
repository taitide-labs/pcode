use pcode_delta::{JsonObject, PendingOps, PendingTake};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::sync::oneshot;

use crate::{
    CheckpointInfo, DocumentAddress, DocumentContent, DocumentId, DocumentScope, SessionError,
    StorageWrite, WatchFrame,
};

use super::super::state::{
    DeferredDoc, DocWatchUpdate, HotDoc, PublishedDoc, StagedAction, StagedDocChange,
};
use super::{CommitActor, PreparedBatch, PublishedDocOp, SnapshotDelta};

const DEFERRED_EVICT_COMMIT_INTERVAL: usize = 64;
const DEFERRED_EVICT_HOT_DOC_LIMIT: usize = 128;

pub(super) fn content_from_pending(
    version: u32,
    current_value: &JsonObject,
    pending_ops: &mut PendingOps,
    deltas_since_base: usize,
    checkpoint_when: &crate::CheckpointFn,
) -> (DocumentContent, usize) {
    match pending_ops.take() {
        PendingTake::Replace => (
            DocumentContent::Base {
                version,
                value: current_value.clone(),
            },
            0,
        ),
        PendingTake::Ops(ops) => {
            let info = CheckpointInfo { deltas_since_base };
            if checkpoint_when(current_value, &ops, info) {
                (
                    DocumentContent::Base {
                        version,
                        value: current_value.clone(),
                    },
                    0,
                )
            } else {
                (
                    DocumentContent::Delta { version, ops },
                    deltas_since_base.saturating_add(1),
                )
            }
        }
    }
}

pub(super) fn doc_change_content(
    change: &StagedDocChange,
    deferred: Option<&DeferredDoc>,
) -> (DocumentContent, usize) {
    if let Some(deferred) = deferred {
        let mut pending = deferred.pending_ops.clone();
        pending.push(&change.ops);
        return content_from_pending(
            change.version,
            &change.next_value,
            &mut pending,
            deferred.disk_deltas_since_base,
            &change.checkpoint_when,
        );
    }
    let info = CheckpointInfo {
        deltas_since_base: change.deltas_since_base,
    };
    if (change.checkpoint_when)(&change.next_value, &change.ops, info) {
        (
            DocumentContent::Base {
                version: change.version,
                value: (*change.next_value).clone(),
            },
            0,
        )
    } else {
        (
            DocumentContent::Delta {
                version: change.version,
                ops: change.ops.clone(),
            },
            change.deltas_since_base.saturating_add(1),
        )
    }
}

pub(super) fn compute_rev_and_prune(
    scope: &DocumentScope,
    content: &DocumentContent,
    current_next_rev: Option<u32>,
) -> (Option<u32>, bool, Option<u32>) {
    let is_base = matches!(content, DocumentContent::Base { .. });
    let keep_history = matches!(
        scope,
        DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
    );
    let prune_prior = is_base && !keep_history;
    if prune_prior {
        return (Some(0), true, Some(1));
    }
    match current_next_rev {
        Some(r) => (Some(r), false, r.checked_add(1)),
        None => (None, false, None),
    }
}

impl CommitActor {
    pub(super) fn collect_touched_deferred_ids(
        &self,
        ids: &BTreeSet<DocumentId>,
        addrs: &BTreeSet<DocumentAddress>,
    ) -> Vec<DocumentId> {
        if self.ws.deferred.is_empty() {
            return Vec::new();
        }
        let mut out = BTreeSet::new();
        for &id in ids {
            if self.ws.deferred.contains_key(&id) {
                out.insert(id);
            }
        }
        for addr in addrs {
            if let Some(id) = self.ws.deferred_by_addr.get(addr)
                && self.ws.deferred.contains_key(id)
            {
                out.insert(*id);
            }
        }
        out.into_iter().collect()
    }

    fn maybe_evict_after_deferred(&mut self, now_ms: u64) -> Result<(), SessionError> {
        self.deferred_commits_since_evict = self.deferred_commits_since_evict.saturating_add(1);
        let should_evict = self.shared.options.document_retention_ms == 0
            || self.ws.hot_docs.len() > DEFERRED_EVICT_HOT_DOC_LIMIT
            || self.deferred_commits_since_evict >= DEFERRED_EVICT_COMMIT_INTERVAL;
        if !should_evict {
            return Ok(());
        }
        self.deferred_commits_since_evict = 0;
        let watched = match self.shared.watched_addresses() {
            Ok(addrs) => addrs,
            Err(err) => {
                self.publish_snapshot_now();
                self.poison_and_notify(err.to_string(), Vec::new(), Vec::new());
                return Err(SessionError::SessionFailed);
            }
        };
        let evicted =
            self.ws
                .evict_idle_docs(now_ms, self.shared.options.document_retention_ms, &watched);
        if evicted > 0 {
            self.rebuild_published_hot_docs();
        }
        Ok(())
    }

    pub(super) fn apply_deferred_commit(
        &mut self,
        actions: Vec<StagedAction>,
        now_ms: u64,
        within_ms: u64,
    ) -> Result<(), SessionError> {
        let deadline_ms = now_ms.saturating_add(within_ms);
        let mut frames = Vec::new();
        for action in actions {
            let StagedAction::DocChange(change) = action else {
                continue;
            };
            let next_arc = Arc::clone(&change.next_value);
            let address = change.address.clone();
            let frame_ops = change.ops.clone();

            if let Some(existing) = self.ws.deferred.get_mut(&change.id) {
                existing.pending_ops.push(&change.ops);
                existing.current_value = Arc::clone(&next_arc);
                existing.deadline_ms = existing.deadline_ms.min(deadline_ms);
            } else {
                let mut pending_ops = PendingOps::new();
                pending_ops.push(&change.ops);
                self.ws.deferred_by_addr.insert(address.clone(), change.id);
                self.ws.deferred.insert(
                    change.id,
                    DeferredDoc {
                        address: address.clone(),
                        version: change.version,
                        disk_deltas_since_base: change.deltas_since_base,
                        current_value: Arc::clone(&next_arc),
                        pending_ops,
                        checkpoint_when: change.checkpoint_when,
                        deadline_ms,
                    },
                );
            }

            if let Some(hot) = self.ws.hot_docs.get_mut(&change.id) {
                hot.version = change.version;
                hot.value = Arc::clone(&next_arc);
                hot.last_accessed_ms = now_ms;
            } else {
                self.ws.insert_hot_doc(HotDoc {
                    id: change.id,
                    address: address.clone(),
                    scope: change.scope,
                    version: change.version,
                    value: Arc::clone(&next_arc),
                    deltas_since_base: change.deltas_since_base,
                    next_rev_idx: None,
                    created_at: None,
                    retired_at: None,
                    retired: false,
                    last_accessed_ms: now_ms,
                    rewind_history: Vec::new(),
                    rewind_history_complete: false,
                });
            }

            // INVARIANT: DeferredOverlay is updated in PublishedSnapshot before replying so lock-free readers see RYOW immediately.
            self.published_state
                .deferred_overlay
                .insert_mut(address.clone(), Arc::clone(&next_arc));
            frames.push(DocWatchUpdate {
                address,
                frame: WatchFrame {
                    value: next_arc,
                    ops: frame_ops,
                    retired: false,
                },
            });
        }

        self.maybe_evict_after_deferred(now_ms)?;
        self.publish_snapshot_now();

        let notify_res = self.shared.lock_watches().map(|mut watches| {
            for upd in frames {
                watches.notify(&upd.address, &upd.frame);
            }
        });
        if let Err(err) = notify_res {
            self.poison_and_notify(err.to_string(), Vec::new(), Vec::new());
            return Err(SessionError::SessionFailed);
        }
        let deadline_moved_earlier = self.sync_deferred_deadline_atomic();
        super::super::ensure_deferred_timer_from_shared(
            &self.shared,
            &self.actor_weak,
            deadline_moved_earlier,
        );
        Ok(())
    }

    pub(super) fn flush_touched_deferred_into_batch(
        &mut self,
        touched_deferred: Vec<DocumentId>,
        directly_mutated: &BTreeSet<DocumentId>,
        now_ms: u64,
        writes: &mut Vec<StorageWrite>,
        delta: &mut SnapshotDelta,
    ) {
        for doc_id in touched_deferred {
            if directly_mutated.contains(&doc_id) {
                continue;
            }
            if let Some(mut deferred) = self.ws.deferred.remove(&doc_id) {
                let _removed = self.ws.deferred_by_addr.remove(&deferred.address);
                let (content, next_deltas) = content_from_pending(
                    deferred.version,
                    &deferred.current_value,
                    &mut deferred.pending_ops,
                    deferred.disk_deltas_since_base,
                    &deferred.checkpoint_when,
                );
                let (rev_idx, prune_prior, next_rev) = self
                    .ws
                    .hot_docs
                    .get(&doc_id)
                    .map_or((None, false, None), |hot| {
                        compute_rev_and_prune(&hot.scope, &content, hot.next_rev_idx)
                    });
                if let Some(hot) = self.ws.hot_docs.get_mut(&doc_id) {
                    hot.deltas_since_base = next_deltas;
                    hot.next_rev_idx = next_rev;
                    hot.last_accessed_ms = now_ms;
                }
                delta.removed_deferred_addrs.push(deferred.address.clone());
                delta.doc_ops.push(PublishedDocOp::Upsert(
                    deferred.address,
                    PublishedDoc {
                        id: doc_id,
                        value: Arc::clone(&deferred.current_value),
                    },
                ));
                writes.push(StorageWrite::DocumentChange {
                    id: doc_id,
                    content,
                    rev_idx,
                    prune_prior_revisions: prune_prior,
                });
            }
        }
    }

    pub(super) fn stage_deferred_flush(
        &mut self,
        due_at_ms: Option<u64>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    ) -> Option<PreparedBatch> {
        if self.ws.deferred.is_empty() {
            let _sent = reply.send(Ok(()));
            return None;
        }
        let ids: Vec<DocumentId> = match due_at_ms {
            None => self.ws.deferred.keys().copied().collect(),
            Some(now_ms) => self
                .ws
                .deferred
                .iter()
                .filter_map(|(id, doc)| (doc.deadline_ms <= now_ms).then_some(*id))
                .collect(),
        };
        if ids.is_empty() {
            let _sent = reply.send(Ok(()));
            return None;
        }

        let now_ms = self.shared.options.clock.now_ms();
        let mut writes = Vec::with_capacity(ids.len());
        let mut delta = SnapshotDelta::default();
        for id in ids {
            if let Some(mut deferred) = self.ws.deferred.remove(&id) {
                let _removed = self.ws.deferred_by_addr.remove(&deferred.address);
                let (content, next_deltas) = content_from_pending(
                    deferred.version,
                    &deferred.current_value,
                    &mut deferred.pending_ops,
                    deferred.disk_deltas_since_base,
                    &deferred.checkpoint_when,
                );
                let (rev_idx, prune_prior, next_rev) = self
                    .ws
                    .hot_docs
                    .get(&id)
                    .map_or((None, false, None), |hot| {
                        compute_rev_and_prune(&hot.scope, &content, hot.next_rev_idx)
                    });
                if let Some(hot) = self.ws.hot_docs.get_mut(&id) {
                    hot.deltas_since_base = next_deltas;
                    hot.next_rev_idx = next_rev;
                    hot.last_accessed_ms = now_ms;
                }
                delta.removed_deferred_addrs.push(deferred.address.clone());
                delta.doc_ops.push(PublishedDocOp::Upsert(
                    deferred.address,
                    PublishedDoc {
                        id,
                        value: Arc::clone(&deferred.current_value),
                    },
                ));
                writes.push(StorageWrite::DocumentChange {
                    id,
                    content,
                    rev_idx,
                    prune_prior_revisions: prune_prior,
                });
            }
        }

        delta
            .failed_terminal_wait_targets
            .clone_from(&self.ws.failed_terminal_wait_targets);
        Some(PreparedBatch {
            writes,
            watch_updates: Vec::new(),
            delta,
            finish: Box::new(move |res| {
                let _sent = reply.send(res);
            }),
        })
    }
}
