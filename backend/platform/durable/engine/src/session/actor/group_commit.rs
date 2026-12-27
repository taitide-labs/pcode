use std::collections::BTreeSet;
use std::sync::Arc;

use crate::{
    CommitOutcome, DocumentId, DocumentScope, Seq, SessionError, StorageWrite, WatchFrame,
};

use super::super::Persistence;
use super::super::state::{DocWatchUpdate, HotDoc, PublishedDoc, StagedAction, StagedDocChange};
use super::super::tx::CommitDecision;
use super::deferred::{compute_rev_and_prune, doc_change_content};
use super::{
    CommitActor, CommitJob, CommitJobOutcome, PreparedBatch, PublishedDocOp, SnapshotDelta,
};

struct StagedBatchParts {
    writes: Vec<StorageWrite>,
    watch_updates: Vec<DocWatchUpdate>,
    delta: SnapshotDelta,
}

fn next_speculative_seq(last_seq: u64, batch_offset: usize) -> Result<Seq, SessionError> {
    let offset = u64::try_from(batch_offset).map_err(|err| SessionError::CounterOverflow {
        detail: format!("commit batch offset exceeds u64: {err}"),
    })?;
    let raw = last_seq
        .checked_add(offset)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| SessionError::CounterOverflow {
            detail: "speculative commit sequence overflow".to_owned(),
        })?;
    Seq::new(raw).ok_or_else(|| SessionError::CounterOverflow {
        detail: "speculative commit sequence must be non-zero".to_owned(),
    })
}

impl CommitActor {
    pub(super) fn handle_commit_job(
        &mut self,
        job: Box<dyn CommitJob>,
        group: &mut Vec<PreparedBatch>,
    ) {
        let now_ms = self.shared.options.clock.now_ms();
        let outcome = job.run(
            &self.ws,
            self.shared.storage.as_ref(),
            now_ms,
            self.shared.options.read_only,
        );
        let exec = match outcome {
            CommitJobOutcome::CallbackErr(finish) => {
                if group.is_empty() {
                    finish(None);
                } else {
                    self.flush_group(group);
                    if self.shared.is_open() {
                        finish(None);
                    } else {
                        finish(Some(SessionError::SessionFailed));
                    }
                }
                return;
            }
            CommitJobOutcome::Executed(exec) => *exec,
        };

        for (cid, conv) in &exec.decision.prefetched_conversations {
            self.ws
                .conversations
                .entry(*cid)
                .or_insert_with(|| conv.clone());
        }
        for (cid, head) in &exec.decision.prefetched_conv_heads {
            self.ws.conv_latest_head.entry(*cid).or_insert(*head);
        }
        for (doc_id, hot) in exec.decision.prefetched_docs.clone() {
            if !self.ws.hot_docs.contains_key(&doc_id) {
                self.ws.insert_hot_doc(hot);
            }
        }
        for (eid, (cid, seq_opt)) in &exec.decision.prefetched_entries {
            if let Some(seq) = seq_opt
                && !self.ws.entry_meta.contains_key(eid)
            {
                self.ws.record_entry_meta(*eid, *cid, *seq);
            }
        }

        if let Persistence::Deferred { within_ms } = exec.options.persistence
            && exec.decision.is_deferred_eligible()
        {
            if self.shared.options.read_only {
                (exec.finish)(Err(SessionError::ReadOnlySession));
                return;
            }
            self.flush_group(group);
            if !self.shared.is_open() {
                (exec.finish)(Err(SessionError::SessionFailed));
                return;
            }
            let res = self.apply_deferred_commit(exec.decision.actions, now_ms, within_ms);
            (exec.finish)(res);
            return;
        }

        let touched_deferred = self.collect_touched_deferred_ids(
            &exec.decision.touched_deferred_ids,
            &exec.decision.touched_deferred_addrs,
        );
        if exec.decision.actions.is_empty() && touched_deferred.is_empty() {
            if !group.is_empty() {
                self.flush_group(group);
                if !self.shared.is_open() {
                    (exec.finish)(Err(SessionError::SessionFailed));
                    return;
                }
            }
            (exec.finish)(Ok(()));
            return;
        }
        if self.shared.options.read_only {
            (exec.finish)(Err(SessionError::ReadOnlySession));
            return;
        }

        let batch =
            match self.stage_immediate_commit(exec.decision, touched_deferred, now_ms, group.len())
            {
                Ok(batch_parts) => PreparedBatch {
                    writes: batch_parts.writes,
                    watch_updates: batch_parts.watch_updates,
                    delta: batch_parts.delta,
                    finish: exec.finish,
                },
                Err(err) => {
                    if !group.is_empty() {
                        self.flush_group(group);
                    }
                    (exec.finish)(Err(err));
                    return;
                }
            };
        group.push(batch);
    }

    fn apply_doc_change_to_batch(
        &mut self,
        change: StagedDocChange,
        speculative_seq: Seq,
        now_ms: u64,
        writes: &mut Vec<StorageWrite>,
        watch_updates: &mut Vec<DocWatchUpdate>,
        delta: &mut SnapshotDelta,
    ) {
        let deferred = self.ws.deferred.remove(&change.id);
        if let Some(ref def) = deferred {
            let _removed = self.ws.deferred_by_addr.remove(&def.address);
            delta.removed_deferred_addrs.push(def.address.clone());
        }
        let (content, next_deltas) = doc_change_content(&change, deferred.as_ref());
        let cur_next_rev = self
            .ws
            .hot_docs
            .get(&change.id)
            .and_then(|hot| hot.next_rev_idx);
        let (rev_idx, prune_prior, next_rev) =
            compute_rev_and_prune(&change.scope, &content, cur_next_rev);

        let is_rewindable = matches!(
            change.scope,
            DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
        );
        if let Some(hot) = self.ws.hot_docs.get_mut(&change.id) {
            hot.version = change.version;
            hot.value = Arc::clone(&change.next_value);
            hot.deltas_since_base = next_deltas;
            hot.next_rev_idx = next_rev;
            hot.last_accessed_ms = now_ms;
            if is_rewindable {
                hot.push_rewind(
                    speculative_seq,
                    change.version,
                    Arc::clone(&change.next_value),
                );
            }
        } else {
            let mut hot = HotDoc {
                id: change.id,
                address: change.address.clone(),
                scope: change.scope,
                version: change.version,
                value: Arc::clone(&change.next_value),
                deltas_since_base: next_deltas,
                next_rev_idx: next_rev,
                created_at: Some(speculative_seq),
                retired_at: None,
                retired: false,
                last_accessed_ms: now_ms,
                rewind_history: Vec::new(),
                rewind_history_complete: false,
            };
            if is_rewindable {
                hot.push_rewind(
                    speculative_seq,
                    change.version,
                    Arc::clone(&change.next_value),
                );
            }
            self.ws.insert_hot_doc(hot);
        }

        delta.doc_ops.push(PublishedDocOp::Upsert(
            change.address.clone(),
            PublishedDoc {
                id: change.id,
                value: Arc::clone(&change.next_value),
            },
        ));
        watch_updates.push(DocWatchUpdate {
            address: change.address,
            frame: WatchFrame {
                value: change.next_value,
                ops: change.ops,
                retired: false,
            },
        });
        writes.push(StorageWrite::DocumentChange {
            id: change.id,
            content,
            rev_idx,
            prune_prior_revisions: prune_prior,
        });
    }

    fn stage_immediate_commit(
        &mut self,
        decision: CommitDecision<()>,
        touched_deferred: Vec<DocumentId>,
        now_ms: u64,
        batch_offset: usize,
    ) -> Result<StagedBatchParts, SessionError> {
        let speculative_seq = next_speculative_seq(self.ws.counters.last_seq, batch_offset)?;

        let directly_mutated: BTreeSet<DocumentId> = decision
            .actions
            .iter()
            .filter_map(|action| match action {
                StagedAction::DocChange(change) => Some(change.id),
                StagedAction::Direct { write, .. } => match write.as_ref() {
                    StorageWrite::DocumentRetire { id } => Some(*id),
                    StorageWrite::Conversation { .. }
                    | StorageWrite::Entry { .. }
                    | StorageWrite::Task { .. }
                    | StorageWrite::Submission { .. }
                    | StorageWrite::DocumentCreate { .. }
                    | StorageWrite::DocumentChange { .. }
                    | StorageWrite::DocumentCopy { .. } => None,
                },
            })
            .collect();

        let mut writes = Vec::with_capacity(
            touched_deferred
                .len()
                .saturating_add(decision.actions.len()),
        );
        let mut watch_updates = Vec::new();
        let mut delta = SnapshotDelta::default();

        self.flush_touched_deferred_into_batch(
            touched_deferred,
            &directly_mutated,
            now_ms,
            &mut writes,
            &mut delta,
        );

        for action in decision.actions {
            match action {
                StagedAction::Direct {
                    write,
                    cache_insert,
                    watch_update,
                } => {
                    if let StorageWrite::DocumentRetire { id } = write.as_ref()
                        && let Some(deferred) = self.ws.deferred.remove(id)
                    {
                        let _removed = self.ws.deferred_by_addr.remove(&deferred.address);
                        delta.removed_deferred_addrs.push(deferred.address);
                    }
                    self.apply_direct_write_to_ws(
                        write.as_ref(),
                        cache_insert,
                        speculative_seq,
                        &mut delta,
                    );
                    if let Some(upd) = watch_update {
                        watch_updates.push(upd);
                    }
                    writes.push(*write);
                }
                StagedAction::DocChange(change) => {
                    self.apply_doc_change_to_batch(
                        change,
                        speculative_seq,
                        now_ms,
                        &mut writes,
                        &mut watch_updates,
                        &mut delta,
                    );
                }
            }
        }

        self.ws.counters = decision.next_counters;
        for tid in decision.extra_failed_terminal_wait_targets {
            if !self.ws.live_tasks.contains_key(&tid) {
                self.ws.failed_terminal_wait_targets.insert(tid);
            }
        }
        delta
            .failed_terminal_wait_targets
            .clone_from(&self.ws.failed_terminal_wait_targets);
        Ok(StagedBatchParts {
            writes,
            watch_updates,
            delta,
        })
    }

    fn apply_direct_write_to_ws(
        &mut self,
        write: &StorageWrite,
        cache_insert: Option<(DocumentId, HotDoc)>,
        speculative_seq: Seq,
        delta: &mut SnapshotDelta,
    ) {
        match write {
            StorageWrite::Conversation { value } => {
                self.ws.conversations.insert(value.id, value.clone());
                self.ws.conv_latest_head.entry(value.id).or_insert(None);
                delta.conversations.push(value.clone());
            }
            StorageWrite::Entry { value } => {
                self.ws
                    .record_entry_meta(value.id, value.conversation_id, speculative_seq);
                self.ws.group_overlay.record_entry(value);
                if let Some(head) = value.head {
                    self.ws
                        .conv_latest_head
                        .insert(value.conversation_id, Some(head));
                    delta.entry_heads.push((value.conversation_id, head));
                }
            }
            StorageWrite::Task { value } => {
                self.ws.group_overlay.record_task(value);
                self.ws.upsert_task(value.clone());
                delta.tasks.push(value.clone());
            }
            StorageWrite::Submission { value } => {
                self.ws.group_overlay.record_submission(value);
                self.ws.upsert_submission(value.clone());
            }
            StorageWrite::DocumentCreate { .. } | StorageWrite::DocumentCopy { .. } => {
                if let Some((_id, mut hot)) = cache_insert {
                    hot.created_at = Some(speculative_seq);
                    if matches!(
                        hot.scope,
                        DocumentScope::Conversation { policy, .. } if policy.is_rewindable()
                    ) {
                        hot.push_rewind(speculative_seq, hot.version, Arc::clone(&hot.value));
                    }
                    delta.doc_ops.push(PublishedDocOp::Upsert(
                        hot.address.clone(),
                        PublishedDoc {
                            id: hot.id,
                            value: Arc::clone(&hot.value),
                        },
                    ));
                    self.ws.insert_hot_doc(hot);
                }
            }
            StorageWrite::DocumentRetire { id } => {
                if let Some((_doc_id, mut hot)) = cache_insert {
                    hot.retired = true;
                    hot.retired_at = Some(speculative_seq);
                    delta
                        .doc_ops
                        .push(PublishedDocOp::Retire(hot.address.clone(), *id));
                    self.ws.insert_hot_doc(hot);
                } else if let Some(hot) = self.ws.hot_docs.get_mut(id) {
                    hot.retired = true;
                    hot.retired_at = Some(speculative_seq);
                    let addr = hot.address.clone();
                    if self.ws.addr_index.get(&addr) == Some(&Some(*id)) {
                        self.ws.addr_index.insert(addr.clone(), None);
                    }
                    delta.doc_ops.push(PublishedDocOp::Retire(addr, *id));
                }
            }
            StorageWrite::DocumentChange { .. } => {}
        }
    }

    pub(super) fn flush_group(&mut self, group: &mut Vec<PreparedBatch>) {
        if group.is_empty() {
            return;
        }
        let batches = std::mem::take(group);
        let batch_slices: Vec<&[StorageWrite]> =
            batches.iter().map(|item| item.writes.as_slice()).collect();
        let mut receipts: Vec<(usize, Seq)> = Vec::with_capacity(batch_slices.len());
        let storage_res = self
            .shared
            .storage
            .commit_validated(&batch_slices, &mut |idx, seq| {
                receipts.push((idx, seq));
            });

        match storage_res {
            Ok(CommitOutcome::Stored { stored }) => {
                self.finish_stored_group(batches, &receipts, stored);
            }
            Ok(CommitOutcome::Refused { stored, refused }) => {
                self.finish_refused_group(batches, &receipts, stored, &refused);
            }
            Err(storage_err) => {
                self.finish_fatal_group(batches, &receipts, &storage_err);
            }
        }
    }
}
