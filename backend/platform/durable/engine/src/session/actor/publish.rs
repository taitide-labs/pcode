use pcode_delta::JsonObject;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, oneshot};

use crate::{
    ActiveTaskGraph, DocumentAddress, DocumentPoint, DocumentWatch, Seq, SessionError,
    StorageError, TaskEnvelopeData, TaskStatus, WatchEnd,
};

use super::super::state::{HotDoc, PublishedDoc};
use super::{CommitActor, FinishFn, PreparedBatch, PublishedDocOp, SnapshotDelta};

fn receipt_for(receipts: &[(usize, Seq)], index: usize) -> Option<Seq> {
    receipts
        .iter()
        .find_map(|(i, seq)| if *i == index { Some(*seq) } else { None })
}

impl CommitActor {
    pub(super) fn finish_stored_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        stored: usize,
    ) {
        let mut prefix_finishes = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut poison_detail = None;

        for (idx, batch) in batches.into_iter().enumerate() {
            if poison_detail.is_none()
                && idx < stored
                && let Some(seq) = receipt_for(receipts, idx)
            {
                let finish = self.publish_batch_prefix(batch, seq);
                prefix_finishes.push(finish);
            } else {
                if poison_detail.is_none() {
                    poison_detail = Some(format!(
                        "storage reported stored={stored} but batch {idx} lacked a receipt"
                    ));
                }
                failed_finishes.push((batch.finish, SessionError::SessionFailed));
            }
        }

        if let Some(detail) = poison_detail {
            self.poison_and_notify(detail, prefix_finishes, failed_finishes);
        } else {
            let now_ms = self.shared.options.clock.now_ms();
            let watched = self
                .shared
                .watch_registry
                .lock()
                .map_or_else(|_| BTreeSet::new(), |g| g.watched_addresses());
            let evicted = self.ws.evict_idle_docs(
                now_ms,
                self.shared.options.document_retention_ms,
                &watched,
            );
            if evicted > 0 {
                self.rebuild_published_hot_docs();
            }
            self.publish_snapshot_now();
            self.sync_deferred_deadline_atomic();
            for finish in prefix_finishes {
                finish(Ok(()));
            }
        }
    }

    pub(super) fn finish_refused_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        stored: usize,
        refused: &crate::StorageRefusal,
    ) {
        let mut prefix_finishes = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut prefix_ok = true;

        // ORDERING: Publish every durably stored prefix batch in seq order before poisoning and rejecting the refused tail.
        for (idx, batch) in batches.into_iter().enumerate() {
            if prefix_ok
                && idx < stored
                && let Some(seq) = receipt_for(receipts, idx)
            {
                let finish = self.publish_batch_prefix(batch, seq);
                prefix_finishes.push(finish);
            } else if idx == stored {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::Refused(refused.clone())));
            } else {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::SessionFailed));
            }
        }

        self.poison_and_notify(
            format!("storage refused commit: {refused}"),
            prefix_finishes,
            failed_finishes,
        );
    }

    pub(super) fn finish_fatal_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        storage_err: &StorageError,
    ) {
        let mut prefix_finishes = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut prefix_ok = true;

        for (idx, batch) in batches.into_iter().enumerate() {
            if prefix_ok && let Some(seq) = receipt_for(receipts, idx) {
                let finish = self.publish_batch_prefix(batch, seq);
                prefix_finishes.push(finish);
            } else {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::Storage(storage_err.clone())));
            }
        }

        self.poison_and_notify(storage_err.to_string(), prefix_finishes, failed_finishes);
    }

    fn publish_batch_prefix(&mut self, batch: PreparedBatch, seq: Seq) -> FinishFn {
        self.ws.counters.last_seq = seq.get();
        self.apply_delta_to_published(seq, batch.delta);
        self.publish_snapshot_now();

        if let Ok(mut watches) = self.shared.watch_registry.lock() {
            for upd in batch.watch_updates {
                watches.notify(&upd.address, &upd.frame);
            }
        }
        if let Ok(mut observers) = self.shared.observer_registry.lock() {
            observers.notify(seq, batch.writes);
        }
        batch.finish
    }

    fn poison_and_notify(
        &mut self,
        detail: String,
        prefix_finishes: Vec<FinishFn>,
        failed_finishes: Vec<(FinishFn, SessionError)>,
    ) {
        // ORDERING: Poison lifecycle and terminate watches/observers before resolving callers so no new work observes a half-failed session.
        self.shared.mark_poisoned();
        self.ws.clear_on_poison();
        self.shared.cached_doc_count.store(0, Ordering::Release);
        self.shared
            .deferred_earliest_ms
            .store(u64::MAX, Ordering::SeqCst);
        self.shared.deferred_timer_notify.notify_waiters();

        let end = WatchEnd::Failed { detail };
        if let Ok(mut watches) = self.shared.watch_registry.lock() {
            watches.end_all(&end);
        }
        if let Ok(mut observers) = self.shared.observer_registry.lock() {
            observers.end_all(&end);
        }
        self.shared.fire_close_listeners();

        for finish in prefix_finishes {
            finish(Ok(()));
        }
        for (finish, err) in failed_finishes {
            finish(Err(err));
        }
        while let Some(msg) = self.pending.pop_front() {
            self.handle_non_open_msg(msg, SessionError::SessionFailed);
        }
        while let Ok(msg) = self.rx.try_recv() {
            self.handle_non_open_msg(msg, SessionError::SessionFailed);
        }
    }

    fn apply_delta_to_published(&mut self, seq: Seq, delta: SnapshotDelta) {
        self.published_state.last_seq = seq.get();
        for conv in delta.conversations {
            self.published_state
                .conv_latest_head
                .entry(conv.id)
                .or_insert(None);
            self.published_state.conversations.insert(conv.id, conv);
        }
        for (cid, head) in delta.entry_heads {
            self.published_state
                .conv_latest_head
                .insert(cid, Some(head));
        }
        for task in delta.tasks {
            let tid = task.id;
            if task.status == TaskStatus::Terminal {
                let non_completed = TaskEnvelopeData::from_record(&task)
                    .ok()
                    .and_then(|e| e.state.outcome().cloned())
                    .is_some_and(|o| !o.is_completed());
                drop(self.published_state.active_tasks.remove(&tid));
                if non_completed && self.ws.failed_terminal_wait_targets.contains(&tid) {
                    self.published_state
                        .failed_terminal_wait_targets
                        .insert(tid);
                }
            } else {
                self.published_state.active_tasks.insert(tid, task);
                let _removed = self
                    .published_state
                    .failed_terminal_wait_targets
                    .remove(&tid);
            }
        }
        self.published_state.failed_terminal_wait_targets = delta.failed_terminal_wait_targets;

        // INVARIANT: Flushed deferred addresses are cleared from deferred_overlay in the same snapshot swap that upserts durable hot_docs_by_addr.
        for addr in delta.removed_deferred_addrs {
            drop(self.published_state.deferred_overlay.remove(&addr));
        }
        for op in delta.doc_ops {
            match op {
                PublishedDocOp::Upsert(addr, doc) => {
                    self.published_state.hot_docs_by_addr.insert(addr, doc);
                }
                PublishedDocOp::Retire(addr, id) => {
                    if self
                        .published_state
                        .hot_docs_by_addr
                        .get(&addr)
                        .is_some_and(|cur| cur.id == id)
                    {
                        drop(self.published_state.hot_docs_by_addr.remove(&addr));
                    }
                }
            }
        }
    }

    pub(super) fn rebuild_published_hot_docs(&mut self) {
        let mut next = BTreeMap::new();
        for doc in self.ws.hot_docs.values() {
            if !doc.retired {
                next.insert(
                    doc.address.clone(),
                    PublishedDoc {
                        id: doc.id,
                        value: Arc::clone(&doc.value),
                    },
                );
            }
        }
        self.published_state.hot_docs_by_addr = next;
    }

    pub(super) fn publish_snapshot_now(&self) {
        // INVARIANT: Only the single commit actor swaps PublishedSnapshot, linearizing all committed state and DeferredOverlay for lock-free readers.
        self.shared
            .published
            .store(Arc::new(self.published_state.clone()));
        self.shared
            .cached_doc_count
            .store(self.ws.hot_docs.len(), Ordering::Release);
    }

    pub(super) fn sync_deferred_deadline_atomic(&self) {
        let earliest = self.ws.earliest_deferred_deadline();
        // ORDERING: SeqCst store pairs with run_deferred_timer's SeqCst exit check to prevent lost timer wakeups.
        self.shared
            .deferred_earliest_ms
            .store(earliest, Ordering::SeqCst);
    }

    pub(super) fn handle_watch_doc(
        &mut self,
        address: DocumentAddress,
        reply: oneshot::Sender<Result<Option<DocumentWatch>, SessionError>>,
    ) {
        let now_ms = self.shared.options.clock.now_ms();
        let initial_opt: Result<Option<Arc<JsonObject>>, SessionError> =
            if self.shared.options.read_only {
                match self
                    .shared
                    .storage
                    .find_document_by_address(&address, DocumentPoint::Current)
                {
                    Ok(Some(stored)) => Ok(Some(Arc::new(stored.value))),
                    Ok(None) => Ok(None),
                    Err(err) => Err(SessionError::from(err)),
                }
            } else if let Some(doc_id) = self.ws.deferred_by_addr.get(&address)
                && let Some(deferred) = self.ws.deferred.get(doc_id)
            {
                Ok(Some(Arc::clone(&deferred.current_value)))
            } else if let Some(Some(doc_id)) = self.ws.addr_index.get(&address)
                && let Some(hot) = self.ws.hot_docs.get_mut(doc_id)
                && !hot.retired
            {
                hot.last_accessed_ms = now_ms;
                Ok(Some(Arc::clone(&hot.value)))
            } else {
                match self
                    .shared
                    .storage
                    .find_document_by_address(&address, DocumentPoint::Current)
                {
                    Ok(Some(stored)) => {
                        let hot = HotDoc::from_stored(stored, now_ms);
                        let val = Arc::clone(&hot.value);
                        self.published_state.hot_docs_by_addr.insert(
                            address.clone(),
                            PublishedDoc {
                                id: hot.id,
                                value: Arc::clone(&val),
                            },
                        );
                        self.ws.insert_hot_doc(hot);
                        self.publish_snapshot_now();
                        Ok(Some(val))
                    }
                    Ok(None) => Ok(None),
                    Err(err) => Err(SessionError::from(err)),
                }
            };

        let result = match initial_opt {
            Ok(Some(initial_arc)) => {
                let (tx, watch) = DocumentWatch::channel(initial_arc);
                match self.shared.lock_watches() {
                    Ok(mut watches) => {
                        watches.register(address, tx);
                        Ok(Some(watch))
                    }
                    Err(err) => Err(err),
                }
            }
            Ok(None) => Ok(None),
            Err(err) => Err(err),
        };
        let _sent = reply.send(result);
    }

    pub(super) fn handle_snapshot_active_and_observe(
        &self,
        reply: oneshot::Sender<Result<(ActiveTaskGraph, crate::CommitObservation), SessionError>>,
    ) {
        let result = self.shared.lock_observers().map(|mut observers| {
            let (tx, rx) = mpsc::unbounded_channel();
            observers.register(tx);
            let graph = self.published_state.to_active_graph();
            (graph, crate::CommitObservation::new(rx))
        });
        let _sent = reply.send(result);
    }

    pub(super) fn handle_evict_idle_docs(&mut self, now_ms: u64) -> Result<usize, SessionError> {
        let watched = self.shared.lock_watches()?.watched_addresses();
        let evicted =
            self.ws
                .evict_idle_docs(now_ms, self.shared.options.document_retention_ms, &watched);
        if evicted > 0 {
            self.rebuild_published_hot_docs();
            self.publish_snapshot_now();
        }
        Ok(evicted)
    }
}
