use pcode_delta::JsonObject;
use rpds::{RedBlackTreeMapSync, RedBlackTreeSetSync};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::oneshot;

use crate::events::DurableEvent;
use crate::{
    ActiveTaskGraph, DocumentAddress, DocumentPoint, DocumentWatch, Seq, SessionError,
    StorageError, StorageWrite, TaskStatus, WatchEnd,
};

use super::super::state::{DocWatchUpdate, HotDoc, PublishedDoc};
use super::{CommitActor, FinishFn, PreparedBatch, PublishedDocOp, SnapshotDelta};

struct CommittedNotification {
    seq: Seq,
    writes: Vec<StorageWrite>,
    watch_updates: Vec<DocWatchUpdate>,
}

fn receipt_for(receipts: &[(usize, Seq)], index: usize) -> Option<Seq> {
    receipts
        .iter()
        .find_map(|(i, seq)| if *i == index { Some(*seq) } else { None })
}

impl CommitActor {
    fn apply_committed_batch(
        &mut self,
        batch: PreparedBatch,
        seq: Seq,
    ) -> (FinishFn, CommittedNotification) {
        self.ws.counters.last_seq = seq.get();
        self.apply_delta_to_published(seq, batch.delta);
        (
            batch.finish,
            CommittedNotification {
                seq,
                writes: batch.writes,
                watch_updates: batch.watch_updates,
            },
        )
    }

    fn notify_committed_prefix(
        &self,
        notifications: Vec<CommittedNotification>,
    ) -> Result<(), SessionError> {
        let mut watch_err: Option<SessionError> = None;
        let has_watch_updates = notifications.iter().any(|n| !n.watch_updates.is_empty());
        if has_watch_updates {
            match self.shared.lock_watches() {
                Ok(mut watches) => {
                    for item in &notifications {
                        for upd in &item.watch_updates {
                            watches.notify(&upd.address, &upd.frame);
                        }
                    }
                }
                Err(err) => {
                    watch_err = Some(err);
                }
            }
        }

        let mut observer_err: Option<SessionError> = None;
        match self.shared.lock_observers() {
            Ok(mut observers) => {
                for item in notifications {
                    observers.notify(item.seq, item.writes);
                }
            }
            Err(err) => {
                observer_err = Some(err);
            }
        }

        if let Some(err) = watch_err.or(observer_err) {
            return Err(err);
        }
        Ok(())
    }

    pub(super) fn finish_stored_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        stored: usize,
    ) {
        let mut prefix_finishes = Vec::new();
        let mut notifications = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut poison_detail = None;

        for (idx, batch) in batches.into_iter().enumerate() {
            if poison_detail.is_none()
                && idx < stored
                && let Some(seq) = receipt_for(receipts, idx)
            {
                let (finish, notif) = self.apply_committed_batch(batch, seq);
                prefix_finishes.push(finish);
                notifications.push(notif);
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
            if !notifications.is_empty() {
                self.publish_snapshot_now();
                let _notify_res = self.notify_committed_prefix(notifications);
            }
            self.poison_and_notify(detail, prefix_finishes, failed_finishes);
            return;
        }

        self.ws.group_overlay.clear();
        let now_ms = self.shared.options.clock.now_ms();
        let watched = match self.shared.watched_addresses() {
            Ok(addrs) => addrs,
            Err(err) => {
                self.publish_snapshot_now();
                let _moved = self.sync_deferred_deadline_atomic();
                let _notify_res = self.notify_committed_prefix(notifications);
                self.poison_and_notify(err.to_string(), prefix_finishes, Vec::new());
                return;
            }
        };
        let evicted =
            self.ws
                .evict_idle_docs(now_ms, self.shared.options.document_retention_ms, &watched);
        let evicted_convs = self.ws.evict_idle_conversations();
        if evicted > 0 {
            self.rebuild_published_hot_docs();
        }
        if evicted_convs > 0 {
            self.rebuild_published_conversations();
        }
        self.publish_snapshot_now();
        let _moved = self.sync_deferred_deadline_atomic();

        if let Err(err) = self.notify_committed_prefix(notifications) {
            self.poison_and_notify(err.to_string(), prefix_finishes, Vec::new());
            return;
        }
        for finish in prefix_finishes {
            finish(Ok(()));
        }
    }

    pub(super) fn finish_refused_group(
        &mut self,
        batches: Vec<PreparedBatch>,
        receipts: &[(usize, Seq)],
        stored: usize,
        refused: &crate::StorageRefusal,
    ) {
        self.ws.group_overlay.clear();
        let mut prefix_finishes = Vec::new();
        let mut notifications = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut prefix_ok = true;

        // ORDERING: Publish every durably stored prefix batch in seq order before poisoning and rejecting the refused tail.
        for (idx, batch) in batches.into_iter().enumerate() {
            if prefix_ok
                && idx < stored
                && let Some(seq) = receipt_for(receipts, idx)
            {
                let (finish, notif) = self.apply_committed_batch(batch, seq);
                prefix_finishes.push(finish);
                notifications.push(notif);
            } else if idx == stored {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::Refused(refused.clone())));
            } else {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::SessionFailed));
            }
        }

        if !notifications.is_empty() {
            self.publish_snapshot_now();
            let _notify_res = self.notify_committed_prefix(notifications);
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
        self.ws.group_overlay.clear();
        let mut prefix_finishes = Vec::new();
        let mut notifications = Vec::new();
        let mut failed_finishes = Vec::new();
        let mut prefix_ok = true;

        for (idx, batch) in batches.into_iter().enumerate() {
            if prefix_ok && let Some(seq) = receipt_for(receipts, idx) {
                let (finish, notif) = self.apply_committed_batch(batch, seq);
                prefix_finishes.push(finish);
                notifications.push(notif);
            } else {
                prefix_ok = false;
                failed_finishes.push((batch.finish, SessionError::Storage(storage_err.clone())));
            }
        }

        if !notifications.is_empty() {
            self.publish_snapshot_now();
            let _notify_res = self.notify_committed_prefix(notifications);
        }

        // ORDERING: Emit StorageFailed before poisoning and waking callers/watchers so observers always observe the event before Err(SessionError::Storage) or WatchEnd::Failed.
        self.shared.emit_event(DurableEvent::StorageFailed {
            operation: "commit".to_owned(),
            detail: storage_err.to_string(),
        });
        self.poison_and_notify(storage_err.to_string(), prefix_finishes, failed_finishes);
    }

    pub(super) fn poison_and_notify(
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
            if !self.published_state.conv_latest_head.contains_key(&conv.id) {
                self.published_state
                    .conv_latest_head
                    .insert_mut(conv.id, None);
            }
            self.published_state.conversations.insert_mut(conv.id, conv);
        }
        for (cid, head) in delta.entry_heads {
            self.published_state
                .conv_latest_head
                .insert_mut(cid, Some(head));
        }
        for task in delta.tasks {
            let tid = task.id;
            if task.status() == TaskStatus::Terminal {
                let _removed = self.published_state.active_tasks.remove_mut(&tid);
            } else {
                self.published_state.active_tasks.insert_mut(tid, task);
            }
        }
        if !delta.failed_terminal_wait_targets.is_empty()
            || !self.published_state.failed_terminal_wait_targets.is_empty()
        {
            let mut next_targets = RedBlackTreeSetSync::new_sync();
            for tid in delta.failed_terminal_wait_targets {
                next_targets.insert_mut(tid);
            }
            self.published_state.failed_terminal_wait_targets = next_targets;
        }

        // INVARIANT: Flushed deferred addresses are cleared from deferred_overlay in the same snapshot swap that upserts durable hot_docs_by_addr.
        for addr in delta.removed_deferred_addrs {
            let _removed = self.published_state.deferred_overlay.remove_mut(&addr);
        }
        for op in delta.doc_ops {
            match op {
                PublishedDocOp::Upsert(addr, doc) => {
                    self.published_state.hot_docs_by_addr.insert_mut(addr, doc);
                }
                PublishedDocOp::Retire(addr, id) => {
                    if self
                        .published_state
                        .hot_docs_by_addr
                        .get(&addr)
                        .is_some_and(|cur| cur.id == id)
                    {
                        let _removed = self.published_state.hot_docs_by_addr.remove_mut(&addr);
                    }
                }
            }
        }
    }

    pub(super) fn rebuild_published_hot_docs(&mut self) {
        let mut next = RedBlackTreeMapSync::new_sync();
        for doc in self.ws.hot_docs.values() {
            if !doc.retired {
                next.insert_mut(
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

    pub(super) fn rebuild_published_conversations(&mut self) {
        let mut next_convs = RedBlackTreeMapSync::new_sync();
        for (&cid, conv) in &self.ws.conversations {
            next_convs.insert_mut(cid, conv.clone());
        }
        let mut next_heads = RedBlackTreeMapSync::new_sync();
        for (&cid, &head) in &self.ws.conv_latest_head {
            next_heads.insert_mut(cid, head);
        }
        self.published_state.conversations = next_convs;
        self.published_state.conv_latest_head = next_heads;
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

    pub(super) fn sync_deferred_deadline_atomic(&self) -> bool {
        let earliest = self.ws.earliest_deferred_deadline();
        // ORDERING: SeqCst swap pairs with run_deferred_timer's SeqCst exit check to prevent lost timer wakeups.
        let prev = self
            .shared
            .deferred_earliest_ms
            .swap(earliest, Ordering::SeqCst);
        earliest < prev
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
                    Err(err) => {
                        self.shared.emit_event(DurableEvent::StorageFailed {
                            operation: "watch_doc".to_owned(),
                            detail: err.to_string(),
                        });
                        Err(SessionError::from(err))
                    }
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
                    Ok(Some(stored)) => match HotDoc::from_stored(stored, now_ms) {
                        Ok(hot) => {
                            let val = Arc::clone(&hot.value);
                            self.published_state.hot_docs_by_addr.insert_mut(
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
                        Err(err) => Err(err),
                    },
                    Ok(None) => Ok(None),
                    Err(err) => {
                        self.shared.emit_event(DurableEvent::StorageFailed {
                            operation: "watch_doc".to_owned(),
                            detail: err.to_string(),
                        });
                        Err(SessionError::from(err))
                    }
                }
            };

        let mut poison_detail = None;
        let result = match initial_opt {
            Ok(Some(initial_arc)) => {
                let (tx, watch) = DocumentWatch::channel(initial_arc);
                match self.shared.lock_watches() {
                    Ok(mut watches) => {
                        watches.register(address, tx);
                        Ok(Some(watch))
                    }
                    Err(err) => {
                        poison_detail = Some(err.to_string());
                        Err(err)
                    }
                }
            }
            Ok(None) => Ok(None),
            Err(err) => Err(err),
        };
        let _sent = reply.send(result);
        if let Some(detail) = poison_detail {
            self.poison_and_notify(detail, Vec::new(), Vec::new());
        }
    }

    pub(super) fn handle_snapshot_active_and_observe(
        &mut self,
        reply: oneshot::Sender<Result<(ActiveTaskGraph, crate::CommitObservation), SessionError>>,
    ) {
        let mut poison_detail = None;
        let result = match self.shared.lock_observers() {
            Ok(mut observers) => {
                let (sender, obs) = crate::CommitObservation::channel();
                observers.register(sender);
                let graph = self.published_state.to_active_graph();
                Ok((graph, obs))
            }
            Err(err) => {
                poison_detail = Some(err.to_string());
                Err(err)
            }
        };
        let _sent = reply.send(result);
        if let Some(detail) = poison_detail {
            self.poison_and_notify(detail, Vec::new(), Vec::new());
        }
    }

    pub(super) fn handle_evict_idle_docs(&mut self, now_ms: u64) -> Result<usize, SessionError> {
        let watched = match self.shared.watched_addresses() {
            Ok(addrs) => addrs,
            Err(err) => {
                self.poison_and_notify(err.to_string(), Vec::new(), Vec::new());
                return Err(err);
            }
        };
        let evicted =
            self.ws
                .evict_idle_docs(now_ms, self.shared.options.document_retention_ms, &watched);
        let evicted_convs = self.ws.evict_idle_conversations();
        if evicted > 0 {
            self.rebuild_published_hot_docs();
        }
        if evicted_convs > 0 {
            self.rebuild_published_conversations();
        }
        if evicted > 0 || evicted_convs > 0 {
            self.publish_snapshot_now();
        }
        Ok(evicted)
    }
}
