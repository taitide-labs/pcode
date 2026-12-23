use std::sync::Arc;

use crate::{CommitOutcome, Seq, SessionError, StorageError, WatchEnd};

use super::state::{CloseListenerFn, EngineState, QueuedCommit, SessionInner};

struct FlusherGuard {
    inner: Arc<SessionInner>,
    disarmed: bool,
}

impl FlusherGuard {
    const fn new(inner: Arc<SessionInner>) -> Self {
        Self {
            inner,
            disarmed: false,
        }
    }

    const fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for FlusherGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        if let Ok(mut guard) = self.inner.state.lock() {
            guard.flusher_running = false;
            guard.gate_notify.notify_waiters();
        }
    }
}

pub(super) fn ensure_flusher(inner: &Arc<SessionInner>) -> Result<(), SessionError> {
    let should_spawn = {
        let mut guard = inner.lock_state()?;
        if guard.flusher_running {
            false
        } else {
            guard.flusher_running = true;
            true
        }
    };
    if should_spawn {
        let runner = Arc::clone(inner);
        drop(tokio::spawn(async move {
            run_flusher(runner).await;
        }));
    }
    inner.flush_notify.notify_one();
    Ok(())
}

async fn run_flusher(inner: Arc<SessionInner>) {
    let mut flusher_guard = FlusherGuard::new(Arc::clone(&inner));
    loop {
        let batch_items: Vec<QueuedCommit> = {
            let Ok(mut guard) = inner.state.lock() else {
                return;
            };
            if guard.is_failed() || guard.pending_batches.is_empty() {
                guard.flusher_running = false;
                flusher_guard.disarm();
                return;
            }
            guard.pending_batches.drain(..).collect()
        };

        let raw_batches: Vec<Vec<crate::StorageWrite>> =
            batch_items.iter().map(|item| item.writes.clone()).collect();
        let storage = Arc::clone(&inner.storage);

        let join_res = tokio::task::spawn_blocking(move || {
            let mut receipts = Vec::with_capacity(raw_batches.len());
            let outcome = storage.commit(&raw_batches, &mut |idx, seq| {
                receipts.push((idx, seq));
            });
            (outcome, receipts)
        })
        .await;

        match join_res {
            Ok((Ok(outcome), receipts)) => {
                if handle_storage_outcome(&inner, batch_items, &receipts, outcome).await {
                    flusher_guard.disarm();
                    return;
                }
            }
            Ok((Err(storage_err), receipts)) => {
                handle_fatal_error(&inner, batch_items, &receipts, &storage_err).await;
                flusher_guard.disarm();
                return;
            }
            Err(join_err) => {
                let err = StorageError::Backend {
                    detail: format!("storage commit task panicked: {join_err}"),
                };
                handle_fatal_error(&inner, batch_items, &[], &err).await;
                flusher_guard.disarm();
                return;
            }
        }
    }
}

fn receipt_for(receipts: &[(usize, Seq)], index: usize) -> Option<Seq> {
    receipts
        .iter()
        .find_map(|(i, seq)| if *i == index { Some(*seq) } else { None })
}

fn publish_single(state: &mut EngineState, item: QueuedCommit, seq: Seq) {
    let _removed = state.in_flight_keys.remove(&item.batch_id);
    for upd in item.watch_updates {
        state.notify_doc_watch(&upd.address, &upd.frame);
    }
    state.notify_commit_observers(seq, item.writes);
    let _sent = item.done_tx.send(Ok(()));
}

fn fail_remaining_queue(state: &mut EngineState, detail: String) -> Vec<CloseListenerFn> {
    state.mark_poisoned();
    state.flusher_running = false;
    state.in_flight_keys.clear();
    state.doc_cache.clear();
    state.deferred_docs.clear();
    state.deferred_by_addr.clear();
    while let Some(queued) = state.pending_batches.pop_front() {
        let _sent = queued.done_tx.send(Err(SessionError::SessionFailed));
    }
    state.end_all_watchers(&WatchEnd::Failed { detail });
    state.take_close_listeners()
}

async fn publish_item_with_yield(
    inner: &SessionInner,
    item: QueuedCommit,
    seq: Seq,
    published_any: &mut bool,
) -> bool {
    if *published_any {
        tokio::task::yield_now().await;
    }
    let Ok(mut guard) = inner.state.lock() else {
        return false;
    };
    publish_single(&mut guard, item, seq);
    guard.gate_notify.notify_waiters();
    drop(guard);
    *published_any = true;
    true
}

fn finish_poison(
    inner: &SessionInner,
    remaining: Vec<(QueuedCommit, SessionError)>,
    detail: String,
) {
    let listeners = {
        let Ok(mut guard) = inner.state.lock() else {
            return;
        };
        for (item, err) in remaining {
            let _sent = item.done_tx.send(Err(err));
        }
        let listeners = fail_remaining_queue(&mut guard, detail);
        guard.gate_notify.notify_waiters();
        listeners
    };
    inner.deferred_timer_notify.notify_waiters();
    for listener in listeners {
        listener();
    }
}

async fn handle_storage_outcome(
    inner: &SessionInner,
    items: Vec<QueuedCommit>,
    receipts: &[(usize, Seq)],
    outcome: CommitOutcome,
) -> bool {
    let mut published_any = false;
    match outcome {
        CommitOutcome::Stored { stored } => {
            let mut failed_items = Vec::new();
            let mut poison_detail = None;
            for (idx, item) in items.into_iter().enumerate() {
                if poison_detail.is_none()
                    && idx < stored
                    && let Some(seq) = receipt_for(receipts, idx)
                {
                    if !publish_item_with_yield(inner, item, seq, &mut published_any).await {
                        return true;
                    }
                } else {
                    if poison_detail.is_none() {
                        poison_detail = Some(format!(
                            "storage reported stored={stored} but batch {idx} lacked a receipt"
                        ));
                    }
                    failed_items.push((item, SessionError::SessionFailed));
                }
            }
            if let Some(detail) = poison_detail {
                finish_poison(inner, failed_items, detail);
                true
            } else {
                false
            }
        }
        CommitOutcome::Refused { stored, refused } => {
            let mut failed_items = Vec::new();
            let mut prefix_ok = true;
            for (idx, item) in items.into_iter().enumerate() {
                if prefix_ok
                    && idx < stored
                    && let Some(seq) = receipt_for(receipts, idx)
                {
                    if !publish_item_with_yield(inner, item, seq, &mut published_any).await {
                        return true;
                    }
                } else if idx == stored {
                    prefix_ok = false;
                    failed_items.push((item, SessionError::Refused(refused.clone())));
                } else {
                    prefix_ok = false;
                    failed_items.push((item, SessionError::SessionFailed));
                }
            }
            finish_poison(
                inner,
                failed_items,
                format!("storage refused commit: {refused}"),
            );
            true
        }
    }
}

async fn handle_fatal_error(
    inner: &SessionInner,
    items: Vec<QueuedCommit>,
    receipts: &[(usize, Seq)],
    storage_err: &StorageError,
) {
    let mut published_any = false;
    let mut failed_items = Vec::new();
    let mut prefix_ok = true;
    for (idx, item) in items.into_iter().enumerate() {
        if prefix_ok && let Some(seq) = receipt_for(receipts, idx) {
            if !publish_item_with_yield(inner, item, seq, &mut published_any).await {
                return;
            }
        } else {
            prefix_ok = false;
            failed_items.push((item, SessionError::Storage(storage_err.clone())));
        }
    }
    finish_poison(inner, failed_items, storage_err.to_string());
}
