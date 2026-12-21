//! Background Group Commit batch flusher, line-order publisher, and fatal-failure handler.

use std::sync::Arc;

use crate::{CommitOutcome, Seq, SessionError, StorageError, WatchEnd};

use super::state::{EngineState, QueuedCommit, SessionInner};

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
    loop {
        let batch_items: Vec<QueuedCommit> = {
            let Ok(mut guard) = inner.state.lock() else {
                return;
            };
            if guard.failed || guard.pending_batches.is_empty() {
                guard.flusher_running = false;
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
                handle_storage_outcome(&inner, batch_items, &receipts, outcome);
            }
            Ok((Err(storage_err), _)) => {
                handle_fatal_error(&inner, batch_items, &storage_err);
                return;
            }
            Err(join_err) => {
                let err = StorageError::Backend {
                    detail: format!("storage commit task panicked: {join_err}"),
                };
                handle_fatal_error(&inner, batch_items, &err);
                return;
            }
        }
    }
}

fn publish_single(state: &mut EngineState, item: QueuedCommit, seq: Seq) {
    let _removed = state.in_flight_keys.remove(&item.batch_id);
    for upd in item.watch_updates {
        state.notify_doc_watch(&upd.address, &upd.frame);
    }
    state.notify_commit_observers(seq, item.writes);
    let _sent = item.done_tx.send(Ok(()));
}

fn fail_remaining_queue(state: &mut EngineState, detail: String) {
    state.failed = true;
    state.in_flight_keys.clear();
    state.deferred_docs.clear();
    state.deferred_by_addr.clear();
    while let Some(queued) = state.pending_batches.pop_front() {
        let _sent = queued.done_tx.send(Err(SessionError::SessionFailed));
    }
    state.end_all_watchers(&WatchEnd::Failed { detail });
}

fn handle_storage_outcome(
    inner: &SessionInner,
    items: Vec<QueuedCommit>,
    receipts: &[(usize, Seq)],
    outcome: CommitOutcome,
) {
    let Ok(mut guard) = inner.state.lock() else {
        return;
    };

    let receipt_for = |index: usize| -> Option<Seq> {
        receipts
            .iter()
            .find_map(|(i, seq)| if *i == index { Some(*seq) } else { None })
    };

    match outcome {
        CommitOutcome::Stored { stored } => {
            for (idx, item) in items.into_iter().enumerate() {
                if idx < stored
                    && let Some(seq) = receipt_for(idx)
                {
                    publish_single(&mut guard, item, seq);
                } else {
                    let _sent = item.done_tx.send(Err(SessionError::SessionFailed));
                }
            }
        }
        CommitOutcome::Refused { stored, refused } => {
            let mut requeue = Vec::new();
            for (idx, item) in items.into_iter().enumerate() {
                if idx < stored
                    && let Some(seq) = receipt_for(idx)
                {
                    publish_single(&mut guard, item, seq);
                } else if idx == stored {
                    let _removed = guard.in_flight_keys.remove(&item.batch_id);
                    guard.doc_cache.clear();
                    let _sent = item
                        .done_tx
                        .send(Err(SessionError::Refused(refused.clone())));
                } else {
                    requeue.push(item);
                }
            }
            for item in requeue.into_iter().rev() {
                guard.pending_batches.push_front(item);
            }
        }
    }

    guard.gate_notify.notify_waiters();
}

fn handle_fatal_error(inner: &SessionInner, items: Vec<QueuedCommit>, storage_err: &StorageError) {
    let Ok(mut guard) = inner.state.lock() else {
        return;
    };
    for item in items {
        let _sent = item
            .done_tx
            .send(Err(SessionError::Storage(storage_err.clone())));
    }
    fail_remaining_queue(&mut guard, storage_err.to_string());
    guard.gate_notify.notify_waiters();
}
