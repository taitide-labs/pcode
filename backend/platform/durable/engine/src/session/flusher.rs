use std::sync::Arc;

use crate::{CommitOutcome, Seq, SessionError, StorageError, WatchEnd};

use super::state::{CloseListenerFn, EngineState, QueuedCommit, SessionInner};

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
            if guard.is_failed() || guard.pending_batches.is_empty() {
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
                if handle_storage_outcome(&inner, batch_items, &receipts, outcome) {
                    return;
                }
            }
            Ok((Err(storage_err), receipts)) => {
                handle_fatal_error(&inner, batch_items, &receipts, &storage_err);
                return;
            }
            Err(join_err) => {
                let err = StorageError::Backend {
                    detail: format!("storage commit task panicked: {join_err}"),
                };
                handle_fatal_error(&inner, batch_items, &[], &err);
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

fn handle_storage_outcome(
    inner: &SessionInner,
    items: Vec<QueuedCommit>,
    receipts: &[(usize, Seq)],
    outcome: CommitOutcome,
) -> bool {
    let (poisoned, listeners) = {
        let Ok(mut guard) = inner.state.lock() else {
            return true;
        };

        let (poisoned, listeners) = match outcome {
            CommitOutcome::Stored { stored } => {
                let mut prefix_ok = true;
                let mut poison_detail = None;
                for (idx, item) in items.into_iter().enumerate() {
                    if prefix_ok
                        && idx < stored
                        && let Some(seq) = receipt_for(receipts, idx)
                    {
                        publish_single(&mut guard, item, seq);
                    } else {
                        prefix_ok = false;
                        if poison_detail.is_none() {
                            poison_detail = Some(format!(
                                "storage reported stored={stored} but batch {idx} lacked a receipt"
                            ));
                        }
                        let _sent = item.done_tx.send(Err(SessionError::SessionFailed));
                    }
                }
                if let Some(detail) = poison_detail {
                    (true, fail_remaining_queue(&mut guard, detail))
                } else {
                    (false, Vec::new())
                }
            }
            CommitOutcome::Refused { stored, refused } => {
                let mut prefix_ok = true;
                for (idx, item) in items.into_iter().enumerate() {
                    if prefix_ok
                        && idx < stored
                        && let Some(seq) = receipt_for(receipts, idx)
                    {
                        publish_single(&mut guard, item, seq);
                    } else if idx == stored {
                        prefix_ok = false;
                        let _sent = item
                            .done_tx
                            .send(Err(SessionError::Refused(refused.clone())));
                    } else {
                        prefix_ok = false;
                        let _sent = item.done_tx.send(Err(SessionError::SessionFailed));
                    }
                }
                (
                    true,
                    fail_remaining_queue(&mut guard, format!("storage refused commit: {refused}")),
                )
            }
        };

        guard.gate_notify.notify_waiters();
        (poisoned, listeners)
    };

    for listener in listeners {
        listener();
    }
    poisoned
}

fn handle_fatal_error(
    inner: &SessionInner,
    items: Vec<QueuedCommit>,
    receipts: &[(usize, Seq)],
    storage_err: &StorageError,
) {
    let listeners = {
        let Ok(mut guard) = inner.state.lock() else {
            return;
        };
        let mut prefix_ok = true;
        for (idx, item) in items.into_iter().enumerate() {
            if prefix_ok && let Some(seq) = receipt_for(receipts, idx) {
                publish_single(&mut guard, item, seq);
            } else {
                prefix_ok = false;
                let _sent = item
                    .done_tx
                    .send(Err(SessionError::Storage(storage_err.clone())));
            }
        }
        let listeners = fail_remaining_queue(&mut guard, storage_err.to_string());
        guard.gate_notify.notify_waiters();
        listeners
    };

    for listener in listeners {
        listener();
    }
}
