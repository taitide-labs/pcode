use pcode_backend_core::WatchCancelHandle;
use pcode_contracts_core::{CancelToken, ConversationId, TaskId};
use pcode_durable_engine::{Session, TaskStatus};
use pcode_extension::{ExtensionHooks, RunEnd, RunEndContext};
use pcode_harness_features::{Reporter, RunEndPort, run_on_run_end_hooks};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

pub(crate) type RunEndContextFactory =
    Arc<dyn Fn(ConversationId) -> Box<dyn RunEndContext> + Send + Sync>;

struct StagedRunEnd {
    conversation_id: ConversationId,
    hooks: Vec<Arc<dyn ExtensionHooks>>,
    end: RunEnd,
}

struct DispatcherState {
    staged: BTreeMap<TaskId, StagedRunEnd>,
    in_flight: BTreeMap<u64, (ConversationId, JoinHandle<()>)>,
    next_id: u64,
    pump_running: bool,
    runtime_handle: Option<tokio::runtime::Handle>,
}

struct DispatcherInner {
    session: Session,
    reporter: Reporter,
    context_factory: RunEndContextFactory,
    cancel_handle: WatchCancelHandle,
    cancel_token: CancelToken,
    state: Mutex<DispatcherState>,
    staged_notify: Arc<Notify>,
}

#[derive(Clone)]
pub(crate) struct RunEndDispatcher {
    inner: Arc<DispatcherInner>,
}

impl std::fmt::Debug for RunEndDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (staged, in_flight) = self
            .inner
            .state
            .lock()
            .map_or((0, 0), |s| (s.staged.len(), s.in_flight.len()));
        f.debug_struct("RunEndDispatcher")
            .field("staged_count", &staged)
            .field("in_flight_count", &in_flight)
            .finish_non_exhaustive()
    }
}

impl RunEndPort for RunEndDispatcher {
    fn dispatch(
        &self,
        conversation_id: ConversationId,
        hooks: Vec<Arc<dyn ExtensionHooks>>,
        end: RunEnd,
    ) {
        Self::dispatch(self, conversation_id, hooks, end);
    }

    fn stage_for_publish(
        &self,
        task_id: TaskId,
        conversation_id: ConversationId,
        hooks: Vec<Arc<dyn ExtensionHooks>>,
        end: RunEnd,
    ) {
        Self::stage_for_publish(self, task_id, conversation_id, hooks, end);
    }

    fn spawn_staged(&self, task_id: TaskId) {
        Self::spawn_staged(self, task_id);
    }

    fn discard_staged(&self, task_id: TaskId) {
        Self::discard_staged(self, task_id);
    }
}

impl RunEndDispatcher {
    #[must_use]
    pub(crate) fn new(
        session: Session,
        reporter: Reporter,
        context_factory: RunEndContextFactory,
    ) -> Self {
        let (cancel_handle, cancel_token) = WatchCancelHandle::pair();
        let runtime_handle = tokio::runtime::Handle::try_current().ok();
        Self {
            inner: Arc::new(DispatcherInner {
                session,
                reporter,
                context_factory,
                cancel_handle,
                cancel_token,
                state: Mutex::new(DispatcherState {
                    staged: BTreeMap::new(),
                    in_flight: BTreeMap::new(),
                    next_id: 1,
                    pump_running: false,
                    runtime_handle,
                }),
                staged_notify: Arc::new(Notify::new()),
            }),
        }
    }

    pub(crate) fn cancel(&self) {
        self.inner.cancel_handle.cancel();
        self.inner.staged_notify.notify_waiters();
    }

    fn capture_runtime_handle(&self) {
        if let Ok(handle) = tokio::runtime::Handle::try_current()
            && let Ok(mut state) = self.inner.state.lock()
            && state.runtime_handle.is_none()
        {
            state.runtime_handle = Some(handle);
        }
    }

    pub(crate) fn dispatch(
        &self,
        conversation_id: ConversationId,
        hooks: Vec<Arc<dyn ExtensionHooks>>,
        end: RunEnd,
    ) {
        if hooks.is_empty() {
            return;
        }
        self.capture_runtime_handle();
        let ctx = (self.inner.context_factory)(conversation_id);
        let reporter = self.inner.reporter.clone();
        let inner_ref = Arc::clone(&self.inner);

        let Ok(mut state) = self.inner.state.lock() else {
            reporter.emit_host_error(
                Some(conversation_id),
                None,
                "RunEndDispatcher state lock poisoned while dispatching on_run_end",
            );
            return;
        };
        let Some(rt) = state
            .runtime_handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
        else {
            reporter.emit_host_error(
                Some(conversation_id),
                None,
                "RunEndDispatcher has no active Tokio runtime handle to dispatch on_run_end",
            );
            return;
        };
        let dispatch_id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);

        let inner_for_task = Arc::clone(&inner_ref);
        let join = rt.spawn(async move {
            run_on_run_end_hooks(&hooks, &end, &*ctx, &reporter).await;
            if let Ok(mut guard) = inner_for_task.state.lock() {
                let _removed = guard.in_flight.remove(&dispatch_id);
            }
        });
        state.in_flight.insert(dispatch_id, (conversation_id, join));
    }

    pub(crate) fn stage_for_publish(
        &self,
        task_id: TaskId,
        conversation_id: ConversationId,
        hooks: Vec<Arc<dyn ExtensionHooks>>,
        end: RunEnd,
    ) {
        if hooks.is_empty() {
            return;
        }
        let spawn_pump = {
            let Ok(mut state) = self.inner.state.lock() else {
                return;
            };
            state.staged.insert(
                task_id,
                StagedRunEnd {
                    conversation_id,
                    hooks,
                    end,
                },
            );
            if !state.pump_running
                && let Some(rt) = state.runtime_handle.clone()
            {
                state.pump_running = true;
                Some(rt)
            } else {
                None
            }
        };
        self.inner.staged_notify.notify_waiters();
        if let Some(rt) = spawn_pump {
            let dispatcher = self.clone();
            let _join = rt.spawn(async move {
                dispatcher.run_staged_pump().await;
            });
        }
    }

    pub(crate) fn spawn_staged(&self, task_id: TaskId) {
        let entry = self
            .inner
            .state
            .lock()
            .ok()
            .and_then(|mut s| s.staged.remove(&task_id));
        if let Some(staged) = entry {
            self.dispatch(staged.conversation_id, staged.hooks, staged.end);
        }
    }

    pub(crate) fn discard_staged(&self, task_id: TaskId) {
        if let Ok(mut s) = self.inner.state.lock() {
            let _removed = s.staged.remove(&task_id);
        }
    }

    async fn run_staged_pump(&self) {
        let cancel = self.inner.cancel_token.clone();
        loop {
            self.flush_staged().await;
            let is_empty = self
                .inner
                .state
                .lock()
                .map_or(true, |s| s.staged.is_empty());
            if is_empty || self.inner.session.is_failed() || cancel.is_cancelled() {
                if let Ok(mut state) = self.inner.state.lock() {
                    if state.staged.is_empty()
                        || self.inner.session.is_failed()
                        || cancel.is_cancelled()
                    {
                        if self.inner.session.is_failed() {
                            state.staged.clear();
                        }
                        state.pump_running = false;
                        return;
                    }
                } else {
                    return;
                }
            }
            let Ok(mut commits) = self.inner.session.observe_commits() else {
                if let Ok(mut state) = self.inner.state.lock() {
                    state.pump_running = false;
                }
                return;
            };
            self.flush_staged().await;
            let still_staged = self.inner.state.lock().is_ok_and(|s| !s.staged.is_empty());
            if !still_staged {
                continue;
            }
            tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    if let Ok(mut state) = self.inner.state.lock() {
                        state.pump_running = false;
                    }
                    return;
                }
                () = self.inner.staged_notify.notified() => {}
                res = commits.next_commit() => {
                    if res.is_err() {
                        self.flush_staged().await;
                        if let Ok(mut state) = self.inner.state.lock() {
                            state.pump_running = false;
                        }
                        return;
                    }
                }
            }
        }
    }

    pub(crate) async fn flush_staged(&self) {
        self.capture_runtime_handle();
        if self.inner.session.is_failed() {
            if let Ok(mut state) = self.inner.state.lock() {
                state.staged.clear();
            }
            return;
        }
        let task_ids: Vec<TaskId> = self
            .inner
            .state
            .lock()
            .map_or_default(|s| s.staged.keys().copied().collect());
        for tid in task_ids {
            match self.inner.session.get_task_published(tid).await {
                Ok(Some(rec)) if rec.status() == TaskStatus::Terminal => {
                    self.spawn_staged(tid);
                }
                Ok(Some(_) | None) => {}
                Err(_) => {
                    if let Ok(mut state) = self.inner.state.lock() {
                        state.staged.clear();
                    }
                    return;
                }
            }
        }
    }

    pub(crate) async fn drain_conversation(&self, cid: ConversationId) {
        self.flush_staged().await;
        loop {
            let handles: Vec<JoinHandle<()>> = {
                let Ok(mut state) = self.inner.state.lock() else {
                    return;
                };
                let matching_ids: Vec<u64> = state
                    .in_flight
                    .iter()
                    .filter_map(|(&id, (conv_id, _))| (*conv_id == cid).then_some(id))
                    .collect();
                let mut taken = Vec::with_capacity(matching_ids.len());
                for id in matching_ids {
                    if let Some((_, handle)) = state.in_flight.remove(&id) {
                        taken.push(handle);
                    }
                }
                taken
            };
            if handles.is_empty() {
                return;
            }
            for handle in handles {
                let _joined = handle.await;
            }
            self.flush_staged().await;
        }
    }

    pub(crate) async fn drain_all(&self) {
        self.flush_staged().await;
        loop {
            let handles: Vec<JoinHandle<()>> = {
                let Ok(mut state) = self.inner.state.lock() else {
                    return;
                };
                std::mem::take(&mut state.in_flight)
                    .into_values()
                    .map(|(_, h)| h)
                    .collect()
            };
            if handles.is_empty() {
                return;
            }
            for handle in handles {
                let _joined = handle.await;
            }
            self.flush_staged().await;
        }
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<RunEndDispatcher>();
};
