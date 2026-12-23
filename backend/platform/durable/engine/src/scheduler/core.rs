mod execute;
mod reserve;

use std::future::pending;
use std::sync::Arc;

use pcode_delta::JsonValue;
use pcode_durable_core::{TaskEnvelopeState, TaskId, TaskRecord, Wake};
use tokio::task::{Id as TokioTaskId, JoinSet};

use crate::{CommitObservation, Session, TaskHandler};

pub(super) use self::execute::execute_single_step_invocations;
use self::execute::{handle_join_completion, spawn_reserved_batch};
pub(super) use self::reserve::step_up_to;
use super::SchedulerInner;

pub(super) struct ReservedNormal {
    pub(super) record: TaskRecord,
    pub(super) state: TaskEnvelopeState,
    pub(super) start_gen: u64,
    pub(super) handler: Arc<dyn TaskHandler>,
}

pub(super) struct ReservedAbort {
    pub(super) record: TaskRecord,
    pub(super) checkpoint: JsonValue,
    pub(super) handler: Arc<dyn TaskHandler>,
}

pub(super) enum ReservedInvocation {
    Normal(ReservedNormal),
    Abort(ReservedAbort),
}

impl ReservedInvocation {
    pub(super) const fn task_id(&self) -> TaskId {
        match self {
            Self::Normal(n) => n.record.id,
            Self::Abort(a) => a.record.id,
        }
    }

    pub(super) const fn is_abort_mode(&self) -> bool {
        matches!(self, Self::Abort(_))
    }
}

pub(super) enum StepBatch {
    ProgressedOnly,
    Reserved(Vec<ReservedInvocation>),
    Idle,
}

fn drain_commits_into_graph(inner: &SchedulerInner, commits: &mut CommitObservation) -> bool {
    loop {
        match commits.try_next_commit() {
            Some(Ok(publication)) => {
                inner.apply_publication_to_graph(publication);
            }
            Some(Err(_end)) => return false,
            None => return true,
        }
    }
}

async fn wait_for_deadline(session: &Session, deadline_ms: Option<u64>) {
    match deadline_ms {
        Some(at) => session.clock().sleep_until(at).await,
        None => pending::<()>().await,
    }
}

async fn run_driver_pass(
    inner: &Arc<SchedulerInner>,
    commits: &mut CommitObservation,
    join_set: &mut JoinSet<(TokioTaskId, TaskId)>,
    join_task_ids: &mut Vec<(TokioTaskId, TaskId)>,
) -> Result<Option<Wake>, ()> {
    if !drain_commits_into_graph(inner, commits) || !inner.is_running() {
        return Err(());
    }

    let (graph, in_flight) = inner.snapshot_graph_for_pass();
    let limit = inner
        .options
        .max_concurrency
        .max(1)
        .saturating_sub(join_set.len());
    match step_up_to(inner, &graph, &in_flight, limit, true).await {
        Ok(StepBatch::ProgressedOnly) => return Ok(None),
        Ok(StepBatch::Reserved(reserved_batch)) => {
            spawn_reserved_batch(inner, reserved_batch, join_set, join_task_ids);
            return Ok(None);
        }
        Ok(StepBatch::Idle) => {}
        Err(_) => return Err(()),
    }

    let Ok(wake) = inner.emit_wake_update().await else {
        return Err(());
    };
    Ok(Some(wake))
}

pub(super) async fn run_driver(inner: Arc<SchedulerInner>) {
    let Ok((graph, mut commits)) = inner.session.snapshot_active_tasks_and_observe().await else {
        return;
    };
    inner.install_graph(graph);

    let mut join_set: JoinSet<(TokioTaskId, TaskId)> = JoinSet::new();
    let mut join_task_ids: Vec<(TokioTaskId, TaskId)> = Vec::new();
    let registry_notify = inner.registry.change_notify();

    loop {
        let wake =
            match run_driver_pass(&inner, &mut commits, &mut join_set, &mut join_task_ids).await {
                Ok(Some(wake)) => wake,
                Ok(None) => continue,
                Err(()) => break,
            };

        let sleep_deadline = if inner.options.on_wake.is_none() && !wake.active {
            wake.at
        } else {
            None
        };

        let driver_notified = inner.driver_wake.notified();
        tokio::pin!(driver_notified);
        driver_notified.as_mut().enable();

        let reg_notified = registry_notify.notified();
        tokio::pin!(reg_notified);
        reg_notified.as_mut().enable();

        if !inner.is_running() {
            break;
        }

        tokio::select! {
            Some(join_res) = join_set.join_next(), if !join_set.is_empty() => {
                handle_join_completion(&inner, &mut join_task_ids, join_res).await;
            }
            commit_res = commits.next_commit() => {
                match commit_res {
                    Ok(publication) => {
                        inner.apply_publication_to_graph(publication);
                    }
                    Err(_end) => break,
                }
            }
            () = driver_notified => {}
            () = reg_notified => {}
            () = wait_for_deadline(&inner.session, sleep_deadline) => {}
        }
    }

    inner.cancel_all_in_flight();
    while let Some(join_res) = join_set.join_next().await {
        handle_join_completion(&inner, &mut join_task_ids, join_res).await;
    }
    inner.clear_driver_state();
}
