use std::collections::BTreeSet;
use std::sync::Arc;

use pcode_delta::JsonValue;
use pcode_durable_core::{
    ActiveTaskGraph, SleepWakeup, TaskBlockedReason, TaskEnvelopeState, TaskId, TaskRecord,
    TaskStatus, WakeReason, evaluate_sleep_wakeup,
};

use crate::TaskHandler;
use crate::events::DurableEvent;

use super::super::super::SchedulerInner;
use super::super::super::reconcile::{HandlerCheck, check_handler_for_task, migrate_task_payload};

pub(super) enum PlannedAbortResolution {
    Ready {
        handler: Arc<dyn TaskHandler>,
        migrated: Option<(u32, JsonValue, JsonValue)>,
    },
    Blocked {
        reason: TaskBlockedReason,
    },
    RestartLimit,
}

pub(super) enum PlannedCandidate {
    Abort {
        task_id: TaskId,
        expected_version: u32,
        resolution: PlannedAbortResolution,
    },
    Normal {
        task_id: TaskId,
        expected_version: u32,
        def_gen: u64,
        handler: Arc<dyn TaskHandler>,
        migrated: Option<(u32, JsonValue, JsonValue)>,
        wake_override: Option<WakeReason>,
        sleep_wakeup: Option<SleepWakeup>,
    },
    RestartLimit {
        task_id: TaskId,
    },
    FailMigration {
        task_id: TaskId,
        expected_version: u32,
        from_version: u32,
        to_version: u32,
        detail: String,
    },
}

fn maybe_emit_outdated(
    inner: &SchedulerInner,
    task: &TaskRecord,
    reason: TaskBlockedReason,
    def_gen: Option<u64>,
    handler_version: Option<u32>,
) {
    if reason == TaskBlockedReason::TaskTooOld
        && let (Some(dg), Some(hv)) = (def_gen, handler_version)
        && inner.record_task_outdated(task.id, task.version, dg)
    {
        inner.emit_event(DurableEvent::TaskOutdated {
            task_id: task.id,
            task_kind: task.kind.clone(),
            task_version: task.version,
            handler_version: hv,
        });
    }
}

fn record_migration_err(
    inner: &SchedulerInner,
    task: &TaskRecord,
    def_gen: u64,
    from_version: u32,
    to_version: u32,
    detail: &str,
) {
    if inner.record_migration_failure(task.id, from_version, def_gen) {
        inner.emit_event(DurableEvent::MigrationFailed {
            task_id: task.id,
            task_kind: task.kind.clone(),
            from_version,
            to_version,
            detail: detail.to_owned(),
        });
    }
}

fn plan_abort_candidate(inner: &SchedulerInner, task: &TaskRecord) -> Option<PlannedCandidate> {
    if inner
        .options
        .restart_limit
        .is_some_and(|limit| task.restarts >= limit)
    {
        return Some(PlannedCandidate::Abort {
            task_id: task.id,
            expected_version: task.version,
            resolution: PlannedAbortResolution::RestartLimit,
        });
    }
    match check_handler_for_task(&inner.registry, task) {
        HandlerCheck::Ready { handler, .. } => Some(PlannedCandidate::Abort {
            task_id: task.id,
            expected_version: task.version,
            resolution: PlannedAbortResolution::Ready {
                handler,
                migrated: None,
            },
        }),
        HandlerCheck::Blocked {
            reason,
            def_gen,
            handler_version,
        } => {
            maybe_emit_outdated(inner, task, reason, def_gen, handler_version);
            (task.abort_reason.is_none()).then_some(PlannedCandidate::Abort {
                task_id: task.id,
                expected_version: task.version,
                resolution: PlannedAbortResolution::Blocked { reason },
            })
        }
        HandlerCheck::NeedsMigration {
            def_gen,
            handler,
            from_version,
            to_version,
        } => {
            if inner.is_migration_failed(task.id, from_version, def_gen) {
                return (task.abort_reason.is_none()).then_some(PlannedCandidate::Abort {
                    task_id: task.id,
                    expected_version: from_version,
                    resolution: PlannedAbortResolution::Blocked {
                        reason: TaskBlockedReason::MigrationFailed,
                    },
                });
            }
            match migrate_task_payload(&*handler, task, from_version, to_version) {
                Ok(migrated) => Some(PlannedCandidate::Abort {
                    task_id: task.id,
                    expected_version: from_version,
                    resolution: PlannedAbortResolution::Ready {
                        handler,
                        migrated: Some(migrated),
                    },
                }),
                Err(err) => {
                    let detail = err.to_string();
                    record_migration_err(inner, task, def_gen, from_version, to_version, &detail);
                    if inner.options.fail_closed_on_migration_error {
                        Some(PlannedCandidate::FailMigration {
                            task_id: task.id,
                            expected_version: from_version,
                            from_version,
                            to_version,
                            detail,
                        })
                    } else {
                        (task.abort_reason.is_none()).then_some(PlannedCandidate::Abort {
                            task_id: task.id,
                            expected_version: from_version,
                            resolution: PlannedAbortResolution::Blocked {
                                reason: TaskBlockedReason::MigrationFailed,
                            },
                        })
                    }
                }
            }
        }
    }
}

fn plan_normal_candidate(
    inner: &SchedulerInner,
    task: &TaskRecord,
    wake_override: Option<WakeReason>,
    sleep_wakeup: Option<SleepWakeup>,
) -> Option<PlannedCandidate> {
    if inner.options.enforces_restart_limit(&task.kind)
        && inner
            .options
            .restart_limit
            .is_some_and(|limit| task.restarts >= limit)
    {
        return Some(PlannedCandidate::RestartLimit { task_id: task.id });
    }
    match check_handler_for_task(&inner.registry, task) {
        HandlerCheck::Ready { def_gen, handler } => Some(PlannedCandidate::Normal {
            task_id: task.id,
            expected_version: task.version,
            def_gen,
            handler,
            migrated: None,
            wake_override,
            sleep_wakeup,
        }),
        HandlerCheck::Blocked {
            reason,
            def_gen,
            handler_version,
        } => {
            maybe_emit_outdated(inner, task, reason, def_gen, handler_version);
            None
        }
        HandlerCheck::NeedsMigration {
            def_gen,
            handler,
            from_version,
            to_version,
        } => {
            if inner.is_migration_failed(task.id, from_version, def_gen) {
                return None;
            }
            match migrate_task_payload(&*handler, task, from_version, to_version) {
                Ok(migrated) => Some(PlannedCandidate::Normal {
                    task_id: task.id,
                    expected_version: from_version,
                    def_gen,
                    handler,
                    migrated: Some(migrated),
                    wake_override,
                    sleep_wakeup,
                }),
                Err(err) => {
                    let detail = err.to_string();
                    record_migration_err(inner, task, def_gen, from_version, to_version, &detail);
                    if inner.options.fail_closed_on_migration_error {
                        Some(PlannedCandidate::FailMigration {
                            task_id: task.id,
                            expected_version: from_version,
                            from_version,
                            to_version,
                            detail,
                        })
                    } else {
                        None
                    }
                }
            }
        }
    }
}

pub(super) fn plan_ready_candidates(
    inner: &SchedulerInner,
    graph: &ActiveTaskGraph,
    in_flight: &BTreeSet<TaskId>,
    now_ms: u64,
    limit: usize,
) -> Vec<PlannedCandidate> {
    if limit == 0 {
        return Vec::new();
    }
    let mut candidates = Vec::new();

    for task in graph.active_tasks_iter() {
        if candidates.len() >= limit {
            return candidates;
        }
        if in_flight.contains(&task.id)
            || matches!(task.status(), TaskStatus::Completing | TaskStatus::Terminal)
            || !task.abort_requested
        {
            continue;
        }
        if !graph.has_live_ordinary_owned_work(task.id)
            && let Some(candidate) = plan_abort_candidate(inner, task)
        {
            candidates.push(candidate);
        }
    }

    for task in graph.active_tasks_iter() {
        if candidates.len() >= limit {
            return candidates;
        }
        if in_flight.contains(&task.id)
            || task.abort_requested
            || matches!(
                task.status(),
                TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
            )
        {
            continue;
        }
        let (wake_override, sleep_wakeup) = match &task.envelope {
            TaskEnvelopeState::Pending { wake, .. } => (wake.clone(), None),
            TaskEnvelopeState::Sleeping { .. } => {
                let Some(sw) = evaluate_sleep_wakeup(task, now_ms) else {
                    continue;
                };
                (Some(sw.reason.clone()), Some(sw))
            }
            TaskEnvelopeState::Waiting { on, policy, .. } => {
                let Some(wr) = graph.evaluate_wait_wakeup(on, *policy) else {
                    continue;
                };
                (Some(wr), None)
            }
            TaskEnvelopeState::Running { .. }
            | TaskEnvelopeState::Completing { .. }
            | TaskEnvelopeState::Terminal { .. } => continue,
        };
        if let Some(candidate) = plan_normal_candidate(inner, task, wake_override, sleep_wakeup) {
            candidates.push(candidate);
        }
    }
    candidates
}
