use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationRecord, DocumentAddress, EntryId, SessionError,
    TaskId, TaskRegistry, TaskRuntime, WriteTx,
};
use pcode_extension::{
    BatchConversationTarget, ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionError,
    ExtensionHooks, ExtensionTaskStep,
};
use pcode_harness_features::commands::{ConversationCreatedPort, prepare_admit};
use pcode_harness_public::{HarnessSettings, SubmitDraft};
use std::collections::BTreeMap;
use std::sync::Arc;

use super::validate::{ValidatedOp, convert_task_step, validate_batch};
use super::{WriteBatchCtx, map_harness_err_to_session};

const MAX_CONV_CREATED_DEPTH: usize = 8;

struct DepthGuardedCreatedPort<'a> {
    hooks: &'a [Arc<dyn ExtensionHooks>],
    task_registry: &'a TaskRegistry,
    settings: &'a HarnessSettings,
    next_depth: usize,
}

impl ConversationCreatedPort for DepthGuardedCreatedPort<'_> {
    fn on_conversation_created_in_tx(
        &self,
        w: &mut WriteTx<'_>,
        record: &ConversationRecord,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        run_on_conversation_created_in_tx(
            w,
            self.hooks,
            self.task_registry,
            self.settings,
            record,
            now_ms,
            self.next_depth,
        )
    }
}

struct ReadPrefetchPlan {
    existing_admits: Vec<(usize, ConversationId, SubmitDraft)>,
    doc_addrs: Vec<DocumentAddress>,
    signal_tasks: Vec<TaskId>,
    forks: Vec<(ConversationId, EntryId)>,
}

fn build_read_prefetch_plan(ops: &[ValidatedOp]) -> ReadPrefetchPlan {
    let mut plan = ReadPrefetchPlan {
        existing_admits: Vec::new(),
        doc_addrs: Vec::new(),
        signal_tasks: Vec::new(),
        forks: Vec::new(),
    };
    let mut created_roots: Vec<Option<ConversationId>> = Vec::new();
    for (idx, op) in ops.iter().enumerate() {
        match op {
            ValidatedOp::UpsertCustomDoc { address, .. }
            | ValidatedOp::DeleteCustomDoc { address } => {
                plan.doc_addrs.push(address.clone());
            }
            ValidatedOp::DeliverSignal { task_id, .. } => {
                plan.signal_tasks.push(*task_id);
            }
            ValidatedOp::AdmitSubmission {
                conversation: BatchConversationTarget::Existing(cid),
                draft,
            } => {
                plan.existing_admits.push((idx, *cid, (**draft).clone()));
            }
            ValidatedOp::CreateOwnedConversation(_) => {
                created_roots.push(None);
            }
            ValidatedOp::ForkConversation(fork_op) => {
                let root = match fork_op.from {
                    BatchConversationTarget::Existing(cid) => Some(cid),
                    BatchConversationTarget::Created(local_ref) => {
                        created_roots.get(local_ref.index()).copied().flatten()
                    }
                };
                if let Some(root_cid) = root {
                    plan.forks.push((root_cid, fork_op.at));
                }
                created_roots.push(root);
            }
            ValidatedOp::AdmitSubmission {
                conversation: BatchConversationTarget::Created(_),
                ..
            }
            | ValidatedOp::AppendCustomEntry { .. }
            | ValidatedOp::CreateTask(_)
            | ValidatedOp::PatchAgent(_)
            | ValidatedOp::RecordUsage(_)
            | ValidatedOp::RequestAbort(_)
            | ValidatedOp::RequestCompaction(_) => {}
        }
    }
    plan
}

pub(in crate::upstreams::extensions) fn run_on_conversation_created_in_tx(
    w: &mut WriteTx<'_>,
    hooks: &[Arc<dyn ExtensionHooks>],
    task_registry: &TaskRegistry,
    settings: &HarnessSettings,
    record: &ConversationRecord,
    now_ms: u64,
    depth: usize,
) -> Result<(), SessionError> {
    if hooks.is_empty() {
        return Ok(());
    }
    if depth >= MAX_CONV_CREATED_DEPTH {
        return Err(SessionError::InvalidTaskState {
            detail: format!(
                "on_conversation_created recursion depth limit ({MAX_CONV_CREATED_DEPTH}) exceeded"
            ),
        });
    }

    let mut merged = ExtensionCommitBatch::new();
    let mut created_offset = 0usize;
    for hook in hooks {
        let mut batch =
            hook.on_conversation_created(record)
                .map_err(|err| SessionError::InvalidTaskState {
                    detail: format!("on_conversation_created hook failed: {err}"),
                })?;
        if batch.is_empty() {
            continue;
        }
        batch.remap_local_conv_refs(created_offset);
        created_offset = created_offset.saturating_add(batch.created_conversation_count());
        merged.ops.extend(batch.ops);
    }

    if merged.is_empty() {
        return Ok(());
    }

    let validated_ops =
        validate_batch(merged, task_registry).map_err(|err| SessionError::InvalidTaskState {
            detail: err.to_string(),
        })?;
    let next_hook = DepthGuardedCreatedPort {
        hooks,
        task_registry,
        settings,
        next_depth: depth.saturating_add(1),
    };
    let allow_direct_admit_for = record.parent.is_none().then_some(record.id);
    let mut ctx = WriteBatchCtx {
        self_cid: record.id,
        self_tid: None,
        now_ms,
        settings,
        allow_direct_admit_for,
        created_hook: Some(&next_hook),
        created_convs: Vec::new(),
        prepared: BTreeMap::new(),
        receipt: ExtensionCommitReceipt::default(),
    };
    for (idx, op) in validated_ops.into_iter().enumerate() {
        ctx.apply_op(w, idx, op)?;
    }
    Ok(())
}

pub(in crate::upstreams::extensions) async fn execute_commit_batch(
    runtime: &TaskRuntime,
    task_registry: &TaskRegistry,
    hooks: Vec<Arc<dyn ExtensionHooks>>,
    settings: &HarnessSettings,
    batch: ExtensionCommitBatch,
    next_state: Option<ExtensionTaskStep>,
) -> Result<ExtensionCommitReceipt, ExtensionError> {
    let validated_ops = validate_batch(batch, task_registry)?;
    let next_task_state = next_state.map(convert_task_step).transpose()?;
    let plan = build_read_prefetch_plan(&validated_ops);

    let self_cid = runtime.conversation_id();
    let self_tid = runtime.task_id();
    let now_ms = runtime.now_ms();
    let settings_read = settings.clone();
    let settings_write = settings.clone();
    let registry_write = task_registry.clone();

    runtime
        .commit_with_read(
            CommitOptions::default(),
            move |read_tx, _cur| {
                for addr in &plan.doc_addrs {
                    let _prefetched = read_tx.find_doc(addr)?;
                }
                for tid in &plan.signal_tasks {
                    let _prefetched = read_tx.task(*tid)?;
                }
                for &(parent_id, at) in &plan.forks {
                    read_tx.prepare_fork(parent_id, at)?;
                }
                let mut prepared = BTreeMap::new();
                for (idx, cid, draft) in plan.existing_admits {
                    let p = prepare_admit(read_tx, &settings_read, cid, draft)
                        .map_err(map_harness_err_to_session)?;
                    prepared.insert(idx, p);
                }
                Ok(prepared)
            },
            move |w, _cur, prepared| {
                let created_hook = DepthGuardedCreatedPort {
                    hooks: &hooks,
                    task_registry: &registry_write,
                    settings: &settings_write,
                    next_depth: 0,
                };
                let mut ctx = WriteBatchCtx {
                    self_cid,
                    self_tid: Some(self_tid),
                    now_ms,
                    settings: &settings_write,
                    allow_direct_admit_for: None,
                    created_hook: Some(&created_hook),
                    created_convs: Vec::new(),
                    prepared,
                    receipt: ExtensionCommitReceipt::default(),
                };
                for (idx, op) in validated_ops.into_iter().enumerate() {
                    ctx.apply_op(w, idx, op)?;
                }
                Ok((ctx.receipt, next_task_state))
            },
        )
        .await
        .map_err(|err| ExtensionError::execution(err.to_string()))
}
