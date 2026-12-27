use pcode_durable_engine::{
    CommitOptions, ConversationId, ConversationRecord, DocumentAddress, DocumentScopeKey, EntryId,
    NextTaskState, ReadTx, SessionError, TaskId, TaskRegistry, TaskRuntime, WriteTx,
};
use pcode_extension::{
    BatchConversationTarget, ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionError,
    ExtensionHooks, ExtensionTaskStep,
};
use pcode_harness_domain::{DOC_AGENT, ToolSlotStatus};
use pcode_harness_features::automations::tool_call::update_slot_status_in_tx;
use pcode_harness_features::commands::{ConversationCreatedPort, prepare_admit};
use pcode_harness_features::doc_ops::{
    conv_doc_addr, is_conversation_authorized_for, parent_and_owner_ids,
    prefetch_agent_ceiling_in_read_tx,
};
use pcode_harness_public::{HarnessSettings, SubmitDraft};
use std::collections::{BTreeMap, BTreeSet};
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
    doc_tasks: BTreeSet<TaskId>,
    forks: Vec<(ConversationId, EntryId)>,
    patch_convs: Vec<ConversationId>,
    target_convs: BTreeSet<ConversationId>,
    touches_session_doc: bool,
    needs_self_ceiling: bool,
}

fn push_existing_target(targets: &mut BTreeSet<ConversationId>, target: BatchConversationTarget) {
    if let BatchConversationTarget::Existing(cid) = target {
        targets.insert(cid);
    }
}

fn build_read_prefetch_plan(ops: &[ValidatedOp]) -> ReadPrefetchPlan {
    let mut plan = ReadPrefetchPlan {
        existing_admits: Vec::new(),
        doc_addrs: Vec::new(),
        signal_tasks: Vec::new(),
        doc_tasks: BTreeSet::new(),
        forks: Vec::new(),
        patch_convs: Vec::new(),
        target_convs: BTreeSet::new(),
        touches_session_doc: false,
        needs_self_ceiling: false,
    };
    let mut created_roots: Vec<Option<ConversationId>> = Vec::new();
    for (idx, op) in ops.iter().enumerate() {
        match op {
            ValidatedOp::UpsertCustomDoc { address, .. }
            | ValidatedOp::DeleteCustomDoc { address } => {
                match address.scope() {
                    DocumentScopeKey::Conversation(cid) => {
                        plan.target_convs.insert(cid);
                    }
                    DocumentScopeKey::Task(tid) => {
                        plan.doc_tasks.insert(tid);
                    }
                    DocumentScopeKey::Session => {
                        plan.touches_session_doc = true;
                    }
                }
                plan.doc_addrs.push(address.clone());
            }
            ValidatedOp::DeliverSignal { task_id, .. } => {
                plan.signal_tasks.push(*task_id);
            }
            ValidatedOp::AdmitSubmission {
                conversation: BatchConversationTarget::Existing(cid),
                draft,
            } => {
                plan.target_convs.insert(*cid);
                plan.existing_admits.push((idx, *cid, (**draft).clone()));
            }
            ValidatedOp::CreateOwnedConversation(_) => {
                plan.needs_self_ceiling = true;
                created_roots.push(None);
            }
            ValidatedOp::ForkConversation(fork_op) => {
                plan.needs_self_ceiling = true;
                push_existing_target(&mut plan.target_convs, fork_op.from);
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
            ValidatedOp::PatchAgent(patch_op) => {
                plan.needs_self_ceiling = true;
                if let BatchConversationTarget::Existing(cid) = patch_op.conversation {
                    plan.target_convs.insert(cid);
                    plan.patch_convs.push(cid);
                }
            }
            ValidatedOp::AppendCustomEntry { conversation, .. } => {
                push_existing_target(&mut plan.target_convs, *conversation);
            }
            ValidatedOp::CreateTask(task_op) => {
                push_existing_target(&mut plan.target_convs, task_op.conversation);
            }
            ValidatedOp::RecordUsage(usage_op) => {
                push_existing_target(&mut plan.target_convs, usage_op.conversation);
            }
            ValidatedOp::RequestAbort(abort_op) => {
                push_existing_target(&mut plan.target_convs, abort_op.conversation);
            }
            ValidatedOp::RequestCompaction(comp_op) => {
                push_existing_target(&mut plan.target_convs, comp_op.conversation);
            }
            ValidatedOp::AdmitSubmission {
                conversation: BatchConversationTarget::Created(_),
                ..
            } => {}
        }
    }
    plan
}

fn load_lineage_map(
    read_tx: &ReadTx<'_>,
    starts: impl IntoIterator<Item = ConversationId>,
) -> Result<BTreeMap<ConversationId, ConversationRecord>, SessionError> {
    let mut convs = BTreeMap::new();
    let mut stack: Vec<ConversationId> = starts.into_iter().collect();
    while let Some(cid) = stack.pop() {
        if convs.contains_key(&cid) {
            continue;
        }
        if let Some(rec) = read_tx.conversation(cid)? {
            for next in parent_and_owner_ids(&rec) {
                if !convs.contains_key(&next) {
                    stack.push(next);
                }
            }
            convs.insert(cid, rec);
        }
    }
    Ok(convs)
}

fn is_true_root_record(record: &ConversationRecord) -> bool {
    record.parent.is_none() && record.owner.is_none()
}

fn verify_batch_authorization_in_read_tx(
    read_tx: &ReadTx<'_>,
    self_cid: ConversationId,
    plan: &ReadPrefetchPlan,
) -> Result<(), SessionError> {
    if plan.touches_session_doc {
        let is_root = read_tx
            .conversation(self_cid)?
            .is_some_and(|rec| is_true_root_record(&rec));
        if !is_root {
            return Err(SessionError::InvalidTaskState {
                detail: format!(
                    "unauthorized Session-scoped custom document operation from non-root conversation {}",
                    self_cid.get()
                ),
            });
        }
    }
    let mut target_convs = plan.target_convs.clone();
    for tid in &plan.signal_tasks {
        if let Some(task) = read_tx.task(*tid)? {
            target_convs.insert(task.conversation_id);
        }
    }
    for tid in &plan.doc_tasks {
        let Some(task) = read_tx.task(*tid)? else {
            return Err(SessionError::TaskNotFound { id: *tid });
        };
        target_convs.insert(task.conversation_id);
    }
    let needs_check = target_convs.iter().any(|&cid| cid != self_cid);
    if !needs_check {
        return Ok(());
    }
    let lineage = load_lineage_map(read_tx, target_convs.iter().copied())?;
    for &target_cid in &target_convs {
        if !is_conversation_authorized_for(&lineage, self_cid, target_cid) {
            return Err(SessionError::InvalidTaskState {
                detail: format!(
                    "unauthorized cross-conversation batch operation from conversation {} targeting conversation {}",
                    self_cid.get(),
                    target_cid.get()
                ),
            });
        }
    }
    Ok(())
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
    let plan = build_read_prefetch_plan(&validated_ops);
    if plan.touches_session_doc && !is_true_root_record(record) {
        return Err(SessionError::InvalidTaskState {
            detail: format!(
                "unauthorized Session-scoped custom document operation from non-root conversation {}",
                record.id.get()
            ),
        });
    }
    let mut auth_convs = plan.target_convs.clone();
    for tid in &plan.signal_tasks {
        if let Some(task) = w.candidate_task(*tid)? {
            auth_convs.insert(task.conversation_id);
        }
    }
    for tid in &plan.doc_tasks {
        let Some(task) = w.candidate_task(*tid)? else {
            return Err(SessionError::TaskNotFound { id: *tid });
        };
        auth_convs.insert(task.conversation_id);
    }
    if auth_convs.iter().any(|&cid| cid != record.id) {
        let convs: BTreeMap<ConversationId, ConversationRecord> = w
            .collect_candidate_conversations()?
            .into_iter()
            .map(|c| (c.id, c))
            .collect();
        for &target_cid in &auth_convs {
            if !is_conversation_authorized_for(&convs, record.id, target_cid) {
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "unauthorized cross-conversation batch operation from conversation {} targeting conversation {}",
                        record.id.get(),
                        target_cid.get()
                    ),
                });
            }
        }
    }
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
        patch_parents: BTreeMap::new(),
        receipt: ExtensionCommitReceipt::default(),
    };
    for (idx, op) in validated_ops.into_iter().enumerate() {
        ctx.apply_op(w, idx, op)?;
    }
    Ok(())
}

pub(in crate::upstreams::extensions) struct GateSleepSlotTarget {
    pub(in crate::upstreams::extensions) cid: ConversationId,
    pub(in crate::upstreams::extensions) tid: TaskId,
}

async fn execute_validated_batch_with_slot(
    runtime: &TaskRuntime,
    task_registry: &TaskRegistry,
    hooks: Vec<Arc<dyn ExtensionHooks>>,
    settings: &HarnessSettings,
    validated_ops: Vec<ValidatedOp>,
    next_task_state: Option<NextTaskState>,
    sleep_slot: Option<GateSleepSlotTarget>,
) -> Result<ExtensionCommitReceipt, SessionError> {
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
                verify_batch_authorization_in_read_tx(read_tx, self_cid, &plan)?;
                if plan.needs_self_ceiling {
                    let _prefetched = prefetch_agent_ceiling_in_read_tx(read_tx, &[self_cid])?;
                }
                for addr in &plan.doc_addrs {
                    let _prefetched = read_tx.find_doc(addr)?;
                }
                for &(parent_id, at) in &plan.forks {
                    read_tx.prepare_fork(parent_id, at)?;
                    let _prefetched = prefetch_agent_ceiling_in_read_tx(read_tx, &[parent_id])?;
                }
                let mut patch_parents = BTreeMap::new();
                for cid in plan.patch_convs {
                    let starts = read_tx
                        .conversation(cid)?
                        .map_or_default(|c| parent_and_owner_ids(&c));
                    if !starts.is_empty() {
                        let _prefetched = prefetch_agent_ceiling_in_read_tx(read_tx, &starts)?;
                    }
                    let self_addr = conv_doc_addr(cid, DOC_AGENT)?;
                    let _prefetched = read_tx.find_doc(&self_addr)?;
                    patch_parents.insert(cid, starts);
                }
                let mut prepared = BTreeMap::new();
                for (idx, cid, draft) in plan.existing_admits {
                    let p = prepare_admit(read_tx, &settings_read, cid, draft)
                        .map_err(map_harness_err_to_session)?;
                    prepared.insert(idx, p);
                }
                Ok((prepared, patch_parents))
            },
            move |w, _cur, (prepared, patch_parents)| {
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
                    patch_parents,
                    receipt: ExtensionCommitReceipt::default(),
                };
                for (idx, op) in validated_ops.into_iter().enumerate() {
                    ctx.apply_op(w, idx, op)?;
                }
                if let Some(slot) = sleep_slot {
                    update_slot_status_in_tx(
                        w,
                        slot.cid,
                        slot.tid,
                        ToolSlotStatus::Sleeping,
                        None,
                        true,
                    )?;
                }
                Ok((ctx.receipt, next_task_state))
            },
        )
        .await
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
    execute_validated_batch_with_slot(
        runtime,
        task_registry,
        hooks,
        settings,
        validated_ops,
        next_task_state,
        None,
    )
    .await
    .map_err(|err| ExtensionError::execution(err.to_string()))
}

pub(in crate::upstreams::extensions) async fn execute_gate_sleep_with_batch(
    runtime: &TaskRuntime,
    task_registry: &TaskRegistry,
    hooks: Vec<Arc<dyn ExtensionHooks>>,
    settings: &HarnessSettings,
    batch: ExtensionCommitBatch,
    next_state: NextTaskState,
    slot: GateSleepSlotTarget,
) -> Result<(), SessionError> {
    let validated_ops =
        validate_batch(batch, task_registry).map_err(|err| SessionError::InvalidTaskState {
            detail: err.to_string(),
        })?;
    let _receipt = execute_validated_batch_with_slot(
        runtime,
        task_registry,
        hooks,
        settings,
        validated_ops,
        Some(next_state),
        Some(slot),
    )
    .await?;
    Ok(())
}
