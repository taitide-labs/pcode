mod abort;
mod exec;
mod validate;

use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    ConversationDocPolicy, ConversationId, ConversationOwner, ConversationOwnership,
    DocumentAddress, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec,
    LatestForkPolicy, ROOT_CONVERSATION_ID, RewindableForkPolicy, SessionError, TaskCreateOptions,
    TaskId, TaskOwnership, WriteTx,
};
use pcode_extension::{BatchConversationTarget, DocumentPolicy, ExtensionCommitReceipt};
use pcode_harness_domain::{
    AgentCeiling, DOC_AGENT, DOC_NESTED_CALL, HarnessError, UsageState, agent_doc_spec,
    usage_doc_spec,
};
use pcode_harness_features::commands::{
    ConversationCreatedPort, PreparedAdmission, apply_attenuated_patch, commit_admit,
    create_conversation_in_tx_with_hook, fork_conversation_in_tx_with_hook, spawn_compaction_in_tx,
};
use pcode_harness_features::doc_ops::{
    mutate_doc_in_tx, parent_and_owner_ids, read_candidate_agent_ceiling_in_tx,
    read_candidate_doc_typed,
};
use pcode_harness_public::{AgentState, CompactionReason, HarnessSettings, SubmitDraft};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

use self::abort::abort_conversation_in_tx;
use self::validate::{
    CreateOwnedConvOp, CreateTaskOp, ForkConvOp, PatchAgentOp, RecordUsageOp, ValidatedOp,
};

pub(super) use self::exec::{
    GateSleepSlotTarget, execute_commit_batch, execute_gate_sleep_with_batch,
    run_on_conversation_created_in_tx,
};
pub(super) use self::validate::{convert_submit_draft, convert_task_step};

fn custom_doc_spec_and_scope(
    address: &DocumentAddress,
    initial: JsonObject,
    doc_policy: DocumentPolicy,
) -> (DocumentSpec, DocumentScope) {
    let (scope_kind, scope) = match address.scope() {
        DocumentScopeKey::Session => (DocumentScopeKind::Session, DocumentScope::Session),
        DocumentScopeKey::Conversation(conversation_id) => {
            let policy = match doc_policy {
                DocumentPolicy::Rewindable => ConversationDocPolicy::Rewindable {
                    fork: RewindableForkPolicy::AsOf,
                },
                DocumentPolicy::Latest | _ => ConversationDocPolicy::Latest {
                    fork: LatestForkPolicy::Current,
                },
            };
            (
                DocumentScopeKind::Conversation(policy),
                DocumentScope::Conversation {
                    conversation_id,
                    policy,
                },
            )
        }
        DocumentScopeKey::Task(task_id) => {
            (DocumentScopeKind::Task, DocumentScope::Task { task_id })
        }
    };
    let spec = DocumentSpec {
        kind: address.kind().to_owned(),
        version: 1,
        scope_kind,
        initial,
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    };
    (spec, scope)
}

fn resolve_target_cid(
    target: BatchConversationTarget,
    created_convs: &[ConversationId],
) -> Result<ConversationId, SessionError> {
    match target {
        BatchConversationTarget::Existing(cid) => Ok(cid),
        BatchConversationTarget::Created(local_ref) => {
            let idx = local_ref.index();
            created_convs
                .get(idx)
                .copied()
                .ok_or_else(|| SessionError::InvalidTaskState {
                    detail: format!("LocalConvRef({idx}) out of bounds during write phase"),
                })
        }
    }
}

fn map_harness_err_to_session(err: HarnessError) -> SessionError {
    if let HarnessError::Session(session_err) = err {
        session_err
    } else {
        SessionError::InvalidTaskState {
            detail: err.to_string(),
        }
    }
}

fn keyed_task_doc_spec(task_id: TaskId) -> DocumentSpec {
    let mut initial = JsonObject::new();
    initial.insert("kind".to_owned(), json!("task"));
    initial.insert("taskId".to_owned(), json!(task_id.get()));
    DocumentSpec {
        kind: DOC_NESTED_CALL.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Task,
        initial,
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    }
}

fn keyed_conversation_doc_spec(conversation_id: ConversationId) -> DocumentSpec {
    let mut initial = JsonObject::new();
    initial.insert("kind".to_owned(), json!("conversation"));
    initial.insert("conversationId".to_owned(), json!(conversation_id.get()));
    DocumentSpec {
        kind: DOC_NESTED_CALL.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Task,
        initial,
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 8),
    }
}

struct WriteBatchCtx<'a> {
    self_cid: ConversationId,
    self_tid: Option<TaskId>,
    now_ms: u64,
    settings: &'a HarnessSettings,
    allow_direct_admit_for: Option<ConversationId>,
    created_hook: Option<&'a dyn ConversationCreatedPort>,
    created_convs: Vec<ConversationId>,
    prepared: BTreeMap<usize, PreparedAdmission>,
    patch_parents: BTreeMap<ConversationId, Vec<ConversationId>>,
    receipt: ExtensionCommitReceipt,
}

impl WriteBatchCtx<'_> {
    fn conv_ownership(&self) -> ConversationOwnership {
        match self.self_tid {
            Some(tid) => ConversationOwnership::Task(ConversationOwner {
                conversation_id: self.self_cid,
                task_id: tid,
            }),
            None => ConversationOwnership::Ownerless,
        }
    }

    fn apply_create_task(
        &mut self,
        w: &mut WriteTx<'_>,
        op: CreateTaskOp,
    ) -> Result<(), SessionError> {
        let cid = resolve_target_cid(op.conversation, &self.created_convs)?;
        if let Some(ref k) = op.key {
            let Some(owner_tid) = self.self_tid else {
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "keyed task `{k}` requires a task context and cannot run in on_conversation_created"
                    ),
                });
            };
            let addr = DocumentAddress::try_new(
                DOC_NESTED_CALL,
                DocumentScopeKey::Task(owner_tid),
                Some(k.into()),
            )
            .map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })?;
            if let Some(existing) = w.read_candidate_doc(&addr)? {
                let is_task_kind = existing.get("kind").and_then(JsonValue::as_str) == Some("task");
                if is_task_kind
                    && let Some(existing_tid) = existing
                        .get("taskId")
                        .and_then(JsonValue::as_u64)
                        .and_then(TaskId::new)
                {
                    self.receipt.created_tasks.push(existing_tid);
                    return Ok(());
                }
                return Err(SessionError::InvalidTaskState {
                    detail: format!("keyed task key `{k}` conflicts with existing call doc"),
                });
            }
        }
        let ownership = match self.self_tid {
            Some(tid) if !op.background && cid == self.self_cid => TaskOwnership::Task(tid),
            _ => TaskOwnership::Conversation,
        };
        let tid = w.create_task(
            &op.kind,
            op.version,
            op.input,
            op.initial_checkpoint,
            &TaskCreateOptions {
                ownership,
                conversation_id: cid,
                background: op.background,
                abandon_on_restart: op.abandon_on_restart,
            },
        )?;
        if let Some(k) = op.key
            && let Some(owner_tid) = self.self_tid
        {
            let spec = keyed_task_doc_spec(tid);
            let _doc_id =
                w.create_doc(&spec, DocumentScope::Task { task_id: owner_tid }, Some(k))?;
        }
        self.receipt.created_tasks.push(tid);
        Ok(())
    }

    fn apply_admit(
        &mut self,
        w: &mut WriteTx<'_>,
        idx: usize,
        conversation: BatchConversationTarget,
        draft: SubmitDraft,
    ) -> Result<(), SessionError> {
        let cid = resolve_target_cid(conversation, &self.created_convs)?;
        let prepared = match conversation {
            BatchConversationTarget::Existing(_) => {
                if let Some(p) = self.prepared.remove(&idx) {
                    p.with_now_ms(self.now_ms)
                } else if self.allow_direct_admit_for == Some(cid) {
                    PreparedAdmission::for_new_conversation(cid, self.settings, draft, self.now_ms)
                        .map_err(map_harness_err_to_session)?
                } else {
                    return Err(SessionError::InvalidTaskState {
                        detail: format!("missing prepared admission for op index {idx}"),
                    });
                }
            }
            BatchConversationTarget::Created(_) => {
                PreparedAdmission::for_new_conversation(cid, self.settings, draft, self.now_ms)
                    .map_err(map_harness_err_to_session)?
            }
        };
        let outcome = commit_admit(w, prepared).map_err(map_harness_err_to_session)?;
        self.receipt
            .admitted_submissions
            .push(outcome.submission_id);
        Ok(())
    }

    fn record_created_conv(
        &mut self,
        w: &mut WriteTx<'_>,
        new_cid: ConversationId,
        initial_submit: Option<SubmitDraft>,
    ) -> Result<(), SessionError> {
        self.created_convs.push(new_cid);
        self.receipt.created_conversations.push(new_cid);
        if let Some(submit_draft) = initial_submit {
            let prepared = PreparedAdmission::for_new_conversation(
                new_cid,
                self.settings,
                submit_draft,
                self.now_ms,
            )
            .map_err(map_harness_err_to_session)?;
            let outcome = commit_admit(w, prepared).map_err(map_harness_err_to_session)?;
            self.receipt
                .admitted_submissions
                .push(outcome.submission_id);
        }
        Ok(())
    }

    fn apply_create_owned_conv(
        &mut self,
        w: &mut WriteTx<'_>,
        op: CreateOwnedConvOp,
    ) -> Result<(), SessionError> {
        if let Some(ref k) = op.key {
            let Some(owner_tid) = self.self_tid else {
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "keyed owned conversation `{k}` requires a task context and cannot run in on_conversation_created"
                    ),
                });
            };
            let addr = DocumentAddress::try_new(
                DOC_NESTED_CALL,
                DocumentScopeKey::Task(owner_tid),
                Some(k.into()),
            )
            .map_err(|err| SessionError::InvalidTaskState {
                detail: err.to_string(),
            })?;
            if let Some(existing) = w.read_candidate_doc(&addr)? {
                let is_conv_kind =
                    existing.get("kind").and_then(JsonValue::as_str) == Some("conversation");
                if is_conv_kind
                    && let Some(existing_cid) = existing
                        .get("conversationId")
                        .and_then(JsonValue::as_u64)
                        .and_then(ConversationId::new)
                {
                    self.created_convs.push(existing_cid);
                    self.receipt.created_conversations.push(existing_cid);
                    return Ok(());
                }
                return Err(SessionError::InvalidTaskState {
                    detail: format!(
                        "keyed conversation key `{k}` conflicts with existing call doc"
                    ),
                });
            }
        }
        let new_cid = create_conversation_in_tx_with_hook(
            w,
            self.conv_ownership(),
            op.agent_patch.as_ref(),
            self.now_ms,
            self.created_hook,
        )?;
        if let Some(k) = op.key
            && let Some(owner_tid) = self.self_tid
        {
            let spec = keyed_conversation_doc_spec(new_cid);
            let _doc_id =
                w.create_doc(&spec, DocumentScope::Task { task_id: owner_tid }, Some(k))?;
        }
        self.record_created_conv(w, new_cid, op.initial_submit)
    }

    fn apply_fork_conv(&mut self, w: &mut WriteTx<'_>, op: ForkConvOp) -> Result<(), SessionError> {
        let parent_id = resolve_target_cid(op.from, &self.created_convs)?;
        let new_cid = fork_conversation_in_tx_with_hook(
            w,
            parent_id,
            op.at,
            self.conv_ownership(),
            op.agent_patch.as_ref(),
            self.now_ms,
            self.created_hook,
        )?;
        self.record_created_conv(w, new_cid, op.initial_submit)
    }

    fn apply_patch_agent(
        &mut self,
        w: &mut WriteTx<'_>,
        op: PatchAgentOp,
    ) -> Result<(), SessionError> {
        let cid = resolve_target_cid(op.conversation, &self.created_convs)?;
        let parent_starts = match self.patch_parents.get(&cid) {
            Some(ids) if !ids.is_empty() => ids.clone(),
            Some(_) | None => w
                .collect_candidate_conversations()
                .ok()
                .and_then(|convs| convs.into_iter().find(|c| c.id == cid))
                .map_or_default(|c| parent_and_owner_ids(&c)),
        };
        let mut ceilings = Vec::new();
        if let Some(parent_ceiling) = read_candidate_agent_ceiling_in_tx(w, &parent_starts)? {
            ceilings.push(parent_ceiling);
        }
        if self.self_tid.is_some()
            && cid == self.self_cid
            && (cid != ROOT_CONVERSATION_ID || !parent_starts.is_empty())
        {
            let self_state: AgentState = read_candidate_doc_typed(w, cid, DOC_AGENT)?;
            ceilings.push(AgentCeiling::single(self_state));
        } else if self.self_tid.is_some()
            && self.self_cid != ROOT_CONVERSATION_ID
            && cid != self.self_cid
        {
            if let Some(ancestor_ceiling) = read_candidate_agent_ceiling_in_tx(w, &[self.self_cid])?
            {
                ceilings.push(ancestor_ceiling);
            }
            let self_state: AgentState = read_candidate_doc_typed(w, self.self_cid, DOC_AGENT)?;
            ceilings.push(AgentCeiling::single(self_state));
        }
        let ceiling = AgentCeiling::merge_from(ceilings);
        mutate_doc_in_tx::<AgentState, _, _>(w, cid, &agent_doc_spec(), move |state| {
            apply_attenuated_patch(ceiling.as_ref(), state, &op.patch);
            Ok(())
        })
    }

    fn apply_record_usage(
        &mut self,
        w: &mut WriteTx<'_>,
        op: RecordUsageOp,
    ) -> Result<(), SessionError> {
        let cid = resolve_target_cid(op.conversation, &self.created_convs)?;
        let key = op.source.unwrap_or_else(|| "extension".to_owned());
        mutate_doc_in_tx::<UsageState, _, _>(w, cid, &usage_doc_spec(), move |usage| {
            usage.record_tool(&key, op.usage);
            Ok(())
        })
    }

    fn apply_op(
        &mut self,
        w: &mut WriteTx<'_>,
        idx: usize,
        op: ValidatedOp,
    ) -> Result<(), SessionError> {
        match op {
            ValidatedOp::UpsertCustomDoc {
                address,
                value,
                policy,
            } => {
                let (spec, scope) = custom_doc_spec_and_scope(&address, value.clone(), policy);
                if let Some(doc_id) = w.find_doc_id(&address)? {
                    w.change_doc(doc_id, &spec, move |c| {
                        *c.state_mut() = JsonValue::Object(value);
                        Ok(())
                    })?;
                } else {
                    let _doc_id = w.create_doc(&spec, scope, address.key().map(str::to_owned))?;
                }
            }
            ValidatedOp::DeleteCustomDoc { address } => {
                if let Some(doc_id) = w.find_doc_id(&address)? {
                    w.retire_doc(doc_id)?;
                }
            }
            ValidatedOp::AppendCustomEntry {
                conversation,
                mut draft,
            } => {
                let cid = resolve_target_cid(conversation, &self.created_convs)?;
                if draft.by_task_id.is_none() {
                    draft.by_task_id = self.self_tid;
                }
                let eid = w.append_entry(cid, *draft)?;
                self.receipt.created_entries.push(eid);
            }
            ValidatedOp::CreateTask(task_op) => {
                self.apply_create_task(w, *task_op)?;
            }
            ValidatedOp::DeliverSignal {
                task_id,
                spec,
                key,
                value,
            } => {
                let _delivered = w.deliver_signal(task_id, &spec, &key, value, self.now_ms)?;
            }
            ValidatedOp::AdmitSubmission {
                conversation,
                draft,
            } => {
                self.apply_admit(w, idx, conversation, *draft)?;
            }
            ValidatedOp::CreateOwnedConversation(conv_op) => {
                self.apply_create_owned_conv(w, *conv_op)?;
            }
            ValidatedOp::ForkConversation(fork_op) => {
                self.apply_fork_conv(w, *fork_op)?;
            }
            ValidatedOp::PatchAgent(patch_op) => {
                self.apply_patch_agent(w, *patch_op)?;
            }
            ValidatedOp::RecordUsage(usage_op) => {
                self.apply_record_usage(w, usage_op)?;
            }
            ValidatedOp::RequestAbort(abort_op) => {
                let cid = resolve_target_cid(abort_op.conversation, &self.created_convs)?;
                abort_conversation_in_tx(w, cid, abort_op.scope, self.now_ms)?;
            }
            ValidatedOp::RequestCompaction(comp_op) => {
                let cid = resolve_target_cid(comp_op.conversation, &self.created_convs)?;
                let _tid = spawn_compaction_in_tx(
                    w,
                    cid,
                    TaskOwnership::Conversation,
                    CompactionReason::Manual,
                    None,
                )?;
            }
        }
        Ok(())
    }
}
