use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    CommitOptions, ConversationDocPolicy, ConversationId, ConversationOwner, ConversationOwnership,
    DocumentAddress, DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft,
    LatestForkPolicy, NextTaskState, SessionError, SignalKey, SignalSpec, TaskCreateOptions,
    TaskId, TaskOwnership, TaskRegistry, TaskRuntime, WriteTx,
};
use pcode_extension::{
    BatchConversationTarget, ExtensionCommitBatch, ExtensionCommitReceipt, ExtensionError,
    ExtensionSubmitDraft, ExtensionTaskStep, ExtensionWriteOp, LocalConvRef,
};
use pcode_harness_domain::{DOC_NESTED_CALL, HarnessError, RESERVED_SYS_PREFIX};
use pcode_harness_public::{AgentPatch, HarnessSettings, SubmitDraft};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use pcode_harness_features::commands::{
    PreparedAdmission, commit_admit, create_conversation_in_tx, prepare_admit,
};

pub(super) fn convert_submit_draft(
    draft: ExtensionSubmitDraft,
) -> Result<SubmitDraft, ExtensionError> {
    match draft {
        ExtensionSubmitDraft::Input {
            content,
            request_id,
            when_busy,
            when_idle,
            on_abort,
            entry_kind,
            entry_data,
            notify,
        } => {
            if let Some(ref kind) = entry_kind {
                validate_non_sys_name("entry kind", kind)?;
            }
            Ok(SubmitDraft::Input {
                content,
                request_id,
                when_busy,
                when_idle,
                on_abort,
                entry_kind,
                entry_data,
                notify,
            })
        }
        ExtensionSubmitDraft::Write {
            draft,
            request_id,
            notify,
        } => {
            validate_non_sys_name("entry kind", &draft.kind)?;
            Ok(SubmitDraft::Write {
                draft,
                request_id,
                notify,
            })
        }
        ExtensionSubmitDraft::Continue { request_id, notify } => {
            Ok(SubmitDraft::Continue { request_id, notify })
        }
        _ => Err(ExtensionError::unsupported(
            "unsupported ExtensionSubmitDraft variant",
        )),
    }
}

pub(super) fn convert_task_step(step: ExtensionTaskStep) -> Result<NextTaskState, ExtensionError> {
    match step {
        ExtensionTaskStep::Running { checkpoint } => Ok(NextTaskState::Running { checkpoint }),
        ExtensionTaskStep::Waiting {
            checkpoint,
            on,
            policy,
        } => Ok(NextTaskState::Waiting {
            checkpoint,
            on,
            policy,
        }),
        ExtensionTaskStep::Sleeping {
            checkpoint,
            until,
            signals,
        } => Ok(NextTaskState::Sleeping {
            checkpoint,
            until,
            signals,
        }),
        ExtensionTaskStep::Terminal { outcome } => Ok(NextTaskState::Terminal { outcome }),
        _ => Err(ExtensionError::unsupported(
            "unsupported ExtensionTaskStep variant",
        )),
    }
}

fn validate_non_sys_name(label: &str, name: &str) -> Result<(), ExtensionError> {
    if name.is_empty() || name.contains('\0') {
        return Err(ExtensionError::invalid_input(format!(
            "{label} `{name}` must be non-empty and contain no NUL byte"
        )));
    }
    if name.starts_with(RESERVED_SYS_PREFIX) {
        return Err(ExtensionError::invalid_input(format!(
            "{label} `{name}` cannot use reserved `{RESERVED_SYS_PREFIX}` prefix"
        )));
    }
    Ok(())
}

fn validate_optional_key(label: &str, key: Option<&str>) -> Result<(), ExtensionError> {
    if let Some(k) = key
        && (k.is_empty() || k.contains('\0'))
    {
        return Err(ExtensionError::invalid_input(format!(
            "{label} key must be non-empty and contain no NUL byte"
        )));
    }
    Ok(())
}

fn validate_conv_target(
    target: BatchConversationTarget,
    created_count: usize,
) -> Result<(), ExtensionError> {
    if let BatchConversationTarget::Created(LocalConvRef(idx)) = target
        && idx >= created_count
    {
        return Err(ExtensionError::invalid_input(format!(
            "batch references LocalConvRef({idx}) before it is created (only {created_count} created so far)"
        )));
    }
    Ok(())
}

fn draft_request_id(draft: &SubmitDraft) -> Option<&str> {
    match draft {
        SubmitDraft::Input { request_id, .. }
        | SubmitDraft::Write { request_id, .. }
        | SubmitDraft::Continue { request_id, .. } => request_id.as_deref(),
        _ => None,
    }
}

fn check_intra_batch_req_id(
    seen: &mut BTreeSet<(BatchConversationTarget, String)>,
    target: BatchConversationTarget,
    draft: &SubmitDraft,
) -> Result<(), ExtensionError> {
    if let Some(req_id) = draft_request_id(draft)
        && !seen.insert((target, req_id.to_owned()))
    {
        return Err(ExtensionError::invalid_input(format!(
            "duplicate request_id `{req_id}` on the same conversation within one ExtensionCommitBatch"
        )));
    }
    Ok(())
}

struct CreateTaskOp {
    key: Option<String>,
    conversation: BatchConversationTarget,
    kind: String,
    version: u32,
    input: JsonValue,
    initial_checkpoint: JsonValue,
    background: bool,
    abandon_on_restart: bool,
}

struct CreateOwnedConvOp {
    agent_patch: Option<AgentPatch>,
    initial_submit: Option<SubmitDraft>,
}

enum ValidatedOp {
    UpsertCustomDoc {
        address: DocumentAddress,
        value: JsonObject,
    },
    DeleteCustomDoc {
        address: DocumentAddress,
    },
    AppendCustomEntry {
        conversation: BatchConversationTarget,
        draft: Box<EntryDraft>,
    },
    CreateTask(Box<CreateTaskOp>),
    DeliverSignal {
        task_id: TaskId,
        spec: SignalSpec,
        key: String,
        value: JsonValue,
    },
    AdmitSubmission {
        conversation: BatchConversationTarget,
        draft: Box<SubmitDraft>,
    },
    CreateOwnedConversation(Box<CreateOwnedConvOp>),
}

struct RawCreateTask {
    key: Option<String>,
    conversation: BatchConversationTarget,
    kind: String,
    input: JsonValue,
    background: bool,
    abandon_on_restart: bool,
}

fn validate_create_task_op(
    raw: RawCreateTask,
    created_count: usize,
    task_registry: &TaskRegistry,
) -> Result<ValidatedOp, ExtensionError> {
    validate_conv_target(raw.conversation, created_count)?;
    validate_non_sys_name("task kind", &raw.kind)?;
    validate_optional_key("task", raw.key.as_deref())?;
    let Some((_, handler)) = task_registry.resolve(&raw.kind) else {
        return Err(ExtensionError::unavailable(format!(
            "task handler `{}` is not registered",
            raw.kind
        )));
    };
    let version = handler.version();
    let initial_checkpoint = handler
        .initial_checkpoint(&raw.input)
        .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;
    Ok(ValidatedOp::CreateTask(Box::new(CreateTaskOp {
        key: raw.key,
        conversation: raw.conversation,
        kind: raw.kind,
        version,
        input: raw.input,
        initial_checkpoint,
        background: raw.background,
        abandon_on_restart: raw.abandon_on_restart,
    })))
}

fn validate_single_op(
    op: ExtensionWriteOp,
    task_registry: &TaskRegistry,
    created_count: &mut usize,
    seen_req_ids: &mut BTreeSet<(BatchConversationTarget, String)>,
) -> Result<ValidatedOp, ExtensionError> {
    match op {
        ExtensionWriteOp::UpsertCustomDoc { address, value } => {
            validate_non_sys_name("custom document kind", &address.kind)?;
            validate_optional_key("custom document", address.key.as_deref())?;
            Ok(ValidatedOp::UpsertCustomDoc { address, value })
        }
        ExtensionWriteOp::DeleteCustomDoc { address } => {
            validate_non_sys_name("custom document kind", &address.kind)?;
            validate_optional_key("custom document", address.key.as_deref())?;
            Ok(ValidatedOp::DeleteCustomDoc { address })
        }
        ExtensionWriteOp::AppendCustomEntry {
            conversation,
            draft,
        } => {
            validate_conv_target(conversation, *created_count)?;
            validate_non_sys_name("custom entry kind", &draft.kind)?;
            Ok(ValidatedOp::AppendCustomEntry {
                conversation,
                draft: Box::new(draft),
            })
        }
        ExtensionWriteOp::CreateTask {
            key,
            conversation,
            kind,
            input,
            background,
            abandon_on_restart,
        } => validate_create_task_op(
            RawCreateTask {
                key,
                conversation,
                kind,
                input,
                background,
                abandon_on_restart,
            },
            *created_count,
            task_registry,
        ),
        ExtensionWriteOp::DeliverSignal {
            task_id,
            signal,
            version,
            value,
        } => {
            let (spec, key) = validate_signal_op(&signal, version)?;
            Ok(ValidatedOp::DeliverSignal {
                task_id,
                spec,
                key,
                value,
            })
        }
        ExtensionWriteOp::AdmitSubmission {
            conversation,
            draft,
        } => {
            validate_conv_target(conversation, *created_count)?;
            let submit_draft = convert_submit_draft(draft)?;
            check_intra_batch_req_id(seen_req_ids, conversation, &submit_draft)?;
            Ok(ValidatedOp::AdmitSubmission {
                conversation,
                draft: Box::new(submit_draft),
            })
        }
        ExtensionWriteOp::CreateOwnedConversation {
            agent_patch,
            initial_submit,
        } => {
            let parsed_patch = agent_patch
                .map(|obj| serde_json::from_value::<AgentPatch>(JsonValue::Object(obj)))
                .transpose()
                .map_err(|err| {
                    ExtensionError::invalid_input(format!("invalid agent patch: {err}"))
                })?;
            let local_target = BatchConversationTarget::Created(LocalConvRef(*created_count));
            let parsed_submit = initial_submit.map(convert_submit_draft).transpose()?;
            if let Some(ref submit_draft) = parsed_submit {
                check_intra_batch_req_id(seen_req_ids, local_target, submit_draft)?;
            }
            *created_count = created_count.saturating_add(1);
            Ok(ValidatedOp::CreateOwnedConversation(Box::new(
                CreateOwnedConvOp {
                    agent_patch: parsed_patch,
                    initial_submit: parsed_submit,
                },
            )))
        }
        _ => Err(ExtensionError::unsupported(
            "unsupported ExtensionWriteOp variant",
        )),
    }
}

fn validate_batch(
    batch: ExtensionCommitBatch,
    task_registry: &TaskRegistry,
) -> Result<Vec<ValidatedOp>, ExtensionError> {
    let mut validated = Vec::with_capacity(batch.ops.len());
    let mut created_count = 0usize;
    let mut seen_req_ids: BTreeSet<(BatchConversationTarget, String)> = BTreeSet::new();
    for op in batch.ops {
        validated.push(validate_single_op(
            op,
            task_registry,
            &mut created_count,
            &mut seen_req_ids,
        )?);
    }
    Ok(validated)
}

fn validate_signal_op(
    signal: &SignalKey,
    version: u32,
) -> Result<(SignalSpec, String), ExtensionError> {
    validate_non_sys_name("signal name", signal.signal())?;
    validate_optional_key("signal", Some(signal.key()))?;
    let spec = SignalSpec::new(signal.signal(), version, Arc::new(|_| true), None)
        .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;
    Ok((spec, signal.key().to_owned()))
}

fn custom_doc_spec_and_scope(
    address: &DocumentAddress,
    initial: JsonObject,
) -> (DocumentSpec, DocumentScope) {
    let (scope_kind, scope) = match address.scope {
        DocumentScopeKey::Session => (DocumentScopeKind::Session, DocumentScope::Session),
        DocumentScopeKey::Conversation(conversation_id) => {
            let policy = ConversationDocPolicy::Latest {
                fork: LatestForkPolicy::Current,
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
        kind: address.kind.clone(),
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
        BatchConversationTarget::Created(LocalConvRef(idx)) => created_convs
            .get(idx)
            .copied()
            .ok_or_else(|| SessionError::InvalidTaskState {
                detail: format!("LocalConvRef({idx}) out of bounds during write phase"),
            }),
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

struct WriteBatchCtx<'a> {
    self_cid: ConversationId,
    self_tid: TaskId,
    now_ms: u64,
    settings: &'a HarnessSettings,
    created_convs: Vec<ConversationId>,
    prepared: BTreeMap<usize, PreparedAdmission>,
    receipt: ExtensionCommitReceipt,
}

impl WriteBatchCtx<'_> {
    fn apply_create_task(
        &mut self,
        w: &mut WriteTx<'_>,
        op: CreateTaskOp,
    ) -> Result<(), SessionError> {
        let cid = resolve_target_cid(op.conversation, &self.created_convs)?;
        if let Some(ref k) = op.key {
            let addr = DocumentAddress {
                kind: DOC_NESTED_CALL.to_owned(),
                scope: DocumentScopeKey::Task(self.self_tid),
                key: Some(k.clone()),
            };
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
        let ownership = if op.background || cid != self.self_cid {
            TaskOwnership::Conversation
        } else {
            TaskOwnership::Task(self.self_tid)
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
        if let Some(k) = op.key {
            let spec = keyed_task_doc_spec(tid);
            let _doc_id = w.create_doc(
                &spec,
                DocumentScope::Task {
                    task_id: self.self_tid,
                },
                Some(k),
            )?;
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
            BatchConversationTarget::Existing(_) => self
                .prepared
                .remove(&idx)
                .ok_or_else(|| SessionError::InvalidTaskState {
                    detail: format!("missing prepared admission for op index {idx}"),
                })?
                .with_now_ms(self.now_ms),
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

    fn apply_create_owned_conv(
        &mut self,
        w: &mut WriteTx<'_>,
        op: CreateOwnedConvOp,
    ) -> Result<(), SessionError> {
        let owner = ConversationOwner {
            conversation_id: self.self_cid,
            task_id: self.self_tid,
        };
        let new_cid = create_conversation_in_tx(
            w,
            ConversationOwnership::Task(owner),
            op.agent_patch.as_ref(),
            self.now_ms,
        )?;
        self.created_convs.push(new_cid);
        self.receipt.created_conversations.push(new_cid);
        if let Some(submit_draft) = op.initial_submit {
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

    fn apply_op(
        &mut self,
        w: &mut WriteTx<'_>,
        idx: usize,
        op: ValidatedOp,
    ) -> Result<(), SessionError> {
        match op {
            ValidatedOp::UpsertCustomDoc { address, value } => {
                let (spec, scope) = custom_doc_spec_and_scope(&address, value.clone());
                if let Some(doc_id) = w.find_doc_id(&address)? {
                    w.change_doc(doc_id, &spec, move |c| {
                        *c.state_mut() = JsonValue::Object(value);
                        Ok(())
                    })?;
                } else {
                    let _doc_id = w.create_doc(&spec, scope, address.key)?;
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
                    draft.by_task_id = Some(self.self_tid);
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
        }
        Ok(())
    }
}

struct ReadPrefetchPlan {
    existing_admits: Vec<(usize, ConversationId, SubmitDraft)>,
    doc_addrs: Vec<DocumentAddress>,
    signal_tasks: Vec<TaskId>,
}

fn build_read_prefetch_plan(ops: &[ValidatedOp]) -> ReadPrefetchPlan {
    let mut plan = ReadPrefetchPlan {
        existing_admits: Vec::new(),
        doc_addrs: Vec::new(),
        signal_tasks: Vec::new(),
    };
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
            ValidatedOp::AdmitSubmission {
                conversation: BatchConversationTarget::Created(_),
                ..
            }
            | ValidatedOp::AppendCustomEntry { .. }
            | ValidatedOp::CreateTask(_)
            | ValidatedOp::CreateOwnedConversation(_) => {}
        }
    }
    plan
}

pub(super) async fn execute_commit_batch(
    runtime: &TaskRuntime,
    task_registry: &TaskRegistry,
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

    runtime
        .commit_with_read(
            CommitOptions::default(),
            async move |read_tx, _cur| {
                for addr in &plan.doc_addrs {
                    let _prefetched = read_tx.find_doc(addr).await?;
                }
                for tid in &plan.signal_tasks {
                    let _prefetched = read_tx.task(*tid).await?;
                }
                let mut prepared = BTreeMap::new();
                for (idx, cid, draft) in plan.existing_admits {
                    let p = prepare_admit(read_tx, &settings_read, cid, draft)
                        .await
                        .map_err(map_harness_err_to_session)?;
                    prepared.insert(idx, p);
                }
                Ok(prepared)
            },
            move |w, _cur, prepared| {
                let mut ctx = WriteBatchCtx {
                    self_cid,
                    self_tid,
                    now_ms,
                    settings: &settings_write,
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
