use pcode_contracts_core::{AbortScope, ModelUsage};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    ConversationId, DocumentAddress, EntryDraft, EntryId, NextTaskState, SignalKey, SignalSpec,
    TaskId, TaskRegistry,
};
use pcode_extension::{
    BatchConversationTarget, DocumentPolicy, ExtensionCommitBatch, ExtensionError,
    ExtensionSubmitDraft, ExtensionTaskStep, ExtensionWriteOp,
};
use pcode_harness_domain::RESERVED_SYS_PREFIX;
use pcode_harness_public::{AgentPatch, SubmitDraft};
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ConvTargetKey {
    Existing(ConversationId),
    Created(usize),
}

impl From<BatchConversationTarget> for ConvTargetKey {
    fn from(target: BatchConversationTarget) -> Self {
        match target {
            BatchConversationTarget::Existing(cid) => Self::Existing(cid),
            BatchConversationTarget::Created(local_ref) => Self::Created(local_ref.index()),
        }
    }
}

pub(super) struct CreateTaskOp {
    pub(super) key: Option<String>,
    pub(super) conversation: BatchConversationTarget,
    pub(super) kind: String,
    pub(super) version: u32,
    pub(super) input: JsonValue,
    pub(super) initial_checkpoint: JsonValue,
    pub(super) background: bool,
    pub(super) abandon_on_restart: bool,
}

pub(super) struct CreateOwnedConvOp {
    pub(super) key: Option<String>,
    pub(super) agent_patch: Option<AgentPatch>,
    pub(super) initial_submit: Option<SubmitDraft>,
}

pub(super) struct ForkConvOp {
    pub(super) from: BatchConversationTarget,
    pub(super) at: EntryId,
    pub(super) agent_patch: Option<AgentPatch>,
    pub(super) initial_submit: Option<SubmitDraft>,
}

pub(super) struct PatchAgentOp {
    pub(super) conversation: BatchConversationTarget,
    pub(super) patch: AgentPatch,
}

pub(super) struct RecordUsageOp {
    pub(super) conversation: BatchConversationTarget,
    pub(super) usage: ModelUsage,
    pub(super) source: Option<String>,
}

pub(super) struct RequestAbortOp {
    pub(super) conversation: BatchConversationTarget,
    pub(super) scope: AbortScope,
}

pub(super) struct RequestCompactionOp {
    pub(super) conversation: BatchConversationTarget,
}

pub(super) enum ValidatedOp {
    UpsertCustomDoc {
        address: DocumentAddress,
        value: JsonObject,
        policy: DocumentPolicy,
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
    ForkConversation(Box<ForkConvOp>),
    PatchAgent(Box<PatchAgentOp>),
    RecordUsage(RecordUsageOp),
    RequestAbort(RequestAbortOp),
    RequestCompaction(RequestCompactionOp),
}

struct RawCreateTask {
    key: Option<String>,
    conversation: BatchConversationTarget,
    kind: String,
    input: JsonValue,
    background: bool,
    abandon_on_restart: bool,
}

pub(crate) fn convert_submit_draft(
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

pub(crate) fn convert_task_step(step: ExtensionTaskStep) -> Result<NextTaskState, ExtensionError> {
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
    if let BatchConversationTarget::Created(local_ref) = target {
        let idx = local_ref.index();
        if idx >= created_count {
            return Err(ExtensionError::invalid_input(format!(
                "batch references LocalConvRef({idx}) before it is created (only {created_count} created so far)"
            )));
        }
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
    seen: &mut BTreeSet<(ConvTargetKey, String)>,
    target: ConvTargetKey,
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

fn validate_new_conv_submit(
    initial_submit: Option<ExtensionSubmitDraft>,
    created_count: &mut usize,
    seen_req_ids: &mut BTreeSet<(ConvTargetKey, String)>,
) -> Result<Option<SubmitDraft>, ExtensionError> {
    let local_target = ConvTargetKey::Created(*created_count);
    let parsed_submit = initial_submit.map(convert_submit_draft).transpose()?;
    if let Some(ref submit_draft) = parsed_submit {
        check_intra_batch_req_id(seen_req_ids, local_target, submit_draft)?;
    }
    *created_count = created_count.saturating_add(1);
    Ok(parsed_submit)
}

fn validate_upsert_doc(
    address: DocumentAddress,
    value: JsonObject,
    policy: DocumentPolicy,
) -> Result<ValidatedOp, ExtensionError> {
    validate_doc_address(&address)?;
    Ok(ValidatedOp::UpsertCustomDoc {
        address,
        value,
        policy,
    })
}

fn validate_deliver_signal_op(
    task_id: TaskId,
    signal: &SignalKey,
    version: u32,
    value: JsonValue,
) -> Result<ValidatedOp, ExtensionError> {
    let (spec, key) = validate_signal_op(signal, version)?;
    Ok(ValidatedOp::DeliverSignal {
        task_id,
        spec,
        key,
        value,
    })
}

fn validate_patch_agent_op(
    conversation: BatchConversationTarget,
    patch: Box<AgentPatch>,
    created_count: usize,
) -> Result<ValidatedOp, ExtensionError> {
    validate_conv_target(conversation, created_count)?;
    Ok(ValidatedOp::PatchAgent(Box::new(PatchAgentOp {
        conversation,
        patch: *patch,
    })))
}

fn validate_single_op(
    op: ExtensionWriteOp,
    task_registry: &TaskRegistry,
    created_count: &mut usize,
    seen_req_ids: &mut BTreeSet<(ConvTargetKey, String)>,
) -> Result<ValidatedOp, ExtensionError> {
    match op {
        ExtensionWriteOp::UpsertCustomDoc {
            address,
            value,
            policy,
        } => validate_upsert_doc(address, value, policy),
        ExtensionWriteOp::DeleteCustomDoc { address } => {
            validate_doc_address(&address)?;
            Ok(ValidatedOp::DeleteCustomDoc { address })
        }
        ExtensionWriteOp::AppendCustomEntry {
            conversation,
            draft,
        } => validate_append_entry(conversation, draft, *created_count),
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
        } => validate_deliver_signal_op(task_id, &signal, version, value),
        ExtensionWriteOp::AdmitSubmission {
            conversation,
            draft,
        } => validate_admit_op(conversation, draft, *created_count, seen_req_ids),
        ExtensionWriteOp::CreateOwnedConversation {
            key,
            agent_patch,
            initial_submit,
        } => validate_create_owned_conv(
            key,
            agent_patch,
            initial_submit,
            created_count,
            seen_req_ids,
        ),
        ExtensionWriteOp::ForkConversation {
            from,
            at,
            agent_patch,
            initial_submit,
        } => validate_fork_conv(
            from,
            at,
            agent_patch,
            initial_submit,
            created_count,
            seen_req_ids,
        ),
        ExtensionWriteOp::PatchAgent {
            conversation,
            patch,
        } => validate_patch_agent_op(conversation, patch, *created_count),
        ExtensionWriteOp::RecordUsage {
            conversation,
            usage,
            source,
        } => validate_record_usage(conversation, usage, source, *created_count),
        ExtensionWriteOp::RequestAbort {
            conversation,
            scope,
        } => validate_request_abort(conversation, scope, *created_count),
        ExtensionWriteOp::RequestCompaction { conversation } => {
            validate_conv_target(conversation, *created_count)?;
            Ok(ValidatedOp::RequestCompaction(RequestCompactionOp {
                conversation,
            }))
        }
        _ => Err(ExtensionError::unsupported(
            "unsupported ExtensionWriteOp variant",
        )),
    }
}

fn validate_record_usage(
    conversation: BatchConversationTarget,
    usage: ModelUsage,
    source: Option<String>,
    created_count: usize,
) -> Result<ValidatedOp, ExtensionError> {
    validate_conv_target(conversation, created_count)?;
    validate_optional_key("usage source", source.as_deref())?;
    Ok(ValidatedOp::RecordUsage(RecordUsageOp {
        conversation,
        usage,
        source,
    }))
}

fn validate_request_abort(
    conversation: BatchConversationTarget,
    scope: AbortScope,
    created_count: usize,
) -> Result<ValidatedOp, ExtensionError> {
    validate_conv_target(conversation, created_count)?;
    Ok(ValidatedOp::RequestAbort(RequestAbortOp {
        conversation,
        scope,
    }))
}

fn validate_append_entry(
    conversation: BatchConversationTarget,
    draft: EntryDraft,
    created_count: usize,
) -> Result<ValidatedOp, ExtensionError> {
    validate_conv_target(conversation, created_count)?;
    validate_non_sys_name("custom entry kind", &draft.kind)?;
    Ok(ValidatedOp::AppendCustomEntry {
        conversation,
        draft: Box::new(draft),
    })
}

fn validate_create_owned_conv(
    key: Option<String>,
    agent_patch: Option<Box<AgentPatch>>,
    initial_submit: Option<ExtensionSubmitDraft>,
    created_count: &mut usize,
    seen_req_ids: &mut BTreeSet<(ConvTargetKey, String)>,
) -> Result<ValidatedOp, ExtensionError> {
    validate_optional_key("owned conversation", key.as_deref())?;
    let parsed_submit = validate_new_conv_submit(initial_submit, created_count, seen_req_ids)?;
    Ok(ValidatedOp::CreateOwnedConversation(Box::new(
        CreateOwnedConvOp {
            key,
            agent_patch: agent_patch.map(|boxed| *boxed),
            initial_submit: parsed_submit,
        },
    )))
}

fn validate_fork_conv(
    from: BatchConversationTarget,
    at: EntryId,
    agent_patch: Option<Box<AgentPatch>>,
    initial_submit: Option<ExtensionSubmitDraft>,
    created_count: &mut usize,
    seen_req_ids: &mut BTreeSet<(ConvTargetKey, String)>,
) -> Result<ValidatedOp, ExtensionError> {
    validate_conv_target(from, *created_count)?;
    let parsed_submit = validate_new_conv_submit(initial_submit, created_count, seen_req_ids)?;
    Ok(ValidatedOp::ForkConversation(Box::new(ForkConvOp {
        from,
        at,
        agent_patch: agent_patch.map(|boxed| *boxed),
        initial_submit: parsed_submit,
    })))
}

fn validate_doc_address(address: &DocumentAddress) -> Result<(), ExtensionError> {
    validate_non_sys_name("custom document kind", address.kind())?;
    validate_optional_key("custom document", address.key())
}

fn validate_admit_op(
    conversation: BatchConversationTarget,
    draft: ExtensionSubmitDraft,
    created_count: usize,
    seen_req_ids: &mut BTreeSet<(ConvTargetKey, String)>,
) -> Result<ValidatedOp, ExtensionError> {
    validate_conv_target(conversation, created_count)?;
    let submit_draft = convert_submit_draft(draft)?;
    check_intra_batch_req_id(seen_req_ids, conversation.into(), &submit_draft)?;
    Ok(ValidatedOp::AdmitSubmission {
        conversation,
        draft: Box::new(submit_draft),
    })
}

pub(super) fn validate_batch(
    batch: ExtensionCommitBatch,
    task_registry: &TaskRegistry,
) -> Result<Vec<ValidatedOp>, ExtensionError> {
    let mut validated = Vec::with_capacity(batch.ops.len());
    let mut created_count = 0usize;
    let mut seen_req_ids: BTreeSet<(ConvTargetKey, String)> = BTreeSet::new();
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
