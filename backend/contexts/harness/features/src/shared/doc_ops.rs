use pcode_contracts_core::{Cursor, EntryPageQuery, Page};
use pcode_delta::{JsonObject, JsonValue};
use pcode_durable_engine::{
    ConversationDocPolicy, ConversationId, ConversationRecord, DocumentAddress, DocumentScope,
    DocumentScopeKey, DocumentSpec, EntryDraft, EntryId, EntryQuery, EntryRecord, LatestForkPolicy,
    ReadTx, RewindableForkPolicy, ScanOrder, Session, SessionError, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskCreateOptions, TaskId, TaskOwnership, WriteTx,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_PROVIDER, DOC_USAGE, ENTRY_ASSISTANT, ENTRY_USER,
    GenerationCheckpoint, InboxState, LiveState, ModelMessage, ModelUsage, PrepareTrigger,
    ProviderState, TASK_GENERATION, UsageState, UserContentBlock, agent_doc_spec, inbox_doc_spec,
    live_doc_spec, provider_doc_spec, submission_settled_signal_spec, usage_doc_spec,
};
use pcode_harness_public::{AgentState, SubmissionNotify};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[must_use]
pub fn conv_doc_addr(conversation_id: ConversationId, kind: &str) -> DocumentAddress {
    DocumentAddress {
        kind: kind.to_owned(),
        scope: DocumentScopeKey::Conversation(conversation_id),
        key: None,
    }
}

pub(crate) fn encode_model_message(msg: &ModelMessage) -> Result<JsonValue, SessionError> {
    msg.to_json().map_err(|err| SessionError::InvalidTaskState {
        detail: format!("failed to encode model message: {err}"),
    })
}

fn mint_provider_session_id(now_ms: u64, conversation_id: ConversationId) -> String {
    let cid = conversation_id.get();
    let ts_hi = (now_ms >> 16) & 0xffff_ffff;
    let ts_lo = now_ms & 0xffff;
    let ver = 0x7000 | ((cid >> 48) & 0x0fff);
    let var = 0x8000 | ((cid >> 60) & 0x000f);
    let node = cid & 0xffff_ffff_ffff;
    format!("{ts_hi:08x}-{ts_lo:04x}-{ver:04x}-{var:04x}-{node:012x}")
}

pub(crate) fn model_usage_is_non_empty(usage: ModelUsage) -> bool {
    usage.input_tokens > 0
        || usage.output_tokens > 0
        || usage.cache_read_tokens > 0
        || usage.cache_write_tokens > 0
        || usage.total_tokens > 0
        || usage.cache_write_1h_tokens.unwrap_or(0) > 0
        || usage.reasoning_tokens.unwrap_or(0) > 0
        || !usage.cost.total.is_zero()
}

pub(crate) fn convert_partial_stream_in_tx(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    task_id: TaskId,
    live: &mut LiveState,
    error_message: Option<String>,
) -> Result<Option<EntryId>, SessionError> {
    let Some(partial) = live.generation_message.take() else {
        return Ok(None);
    };
    if partial.is_empty() {
        return Ok(None);
    }
    let assistant = partial.into_aborted_assistant(error_message);
    let usage = assistant.usage;
    let model_key = if assistant.provider.is_empty() {
        assistant.model.clone()
    } else if assistant.model.is_empty() {
        assistant.provider.clone()
    } else {
        format!("{}/{}", assistant.provider, assistant.model)
    };
    if !model_key.is_empty() && model_usage_is_non_empty(usage) {
        record_model_usage_in_tx(w, conversation_id, &model_key, usage)?;
    }
    let msg = ModelMessage::assistant(assistant);
    let encoded = encode_model_message(&msg)?;
    let eid = w.append_entry(
        conversation_id,
        EntryDraft {
            kind: ENTRY_ASSISTANT.to_owned(),
            model: Some(vec![encoded]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: Some(task_id),
        },
    )?;
    Ok(Some(eid))
}

pub(crate) fn create_builtin_docs_for_new_conversation(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    agent: Option<&AgentState>,
    create_agent: bool,
    now_ms: u64,
) -> Result<(), SessionError> {
    let latest_initial = DocumentScope::Conversation {
        conversation_id,
        policy: ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        },
    };
    let _live = w.create_doc(&live_doc_spec(), latest_initial.clone(), None)?;
    let _inbox = w.create_doc(&inbox_doc_spec(), latest_initial.clone(), None)?;

    let mut prov_spec = provider_doc_spec();
    let prov_state = ProviderState {
        session_id: Some(mint_provider_session_id(now_ms, conversation_id)),
    };
    if let Ok(JsonValue::Object(obj)) = serde_json::to_value(&prov_state) {
        prov_spec.initial = obj;
    }
    let _provider = w.create_doc(&prov_spec, latest_initial.clone(), None)?;
    let _usage = w.create_doc(&usage_doc_spec(), latest_initial, None)?;

    if create_agent {
        let mut spec = agent_doc_spec();
        if let Some(a) = agent
            && let Ok(JsonValue::Object(obj)) = serde_json::to_value(a)
        {
            spec.initial = obj;
        }
        let _agent_id = w.create_doc(
            &spec,
            DocumentScope::Conversation {
                conversation_id,
                policy: ConversationDocPolicy::Rewindable {
                    fork: RewindableForkPolicy::AsOf,
                },
            },
            None,
        )?;
    }
    Ok(())
}

pub async fn read_doc_typed<T: DeserializeOwned + Default>(
    session: &Session,
    conversation_id: ConversationId,
    kind: &str,
) -> Result<T, SessionError> {
    let addr = conv_doc_addr(conversation_id, kind);
    let Some(snap) = session.snapshot_doc(&addr).await? else {
        return Ok(T::default());
    };
    serde_json::from_value(JsonValue::Object((*snap).clone())).map_err(|err| {
        SessionError::InvalidTaskState {
            detail: format!("failed to decode `{kind}`: {err}"),
        }
    })
}

pub(crate) fn read_candidate_doc_typed<T: DeserializeOwned + Default>(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    kind: &str,
) -> Result<T, SessionError> {
    let addr = conv_doc_addr(conversation_id, kind);
    let Some(obj) = w.read_candidate_doc(&addr)? else {
        return Ok(T::default());
    };
    serde_json::from_value(JsonValue::Object(obj)).map_err(|err| SessionError::InvalidTaskState {
        detail: format!("failed to decode candidate `{kind}`: {err}"),
    })
}

pub(crate) fn write_doc_diff<T: Serialize>(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    spec: &DocumentSpec,
    value: &T,
) -> Result<(), SessionError> {
    let addr = conv_doc_addr(conversation_id, &spec.kind);
    let Some(doc_id) = w.find_doc_id(&addr)? else {
        return Err(SessionError::DocumentMismatch {
            kind: spec.kind.clone(),
        });
    };
    let encoded = serde_json::to_value(value).map_err(|err| SessionError::InvalidTaskState {
        detail: err.to_string(),
    })?;
    let JsonValue::Object(next_obj) = encoded else {
        return Err(SessionError::DocumentMismatch {
            kind: spec.kind.clone(),
        });
    };
    w.change_doc(doc_id, spec, move |change| {
        *change.state_mut() = JsonValue::Object(next_obj);
        Ok(())
    })
}

pub fn mutate_doc_in_tx<T, R, F>(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    spec: &DocumentSpec,
    f: F,
) -> Result<R, SessionError>
where
    T: DeserializeOwned + Serialize + Default,
    F: FnOnce(&mut T) -> Result<R, SessionError>,
{
    let mut state: T = read_candidate_doc_typed(w, conversation_id, &spec.kind)?;
    let out = f(&mut state)?;
    write_doc_diff(w, conversation_id, spec, &state)?;
    Ok(out)
}

pub(crate) fn load_candidate_submissions(
    w: &WriteTx<'_>,
    ids: impl IntoIterator<Item = SubmissionId>,
) -> Result<BTreeMap<SubmissionId, SubmissionRecord>, SessionError> {
    let mut map = BTreeMap::new();
    for id in ids {
        if !map.contains_key(&id)
            && let Some(sub) = w.read_candidate_submission(id)?
        {
            map.insert(id, sub);
        }
    }
    Ok(map)
}

pub(crate) async fn build_fork_segments_session(
    session: &Session,
    start: &ConversationRecord,
) -> Result<Vec<(ConversationId, Option<EntryId>)>, SessionError> {
    let mut segments = Vec::new();
    let mut visited = BTreeSet::new();
    visited.insert(start.id);
    segments.push((start.id, None));

    let mut current_parent = start.parent.clone();
    let mut bound: Option<EntryId> = None;
    while let Some(parent) = current_parent {
        if !visited.insert(parent.conversation_id) {
            break;
        }
        let effective_max = match bound {
            Some(prev) => Some(prev.min(parent.at)),
            None => Some(parent.at),
        };
        bound = effective_max;
        segments.push((parent.conversation_id, effective_max));
        current_parent = session
            .get_conversation(parent.conversation_id)
            .await?
            .and_then(|c| c.parent);
    }
    Ok(segments)
}

pub(crate) async fn latest_active_head_in_chain_session(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<Option<EntryId>, SessionError> {
    if let Some(head) = session
        .latest_active_head_published(conversation_id)
        .await?
    {
        return Ok(Some(head));
    }
    let Some(conv) = session.get_conversation(conversation_id).await? else {
        return Ok(None);
    };
    if conv.parent.is_none() {
        return Ok(None);
    }
    let segments = build_fork_segments_session(session, &conv).await?;
    for &(seg_cid, cap) in segments.iter().skip(1) {
        let mut cursor = None;
        loop {
            let page = session
                .scan_entries(
                    &EntryQuery {
                        conversation_id: seg_cid,
                        min_entry_id: None,
                        max_entry_id: cap,
                        order: ScanOrder::Descending,
                    },
                    128,
                    cursor,
                )
                .await?;
            for entry in &page.items {
                if let Some(head) = entry.head {
                    return Ok(Some(head));
                }
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
    }
    Ok(None)
}

pub(crate) async fn load_visible_entries_from(
    session: &Session,
    conversation_id: ConversationId,
    min_entry_id: Option<EntryId>,
    max_entry_id: Option<EntryId>,
) -> Result<Vec<EntryRecord>, SessionError> {
    let Some(conv) = session.get_conversation(conversation_id).await? else {
        return Ok(Vec::new());
    };
    let segments = build_fork_segments_session(session, &conv).await?;
    let mut entries = Vec::new();
    for &(cid, cap) in segments.iter().rev() {
        let seg_max = min_optional_entry_id(max_entry_id, cap);
        if let (Some(min_id), Some(max_id)) = (min_entry_id, seg_max)
            && min_id > max_id
        {
            continue;
        }
        let query = EntryQuery {
            conversation_id: cid,
            min_entry_id,
            max_entry_id: seg_max,
            order: ScanOrder::Ascending,
        };
        let mut cursor = None;
        loop {
            let page = session.scan_entries(&query, 256, cursor).await?;
            entries.extend(page.items);
            match page.next {
                Some(next_cur) => cursor = Some(next_cur),
                None => break,
            }
        }
    }
    Ok(entries)
}

pub(crate) async fn load_visible_entries(
    session: &Session,
    conversation_id: ConversationId,
    at: Option<EntryId>,
) -> Result<Vec<EntryRecord>, SessionError> {
    load_visible_entries_from(session, conversation_id, None, at).await
}

#[must_use]
pub(crate) fn merge_active_head(
    current: Option<EntryId>,
    candidate: Option<EntryId>,
) -> Option<EntryId> {
    match (current, candidate) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    }
}

pub(crate) fn build_fork_segments(
    tx: &ReadTx<'_>,
    start: &ConversationRecord,
) -> Result<Vec<(ConversationId, Option<EntryId>)>, SessionError> {
    let mut segments = Vec::new();
    let mut visited = BTreeSet::new();
    visited.insert(start.id);
    segments.push((start.id, None));

    let mut current_parent = start.parent.clone();
    let mut bound: Option<EntryId> = None;
    while let Some(parent) = current_parent {
        if !visited.insert(parent.conversation_id) {
            break;
        }
        let effective_max = match bound {
            Some(prev) => Some(prev.min(parent.at)),
            None => Some(parent.at),
        };
        bound = effective_max;
        segments.push((parent.conversation_id, effective_max));
        current_parent = tx
            .conversation(parent.conversation_id)?
            .and_then(|c| c.parent);
    }
    Ok(segments)
}

fn min_optional_entry_id(a: Option<EntryId>, b: Option<EntryId>) -> Option<EntryId> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, y) => x.or(y),
    }
}

fn max_optional_entry_id(a: Option<EntryId>, b: Option<EntryId>) -> Option<EntryId> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (x, y) => x.or(y),
    }
}

async fn scan_segment_into_session(
    session: &Session,
    query: &EntryQuery,
    target_len: usize,
    out: &mut Vec<EntryRecord>,
) -> Result<(), SessionError> {
    let mut cursor = None;
    while out.len() < target_len {
        let remaining = target_len.saturating_sub(out.len());
        let page = session
            .scan_entries(query, remaining.min(256), cursor)
            .await?;
        out.extend(page.items);
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(())
}

fn compute_page_bounds(query: &EntryPageQuery) -> Option<(Option<EntryId>, Option<EntryId>)> {
    let bounds = match (query.order, query.cursor) {
        (ScanOrder::Ascending, Some(Cursor(raw))) => {
            let next_min = raw.checked_add(1).and_then(EntryId::new)?;
            (
                max_optional_entry_id(query.min_entry_id, Some(next_min)),
                query.max_entry_id,
            )
        }
        (ScanOrder::Descending, Some(Cursor(raw))) => {
            let next_max = raw.checked_sub(1).and_then(EntryId::new)?;
            (
                query.min_entry_id,
                min_optional_entry_id(query.max_entry_id, Some(next_max)),
            )
        }
        (_, None) => (query.min_entry_id, query.max_entry_id),
    };
    if let (Some(min_id), Some(max_id)) = bounds
        && min_id > max_id
    {
        return None;
    }
    Some(bounds)
}

pub async fn scan_visible_entries_page(
    session: &Session,
    conversation_id: ConversationId,
    query: &EntryPageQuery,
) -> Result<Page<EntryRecord>, SessionError> {
    if query.limit == 0 {
        return Ok(Page {
            items: Vec::new(),
            next: None,
        });
    }
    let Some(conversation) = session.get_conversation(conversation_id).await? else {
        return Ok(Page {
            items: Vec::new(),
            next: None,
        });
    };
    let Some((effective_min, effective_max)) = compute_page_bounds(query) else {
        return Ok(Page {
            items: Vec::new(),
            next: None,
        });
    };

    let segments = build_fork_segments_session(session, &conversation).await?;
    let probe_limit = query.limit.saturating_add(1);
    let mut items = Vec::with_capacity(probe_limit.min(256));

    match query.order {
        ScanOrder::Ascending => {
            for &(cid, cap) in segments.iter().rev() {
                if items.len() >= probe_limit {
                    break;
                }
                let seg_max = min_optional_entry_id(effective_max, cap);
                if let (Some(min_id), Some(max_id)) = (effective_min, seg_max)
                    && min_id > max_id
                {
                    continue;
                }
                let seg_query = EntryQuery {
                    conversation_id: cid,
                    min_entry_id: effective_min,
                    max_entry_id: seg_max,
                    order: ScanOrder::Ascending,
                };
                scan_segment_into_session(session, &seg_query, probe_limit, &mut items).await?;
            }
        }
        ScanOrder::Descending => {
            for &(cid, cap) in &segments {
                if items.len() >= probe_limit {
                    break;
                }
                let seg_max = min_optional_entry_id(effective_max, cap);
                if let (Some(min_id), Some(max_id)) = (effective_min, seg_max)
                    && min_id > max_id
                {
                    continue;
                }
                let seg_query = EntryQuery {
                    conversation_id: cid,
                    min_entry_id: effective_min,
                    max_entry_id: seg_max,
                    order: ScanOrder::Descending,
                };
                scan_segment_into_session(session, &seg_query, probe_limit, &mut items).await?;
            }
        }
    }

    let has_more = items.len() > query.limit;
    if has_more {
        items.truncate(query.limit);
    }
    let next = if has_more {
        items.last().map(|entry| Cursor(entry.id.get()))
    } else {
        None
    };
    Ok(Page { items, next })
}

pub(crate) fn extract_notify(data: &JsonValue) -> Option<SubmissionNotify> {
    data.get("notify")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

pub(crate) fn extract_answer_entry_id(data: &JsonValue) -> Option<EntryId> {
    data.get("answerEntryId")
        .and_then(JsonValue::as_u64)
        .and_then(EntryId::new)
}

pub(crate) fn settle_submission(
    w: &mut WriteTx<'_>,
    mut record: SubmissionRecord,
    status: SubmissionStatus,
    answer_entry_id: Option<EntryId>,
    reason: Option<&str>,
    now_ms: u64,
) -> Result<(), SessionError> {
    record.status = status;
    if let Some(obj) = record.data.as_object_mut() {
        if let Some(eid) = answer_entry_id {
            obj.insert("answerEntryId".to_owned(), json!(eid.get()));
        }
        if let Some(r) = reason {
            obj.insert("reason".to_owned(), json!(r));
        }
    }
    let notify = extract_notify(&record.data);
    let settled_payload = json!({
        "submissionId": record.id.get(),
        "conversationId": record.conversation_id.get(),
        "status": record.status,
        "answerEntryId": answer_entry_id.map(EntryId::get),
        "reason": reason,
    });
    w.upsert_submission(record)?;

    if let Some(target) = notify {
        let spec = submission_settled_signal_spec();
        let _ignored =
            w.deliver_signal(target.task_id, &spec, &target.key, settled_payload, now_ms)?;
    }
    Ok(())
}

pub(crate) fn append_user_input_entry(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    content: Vec<UserContentBlock>,
    entry_kind: Option<String>,
    entry_data: Option<JsonValue>,
    by_task_id: Option<TaskId>,
) -> Result<EntryId, SessionError> {
    let msg = ModelMessage::user(content);
    let encoded = encode_model_message(&msg)?;
    w.append_entry(
        conversation_id,
        EntryDraft {
            kind: entry_kind.unwrap_or_else(|| ENTRY_USER.to_owned()),
            model: Some(vec![encoded]),
            data: entry_data,
            head: None,
            edits: Vec::new(),
            by_task_id,
        },
    )
}

pub(crate) fn spawn_generation_task(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
) -> Result<TaskId, SessionError> {
    let cp = GenerationCheckpoint::Prepare {
        attempt: 0,
        trigger: PrepareTrigger::Fresh,
        compacted: None,
    }
    .to_json()?;
    w.create_task(
        TASK_GENERATION,
        3,
        json!({}),
        cp,
        &TaskCreateOptions {
            ownership: TaskOwnership::Conversation,
            conversation_id,
            background: false,
            abandon_on_restart: false,
        },
    )
}

pub(crate) fn record_model_usage_in_tx(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    model_key: &str,
    model_usage: ModelUsage,
) -> Result<(), SessionError> {
    let key = model_key.to_owned();
    mutate_doc_in_tx::<UsageState, _, _>(w, conversation_id, &usage_doc_spec(), move |usage| {
        usage.record_model(&key, model_usage);
        Ok(())
    })
}

pub(crate) fn record_tool_usage_in_tx(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    tool_name: &str,
    tool_usage: ModelUsage,
) -> Result<(), SessionError> {
    let key = tool_name.to_owned();
    mutate_doc_in_tx::<UsageState, _, _>(w, conversation_id, &usage_doc_spec(), move |usage| {
        usage.record_tool(&key, tool_usage);
        Ok(())
    })
}

pub(crate) const BUILTIN_DOC_KINDS: [&str; 5] =
    [DOC_AGENT, DOC_LIVE, DOC_INBOX, DOC_PROVIDER, DOC_USAGE];

#[must_use]
pub(crate) fn is_builtin_doc_kind(kind: &str) -> bool {
    BUILTIN_DOC_KINDS.contains(&kind)
}

pub(crate) fn read_candidate_live_and_inbox(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
) -> Result<(LiveState, InboxState), SessionError> {
    let live: LiveState = read_candidate_doc_typed(w, conversation_id, DOC_LIVE)?;
    let inbox: InboxState = read_candidate_doc_typed(w, conversation_id, DOC_INBOX)?;
    Ok((live, inbox))
}

pub(crate) fn json_object_from_value(value: JsonValue) -> Option<JsonObject> {
    match value {
        JsonValue::Object(map) => Some(map),
        JsonValue::Null
        | JsonValue::Bool(_)
        | JsonValue::Number(_)
        | JsonValue::String(_)
        | JsonValue::Array(_) => None,
    }
}
