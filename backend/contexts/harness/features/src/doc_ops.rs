//! Atomic in-transaction document RMW helpers (`pcode-delta` fine-grained key diffs, zero lost
//! updates), visible transcript loading, submission settlement, and usage accounting.

use pcode_delta::{JsonObject, JsonValue};
use pcode_harness_domain::{
    AssistantStopReason, DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_PROVIDER, DOC_USAGE, ENTRY_ASSISTANT,
    ENTRY_USER, GenerationCheckpoint, InboxState, LiveState, ModelMessage, ProviderState,
    TASK_GENERATION, UsageCounters, UsageState, agent_doc_spec, inbox_doc_spec, live_doc_spec,
    provider_doc_spec, submission_settled_signal_spec, usage_doc_spec,
};
use pcode_harness_public::{AgentState, SubmissionNotify};
use pcode_session::{
    ConversationDocPolicy, ConversationId, DocumentAddress, DocumentScope, DocumentScopeKey,
    DocumentSpec, EntryDraft, EntryId, EntryQuery, EntryRecord, LatestForkPolicy,
    RewindableForkPolicy, ScanOrder, Session, SessionError, SubmissionId, SubmissionRecord,
    SubmissionStatus, TaskCreateOptions, TaskId, TaskOwnership, WriteTx, visible_entries,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

/// Builds the canonical conversation-scoped [`DocumentAddress`].
#[must_use]
pub fn conv_doc_addr(conversation_id: ConversationId, kind: &str) -> DocumentAddress {
    DocumentAddress {
        kind: kind.to_owned(),
        scope: DocumentScopeKey::Conversation(conversation_id),
        key: None,
    }
}

static SESSION_UUID_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generates a deterministic-structure UUIDv7-formatted provider session identifier.
fn mint_provider_session_id(now_ms: u64, conversation_id: ConversationId) -> String {
    let seq = SESSION_UUID_SEQ.fetch_add(1, Ordering::Relaxed);
    let ts_hi = (now_ms >> 16) & 0xffff_ffff;
    let ts_lo = now_ms & 0xffff;
    let ver_rand_a = 0x7000 | ((seq ^ conversation_id.get()) & 0x0fff);
    let var_rand_b = 0x8000 | ((conversation_id.get().wrapping_mul(2654435761) ^ seq) & 0x3fff);
    let node = (conversation_id.get() << 24)
        ^ (seq.wrapping_mul(0x9e37_79b9_7f4a_7c15) & 0xffff_ffff_ffff);
    format!(
        "{ts_hi:08x}-{ts_lo:04x}-{ver_rand_a:04x}-{var_rand_b:04x}-{:012x}",
        node & 0xffff_ffff_ffff
    )
}

/// Converts any persisted partial streaming `pcode.live.generation_message` into an `aborted`
/// `pcode.assistant` entry and clears the draft so recovery never duplicates it.
pub(crate) fn convert_partial_stream_in_tx(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    task_id: TaskId,
    live: &mut LiveState,
) -> Result<Option<EntryId>, SessionError> {
    let Some(partial) = live.generation_message.take() else {
        return Ok(None);
    };
    if partial.content.is_empty() {
        return Ok(None);
    }
    let msg = ModelMessage::Assistant {
        stop_reason: AssistantStopReason::Aborted,
        content: partial.content,
        tool_calls: Vec::new(),
    };
    let eid = w.append_entry(
        conversation_id,
        EntryDraft {
            kind: ENTRY_ASSISTANT.to_owned(),
            model: Some(vec![msg.to_json()]),
            data: None,
            head: None,
            edits: Vec::new(),
            by_task_id: Some(task_id),
        },
    )?;
    Ok(Some(eid))
}

/// Creates the 5 built-in documents for a new or forked conversation, seeding a fresh
/// UUIDv7 `pcode.provider.sessionId` for prompt-cache affinity.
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

/// Reads a published typed snapshot outside a transaction (for read-only queries and off-line prep).
pub(crate) async fn read_doc_typed<T: DeserializeOwned + Default>(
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

/// Reads the latest candidate typed document directly inside [`WriteTx`] (immune to lost updates).
pub(crate) fn read_candidate_doc_typed<T: DeserializeOwned + Default>(
    w: &WriteTx<'_>,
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

/// Writes `value` into `spec` using fine-grained top-level key diffs (`pcode-delta` Set/Delete ops).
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

/// Atomically reads the latest candidate `spec` document inside [`WriteTx`], mutates it via `f`,
/// and commits only the changed keys via `pcode-delta`.
pub(crate) fn mutate_doc_in_tx<T, R, F>(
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

/// Loads all candidate submissions referenced by `ids` directly inside [`WriteTx`].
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

/// Loads all visible transcript entries for `conversation_id` across its fork chain.
pub(crate) async fn load_visible_entries(
    session: &Session,
    conversation_id: ConversationId,
    at: Option<EntryId>,
) -> Result<Vec<EntryRecord>, SessionError> {
    let convs = session.scan_all_conversations().await?;
    let conv_map: BTreeMap<_, _> = convs.iter().map(|c| (c.id, c)).collect();
    let mut chain = Vec::new();
    let mut visited = BTreeSet::new();
    let mut cur = conversation_id;
    while visited.insert(cur) {
        chain.push(cur);
        if let Some(c) = conv_map.get(&cur)
            && let Some(ref p) = c.parent
        {
            cur = p.conversation_id;
        } else {
            break;
        }
    }

    let mut all_entries = Vec::new();
    for cid in chain {
        let mut cursor = None;
        loop {
            let page = session
                .scan_entries(
                    &EntryQuery {
                        conversation_id: cid,
                        min_entry_id: None,
                        max_entry_id: None,
                        order: ScanOrder::Ascending,
                    },
                    256,
                    cursor,
                )
                .await?;
            all_entries.extend(page.items);
            match page.next {
                Some(next_cur) => cursor = Some(next_cur),
                None => break,
            }
        }
    }

    let mut vis = visible_entries(conversation_id, &convs, &all_entries);
    if let Some(cutoff) = at {
        vis.retain(|e| e.id <= cutoff);
    }
    Ok(vis)
}

/// Finds the newest active range head marker across visible entries.
#[must_use]
pub(crate) fn active_range_start_from_visible(visible: &[EntryRecord]) -> Option<EntryId> {
    visible.iter().rev().find_map(|e| e.head)
}

pub(crate) fn extract_notify(data: &JsonValue) -> Option<SubmissionNotify> {
    data.get("notify")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// Settles one submission record and atomically delivers `pcode.submission-settled` if `notify` is set.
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

/// Appends a strongly-typed user input entry to `conversation_id`.
pub(crate) fn append_user_input_entry(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    content: &str,
    entry_kind: Option<String>,
    entry_data: Option<JsonValue>,
    by_task_id: Option<TaskId>,
) -> Result<EntryId, SessionError> {
    let msg = ModelMessage::User {
        content: content.to_owned(),
    };
    w.append_entry(
        conversation_id,
        EntryDraft {
            kind: entry_kind.unwrap_or_else(|| ENTRY_USER.to_owned()),
            model: Some(vec![msg.to_json()]),
            data: entry_data,
            head: None,
            edits: Vec::new(),
            by_task_id,
        },
    )
}

/// Spawns a new conversation-owned `pcode.generation` v3 task starting at `GenerationCheckpoint::Prepare`.
pub(crate) fn spawn_generation_task(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
) -> Result<TaskId, SessionError> {
    let cp = GenerationCheckpoint::Prepare {
        attempt: 0,
        compacted: None,
        overflow: None,
        threshold: false,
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

/// Atomically increments `pcode.usage` inside [`WriteTx`] without clobbering concurrent turns.
pub(crate) fn record_model_usage_in_tx(
    w: &mut WriteTx<'_>,
    conversation_id: ConversationId,
    model_key: &str,
    input_tokens: u64,
    output_tokens: u64,
) -> Result<(), SessionError> {
    let key = model_key.to_owned();
    mutate_doc_in_tx::<UsageState, _, _>(w, conversation_id, &usage_doc_spec(), move |usage| {
        let entry = usage.models.entry(key).or_default();
        entry.add_assign(UsageCounters {
            input_tokens,
            output_tokens,
            calls: 1,
        });
        Ok(())
    })
}

/// Reads all 5 built-in documents into a map for [`pcode_harness_public::ConversationView`].
pub(crate) async fn read_builtin_docs_map(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<BTreeMap<String, JsonObject>, SessionError> {
    let mut docs = BTreeMap::new();
    for kind in [DOC_AGENT, DOC_LIVE, DOC_INBOX, DOC_PROVIDER, DOC_USAGE] {
        let addr = conv_doc_addr(conversation_id, kind);
        if let Some(snap) = session.snapshot_doc(&addr).await? {
            docs.insert(kind.to_owned(), (*snap).clone());
        }
    }
    Ok(docs)
}

/// Reads candidate `(LiveState, InboxState)` inside [`WriteTx`].
pub(crate) fn read_candidate_live_and_inbox(
    w: &WriteTx<'_>,
    conversation_id: ConversationId,
) -> Result<(LiveState, InboxState), SessionError> {
    let live: LiveState = read_candidate_doc_typed(w, conversation_id, DOC_LIVE)?;
    let inbox: InboxState = read_candidate_doc_typed(w, conversation_id, DOC_INBOX)?;
    Ok((live, inbox))
}
