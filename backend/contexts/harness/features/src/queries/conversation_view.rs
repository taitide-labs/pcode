use pcode_delta::JsonObject;
use pcode_durable_engine::{
    ConversationId, DocumentId, EntryId, EntryQuery, EntryRecord, ReadTx, ScanOrder, Session,
    SessionError,
};
use pcode_harness_domain::{HarnessError, ValidatedWindow};
use pcode_harness_public::{ConversationView, ConversationWindow};
use std::collections::BTreeMap;

use crate::shared::doc_ops::{
    BUILTIN_DOC_KINDS, build_fork_segments, build_fork_segments_session, conv_doc_addr,
};

const SCAN_PAGE_SIZE: usize = 256;

pub(crate) struct LoadedConversationView {
    pub(crate) view: ConversationView,
    pub(crate) doc_incarnations: BTreeMap<String, (DocumentId, u32)>,
}

fn min_optional_id(a: Option<EntryId>, b: Option<EntryId>) -> Option<EntryId> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, y) => x.or(y),
    }
}

fn scan_segment(
    tx: &ReadTx<'_>,
    query: &EntryQuery,
    limit: usize,
    out: &mut Vec<EntryRecord>,
) -> Result<(), SessionError> {
    let mut cursor = None;
    while out.len() < limit {
        let remaining = limit.saturating_sub(out.len());
        let page = tx.scan_entries(query, remaining.min(SCAN_PAGE_SIZE), cursor)?;
        out.extend(page.items);
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(())
}

fn scan_chain_desc(
    tx: &ReadTx<'_>,
    segments: &[(ConversationId, Option<EntryId>)],
    max_entry_id: Option<EntryId>,
    limit: usize,
) -> Result<Vec<EntryRecord>, SessionError> {
    let mut out = Vec::with_capacity(limit.min(SCAN_PAGE_SIZE));
    for &(cid, cap) in segments {
        if out.len() >= limit {
            break;
        }
        let effective_max = min_optional_id(max_entry_id, cap);
        let query = EntryQuery {
            conversation_id: cid,
            min_entry_id: None,
            max_entry_id: effective_max,
            order: ScanOrder::Descending,
        };
        scan_segment(tx, &query, limit, &mut out)?;
    }
    Ok(out)
}

fn scan_chain_asc(
    tx: &ReadTx<'_>,
    segments: &[(ConversationId, Option<EntryId>)],
    min_entry_id: Option<EntryId>,
    limit: usize,
) -> Result<Vec<EntryRecord>, SessionError> {
    let mut out = Vec::with_capacity(limit.min(SCAN_PAGE_SIZE));
    for &(cid, cap) in segments.iter().rev() {
        if out.len() >= limit {
            break;
        }
        if let (Some(min_id), Some(max_id)) = (min_entry_id, cap)
            && min_id > max_id
        {
            continue;
        }
        let query = EntryQuery {
            conversation_id: cid,
            min_entry_id,
            max_entry_id: cap,
            order: ScanOrder::Ascending,
        };
        scan_segment(tx, &query, limit, &mut out)?;
    }
    Ok(out)
}

fn load_window_entries(
    tx: &ReadTx<'_>,
    segments: &[(ConversationId, Option<EntryId>)],
    window: ValidatedWindow,
) -> Result<(Vec<EntryRecord>, Option<EntryId>), SessionError> {
    if let Some(from_id) = window.from_entry() {
        let probe_limit = window.max().saturating_add(1);
        let since = scan_chain_asc(tx, segments, Some(from_id), probe_limit)?;
        if since.len() <= window.max() {
            let before = match from_id.get().checked_sub(1).and_then(EntryId::new) {
                Some(prev_max) => scan_chain_desc(tx, segments, Some(prev_max), 1)?
                    .into_iter()
                    .next()
                    .map(|e| e.id),
                None => None,
            };
            return Ok((since, before));
        }
    }

    let probe_limit = window.min().saturating_add(1);
    let mut newest = scan_chain_desc(tx, segments, None, probe_limit)?;
    let before = if newest.len() > window.min() {
        newest.pop().map(|e| e.id)
    } else {
        None
    };
    newest.reverse();
    Ok((newest, before))
}

pub(crate) fn load_conversation_view_in_read_tx(
    tx: &ReadTx<'_>,
    conversation_id: ConversationId,
    window: ValidatedWindow,
) -> Result<LoadedConversationView, SessionError> {
    let Some(conversation) = tx.conversation(conversation_id)? else {
        return Err(SessionError::ConversationNotFound {
            id: conversation_id,
        });
    };
    let segments = build_fork_segments(tx, &conversation)?;
    let (entries, before) = load_window_entries(tx, &segments, window)?;

    let mut docs: BTreeMap<String, JsonObject> = BTreeMap::new();
    let mut doc_incarnations: BTreeMap<String, (DocumentId, u32)> = BTreeMap::new();
    for kind in BUILTIN_DOC_KINDS {
        let addr = conv_doc_addr(conversation_id, kind)?;
        if let Some(stored) = tx.find_doc(&addr)? {
            doc_incarnations.insert(kind.to_owned(), (stored.record.id, stored.version));
            docs.insert(kind.to_owned(), stored.value);
        }
    }

    Ok(LoadedConversationView {
        view: ConversationView {
            conversation,
            entries,
            before,
            docs,
        },
        doc_incarnations,
    })
}

async fn scan_segment_session(
    session: &Session,
    query: &EntryQuery,
    limit: usize,
    out: &mut Vec<EntryRecord>,
) -> Result<(), SessionError> {
    let mut cursor = None;
    while out.len() < limit {
        let remaining = limit.saturating_sub(out.len());
        let page = session
            .scan_entries(query, remaining.min(SCAN_PAGE_SIZE), cursor)
            .await?;
        out.extend(page.items);
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(())
}

async fn scan_chain_desc_session(
    session: &Session,
    segments: &[(ConversationId, Option<EntryId>)],
    max_entry_id: Option<EntryId>,
    limit: usize,
) -> Result<Vec<EntryRecord>, SessionError> {
    let mut out = Vec::with_capacity(limit.min(SCAN_PAGE_SIZE));
    for &(cid, cap) in segments {
        if out.len() >= limit {
            break;
        }
        let effective_max = min_optional_id(max_entry_id, cap);
        let query = EntryQuery {
            conversation_id: cid,
            min_entry_id: None,
            max_entry_id: effective_max,
            order: ScanOrder::Descending,
        };
        scan_segment_session(session, &query, limit, &mut out).await?;
    }
    Ok(out)
}

async fn scan_chain_asc_session(
    session: &Session,
    segments: &[(ConversationId, Option<EntryId>)],
    min_entry_id: Option<EntryId>,
    limit: usize,
) -> Result<Vec<EntryRecord>, SessionError> {
    let mut out = Vec::with_capacity(limit.min(SCAN_PAGE_SIZE));
    for &(cid, cap) in segments.iter().rev() {
        if out.len() >= limit {
            break;
        }
        if let (Some(min_id), Some(max_id)) = (min_entry_id, cap)
            && min_id > max_id
        {
            continue;
        }
        let query = EntryQuery {
            conversation_id: cid,
            min_entry_id,
            max_entry_id: cap,
            order: ScanOrder::Ascending,
        };
        scan_segment_session(session, &query, limit, &mut out).await?;
    }
    Ok(out)
}

async fn load_window_entries_session(
    session: &Session,
    segments: &[(ConversationId, Option<EntryId>)],
    window: ValidatedWindow,
) -> Result<(Vec<EntryRecord>, Option<EntryId>), SessionError> {
    if let Some(from_id) = window.from_entry() {
        let probe_limit = window.max().saturating_add(1);
        let since = scan_chain_asc_session(session, segments, Some(from_id), probe_limit).await?;
        if since.len() <= window.max() {
            let before = match from_id.get().checked_sub(1).and_then(EntryId::new) {
                Some(prev_max) => scan_chain_desc_session(session, segments, Some(prev_max), 1)
                    .await?
                    .into_iter()
                    .next()
                    .map(|e| e.id),
                None => None,
            };
            return Ok((since, before));
        }
    }

    let probe_limit = window.min().saturating_add(1);
    let mut newest = scan_chain_desc_session(session, segments, None, probe_limit).await?;
    let before = if newest.len() > window.min() {
        newest.pop().map(|e| e.id)
    } else {
        None
    };
    newest.reverse();
    Ok((newest, before))
}

pub async fn conversation_view(
    session: &Session,
    conversation_id: ConversationId,
    window: ConversationWindow,
) -> Result<ConversationView, HarnessError> {
    let validated = ValidatedWindow::try_from(window)?;
    let Some(conversation) = session.get_conversation(conversation_id).await? else {
        return Err(HarnessError::Session(SessionError::ConversationNotFound {
            id: conversation_id,
        }));
    };
    let segments = build_fork_segments_session(session, &conversation).await?;
    let (entries, before) = load_window_entries_session(session, &segments, validated).await?;

    let mut docs: BTreeMap<String, JsonObject> = BTreeMap::new();
    for kind in BUILTIN_DOC_KINDS {
        let addr = conv_doc_addr(conversation_id, kind)?;
        if let Some(snap) = session.snapshot_doc(&addr).await? {
            docs.insert(kind.to_owned(), (*snap).clone());
        }
    }

    Ok(ConversationView {
        conversation,
        entries,
        before,
        docs,
    })
}
