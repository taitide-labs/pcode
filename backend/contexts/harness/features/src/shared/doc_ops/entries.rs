use pcode_contracts_core::{Cursor, EntryPageQuery, Page};
use pcode_durable_engine::{
    ConversationId, ConversationRecord, EntryId, EntryQuery, EntryRecord, ReadTx, ScanOrder,
    Session, SessionError,
};
use std::collections::BTreeSet;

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
