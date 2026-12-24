use pcode_durable_engine::{
    CommitObservation, ConversationId, EntryId, EntryQuery, EntryRecord, ScanOrder, Session,
    SessionError, StorageWrite,
};
use pcode_harness_domain::{ContextWindowCache, DerivedContext, derive_context};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::shared::doc_ops::{
    build_fork_segments_session, latest_active_head_in_chain_session, load_visible_entries,
    load_visible_entries_from,
};

const MAX_RELOAD_RETRIES: usize = 2;

struct ContextCacheState {
    commits: Option<CommitObservation>,
    by_conv: BTreeMap<ConversationId, ContextWindowCache>,
}

struct ContextCacheInner {
    session: Session,
    state: Mutex<ContextCacheState>,
}

#[derive(Clone)]
pub struct ContextCache {
    inner: Arc<ContextCacheInner>,
}

impl std::fmt::Debug for ContextCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.inner.state.lock().map_or(0, |s| s.by_conv.len());
        f.debug_struct("ContextCache")
            .field("cached_conversations", &count)
            .finish_non_exhaustive()
    }
}

fn apply_entry_to_window(
    by_conv: &mut BTreeMap<ConversationId, ContextWindowCache>,
    entry: EntryRecord,
) {
    let cid = entry.conversation_id;
    let should_evict = by_conv.get(&cid).is_some_and(|window| {
        entry
            .head
            .is_some_and(|h| window.head_start().is_some_and(|hs| h < hs))
    });
    if should_evict {
        let _removed = by_conv.remove(&cid);
        return;
    }
    if let Some(window) = by_conv.get_mut(&cid) {
        window.advance(&[entry]);
    }
}

fn drain_commits_locked(state: &mut ContextCacheState) {
    let mut disconnected = false;
    if let Some(ref mut obs) = state.commits {
        loop {
            match obs.try_next_commit() {
                Some(Ok(publication)) => {
                    for write in publication.writes {
                        if let StorageWrite::Entry { value } = write {
                            apply_entry_to_window(&mut state.by_conv, value);
                        }
                    }
                }
                Some(Err(_end)) => {
                    disconnected = true;
                    break;
                }
                None => break,
            }
        }
    }
    if disconnected {
        state.commits = None;
        state.by_conv.clear();
    }
}

fn drain_temp_obs(
    obs: &mut CommitObservation,
    cid: ConversationId,
    window: &mut ContextWindowCache,
) -> bool {
    let mut head_regressed = false;
    while let Some(Ok(publication)) = obs.try_next_commit() {
        for write in publication.writes {
            if let StorageWrite::Entry { value } = write
                && value.conversation_id == cid
            {
                if value
                    .head
                    .is_some_and(|h| window.head_start().is_some_and(|hs| h < hs))
                {
                    head_regressed = true;
                } else {
                    window.advance(&[value]);
                }
            }
        }
    }
    head_regressed
}

impl ContextCache {
    #[must_use]
    pub fn new(session: Session) -> Self {
        let commits = if session.is_read_only() {
            None
        } else {
            session.observe_commits().ok()
        };
        Self {
            inner: Arc::new(ContextCacheInner {
                session,
                state: Mutex::new(ContextCacheState {
                    commits,
                    by_conv: BTreeMap::new(),
                }),
            }),
        }
    }

    async fn cold_load_active(
        &self,
        cid: ConversationId,
    ) -> Result<(ContextWindowCache, Option<CommitObservation>), SessionError> {
        for _ in 0..=MAX_RELOAD_RETRIES {
            let mut temp_obs = if self.inner.session.is_read_only() {
                None
            } else {
                Some(self.inner.session.observe_commits()?)
            };
            let head_start = latest_active_head_in_chain_session(&self.inner.session, cid).await?;
            let entries =
                load_visible_entries_from(&self.inner.session, cid, head_start, None).await?;
            let mut window = ContextWindowCache::from_active_entries(entries);
            let regressed = temp_obs
                .as_mut()
                .is_some_and(|obs| drain_temp_obs(obs, cid, &mut window));
            if !regressed {
                return Ok((window, temp_obs));
            }
        }
        let entries = load_visible_entries(&self.inner.session, cid, None).await?;
        Ok((ContextWindowCache::from_active_entries(entries), None))
    }

    fn try_cached_active(&self, cid: ConversationId) -> Option<(Vec<EntryRecord>, DerivedContext)> {
        if self.inner.session.is_read_only() {
            return None;
        }
        let mut guard = self.inner.state.lock().ok()?;
        drain_commits_locked(&mut guard);
        guard
            .commits
            .as_ref()
            .and_then(|_| guard.by_conv.get(&cid))
            .map(|window| (window.active_entries().to_vec(), window.derived().clone()))
    }

    pub async fn active_context(
        &self,
        cid: ConversationId,
    ) -> Result<(Vec<EntryRecord>, DerivedContext), SessionError> {
        if let Some(hit) = self.try_cached_active(cid) {
            return Ok(hit);
        }

        for _ in 0..=MAX_RELOAD_RETRIES {
            let (mut window, mut temp_obs) = self.cold_load_active(cid).await?;
            if self.inner.session.is_read_only() {
                let active = window.active_entries().to_vec();
                let derived = window.derived().clone();
                return Ok((active, derived));
            }

            if let Ok(mut guard) = self.inner.state.lock() {
                drain_commits_locked(&mut guard);
                if guard.commits.is_some() {
                    if let Some(existing) = guard.by_conv.get(&cid) {
                        return Ok((
                            existing.active_entries().to_vec(),
                            existing.derived().clone(),
                        ));
                    }
                    let regressed = temp_obs
                        .as_mut()
                        .is_some_and(|obs| drain_temp_obs(obs, cid, &mut window));
                    if regressed {
                        continue;
                    }
                    if temp_obs.is_some() {
                        let active = window.active_entries().to_vec();
                        let derived = window.derived().clone();
                        guard.by_conv.insert(cid, window);
                        return Ok((active, derived));
                    }
                    let active = window.active_entries().to_vec();
                    let derived = window.derived().clone();
                    return Ok((active, derived));
                }
                let active = window.active_entries().to_vec();
                let derived = window.derived().clone();
                return Ok((active, derived));
            }
            let active = window.active_entries().to_vec();
            let derived = window.derived().clone();
            return Ok((active, derived));
        }

        let (fallback, _) = self.cold_load_active(cid).await?;
        Ok((
            fallback.active_entries().to_vec(),
            fallback.derived().clone(),
        ))
    }

    pub async fn derived_at(
        &self,
        cid: ConversationId,
        at: Option<EntryId>,
    ) -> Result<DerivedContext, SessionError> {
        let Some(cutoff) = at else {
            let (_active, derived) = self.active_context(cid).await?;
            return Ok(derived);
        };

        if !self.inner.session.is_read_only()
            && let Ok(mut guard) = self.inner.state.lock()
        {
            drain_commits_locked(&mut guard);
            if guard.commits.is_some()
                && let Some(window) = guard.by_conv.get(&cid)
            {
                if window.tail_id() == Some(cutoff) {
                    return Ok(window.derived().clone());
                }
                let head_ok = window.head_start().is_none_or(|hs| hs <= cutoff);
                let no_later_head = !window
                    .active_entries()
                    .iter()
                    .any(|e| e.id > cutoff && e.head.is_some());
                if head_ok && no_later_head {
                    let sliced: Vec<EntryRecord> = window
                        .active_entries()
                        .iter()
                        .filter(|e| e.id <= cutoff)
                        .cloned()
                        .collect();
                    return Ok(derive_context(&sliced));
                }
            }
        }

        let visible = load_visible_entries(&self.inner.session, cid, Some(cutoff)).await?;
        Ok(derive_context(&visible))
    }

    pub async fn head_and_tail(
        &self,
        cid: ConversationId,
    ) -> Result<(Option<EntryId>, Option<EntryId>), SessionError> {
        if !self.inner.session.is_read_only()
            && let Ok(mut guard) = self.inner.state.lock()
        {
            drain_commits_locked(&mut guard);
            if guard.commits.is_some()
                && let Some(window) = guard.by_conv.get(&cid)
            {
                return Ok((window.head_start(), window.tail_id()));
            }
        }

        let head = latest_active_head_in_chain_session(&self.inner.session, cid).await?;
        let tail = latest_visible_entry_id(&self.inner.session, cid).await?;
        Ok((head, tail))
    }

    pub async fn get_entry_cached(
        &self,
        cid: ConversationId,
        entry_id: EntryId,
    ) -> Result<Option<EntryRecord>, SessionError> {
        if !self.inner.session.is_read_only()
            && let Ok(mut guard) = self.inner.state.lock()
        {
            drain_commits_locked(&mut guard);
            if guard.commits.is_some()
                && let Some(window) = guard.by_conv.get(&cid)
                && let Some(found) = window
                    .active_entries()
                    .iter()
                    .rev()
                    .find(|e| e.id == entry_id)
            {
                return Ok(Some(found.clone()));
            }
        }
        self.inner.session.get_entry(entry_id).await
    }
}

pub(crate) async fn latest_visible_entry_id(
    session: &Session,
    cid: ConversationId,
) -> Result<Option<EntryId>, SessionError> {
    let Some(conv) = session.get_conversation(cid).await? else {
        return Ok(None);
    };
    let segments = build_fork_segments_session(session, &conv).await?;
    for &(seg_cid, cap) in &segments {
        let page = session
            .scan_entries(
                &EntryQuery {
                    conversation_id: seg_cid,
                    min_entry_id: None,
                    max_entry_id: cap,
                    order: ScanOrder::Descending,
                },
                1,
                None,
            )
            .await?;
        if let Some(entry) = page.items.first() {
            return Ok(Some(entry.id));
        }
    }
    Ok(None)
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ContextCache>();
};
