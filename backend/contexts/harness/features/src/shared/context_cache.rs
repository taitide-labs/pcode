use pcode_durable_engine::{
    CommitObservation, ConversationId, EntryId, EntryQuery, EntryRecord, ScanOrder, Session,
    SessionError, StorageWrite, WatchEnd,
};
use pcode_harness_domain::{
    ContextWindowCache, DerivedContext, ModelToolDeclaration, derive_context,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::shared::doc_ops::{
    build_fork_segments_session, latest_active_head_in_chain_session, load_visible_entries,
    load_visible_entries_from,
};

const MAX_RELOAD_RETRIES: usize = 2;
const MAX_CACHED_CONVERSATIONS: usize = 64;

#[derive(Debug, Clone)]
pub struct PrepareContextSnapshot {
    pub derived: Arc<DerivedContext>,
    pub latest_entry_id: Option<EntryId>,
    pub baseline_system_omits: Option<Vec<EntryId>>,
    pub shown_sections: Arc<[(String, String)]>,
    pub active_tools: Arc<[ModelToolDeclaration]>,
}

impl PrepareContextSnapshot {
    fn from_window(window: &ContextWindowCache) -> Self {
        Self {
            derived: window.derived_shared(),
            latest_entry_id: window.latest_entry_id(),
            baseline_system_omits: window.baseline_system_omits().map(<[EntryId]>::to_vec),
            shown_sections: window.shown_sections_shared(),
            active_tools: window.active_tools_shared(),
        }
    }
}

struct CachedConvEntry {
    window: ContextWindowCache,
    last_access: u64,
    stale: bool,
}

struct ContextCacheState {
    commits: Option<CommitObservation>,
    access_seq: u64,
    by_conv: BTreeMap<ConversationId, CachedConvEntry>,
}

impl ContextCacheState {
    fn next_access(&mut self) -> u64 {
        self.access_seq = self.access_seq.saturating_add(1);
        self.access_seq
    }

    fn insert_bounded(&mut self, cid: ConversationId, window: ContextWindowCache) {
        if !self.by_conv.contains_key(&cid) && self.by_conv.len() >= MAX_CACHED_CONVERSATIONS {
            let lru_cid = self
                .by_conv
                .iter()
                .min_by_key(|(_, entry)| entry.last_access)
                .map(|(k, _)| *k);
            if let Some(evict_id) = lru_cid {
                let _removed = self.by_conv.remove(&evict_id);
            }
        }
        let stamp = self.next_access();
        self.by_conv.insert(
            cid,
            CachedConvEntry {
                window,
                last_access: stamp,
                stale: false,
            },
        );
    }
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
    by_conv: &mut BTreeMap<ConversationId, CachedConvEntry>,
    entry: &EntryRecord,
) {
    let cid = entry.conversation_id;
    let Some(cached) = by_conv.get_mut(&cid) else {
        return;
    };
    if cached.stale {
        return;
    }
    let should_evict = entry
        .head
        .is_some_and(|h| cached.window.head_start().is_some_and(|hs| h < hs));
    if should_evict {
        let _removed = by_conv.remove(&cid);
        return;
    }
    cached.window.advance(std::slice::from_ref(entry));
}

fn drain_commits_locked(session: &Session, state: &mut ContextCacheState) {
    let mut end_reason: Option<WatchEnd> = None;
    if let Some(ref mut obs) = state.commits {
        loop {
            match obs.try_next_commit() {
                Some(Ok(publication)) => {
                    for write in &publication.writes {
                        if let StorageWrite::Entry { value } = write {
                            apply_entry_to_window(&mut state.by_conv, value);
                        }
                    }
                }
                Some(Err(end)) => {
                    end_reason = Some(end);
                    break;
                }
                None => break,
            }
        }
    }
    match end_reason {
        Some(WatchEnd::Lagged) => {
            for cached in state.by_conv.values_mut() {
                cached.stale = true;
            }
            state.commits = session.observe_commits().ok();
        }
        Some(WatchEnd::Stopped | WatchEnd::Ended | WatchEnd::Failed { .. }) => {
            state.commits = None;
            state.by_conv.clear();
        }
        None => {}
    }
}

fn drain_temp_obs(
    obs: &mut CommitObservation,
    cid: ConversationId,
    window: &mut ContextWindowCache,
) -> bool {
    let mut needs_reload = false;
    loop {
        match obs.try_next_commit() {
            Some(Ok(publication)) => {
                for write in &publication.writes {
                    if let StorageWrite::Entry { value } = write
                        && value.conversation_id == cid
                    {
                        if value
                            .head
                            .is_some_and(|h| window.head_start().is_some_and(|hs| h < hs))
                        {
                            needs_reload = true;
                        } else {
                            window.advance(std::slice::from_ref(value));
                        }
                    }
                }
            }
            Some(Err(_end)) => {
                needs_reload = true;
                break;
            }
            None => break,
        }
    }
    needs_reload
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
                    access_seq: 0,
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

    fn with_cached_window<R>(
        &self,
        cid: ConversationId,
        f: impl FnOnce(&ContextWindowCache) -> R,
    ) -> Option<R> {
        if self.inner.session.is_read_only() {
            return None;
        }
        let mut guard = self.inner.state.lock().ok()?;
        drain_commits_locked(&self.inner.session, &mut guard);
        guard.commits.as_ref()?;
        let stamp = guard.next_access();
        let entry = guard.by_conv.get_mut(&cid)?;
        if entry.stale {
            return None;
        }
        entry.last_access = stamp;
        Some(f(&entry.window))
    }

    async fn try_revalidate_stale<R>(
        &self,
        cid: ConversationId,
        extract: &impl Fn(&ContextWindowCache) -> R,
    ) -> Result<Option<R>, SessionError> {
        let candidate_bounds = {
            let Ok(guard) = self.inner.state.lock() else {
                return Ok(None);
            };
            guard
                .by_conv
                .get(&cid)
                .filter(|e| e.stale)
                .map(|e| (e.window.head_start(), e.window.tail_id()))
        };
        let Some((cached_head, cached_tail)) = candidate_bounds else {
            return Ok(None);
        };
        let mut temp_obs = self.inner.session.observe_commits()?;
        let fresh_head = latest_active_head_in_chain_session(&self.inner.session, cid).await?;
        let fresh_tail = latest_visible_entry_id(&self.inner.session, cid).await?;
        if fresh_head != cached_head || fresh_tail != cached_tail {
            return Ok(None);
        }
        let Ok(mut guard) = self.inner.state.lock() else {
            return Ok(None);
        };
        drain_commits_locked(&self.inner.session, &mut guard);
        let saw_change = loop {
            match temp_obs.try_next_commit() {
                Some(Ok(publication)) => {
                    if publication.writes.iter().any(|w| {
                        matches!(w, StorageWrite::Entry { value } if value.conversation_id == cid)
                    }) {
                        break true;
                    }
                }
                Some(Err(_)) => break true,
                None => break false,
            }
        };
        if saw_change {
            return Ok(None);
        }
        let stamp = guard.next_access();
        let Some(entry) = guard.by_conv.get_mut(&cid) else {
            return Ok(None);
        };
        if entry.window.head_start() == fresh_head && entry.window.tail_id() == fresh_tail {
            entry.stale = false;
            entry.last_access = stamp;
            return Ok(Some(extract(&entry.window)));
        }
        Ok(None)
    }

    async fn load_or_read_window<R>(
        &self,
        cid: ConversationId,
        extract: impl Fn(&ContextWindowCache) -> R,
    ) -> Result<R, SessionError> {
        if let Some(hit) = self.with_cached_window(cid, &extract) {
            return Ok(hit);
        }
        if let Some(revalidated) = self.try_revalidate_stale(cid, &extract).await? {
            return Ok(revalidated);
        }

        for _ in 0..=MAX_RELOAD_RETRIES {
            let (mut window, mut temp_obs) = self.cold_load_active(cid).await?;
            if self.inner.session.is_read_only() {
                return Ok(extract(&window));
            }

            if let Ok(mut guard) = self.inner.state.lock() {
                drain_commits_locked(&self.inner.session, &mut guard);
                if guard.commits.is_some() {
                    let stamp = guard.next_access();
                    if let Some(existing) = guard.by_conv.get_mut(&cid)
                        && !existing.stale
                    {
                        existing.last_access = stamp;
                        return Ok(extract(&existing.window));
                    }
                    let regressed = temp_obs
                        .as_mut()
                        .is_some_and(|obs| drain_temp_obs(obs, cid, &mut window));
                    if regressed {
                        continue;
                    }
                    let output = extract(&window);
                    if temp_obs.is_some() {
                        guard.insert_bounded(cid, window);
                    }
                    return Ok(output);
                }
                return Ok(extract(&window));
            }
            return Ok(extract(&window));
        }

        let (fallback, _) = self.cold_load_active(cid).await?;
        Ok(extract(&fallback))
    }

    pub async fn active_context_shared(
        &self,
        cid: ConversationId,
    ) -> Result<Arc<DerivedContext>, SessionError> {
        self.load_or_read_window(cid, ContextWindowCache::derived_shared)
            .await
    }

    pub async fn prepare_snapshot(
        &self,
        cid: ConversationId,
    ) -> Result<PrepareContextSnapshot, SessionError> {
        self.load_or_read_window(cid, PrepareContextSnapshot::from_window)
            .await
    }

    pub async fn active_entries(
        &self,
        cid: ConversationId,
    ) -> Result<Vec<EntryRecord>, SessionError> {
        self.load_or_read_window(cid, |window| window.active_entries().to_vec())
            .await
    }

    pub async fn active_context(
        &self,
        cid: ConversationId,
    ) -> Result<(Vec<EntryRecord>, DerivedContext), SessionError> {
        self.load_or_read_window(cid, |window| {
            (window.active_entries().to_vec(), window.derived().clone())
        })
        .await
    }

    pub async fn derived_at_shared(
        &self,
        cid: ConversationId,
        at: Option<EntryId>,
    ) -> Result<Arc<DerivedContext>, SessionError> {
        let Some(cutoff) = at else {
            return self.active_context_shared(cid).await;
        };

        if let Some(Some(shared)) = self.with_cached_window(cid, |window| window.derive_at(cutoff))
        {
            return Ok(shared);
        }

        let visible = load_visible_entries(&self.inner.session, cid, Some(cutoff)).await?;
        Ok(Arc::new(derive_context(&visible)))
    }

    pub async fn derived_at(
        &self,
        cid: ConversationId,
        at: Option<EntryId>,
    ) -> Result<DerivedContext, SessionError> {
        let shared = self.derived_at_shared(cid, at).await?;
        Ok(Arc::unwrap_or_clone(shared))
    }

    pub async fn head_and_tail(
        &self,
        cid: ConversationId,
    ) -> Result<(Option<EntryId>, Option<EntryId>), SessionError> {
        if let Some(pair) =
            self.with_cached_window(cid, |window| (window.head_start(), window.tail_id()))
        {
            return Ok(pair);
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
        if let Some(Some(found)) =
            self.with_cached_window(cid, |window| window.get_entry(entry_id).cloned())
        {
            return Ok(Some(found));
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
