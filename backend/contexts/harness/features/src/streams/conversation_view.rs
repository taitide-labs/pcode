use pcode_delta::{JsonValue, apply};
use pcode_durable_engine::{
    CommitObservation, CommitPublication, ConversationId, DocumentContent, DocumentId,
    DocumentScope, DocumentWatch, Session, SessionError, StorageWrite, WatchEnd, WatchFrame,
};
use pcode_harness_domain::{DOC_LIVE, HarnessError, ValidatedWindow};
use pcode_harness_public::{ConversationView, ConversationWindow};
use std::collections::BTreeMap;
use std::pin::Pin;
use std::task::Poll;

use crate::queries::load_conversation_view_in_read_tx;
use crate::shared::doc_ops::{conv_doc_addr, is_builtin_doc_kind, json_object_from_value};

#[derive(Debug)]
pub struct ConversationViewWatch {
    session: Session,
    conversation_id: ConversationId,
    window: ValidatedWindow,
    current: ConversationView,
    doc_ids: BTreeMap<DocumentId, (String, u32)>,
    doc_by_kind: BTreeMap<String, (DocumentId, u32)>,
    commits: CommitObservation,
    live_watch: Option<DocumentWatch>,
}

async fn open_live_watch(
    session: &Session,
    conversation_id: ConversationId,
) -> Result<Option<DocumentWatch>, SessionError> {
    let addr = conv_doc_addr(conversation_id, DOC_LIVE)?;
    session.watch_doc(&addr).await
}

fn sync_live_from_watch(current: &mut ConversationView, live_watch: Option<&DocumentWatch>) {
    if let Some(watch) = live_watch {
        current
            .docs
            .insert(DOC_LIVE.to_owned(), watch.value().clone());
    }
}

fn apply_live_frame_to(current: &mut ConversationView, frame: &WatchFrame) -> bool {
    if frame.retired {
        let _removed = current.docs.remove(DOC_LIVE);
        return true;
    }
    let next = (*frame.value).clone();
    if current.docs.get(DOC_LIVE) == Some(&next) {
        return false;
    }
    current.docs.insert(DOC_LIVE.to_owned(), next);
    true
}

impl ConversationViewWatch {
    #[must_use]
    pub const fn view(&self) -> &ConversationView {
        &self.current
    }

    async fn resync_from_snapshot(&mut self) -> Result<(), WatchEnd> {
        let conversation_id = self.conversation_id;
        let window = self.window;
        let (mut loaded, commits) = self
            .session
            .read_and_observe_commits(move |tx| {
                load_conversation_view_in_read_tx(tx, conversation_id, window)
            })
            .await
            .map_err(|err| {
                if matches!(err, SessionError::SessionClosed) {
                    WatchEnd::Ended
                } else {
                    WatchEnd::Failed {
                        detail: err.to_string(),
                    }
                }
            })?;
        let live_watch = open_live_watch(&self.session, conversation_id)
            .await
            .ok()
            .flatten();
        sync_live_from_watch(&mut loaded.view, live_watch.as_ref());

        let mut doc_ids = BTreeMap::new();
        for (kind, &(doc_id, version)) in &loaded.doc_incarnations {
            doc_ids.insert(doc_id, (kind.clone(), version));
        }
        self.current = loaded.view;
        self.doc_ids = doc_ids;
        self.doc_by_kind = loaded.doc_incarnations;
        self.commits = commits;
        self.live_watch = live_watch;
        Ok(())
    }

    pub async fn resync(&mut self) -> Result<ConversationView, WatchEnd> {
        self.resync_from_snapshot().await?;
        Ok(self.current.clone())
    }

    fn apply_live_frame(&mut self, frame: &WatchFrame) -> bool {
        apply_live_frame_to(&mut self.current, frame)
    }

    fn drain_pending_now(&mut self) -> Result<bool, WatchEnd> {
        let mut changed = false;
        while let Some(res) = self.commits.try_next_commit() {
            let publication = res?;
            if self.apply_publication(&publication) {
                changed = true;
            }
        }
        let mut live_ended = false;
        if let Some(ref mut watch) = self.live_watch {
            while let Some(res) = watch.try_next_frame() {
                match res {
                    Ok(frame) => {
                        if apply_live_frame_to(&mut self.current, &frame) {
                            changed = true;
                        }
                    }
                    Err(WatchEnd::Stopped | WatchEnd::Ended | WatchEnd::Lagged) => {
                        live_ended = true;
                        break;
                    }
                    Err(end) => return Err(end),
                }
            }
        }
        if live_ended {
            self.live_watch = None;
        }
        Ok(changed)
    }

    pub async fn next_view(&mut self) -> Result<ConversationView, WatchEnd> {
        loop {
            match self.drain_pending_now() {
                Ok(true) => return Ok(self.current.clone()),
                Ok(false) => {}
                Err(WatchEnd::Lagged) => {
                    self.resync_from_snapshot().await?;
                    return Ok(self.current.clone());
                }
                Err(end) => return Err(end),
            }

            let event = {
                let commits = &mut self.commits;
                let live_watch = &mut self.live_watch;
                let mut commit_fut = Box::pin(commits.next_commit());
                let mut live_fut = live_watch.as_mut().map(|w| Box::pin(w.next_frame()));

                std::future::poll_fn(|cx| {
                    if let Poll::Ready(res) = Pin::as_mut(&mut commit_fut).poll(cx) {
                        return Poll::Ready(Ok(res));
                    }
                    if let Some(ref mut lf) = live_fut
                        && let Poll::Ready(res) = Pin::as_mut(lf).poll(cx)
                    {
                        return Poll::Ready(Err(res));
                    }
                    Poll::Pending
                })
                .await
            };

            let changed = match event {
                Ok(Ok(publication)) => self.apply_publication(&publication),
                Ok(Err(WatchEnd::Lagged)) => {
                    self.resync_from_snapshot().await?;
                    return Ok(self.current.clone());
                }
                Err(Ok(frame)) => self.apply_live_frame(&frame),
                Err(Err(WatchEnd::Stopped | WatchEnd::Ended | WatchEnd::Lagged)) => {
                    self.live_watch = None;
                    false
                }
                Ok(Err(end)) | Err(Err(end)) => return Err(end),
            };
            if changed {
                return Ok(self.current.clone());
            }
        }
    }

    pub fn try_next_view(&mut self) -> Option<Result<ConversationView, WatchEnd>> {
        match self.drain_pending_now() {
            Ok(true) => Some(Ok(self.current.clone())),
            Ok(false) => None,
            Err(end) => Some(Err(end)),
        }
    }

    pub fn stop(&mut self) {
        self.commits.detach();
        if let Some(ref mut watch) = self.live_watch {
            let _end = watch.stop();
        }
    }

    fn apply_doc_create(&mut self, id: DocumentId, kind: &str, content: &DocumentContent) -> bool {
        if kind == DOC_LIVE && self.live_watch.is_some() {
            return false;
        }
        match content {
            DocumentContent::Base { version, value } => {
                if let Some((old_id, _)) = self.doc_by_kind.insert(kind.to_owned(), (id, *version))
                    && old_id != id
                {
                    let _removed = self.doc_ids.remove(&old_id);
                }
                self.doc_ids.insert(id, (kind.to_owned(), *version));
                self.current.docs.insert(kind.to_owned(), value.clone());
                true
            }
            DocumentContent::Delta { .. } => false,
        }
    }

    fn apply_doc_change(&mut self, id: DocumentId, content: &DocumentContent) -> bool {
        let Some((kind, current_ver)) = self.doc_ids.get(&id).cloned() else {
            return false;
        };
        if kind == DOC_LIVE && self.live_watch.is_some() {
            return false;
        }
        match content {
            DocumentContent::Base { version, value } => {
                self.doc_ids.insert(id, (kind.clone(), *version));
                self.doc_by_kind.insert(kind.clone(), (id, *version));
                self.current.docs.insert(kind, value.clone());
                true
            }
            DocumentContent::Delta { version, ops } => {
                if ops.is_empty() && *version == current_ver {
                    return false;
                }
                let existing = self.current.docs.get(&kind).cloned().unwrap_or_default();
                let Ok(next_val) = apply(Some(JsonValue::Object(existing)), ops) else {
                    return false;
                };
                let Some(next_obj) = json_object_from_value(next_val) else {
                    return false;
                };
                self.doc_ids.insert(id, (kind.clone(), *version));
                self.doc_by_kind.insert(kind.clone(), (id, *version));
                self.current.docs.insert(kind, next_obj);
                true
            }
        }
    }

    fn apply_doc_retire(&mut self, id: DocumentId) -> bool {
        let Some((kind, _)) = self.doc_ids.remove(&id) else {
            return false;
        };
        if kind == DOC_LIVE && self.live_watch.is_some() {
            return false;
        }
        if self
            .doc_by_kind
            .get(&kind)
            .is_some_and(|(cur_id, _)| *cur_id == id)
        {
            let _removed_kind = self.doc_by_kind.remove(&kind);
            let _removed_doc = self.current.docs.remove(&kind);
            return true;
        }
        false
    }

    fn trim_window(&mut self) {
        if self.current.entries.len() > self.window.max() {
            let drop_count = self.current.entries.len().saturating_sub(self.window.min());
            if let Some(last_dropped) = self.current.entries.get(drop_count.saturating_sub(1)) {
                self.current.before = Some(last_dropped.id);
            }
            let _drained = self.current.entries.drain(..drop_count);
        }
    }

    fn apply_publication(&mut self, publication: &CommitPublication) -> bool {
        let mut changed = false;
        let mut appended = false;
        for write in &publication.writes {
            match write {
                StorageWrite::Entry { value } => {
                    if value.conversation_id == self.conversation_id
                        && self
                            .current
                            .entries
                            .last()
                            .is_none_or(|last| value.id > last.id)
                    {
                        self.current.entries.push(value.clone());
                        changed = true;
                        appended = true;
                    }
                }
                StorageWrite::DocumentCreate { record, content } => {
                    if let DocumentScope::Conversation {
                        conversation_id, ..
                    } = record.scope
                        && conversation_id == self.conversation_id
                        && record.key.is_none()
                        && is_builtin_doc_kind(&record.kind)
                        && self.apply_doc_create(record.id, &record.kind, content)
                    {
                        changed = true;
                    }
                }
                StorageWrite::DocumentChange { id, content, .. } => {
                    if self.apply_doc_change(*id, content) {
                        changed = true;
                    }
                }
                StorageWrite::DocumentRetire { id } => {
                    if self.apply_doc_retire(*id) {
                        changed = true;
                    }
                }
                StorageWrite::Conversation { .. }
                | StorageWrite::Task { .. }
                | StorageWrite::Submission { .. }
                | StorageWrite::DocumentCopy { .. } => {}
            }
        }
        if appended {
            self.trim_window();
        }
        changed
    }
}

pub async fn watch_conversation_view(
    session: &Session,
    conversation_id: ConversationId,
    window: ConversationWindow,
) -> Result<ConversationViewWatch, HarnessError> {
    let validated = ValidatedWindow::try_from(window)?;
    let (mut loaded, commits) = session
        .read_and_observe_commits(move |tx| {
            load_conversation_view_in_read_tx(tx, conversation_id, validated)
        })
        .await?;
    let live_watch = open_live_watch(session, conversation_id).await?;
    sync_live_from_watch(&mut loaded.view, live_watch.as_ref());

    let mut doc_ids = BTreeMap::new();
    for (kind, &(doc_id, version)) in &loaded.doc_incarnations {
        doc_ids.insert(doc_id, (kind.clone(), version));
    }

    Ok(ConversationViewWatch {
        session: session.clone(),
        conversation_id,
        window: validated,
        current: loaded.view,
        doc_ids,
        doc_by_kind: loaded.doc_incarnations,
        commits,
        live_watch,
    })
}
