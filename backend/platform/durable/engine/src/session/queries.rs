use crate::{
    ConversationId, ConversationQuery, ConversationRecord, Cursor, EntryId, EntryQuery,
    EntryRecord, Page, SessionError, SubmissionId, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};

use super::Session;

impl Session {
    pub async fn get_conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, SessionError> {
        self.inner.shared.check_open()?;
        if !self.inner.shared.options.read_only {
            return Ok(self
                .inner
                .shared
                .published
                .load()
                .conversations
                .get(&id)
                .cloned());
        }
        self.inner
            .shared
            .run_storage(move |s| s.get_conversation(id))
            .await
    }

    pub async fn get_entry(&self, id: EntryId) -> Result<Option<EntryRecord>, SessionError> {
        self.inner.shared.check_open()?;
        self.inner
            .shared
            .run_storage(move |s| s.get_entry(id))
            .await
    }

    pub async fn get_submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        self.inner.shared.check_open()?;
        self.inner
            .shared
            .run_storage(move |s| s.get_submission(id))
            .await
    }

    pub async fn scan_entries(
        &self,
        query: &EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, SessionError> {
        self.inner.shared.check_open()?;
        let q = query.clone();
        self.inner
            .shared
            .run_storage(move |s| s.scan_entries(&q, limit, cursor))
            .await
    }

    pub async fn latest_active_head_published(
        &self,
        conversation_id: ConversationId,
    ) -> Result<Option<EntryId>, SessionError> {
        self.inner.shared.check_open()?;
        if !self.inner.shared.options.read_only {
            return Ok(self
                .inner
                .shared
                .published
                .load()
                .conv_latest_head
                .get(&conversation_id)
                .copied()
                .flatten());
        }
        self.inner
            .shared
            .run_storage(move |s| s.latest_active_head(conversation_id))
            .await
    }

    pub async fn scan_active_tasks(&self) -> Result<Vec<TaskRecord>, SessionError> {
        self.inner.shared.check_open()?;
        if !self.inner.shared.options.read_only {
            return Ok(self
                .inner
                .shared
                .published
                .load()
                .active_tasks
                .values()
                .cloned()
                .collect());
        }
        self.inner
            .shared
            .run_storage(|s| {
                let mut out = Vec::new();
                let mut cursor = None;
                loop {
                    let page = s.scan_tasks(
                        &TaskQuery {
                            exclude_terminal: true,
                            ..TaskQuery::default()
                        },
                        256,
                        cursor,
                    )?;
                    out.extend(page.items);
                    match page.next {
                        Some(next_cur) => cursor = Some(next_cur),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await
    }

    pub async fn scan_all_tasks(&self) -> Result<Vec<TaskRecord>, SessionError> {
        self.inner.shared.check_open()?;
        self.inner
            .shared
            .run_storage(|s| {
                let mut out = Vec::new();
                let mut cursor = None;
                loop {
                    let page = s.scan_tasks(&TaskQuery::default(), 256, cursor)?;
                    out.extend(page.items);
                    match page.next {
                        Some(next_cur) => cursor = Some(next_cur),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await
    }

    pub async fn scan_all_conversations(&self) -> Result<Vec<ConversationRecord>, SessionError> {
        self.inner.shared.check_open()?;
        if !self.inner.shared.options.read_only {
            return Ok(self
                .inner
                .shared
                .published
                .load()
                .conversations
                .values()
                .cloned()
                .collect());
        }
        self.inner
            .shared
            .run_storage(|s| {
                let mut out = Vec::new();
                let mut cursor = None;
                loop {
                    let page = s.scan_conversations(&ConversationQuery::default(), 256, cursor)?;
                    out.extend(page.items);
                    match page.next {
                        Some(next_cur) => cursor = Some(next_cur),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await
    }

    pub(crate) fn get_active_task_published(
        &self,
        id: TaskId,
    ) -> Result<Option<TaskRecord>, SessionError> {
        self.inner.shared.check_open()?;
        Ok(self
            .inner
            .shared
            .published
            .load()
            .active_tasks
            .get(&id)
            .cloned())
    }

    pub async fn get_task_published(&self, id: TaskId) -> Result<Option<TaskRecord>, SessionError> {
        self.inner.shared.check_open()?;
        if !self.inner.shared.options.read_only
            && let Some(task) = self.inner.shared.published.load().active_tasks.get(&id)
        {
            return Ok(Some(task.clone()));
        }
        self.inner.shared.run_storage(move |s| s.get_task(id)).await
    }
}
