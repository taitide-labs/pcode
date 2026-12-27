use pcode_contracts_core::SubmissionNotify;
use pcode_durable_engine::{
    ConversationId, ConversationRecord, EntryId, EntryQuery, ReadTx, ScanOrder, SessionError,
};
use pcode_harness_domain::{
    DOC_AGENT, DOC_INBOX, DOC_LIVE, DOC_PROVIDER, DOC_USAGE, EntryKind, HarnessError, RequestId,
    SubmissionKind,
};
use pcode_harness_public::{HarnessSettings, SubmitDraft, SubmitOutcome};
use serde_json::json;
use std::collections::BTreeSet;

pub(super) fn draft_kind(draft: &SubmitDraft) -> Result<SubmissionKind, HarnessError> {
    match draft {
        SubmitDraft::Input { .. } => Ok(SubmissionKind::Input),
        SubmitDraft::Write { .. } => Ok(SubmissionKind::Write),
        SubmitDraft::Continue { .. } => Ok(SubmissionKind::Continue),
        _ => Err(HarnessError::InvalidEntryKind {
            detail: "unsupported submit draft variant".to_owned(),
        }),
    }
}

pub(super) fn draft_request_id(draft: &SubmitDraft) -> Option<&str> {
    match draft {
        SubmitDraft::Input { request_id, .. }
        | SubmitDraft::Write { request_id, .. }
        | SubmitDraft::Continue { request_id, .. } => request_id.as_deref(),
        _ => None,
    }
}

pub(super) fn submission_data(notify: Option<&SubmissionNotify>) -> serde_json::Value {
    match notify {
        Some(n) => json!({ "notify": n }),
        None => json!({}),
    }
}

pub(super) fn validate_draft(draft: &SubmitDraft) -> Result<(), HarnessError> {
    let _kind = draft_kind(draft)?;
    if let Some(req_id) = draft_request_id(draft) {
        let _validated_req = RequestId::try_new(req_id.to_owned())?;
    }
    match draft {
        SubmitDraft::Input {
            entry_kind: Some(kind),
            ..
        } => {
            let _validated = EntryKind::try_new(kind.clone())?;
            Ok(())
        }
        SubmitDraft::Write { draft, .. } => {
            let _validated = EntryKind::try_new(draft.kind.clone())?;
            Ok(())
        }
        SubmitDraft::Input {
            entry_kind: None, ..
        }
        | SubmitDraft::Continue { .. }
        | _ => Ok(()),
    }
}

fn latest_active_head_in_chain(
    tx: &ReadTx<'_>,
    start: &ConversationRecord,
) -> Result<Option<EntryId>, SessionError> {
    if let Some(head) = tx.latest_active_head(start.id)? {
        return Ok(Some(head));
    }
    let mut visited = BTreeSet::new();
    visited.insert(start.id);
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
        let mut cursor = None;
        loop {
            let page = tx.scan_entries(
                &EntryQuery {
                    conversation_id: parent.conversation_id,
                    min_entry_id: None,
                    max_entry_id: effective_max,
                    order: ScanOrder::Descending,
                },
                128,
                cursor,
            )?;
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
        current_parent = tx
            .conversation(parent.conversation_id)?
            .and_then(|c| c.parent);
    }
    Ok(None)
}

#[derive(Debug, Clone)]
pub(super) enum PreparedAdmissionInner {
    Deduplicated(SubmitOutcome),
    Ready(Box<ReadyAdmission>),
}

#[derive(Debug, Clone)]
pub(super) struct ReadyAdmission {
    pub(super) conversation_id: ConversationId,
    pub(super) settings: HarnessSettings,
    pub(super) active_start: Option<EntryId>,
    pub(super) draft: SubmitDraft,
    pub(super) now_ms: u64,
}

#[derive(Debug, Clone)]
pub struct PreparedAdmission {
    pub(super) inner: PreparedAdmissionInner,
}

impl PreparedAdmission {
    #[must_use]
    pub const fn is_deduplicated(&self) -> bool {
        matches!(self.inner, PreparedAdmissionInner::Deduplicated(_))
    }

    #[must_use]
    pub fn with_now_ms(mut self, now_ms: u64) -> Self {
        if let PreparedAdmissionInner::Ready(ref mut ready) = self.inner {
            ready.now_ms = now_ms;
        }
        self
    }

    pub fn for_new_conversation(
        conversation_id: ConversationId,
        settings: &HarnessSettings,
        draft: SubmitDraft,
        now_ms: u64,
    ) -> Result<Self, HarnessError> {
        validate_draft(&draft)?;
        Ok(Self {
            inner: PreparedAdmissionInner::Ready(Box::new(ReadyAdmission {
                conversation_id,
                settings: settings.clone(),
                active_start: None,
                draft,
                now_ms,
            })),
        })
    }

    pub(super) fn into_deduplicated(self) -> Result<SubmitOutcome, Self> {
        match self.inner {
            PreparedAdmissionInner::Deduplicated(outcome) => Ok(outcome),
            ready @ PreparedAdmissionInner::Ready(_) => Err(Self { inner: ready }),
        }
    }
}

pub fn prepare_admit(
    tx: &ReadTx<'_>,
    settings: &HarnessSettings,
    conversation_id: ConversationId,
    draft: SubmitDraft,
) -> Result<PreparedAdmission, HarnessError> {
    validate_draft(&draft)?;
    let expected_kind = draft_kind(&draft)?;
    let Some(conv) = tx.conversation(conversation_id)? else {
        return Err(HarnessError::Session(SessionError::ConversationNotFound {
            id: conversation_id,
        }));
    };
    if let Some(req_id) = draft_request_id(&draft)
        && let Some(existing) = tx.submission_by_request_id(conversation_id, req_id)?
    {
        if SubmissionKind::parse(&existing.kind) != Some(expected_kind) {
            return Err(HarnessError::RequestIdConflict {
                request_id: req_id.to_owned(),
            });
        }
        return Ok(PreparedAdmission {
            inner: PreparedAdmissionInner::Deduplicated(SubmitOutcome {
                submission_id: existing.id,
                status: existing.status,
                deduplicated: true,
                entry_id: None,
                run_task_id: None,
            }),
        });
    }

    for kind in [DOC_LIVE, DOC_INBOX, DOC_USAGE, DOC_AGENT, DOC_PROVIDER] {
        let addr = crate::shared::doc_ops::conv_doc_addr(conversation_id, kind)?;
        let _prefetched = tx.find_doc(&addr)?;
    }

    let active_start = latest_active_head_in_chain(tx, &conv)?;
    Ok(PreparedAdmission {
        inner: PreparedAdmissionInner::Ready(Box::new(ReadyAdmission {
            conversation_id,
            settings: settings.clone(),
            active_start,
            draft,
            now_ms: 0,
        })),
    })
}
