mod doc;
mod fork;
mod read;
mod write;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ConversationId, ConversationRecord, DocumentAddress, DocumentId, EntryId, EntryRecord, Seq,
    Storage, StorageCounters, StoredDocument, SubmissionId, SubmissionRecord, TaskId, TaskRecord,
};

use super::state::{HotDoc, StagedAction, WorkingSet};

pub use self::doc::DocChange;

#[derive(Default)]
pub(super) struct PrefetchedReads {
    pub(super) conversations: BTreeMap<ConversationId, ConversationRecord>,
    pub(super) conv_heads: BTreeMap<ConversationId, Option<EntryId>>,
    pub(super) tasks: BTreeMap<TaskId, TaskRecord>,
    pub(super) submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    pub(super) docs_by_id: BTreeMap<DocumentId, HotDoc>,
    pub(super) docs_by_addr: BTreeMap<DocumentAddress, Option<DocumentId>>,
    pub(super) entries: BTreeMap<EntryId, (ConversationId, Option<Seq>)>,
    pub(super) fork_as_of_docs: BTreeMap<(ConversationId, Seq), Vec<StoredDocument>>,
    pub(super) fork_current_docs: BTreeMap<ConversationId, Vec<StoredDocument>>,
    pub(super) touched_deferred_ids: BTreeSet<DocumentId>,
    pub(super) touched_deferred_addrs: BTreeSet<DocumentAddress>,
}

pub struct CommitDecision<R> {
    pub(super) output: R,
    pub(super) actions: Vec<StagedAction>,
    pub(super) touched_deferred_ids: BTreeSet<DocumentId>,
    pub(super) touched_deferred_addrs: BTreeSet<DocumentAddress>,
    pub(super) next_counters: StorageCounters,
    pub(super) prefetched_conversations: BTreeMap<ConversationId, ConversationRecord>,
    pub(super) prefetched_conv_heads: BTreeMap<ConversationId, Option<EntryId>>,
    pub(super) prefetched_docs: BTreeMap<DocumentId, HotDoc>,
    pub(super) prefetched_entries: BTreeMap<EntryId, (ConversationId, Option<Seq>)>,
    pub(super) extra_failed_terminal_wait_targets: BTreeSet<TaskId>,
}

impl<R: std::fmt::Debug> std::fmt::Debug for CommitDecision<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitDecision")
            .field("output", &self.output)
            .field("action_count", &self.actions.len())
            .finish_non_exhaustive()
    }
}

impl<R> CommitDecision<R> {
    pub(super) fn is_deferred_eligible(&self) -> bool {
        !self.actions.is_empty()
            && self.actions.iter().all(|action| match action {
                StagedAction::DocChange(change) => {
                    !change.created_in_same_tx && change.scope.allows_deferred()
                }
                StagedAction::Direct { .. } => false,
            })
    }
}

pub struct ReadTx<'tx> {
    ws: &'tx WorkingSet,
    storage: &'tx dyn Storage,
    now_ms: u64,
    read_only_session: bool,
    cache: RefCell<PrefetchedReads>,
}

impl std::fmt::Debug for ReadTx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadTx").finish_non_exhaustive()
    }
}

pub struct WriteTx<'tx> {
    ws: &'tx WorkingSet,
    storage: &'tx dyn Storage,
    prefetched: PrefetchedReads,
    now_ms: u64,
    counters: StorageCounters,
    actions: Vec<StagedAction>,
    touched_deferred_ids: BTreeSet<DocumentId>,
    touched_deferred_addrs: BTreeSet<DocumentAddress>,
    staged_convs: BTreeMap<ConversationId, ConversationRecord>,
    staged_entries: BTreeMap<EntryId, EntryRecord>,
    staged_tasks: BTreeMap<TaskId, TaskRecord>,
    staged_submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    staged_docs: BTreeMap<DocumentId, HotDoc>,
    created_docs: BTreeSet<DocumentId>,
    copied_sources: BTreeSet<DocumentId>,
    mutated_docs: BTreeSet<DocumentId>,
    extra_failed_terminal_wait_targets: BTreeSet<TaskId>,
}

impl std::fmt::Debug for WriteTx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteTx")
            .field("staged_actions", &self.actions.len())
            .finish_non_exhaustive()
    }
}
