use std::collections::{BTreeMap, BTreeSet};

use crate::{ConversationId, ConversationRecord, EntryId, EntryRecord};

#[must_use]
pub fn visible_entries(
    conversation_id: ConversationId,
    conversations: &[ConversationRecord],
    entries: &[EntryRecord],
) -> Vec<EntryRecord> {
    let conv_map: BTreeMap<ConversationId, &ConversationRecord> =
        conversations.iter().map(|c| (c.id, c)).collect();

    let mut chain: BTreeMap<ConversationId, Option<EntryId>> = BTreeMap::new();
    let mut visited = BTreeSet::new();
    let mut current_id = conversation_id;
    let mut current_cap: Option<EntryId> = None;

    while visited.insert(current_id) {
        chain.insert(current_id, current_cap);
        let Some(conv) = conv_map.get(&current_id) else {
            break;
        };
        let Some(ref parent) = conv.parent else {
            break;
        };
        current_cap = Some(match current_cap {
            Some(existing) => existing.min(parent.at),
            None => parent.at,
        });
        current_id = parent.conversation_id;
    }

    let mut out: Vec<EntryRecord> = entries
        .iter()
        .filter(|entry| {
            chain
                .get(&entry.conversation_id)
                .is_some_and(|cap| cap.is_none_or(|max_id| entry.id <= max_id))
        })
        .cloned()
        .collect();
    out.sort_by_key(|entry| entry.id);
    out.dedup_by_key(|entry| entry.id);
    out
}
