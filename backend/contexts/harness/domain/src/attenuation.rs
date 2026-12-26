use pcode_harness_public::{AgentState, SelectionFilter};

fn allows_name(filter: Option<&SelectionFilter>, name: &str) -> bool {
    match filter {
        None => true,
        Some(SelectionFilter::Exact(allow)) => allow.iter().any(|allowed| allowed == name),
        Some(SelectionFilter::Patch { remove, .. }) => !remove.iter().any(|r| r == name),
    }
}

#[must_use]
pub fn attenuate_selection_filter(
    ceiling: Option<&SelectionFilter>,
    candidate: Option<&SelectionFilter>,
) -> Option<SelectionFilter> {
    let Some(ceil) = ceiling else {
        return candidate.cloned();
    };
    let Some(cand) = candidate else {
        return Some(ceil.clone());
    };
    match (ceil, cand) {
        (SelectionFilter::Exact(c_allow), SelectionFilter::Exact(ch_allow)) => {
            let kept = ch_allow
                .iter()
                .filter(|item| c_allow.iter().any(|allowed| allowed == *item))
                .cloned()
                .collect();
            Some(SelectionFilter::Exact(kept))
        }
        (SelectionFilter::Exact(c_allow), SelectionFilter::Patch { remove, .. }) => {
            let kept = c_allow
                .iter()
                .filter(|item| !remove.iter().any(|r| r == *item))
                .cloned()
                .collect();
            Some(SelectionFilter::Exact(kept))
        }
        (SelectionFilter::Patch { remove: c_rem, .. }, SelectionFilter::Exact(ch_allow)) => {
            let kept = ch_allow
                .iter()
                .filter(|item| !c_rem.iter().any(|r| r == *item))
                .cloned()
                .collect();
            Some(SelectionFilter::Exact(kept))
        }
        (
            SelectionFilter::Patch {
                add: c_add,
                remove: c_rem,
            },
            SelectionFilter::Patch {
                add: ch_add,
                remove: ch_rem,
            },
        ) => {
            let mut merged_remove = c_rem.clone();
            for item in ch_rem {
                if !merged_remove.iter().any(|existing| existing == item) {
                    merged_remove.push(item.clone());
                }
            }
            let mut merged_add = Vec::new();
            for item in ch_add {
                if c_add.iter().any(|allowed| allowed == item)
                    && !merged_remove.iter().any(|removed| removed == item)
                    && !merged_add.iter().any(|existing| existing == item)
                {
                    merged_add.push(item.clone());
                }
            }
            Some(SelectionFilter::Patch {
                add: merged_add,
                remove: merged_remove,
            })
        }
    }
}

pub fn attenuate_agent_state(ceiling: &AgentState, candidate: &mut AgentState) {
    candidate.extensions =
        attenuate_selection_filter(ceiling.extensions.as_ref(), candidate.extensions.as_ref());
    candidate.tools = attenuate_selection_filter(ceiling.tools.as_ref(), candidate.tools.as_ref());
    candidate.model_tools =
        attenuate_selection_filter(ceiling.model_tools.as_ref(), candidate.model_tools.as_ref());
    candidate.added_tools.retain(|name| {
        allows_name(ceiling.tools.as_ref(), name) && allows_name(ceiling.model_tools.as_ref(), name)
    });
}
