use pcode_harness_public::{AgentState, SelectionFilter};

#[must_use]
pub fn allows_tool_name(filter: Option<&SelectionFilter>, name: &str) -> bool {
    match filter {
        None => true,
        Some(SelectionFilter::Exact(allow)) => allow.iter().any(|allowed| allowed == name),
        Some(SelectionFilter::Patch { remove, .. }) => !remove.iter().any(|r| r == name),
    }
}

#[must_use]
pub fn ceiling_unlocks_deferred(ceiling: &AgentState, name: &str) -> bool {
    if !allows_tool_name(ceiling.tools.as_ref(), name)
        || !allows_tool_name(ceiling.model_tools.as_ref(), name)
    {
        return false;
    }
    if ceiling.added_tools.iter().any(|n| n == name) {
        return true;
    }
    if matches!(
        ceiling.tools.as_ref(),
        Some(SelectionFilter::Exact(allow)) if allow.iter().any(|n| n == name)
    ) {
        return true;
    }
    match ceiling.model_tools.as_ref() {
        Some(SelectionFilter::Exact(allow)) => allow.iter().any(|n| n == name),
        Some(SelectionFilter::Patch { add, .. }) => add.iter().any(|n| n == name),
        None => false,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentCeiling {
    pub effective: AgentState,
    pub ancestors: Vec<AgentState>,
}

impl AgentCeiling {
    #[must_use]
    pub fn from_ancestors(ancestors: Vec<AgentState>) -> Option<Self> {
        let mut iter = ancestors.iter();
        let mut effective = iter.next()?.clone();
        for state in iter {
            attenuate_agent_state(state, &mut effective);
        }
        Some(Self {
            effective,
            ancestors,
        })
    }

    #[must_use]
    pub fn single(state: AgentState) -> Self {
        Self {
            effective: state.clone(),
            ancestors: vec![state],
        }
    }

    #[must_use]
    pub fn unlocks_deferred(&self, name: &str) -> bool {
        if self.ancestors.is_empty() {
            return ceiling_unlocks_deferred(&self.effective, name);
        }
        self.ancestors
            .iter()
            .all(|ancestor| ceiling_unlocks_deferred(ancestor, name))
    }

    pub fn extend_from(&mut self, other: &Self) {
        if other.ancestors.is_empty() {
            attenuate_agent_state(&other.effective, &mut self.effective);
            self.ancestors.push(other.effective.clone());
        } else {
            for state in &other.ancestors {
                attenuate_agent_state(state, &mut self.effective);
                self.ancestors.push(state.clone());
            }
        }
    }

    #[must_use]
    pub fn merge_from(ceilings: impl IntoIterator<Item = Self>) -> Option<Self> {
        let mut ancestors = Vec::new();
        for ceiling in ceilings {
            if ceiling.ancestors.is_empty() {
                ancestors.push(ceiling.effective);
            } else {
                ancestors.extend(ceiling.ancestors);
            }
        }
        Self::from_ancestors(ancestors)
    }
}

pub fn attenuate_agent_state(ceiling: &AgentState, candidate: &mut AgentState) {
    candidate.extensions =
        attenuate_selection_filter(ceiling.extensions.as_ref(), candidate.extensions.as_ref());
    candidate.tools = attenuate_selection_filter(ceiling.tools.as_ref(), candidate.tools.as_ref());
    candidate.model_tools =
        attenuate_selection_filter(ceiling.model_tools.as_ref(), candidate.model_tools.as_ref());
    candidate.added_tools.retain(|name| {
        allows_tool_name(ceiling.tools.as_ref(), name)
            && allows_tool_name(ceiling.model_tools.as_ref(), name)
            && ceiling_unlocks_deferred(ceiling, name)
    });
}

#[must_use]
pub fn attenuate_agent_state_with_ceiling(
    ceiling: &AgentCeiling,
    candidate: &AgentState,
) -> AgentState {
    let mut out = candidate.clone();
    out.extensions = attenuate_selection_filter(
        ceiling.effective.extensions.as_ref(),
        out.extensions.as_ref(),
    );
    out.tools = attenuate_selection_filter(ceiling.effective.tools.as_ref(), out.tools.as_ref());
    out.model_tools = attenuate_selection_filter(
        ceiling.effective.model_tools.as_ref(),
        out.model_tools.as_ref(),
    );
    out.added_tools.retain(|name| {
        allows_tool_name(ceiling.effective.tools.as_ref(), name)
            && allows_tool_name(ceiling.effective.model_tools.as_ref(), name)
            && ceiling.unlocks_deferred(name)
    });
    out
}
