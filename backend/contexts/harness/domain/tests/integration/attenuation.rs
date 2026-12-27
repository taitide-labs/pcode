use pcode_harness_domain::{
    AgentCeiling, allows_tool_name, attenuate_agent_state, attenuate_agent_state_with_ceiling,
    attenuate_selection_filter, ceiling_unlocks_deferred,
};
use pcode_harness_public::{AgentState, SelectionFilter};

fn s(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

fn exact(items: &[&str]) -> SelectionFilter {
    SelectionFilter::exact(s(items))
}

fn patch(add: &[&str], remove: &[&str]) -> SelectionFilter {
    SelectionFilter::patch(s(add), s(remove))
}

fn state_with(
    extensions: Option<SelectionFilter>,
    tools: Option<SelectionFilter>,
    model_tools: Option<SelectionFilter>,
    added_tools: &[&str],
) -> AgentState {
    AgentState {
        extensions,
        tools,
        model_tools,
        added_tools: s(added_tools),
        ..AgentState::default()
    }
}

#[test]
fn allows_tool_name_handles_none_exact_and_patch_filters() {
    assert!(
        allows_tool_name(None, "read"),
        "absent filter must allow any tool name"
    );
    let exact_pair = exact(&["read", "edit"]);
    assert!(
        allows_tool_name(Some(&exact_pair), "read"),
        "exact filter must allow listed tool"
    );
    assert!(
        allows_tool_name(Some(&exact_pair), "edit"),
        "exact filter must allow second listed tool"
    );
    assert!(
        !allows_tool_name(Some(&exact_pair), "bash"),
        "exact filter must deny unlisted tool"
    );
    let exact_empty = exact(&[]);
    assert!(
        !allows_tool_name(Some(&exact_empty), "read"),
        "empty exact filter must deny every tool"
    );
    let patch_filter = patch(&["extra"], &["bash"]);
    assert!(
        allows_tool_name(Some(&patch_filter), "read"),
        "patch filter must allow tool absent from remove list"
    );
    assert!(
        allows_tool_name(Some(&patch_filter), "extra"),
        "patch filter must allow tool present only in add list"
    );
    let patch_both = patch(&["bash"], &["bash"]);
    assert!(
        !allows_tool_name(Some(&patch_both), "bash"),
        "patch filter must deny tool present in remove list even if also added"
    );
    let patch_empty = patch(&[], &[]);
    assert!(
        allows_tool_name(Some(&patch_empty), "read"),
        "empty patch filter must allow any tool"
    );
}

#[test]
fn ceiling_unlocks_deferred_requires_both_filters_to_allow_and_explicit_unlock() {
    let unbounded = AgentState::default();
    assert!(
        !ceiling_unlocks_deferred(&unbounded, "deferred_x"),
        "unbounded ceiling without explicit unlock must not unlock deferred tool"
    );

    let via_added = state_with(None, None, None, &["deferred_x"]);
    assert!(
        ceiling_unlocks_deferred(&via_added, "deferred_x"),
        "added_tools must unlock deferred tool when filters allow it"
    );
    assert!(
        !ceiling_unlocks_deferred(&via_added, "other"),
        "added_tools must not unlock a different tool name"
    );

    let added_blocked_by_tools = state_with(None, Some(exact(&["read"])), None, &["deferred_x"]);
    assert!(
        !ceiling_unlocks_deferred(&added_blocked_by_tools, "deferred_x"),
        "tools filter denial must override added_tools"
    );

    let added_blocked_by_model = state_with(None, None, Some(exact(&["read"])), &["deferred_x"]);
    assert!(
        !ceiling_unlocks_deferred(&added_blocked_by_model, "deferred_x"),
        "model_tools filter denial must override added_tools"
    );

    let added_blocked_by_tools_patch = state_with(
        None,
        Some(patch(&["deferred_x"], &["deferred_x"])),
        None,
        &["deferred_x"],
    );
    assert!(
        !ceiling_unlocks_deferred(&added_blocked_by_tools_patch, "deferred_x"),
        "tools patch remove must override added_tools"
    );

    let added_blocked_by_model_patch = state_with(
        None,
        None,
        Some(patch(&["deferred_x"], &["deferred_x"])),
        &["deferred_x"],
    );
    assert!(
        !ceiling_unlocks_deferred(&added_blocked_by_model_patch, "deferred_x"),
        "model_tools patch remove must override added_tools"
    );

    let via_tools_exact = state_with(None, Some(exact(&["deferred_x"])), None, &[]);
    assert!(
        ceiling_unlocks_deferred(&via_tools_exact, "deferred_x"),
        "exact tools filter must unlock listed deferred tool"
    );
    assert!(
        !ceiling_unlocks_deferred(&via_tools_exact, "other"),
        "exact tools filter must not unlock unlisted tool"
    );

    let via_model_exact = state_with(None, None, Some(exact(&["deferred_x"])), &[]);
    assert!(
        ceiling_unlocks_deferred(&via_model_exact, "deferred_x"),
        "exact model_tools filter must unlock listed deferred tool"
    );
    assert!(
        !ceiling_unlocks_deferred(&via_model_exact, "other"),
        "exact model_tools filter must not unlock unlisted tool"
    );

    let via_model_patch = state_with(None, None, Some(patch(&["deferred_x"], &[])), &[]);
    assert!(
        ceiling_unlocks_deferred(&via_model_patch, "deferred_x"),
        "model_tools patch add must unlock listed deferred tool"
    );
    assert!(
        !ceiling_unlocks_deferred(&via_model_patch, "other"),
        "model_tools patch add must not unlock unlisted tool"
    );

    let via_tools_patch_only = state_with(None, Some(patch(&["deferred_x"], &[])), None, &[]);
    assert!(
        !ceiling_unlocks_deferred(&via_tools_patch_only, "deferred_x"),
        "tools patch add alone must not unlock deferred tool"
    );

    let tools_exact_model_excludes = state_with(
        None,
        Some(exact(&["deferred_x"])),
        Some(exact(&["read"])),
        &[],
    );
    assert!(
        !ceiling_unlocks_deferred(&tools_exact_model_excludes, "deferred_x"),
        "model_tools exclusion must block deferred tool even if tools exact lists it"
    );
}

#[test]
fn attenuate_selection_filter_covers_all_combinations_and_deduplicates() {
    assert_eq!(
        attenuate_selection_filter(None, None),
        None,
        "none ceiling and none candidate must stay none"
    );
    let exact_a = exact(&["a"]);
    assert_eq!(
        attenuate_selection_filter(None, Some(&exact_a)),
        Some(exact_a.clone()),
        "none ceiling must return candidate unchanged"
    );
    assert_eq!(
        attenuate_selection_filter(Some(&exact_a), None),
        Some(exact_a.clone()),
        "none candidate must inherit ceiling filter"
    );
    assert_eq!(
        attenuate_selection_filter(
            Some(&exact(&["a", "b", "c"])),
            Some(&exact(&["c", "d", "a"]))
        ),
        Some(exact(&["c", "a"])),
        "exact intersected with exact must keep only shared items in candidate order"
    );
    assert_eq!(
        attenuate_selection_filter(Some(&exact_a), Some(&exact(&["b"]))),
        Some(exact(&[])),
        "disjoint exact filters must intersect to empty exact list"
    );
    assert_eq!(
        attenuate_selection_filter(
            Some(&exact(&["a", "b", "c"])),
            Some(&patch(&["d"], &["b", "z"])),
        ),
        Some(exact(&["a", "c"])),
        "exact ceiling with patch candidate must drop removed items and ignore candidate adds"
    );
    assert_eq!(
        attenuate_selection_filter(Some(&patch(&["x"], &["b"])), Some(&exact(&["a", "b", "c"])),),
        Some(exact(&["a", "c"])),
        "patch ceiling with exact candidate must strip ceiling removals from candidate"
    );
    assert_eq!(
        attenuate_selection_filter(
            Some(&patch(&["a", "b", "c", "d"], &["r1", "c"])),
            Some(&patch(&["b", "e", "b", "c", "d"], &["r1", "r2", "d"])),
        ),
        Some(patch(&["b"], &["r1", "c", "r2", "d"])),
        "patch intersected with patch must union unique removes and retain only allowed unremoved unique adds"
    );
    assert_eq!(
        attenuate_selection_filter(
            Some(&patch(&["a"], &[])),
            Some(&patch(&["a", "a"], &["r", "r"])),
        ),
        Some(patch(&["a"], &["r"])),
        "patch intersected with patch must deduplicate repeated candidate adds and removes"
    );
}

#[test]
fn agent_ceiling_from_ancestors_and_single_preserve_order_and_unlock_rules() {
    assert_eq!(
        AgentCeiling::from_ancestors(Vec::new()),
        None,
        "empty ancestor list must produce no ceiling"
    );
    assert_eq!(
        AgentCeiling::merge_from(Vec::new()),
        None,
        "empty ceiling iterator must merge to none"
    );

    let root = state_with(
        Some(exact(&["ext_a", "ext_b"])),
        Some(exact(&["t1", "t2", "t3"])),
        Some(patch(&["t1", "t2"], &["t4"])),
        &["t1"],
    );
    let mid = state_with(
        Some(patch(&["ext_c"], &["ext_b"])),
        Some(patch(&[], &["t3"])),
        Some(exact(&["t1", "t2", "t4"])),
        &[],
    );
    let single = AgentCeiling::single(root.clone());
    assert_eq!(
        single.effective, root,
        "single ceiling effective state must match input"
    );
    assert_eq!(
        single.ancestors,
        vec![root.clone()],
        "single ceiling ancestors must contain only input state"
    );
    assert!(
        single.unlocks_deferred("t1"),
        "single ceiling must unlock deferred tool allowed by root"
    );
    assert!(
        !single.unlocks_deferred("t4"),
        "single ceiling must reject deferred tool not unlocked by root"
    );

    let chained = AgentCeiling::from_ancestors(vec![root.clone(), mid]).expect("non-empty");
    assert_eq!(
        chained.effective.extensions,
        Some(exact(&["ext_a"])),
        "multi-hop ancestor attenuation must clamp extensions"
    );
    assert_eq!(
        chained.effective.tools,
        Some(exact(&["t1", "t2"])),
        "multi-hop ancestor attenuation must clamp tools"
    );
    assert_eq!(
        chained.effective.model_tools,
        Some(exact(&["t1", "t2"])),
        "multi-hop ancestor attenuation must clamp model_tools"
    );
    assert!(
        chained.unlocks_deferred("t1"),
        "tool unlocked by every ancestor must remain unlocked"
    );
    assert!(
        !chained.unlocks_deferred("t3"),
        "tool locked by later ancestor must be rejected"
    );

    let empty_ancestors_ceiling = AgentCeiling {
        effective: root,
        ancestors: Vec::new(),
    };
    assert!(
        empty_ancestors_ceiling.unlocks_deferred("t1"),
        "empty ancestors fallback must consult effective state for unlock"
    );
    assert!(
        !empty_ancestors_ceiling.unlocks_deferred("t4"),
        "empty ancestors fallback must deny tool not unlocked by effective state"
    );
}

#[test]
fn agent_ceiling_extend_and_merge_handle_empty_and_populated_ancestors() {
    let root = state_with(
        Some(exact(&["ext_a", "ext_b"])),
        Some(exact(&["t1", "t2", "t3"])),
        Some(patch(&["t1", "t2"], &["t4"])),
        &["t1"],
    );
    let mid = state_with(
        Some(patch(&["ext_c"], &["ext_b"])),
        Some(patch(&[], &["t3"])),
        Some(exact(&["t1", "t2", "t4"])),
        &[],
    );
    let leaf = state_with(
        Some(exact(&["ext_a"])),
        Some(exact(&["t1"])),
        Some(exact(&["t1"])),
        &["t1"],
    );

    let mut extended = AgentCeiling::single(root.clone());
    extended.extend_from(&AgentCeiling {
        effective: mid.clone(),
        ancestors: Vec::new(),
    });
    assert_eq!(
        extended.ancestors,
        vec![root.clone(), mid.clone()],
        "extend_from with empty other ancestors must push other effective state"
    );
    assert_eq!(
        extended.effective.tools,
        Some(exact(&["t1", "t2"])),
        "extend_from with empty other ancestors must attenuate effective state"
    );

    let mut extended_non_empty = AgentCeiling::single(root.clone());
    extended_non_empty
        .extend_from(&AgentCeiling::from_ancestors(vec![mid.clone(), leaf.clone()]).expect("ok"));
    assert_eq!(
        extended_non_empty.ancestors,
        vec![root.clone(), mid.clone(), leaf.clone()],
        "extend_from with non-empty ancestors must preserve all ancestor entries"
    );
    assert_eq!(
        extended_non_empty.effective.tools,
        Some(exact(&["t1"])),
        "extend_from with non-empty ancestors must attenuate effective state across all entries"
    );
    assert!(
        extended_non_empty.unlocks_deferred("t1"),
        "tool allowed by all extended ancestors must stay unlocked"
    );
    assert!(
        !extended_non_empty.unlocks_deferred("t2"),
        "tool removed by leaf ancestor must no longer be unlocked"
    );

    let merged = AgentCeiling::merge_from([
        AgentCeiling {
            effective: root,
            ancestors: Vec::new(),
        },
        AgentCeiling::from_ancestors(vec![mid, leaf]).expect("non-empty"),
    ])
    .expect("merged ceiling");
    assert_eq!(
        merged, extended_non_empty,
        "merge_from must handle empty and populated ancestor ceilings identically to from_ancestors"
    );
}

#[test]
fn attenuate_agent_state_clamps_every_filter_and_added_tools() {
    let ceiling_state = state_with(
        Some(exact(&["ext_keep"])),
        Some(exact(&["keep_tool", "blocked_by_model"])),
        Some(exact(&["keep_tool", "blocked_by_tools"])),
        &["keep_tool"],
    );
    let mut candidate = state_with(
        Some(exact(&["ext_keep", "ext_drop"])),
        Some(exact(&[
            "keep_tool",
            "blocked_by_model",
            "blocked_by_tools",
        ])),
        Some(exact(&["keep_tool", "blocked_by_tools", "extra_model"])),
        &[
            "keep_tool",
            "blocked_by_model",
            "blocked_by_tools",
            "not_unlocked",
        ],
    );
    attenuate_agent_state(&ceiling_state, &mut candidate);
    assert_eq!(
        candidate.extensions,
        Some(exact(&["ext_keep"])),
        "extensions must be clamped to ceiling"
    );
    assert_eq!(
        candidate.tools,
        Some(exact(&["keep_tool", "blocked_by_model"])),
        "tools must be clamped to ceiling.tools"
    );
    assert_eq!(
        candidate.model_tools,
        Some(exact(&["keep_tool", "blocked_by_tools"])),
        "model_tools must be clamped to ceiling.model_tools"
    );
    assert_eq!(
        candidate.added_tools,
        s(&["keep_tool"]),
        "added_tools must retain only tools allowed by both filters and unlocked by ceiling"
    );

    let model_blocked_ceiling = state_with(
        None,
        Some(exact(&["t_ok", "t_block_model"])),
        Some(exact(&["t_ok"])),
        &["t_ok", "t_block_model"],
    );
    let mut model_blocked_candidate = state_with(None, None, None, &["t_ok", "t_block_model"]);
    attenuate_agent_state(&model_blocked_ceiling, &mut model_blocked_candidate);
    assert_eq!(
        model_blocked_candidate.added_tools,
        s(&["t_ok"]),
        "attenuate_agent_state must drop added tool denied by ceiling model_tools"
    );

    let tools_blocked_ceiling = state_with(
        None,
        Some(exact(&["t_ok"])),
        Some(exact(&["t_ok", "t_block_tools"])),
        &["t_ok", "t_block_tools"],
    );
    let mut tools_blocked_candidate = state_with(None, None, None, &["t_ok", "t_block_tools"]);
    attenuate_agent_state(&tools_blocked_ceiling, &mut tools_blocked_candidate);
    assert_eq!(
        tools_blocked_candidate.added_tools,
        s(&["t_ok"]),
        "attenuate_agent_state must drop added tool denied by ceiling tools"
    );
}

#[test]
fn attenuate_agent_state_with_ceiling_enforces_effective_and_all_ancestors() {
    let root = state_with(Some(exact(&["ext_a", "ext_b"])), None, None, &["t1"]);
    let child_only_unlock = state_with(
        Some(exact(&["ext_a"])),
        Some(exact(&["t1", "t2"])),
        Some(exact(&["t1", "t2"])),
        &["t1", "t2"],
    );
    let strict_ceiling =
        AgentCeiling::from_ancestors(vec![root, child_only_unlock]).expect("non-empty ceiling");
    let grandchild = state_with(
        Some(exact(&["ext_a", "ext_b", "ext_c"])),
        Some(exact(&["t1", "t2", "t3"])),
        Some(exact(&["t1", "t2", "t3"])),
        &["t1", "t2", "t3"],
    );
    let clamped = attenuate_agent_state_with_ceiling(&strict_ceiling, &grandchild);
    assert_eq!(
        clamped.extensions,
        Some(exact(&["ext_a"])),
        "with_ceiling must clamp extensions against effective ceiling"
    );
    assert_eq!(
        clamped.tools,
        Some(exact(&["t1", "t2"])),
        "with_ceiling must clamp tools against effective ceiling"
    );
    assert_eq!(
        clamped.model_tools,
        Some(exact(&["t1", "t2"])),
        "with_ceiling must clamp model_tools against effective ceiling"
    );
    assert_eq!(
        clamped.added_tools,
        s(&["t1"]),
        "with_ceiling must drop t2 when root ancestor does not unlock it even if child does"
    );

    let mismatched_ceiling = AgentCeiling {
        effective: state_with(
            Some(exact(&["ext_eff"])),
            Some(exact(&["allowed_only"])),
            Some(exact(&["allowed_only"])),
            &["allowed_only"],
        ),
        ancestors: vec![state_with(
            Some(exact(&["ext_eff"])),
            Some(exact(&["allowed_only", "blocked_by_effective"])),
            Some(exact(&["allowed_only", "blocked_by_effective"])),
            &["allowed_only", "blocked_by_effective"],
        )],
    };
    let clamped_mismatch = attenuate_agent_state_with_ceiling(
        &mismatched_ceiling,
        &state_with(
            Some(exact(&["ext_eff", "other"])),
            Some(exact(&["allowed_only", "blocked_by_effective"])),
            Some(exact(&["allowed_only", "blocked_by_effective"])),
            &["allowed_only", "blocked_by_effective"],
        ),
    );
    assert_eq!(
        clamped_mismatch.added_tools,
        s(&["allowed_only"]),
        "with_ceiling must enforce effective filters in addition to unlocks_deferred"
    );
    assert_eq!(
        clamped_mismatch.extensions,
        Some(exact(&["ext_eff"])),
        "with_ceiling must enforce effective extensions filter"
    );

    let empty_ancestor_effective_unlock = AgentCeiling {
        effective: state_with(
            Some(exact(&["ext_ok"])),
            Some(exact(&["t_ok", "t_no_model"])),
            Some(exact(&["t_ok"])),
            &["t_ok", "t_no_model"],
        ),
        ancestors: Vec::new(),
    };
    let clamped_empty_ancestor = attenuate_agent_state_with_ceiling(
        &empty_ancestor_effective_unlock,
        &state_with(None, None, None, &["t_ok", "t_no_model", "t_unlisted"]),
    );
    assert_eq!(
        clamped_empty_ancestor.added_tools,
        s(&["t_ok"]),
        "with_ceiling must consult effective state when ancestors is empty"
    );
}
