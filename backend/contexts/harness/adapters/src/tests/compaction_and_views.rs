//! Intent tests for `pi.compaction` v1 (`live.compactions` lifecycle, `beforeCompact` hooks,
//! conversation-owned write-submission placement, O(1) checkpoint) and CQRS read views.

use crate::Harness;
use crate::tests::support::{input_draft, open_memory_env, text_response};
use pcode_delta::JsonValue;
use pcode_extension::{
    BeforeCompactDecision, BeforeCompactInput, BoxFuture, ExtensionBundle, ExtensionHooks,
    ExtensionMetadata, HookContext,
};
use pcode_harness_domain::{DOC_LIVE, LiveState};
use pcode_harness_public::{
    CompactionReason, CompactionResult, CompactionSettings, ConversationWindow, HarnessSettings,
    OnAbortPolicy, WhenBusy,
};
use pcode_session::{ConversationId, ConversationOwnership, TaskOutcome};
use std::sync::Arc;

struct CustomCompactExt {
    decision: BeforeCompactDecision,
}

struct CustomCompactHooks {
    decision: BeforeCompactDecision,
}

impl ExtensionHooks for CustomCompactHooks {
    fn before_compact<'a>(
        &'a self,
        _input: &'a BeforeCompactInput,
        _ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<Option<BeforeCompactDecision>, String>> {
        let dec = self.decision.clone();
        Box::pin(async move { Ok(Some(dec)) })
    }
}

impl ExtensionBundle for CustomCompactExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.compact".to_owned(),
            version: 1,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(CustomCompactHooks {
            decision: self.decision.clone(),
        }))
    }
}

async fn read_live_state(harness: &Harness, cid: ConversationId) -> LiveState {
    harness
        .conversation_view(cid, ConversationWindow::default())
        .await
        .ok()
        .and_then(|v| v.docs.get(DOC_LIVE).cloned())
        .and_then(|o| serde_json::from_value(JsonValue::Object(o)).ok())
        .unwrap_or_default()
}

#[tokio::test]
async fn manual_compaction_tracks_live_compactions_honors_before_compact_and_cleans_up() {
    let env = open_memory_env(HarnessSettings {
        compaction: CompactionSettings {
            keep_recent_tokens: 20,
            threshold_tokens: None,
        },
        ..HarnessSettings::default()
    });
    env.harness.register_extension(Arc::new(CustomCompactExt {
        decision: BeforeCompactDecision::Summary {
            summary: "custom deterministic summary".to_owned(),
        },
    }));
    env.provider
        .push_response(Ok(text_response(&"R1 ".repeat(40))));
    env.provider.push_response(Ok(text_response("R2 short")));

    let Ok(cid) = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await
    else {
        return;
    };
    assert!(
        env.harness
            .submit(
                cid,
                input_draft(
                    &"Q1 ".repeat(40),
                    None,
                    WhenBusy::FollowUp,
                    OnAbortPolicy::Withdraw
                ),
            )
            .await
            .is_ok()
    );
    assert_eq!(env.harness.run_until_idle().await, Ok(()));
    assert!(
        env.harness
            .submit(
                cid,
                input_draft("Q2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
            )
            .await
            .is_ok()
    );
    assert_eq!(env.harness.run_until_idle().await, Ok(()));

    let Ok(comp_tid) = env
        .harness
        .compact(cid, CompactionReason::Manual, None)
        .await
    else {
        return;
    };

    let live_before = read_live_state(&env.harness, cid).await;
    assert_eq!(live_before.compactions.len(), 1);
    assert_eq!(
        live_before.compactions.first().map(|c| c.task_id),
        Some(comp_tid)
    );
    assert_eq!(
        live_before.compactions.first().map(|c| c.blocking),
        Some(false)
    );

    let Ok(TaskOutcome::Completed { result }) = env.harness.wait_for_task(comp_tid).await else {
        panic!("expected compaction task to complete");
    };
    let parsed: CompactionResult = serde_json::from_value(result).unwrap_or_default();
    assert!(parsed.submission_id.is_some());
    assert!(parsed.entry_id.is_some());

    let live_after = read_live_state(&env.harness, cid).await;
    assert!(live_after.compactions.is_empty());

    let Ok(ctx) = env.harness.context(cid, None).await else {
        return;
    };
    assert!(ctx.head.is_some());
    assert!(ctx.messages.iter().any(|m| {
        m.get("content").and_then(JsonValue::as_str) == Some("custom deterministic summary")
    }));
}
