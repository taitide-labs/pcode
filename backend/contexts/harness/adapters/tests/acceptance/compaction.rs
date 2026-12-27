use crate::support::{TestEnv, input_draft, message_text, read_live_state, text_response};
use pcode_durable_engine::{ConversationOwnership, TaskOutcome};
use pcode_extension::{
    BeforeCompactDecision, BeforeCompactInput, BoxFuture, ExtensionBundle, ExtensionError,
    ExtensionHooks, ExtensionMetadata, HookContext,
};
use pcode_harness_public::{
    CompactionReason, CompactionResult, CompactionSettings, HarnessSettings, OnAbortPolicy,
    WhenBusy,
};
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
    ) -> BoxFuture<'a, Result<Option<BeforeCompactDecision>, ExtensionError>> {
        let dec = self.decision.clone();
        Box::pin(async move { Ok(Some(dec)) })
    }
}

impl ExtensionBundle for CustomCompactExt {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "ext.compact".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(CustomCompactHooks {
            decision: self.decision.clone(),
        }))
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end compaction scenario verifies full lifecycle"
)]
async fn manual_compaction_tracks_live_compactions_honors_before_compact_and_cleans_up() {
    TestEnv::run_scenario(
        HarnessSettings {
            compaction: CompactionSettings {
                keep_recent_tokens: 20,
                threshold_tokens: None,
                ..CompactionSettings::default()
            },
            ..HarnessSettings::default()
        },
        |env| async move {
            env.harness
                .register_extension(Arc::new(CustomCompactExt {
                    decision: BeforeCompactDecision::Summary {
                        summary: "custom deterministic summary".to_owned(),
                    },
                }))
                .expect("register compact extension");
            env.provider
                .push_response(Ok(text_response(&"R1 ".repeat(40))));
            env.provider.push_response(Ok(text_response("R2 short")));

            let cid = env
                .harness
                .create_conversation(ConversationOwnership::Ownerless, None)
                .await
                .expect("create conversation");
            let _ = env
                .harness
                .submit(
                    cid,
                    input_draft(
                        &"Q1 ".repeat(40),
                        None,
                        WhenBusy::FollowUp,
                        OnAbortPolicy::Withdraw,
                    ),
                )
                .await
                .expect("submit Q1");
            env.harness.run_until_idle().await.expect("run Q1");
            let _ = env
                .harness
                .submit(
                    cid,
                    input_draft("Q2", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
                )
                .await
                .expect("submit Q2");
            env.harness.run_until_idle().await.expect("run Q2");

            let comp_tid = env
                .harness
                .compact(cid, CompactionReason::Manual, None)
                .await
                .expect("trigger manual compaction");

            let live_before = read_live_state(&env.harness, cid).await;
            assert_eq!(
                live_before.compactions.len(),
                1,
                "manual compaction must register in sys.live.compactions"
            );
            assert_eq!(
                live_before.compactions.first().map(|c| c.task_id),
                Some(comp_tid),
                "compaction slot must match returned task_id"
            );
            assert_eq!(
                live_before.compactions.first().map(|c| c.blocking),
                Some(false),
                "manual compaction must be non-blocking"
            );

            let outcome = env
                .harness
                .wait_for_task(comp_tid)
                .await
                .expect("wait compaction");
            let TaskOutcome::Completed { result } = outcome else {
                panic!("expected compaction task to complete, got {outcome:?}");
            };
            let parsed: CompactionResult =
                serde_json::from_value(result).expect("decode compaction result");
            assert!(
                parsed.submission_id.is_some(),
                "manual compaction must place summary via submission"
            );
            assert!(
                parsed.entry_id.is_some(),
                "manual compaction must record summary entry_id"
            );

            let live_after = read_live_state(&env.harness, cid).await;
            assert_eq!(
                live_after.compactions,
                [],
                "live.compactions must be cleared after completion"
            );

            let ctx = env
                .harness
                .context(cid, None)
                .await
                .expect("derive context");
            assert!(ctx.head.is_some(), "compaction must advance context head");
            assert!(
                ctx.messages
                    .iter()
                    .any(|m| message_text(m) == "custom deterministic summary"),
                "derived context must contain before_compact custom summary"
            );
            (env, cid)
        },
    )
    .await;
}
