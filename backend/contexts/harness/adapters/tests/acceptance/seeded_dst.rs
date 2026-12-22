#![expect(
    clippy::expect_used,
    reason = "seeded DST harness fails loudly on unexpected runtime errors"
)]

use crate::support::{assert_harness_invariants, input_draft, text_response};
use pcode_backend_core::SimClock;
use pcode_durable_engine::{ConversationId, ConversationOwnership, EntryDraft, Storage};
use pcode_harness_adapters::{FakeModelProvider, Harness, SqliteStorage};
use pcode_harness_public::{AgentState, HarnessSettings, OnAbortPolicy, SubmitDraft, WhenBusy};
use serde_json::json;
use std::sync::Arc;

struct Lcg(u64);

impl Lcg {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    const fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    const fn next_range(&mut self, upper: u64) -> u64 {
        self.next_u64() % upper
    }
}

async fn apply_dst_step(
    rng: &mut Lcg,
    harness: &Harness,
    provider: &FakeModelProvider,
    clock: &SimClock,
    cid: ConversationId,
    seed: u64,
    step: usize,
) {
    match rng.next_range(7) {
        0 | 1 => {
            provider.push_response(Ok(text_response(&format!("reply-{seed}-{step}"))));
            let when_busy = if rng.next_range(2) == 0 {
                WhenBusy::Steer
            } else {
                WhenBusy::FollowUp
            };
            let on_abort = if rng.next_range(2) == 0 {
                OnAbortPolicy::Withdraw
            } else {
                OnAbortPolicy::Keep
            };
            let _ignored = harness
                .submit(
                    cid,
                    input_draft(&format!("msg-{step}"), None, when_busy, on_abort),
                )
                .await;
        }
        2 => {
            let _ignored = harness
                .submit(
                    cid,
                    SubmitDraft::Write {
                        draft: EntryDraft {
                            kind: "app.note".to_owned(),
                            model: None,
                            data: Some(json!({ "step": step })),
                            head: None,
                            edits: Vec::new(),
                            by_task_id: None,
                        },
                        request_id: None,
                        notify: None,
                    },
                )
                .await;
        }
        3 => harness.run_until_idle().await.expect("run until idle"),
        4 => {
            let _ignored = harness.abort_conversation(cid, false).await;
        }
        5 => {
            let _ignored = harness
                .configure_agent(
                    cid,
                    AgentState {
                        model: Some(format!("dst/model-{}", step % 3)),
                        ..AgentState::default()
                    },
                )
                .await;
        }
        _ => {
            clock.advance_ms(100 + rng.next_range(1_000));
            harness.run_until_idle().await.expect("run after clock");
        }
    }
}

async fn run_seeded_harness_dst(seed: u64, steps: usize) {
    let mut rng = Lcg::new(seed);
    let sqlite = Arc::new(SqliteStorage::open_in_memory().expect("open sqlite"));
    let storage: Arc<dyn Storage> = Arc::<SqliteStorage>::clone(&sqlite);
    let clock = Arc::new(SimClock::new(10_000));
    let provider = Arc::new(FakeModelProvider::new());
    let harness = Harness::open(
        storage,
        Arc::<SimClock>::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
    )
    .expect("open harness");

    let mut convs = vec![
        harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create root conv"),
    ];

    for step in 0..steps {
        let idx =
            usize::try_from(rng.next_range(u64::try_from(convs.len()).unwrap_or(1))).unwrap_or(0);
        let cid = convs.get(idx).copied().expect("non-empty conv list");
        apply_dst_step(&mut rng, &harness, &provider, &clock, cid, seed, step).await;

        if step % 10 == 9 && convs.len() < 3 {
            let new_cid = harness
                .create_conversation(ConversationOwnership::Ownerless, None)
                .await
                .expect("create extra conv");
            convs.push(new_cid);
        }

        for &c in &convs {
            assert_harness_invariants(&harness, c).await;
        }
    }

    harness.run_until_idle().await.expect("final drain");
    for &c in &convs {
        assert_harness_invariants(&harness, c).await;
    }
    harness.close().await.expect("close harness");
    sqlite
        .verify_integrity()
        .expect("sqlite physical integrity must hold after seeded DST");
}

#[tokio::test]
async fn seeded_dst_preserves_harness_and_sqlite_invariants_across_multiple_seeds() {
    for seed in [0xDEAD_BEEF, 0xCAFE_BABE, 0x1337_C0DE] {
        run_seeded_harness_dst(seed, 35).await;
    }
}
