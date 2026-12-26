#![expect(
    clippy::too_many_lines,
    reason = "red-team WAL crash and stress tests assert loudly on corruption"
)]

use crate::spec_matrix::StrictReporter;
use crate::support::{input_draft, text_response};
use pcode_backend_core::SimClock;
use pcode_contracts_core::{AbortScope, DocumentAddress, DocumentScopeKey};
use pcode_durable_engine::{EntryQuery, ScanOrder, Storage};
use pcode_durable_sqlite::{FaultInjectingStorage, SqliteStorage};
use pcode_harness_adapters::{FakeModelProvider, Harness, HarnessHostOptions};
use pcode_harness_domain::DOC_LIVE;
use pcode_harness_public::{HarnessSettings, OnAbortPolicy, WhenBusy};
use pcode_model::ModelStreamEvent;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

fn bind_matrix_case(id: &str) {
    assert_ne!(id, "", "matrix case ID must be non-empty");
}

static WAL_SEQ: AtomicU64 = AtomicU64::new(0);

fn cleanup_db(path: &Path) {
    let _db = std::fs::remove_file(path);
    let _wal = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _shm = std::fs::remove_file(path.with_extension("sqlite-shm"));
}

#[tokio::test]
async fn disk_wal_crash_mid_streaming_coalescing_recovers_cleanly_with_integrity() {
    bind_matrix_case("DURABLE-L4-WAL-STREAM-CRASH-AND-STRESS");

    let n = WAL_SEQ.fetch_add(1, Ordering::SeqCst);
    let db_path = std::env::temp_dir().join(format!(
        "pcode-redteam-wal-stream-{}-{n}.sqlite",
        std::process::id()
    ));
    cleanup_db(&db_path);

    let reporter = StrictReporter::allowing(|_| true);
    let clock = Arc::new(SimClock::new(40_000));
    let provider = Arc::new(FakeModelProvider::new());
    let base: Arc<dyn Storage> = Arc::new(SqliteStorage::open_file(&db_path).expect("open db"));
    let faultable = Arc::new(FaultInjectingStorage::new(base));
    let storage: Arc<dyn Storage> = Arc::<FaultInjectingStorage>::clone(&faultable);
    let harness = Harness::open_with_options(
        storage,
        Arc::<SimClock>::clone(&clock),
        Arc::<FakeModelProvider>::clone(&provider),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    let cid = harness.root().await.expect("root");

    let mut events = Vec::new();
    for idx in 0..60usize {
        events.push(ModelStreamEvent::TextDelta {
            content_index: 0,
            delta: format!("tok-{idx} "),
        });
    }
    events.push(ModelStreamEvent::TextEnd { content_index: 0 });
    events.push(ModelStreamEvent::ToolCallDelta {
        content_index: 1,
        id: "tc1".to_owned(),
        arguments_delta: "{\"a\":1}".to_owned(),
    });
    provider.push_streaming_events(events, text_response("stream-final"));

    let _sub = harness
        .submit(
            cid,
            input_draft("stream", None, WhenBusy::FollowUp, OnAbortPolicy::Withdraw),
        )
        .await
        .expect("submit");
    let baseline = faultable.total_commits();
    faultable.crash_after(baseline.saturating_add(4));
    let _res = harness.scheduler().run_until_idle().await;
    let _close = harness.close().await;

    let base2: Arc<dyn Storage> = Arc::new(SqliteStorage::open_file(&db_path).expect("reopen db"));
    let provider2 = Arc::new(FakeModelProvider::new());
    provider2.push_response(Ok(text_response("recovered-answer")));
    let reporter2 = StrictReporter::strict();
    let harness2 = Harness::open_with_options(
        base2,
        clock,
        Arc::<FakeModelProvider>::clone(&provider2),
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter2.callback()),
        },
    )
    .expect("reopen harness");
    harness2.reconcile_on_open().await.expect("reconcile");
    harness2
        .scheduler()
        .run_until_idle()
        .await
        .expect("finish recovered");

    let entries = harness2
        .session()
        .scan_entries(
            &EntryQuery {
                conversation_id: cid,
                min_entry_id: None,
                max_entry_id: None,
                order: ScanOrder::Ascending,
            },
            200,
            None,
        )
        .await
        .expect("scan entries")
        .items;
    let mut seen_ids = BTreeSet::new();
    for entry in &entries {
        assert!(
            seen_ids.insert(entry.id),
            "duplicate entry id {} found after WAL crash recovery",
            entry.id.get()
        );
    }

    harness2.close().await.expect("close recovered");
    let verifier = SqliteStorage::open_file(&db_path).expect("verify db");
    verifier
        .verify_integrity()
        .expect("PRAGMA integrity_check and foreign_key_check must pass after WAL crash");
    drop(verifier);
    cleanup_db(&db_path);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_submit_abort_watch_live_and_snapshot_doc_stress() {
    bind_matrix_case("DURABLE-L4-WAL-STREAM-CRASH-AND-STRESS");

    let n = WAL_SEQ.fetch_add(1, Ordering::SeqCst);
    let db_path = std::env::temp_dir().join(format!(
        "pcode-redteam-mt-stress-{}-{n}.sqlite",
        std::process::id()
    ));
    cleanup_db(&db_path);

    let reporter = StrictReporter::strict();
    let clock = Arc::new(SimClock::new(50_000));
    let provider = Arc::new(FakeModelProvider::new());
    for i in 0..40usize {
        provider.push_response(Ok(text_response(&format!("ans-{i}"))));
    }
    let storage: Arc<dyn Storage> = Arc::new(SqliteStorage::open_file(&db_path).expect("open db"));
    let harness = Harness::open_with_options(
        storage,
        clock,
        provider,
        HarnessSettings::default(),
        HarnessHostOptions {
            on_wake: None,
            on_report: Some(reporter.callback()),
        },
    )
    .expect("open harness");
    let cid = harness.root().await.expect("root");
    harness.resume().expect("resume");

    let live_addr = DocumentAddress::try_new(DOC_LIVE, DocumentScopeKey::Conversation(cid), None)
        .expect("live addr");
    let mut watch = harness
        .session()
        .watch_doc(&live_addr)
        .await
        .expect("watch")
        .expect("watch exists");

    let h_submit = harness.clone();
    let submit_task = tokio::spawn(async move {
        for i in 0..20usize {
            let _sub = h_submit
                .submit(
                    cid,
                    input_draft(
                        &format!("msg-{i}"),
                        Some(&format!("req-{i}")),
                        WhenBusy::FollowUp,
                        OnAbortPolicy::Withdraw,
                    ),
                )
                .await
                .expect("concurrent submit");
        }
    });

    let h_abort = harness.clone();
    let abort_task = tokio::spawn(async move {
        for _ in 0..5usize {
            let _ab = h_abort
                .abort_conversation(cid, AbortScope::ForegroundOnly)
                .await;
            tokio::task::yield_now().await;
        }
    });

    let h_snap = harness.clone();
    let addr_c = live_addr.clone();
    let snap_task = tokio::spawn(async move {
        for _ in 0..25usize {
            let snap = h_snap
                .session()
                .snapshot_doc(&addr_c)
                .await
                .expect("concurrent snapshot_doc");
            assert!(snap.is_some(), "sys.live snapshot must remain readable");
            tokio::task::yield_now().await;
        }
    });

    let watch_task = tokio::spawn(async move {
        let mut updates = 0usize;
        while updates < 5 {
            if watch.next_frame().await.is_ok() {
                updates = updates.saturating_add(1);
            } else {
                break;
            }
        }
        updates
    });

    submit_task.await.expect("submit join");
    abort_task.await.expect("abort join");
    snap_task.await.expect("snap join");
    let _updates = watch_task.await.expect("watch join");

    let _doc_check: Option<Arc<pcode_delta::JsonObject>> = harness
        .session()
        .snapshot_doc(&live_addr)
        .await
        .expect("final snap");

    harness.close().await.expect("close stress harness");
    let verifier = SqliteStorage::open_file(&db_path).expect("verify db");
    verifier
        .verify_integrity()
        .expect("integrity check must pass after multi-threaded stress");
    drop(verifier);
    cleanup_db(&db_path);
}
