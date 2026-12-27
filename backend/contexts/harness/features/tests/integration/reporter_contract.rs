use pcode_contracts_core::ConversationId;
use pcode_extension::{HarnessReport, ReportKind};
use pcode_harness_features::Reporter;
use std::sync::{Arc, Mutex};

#[test]
fn reporter_emit_listener_error_forwards_expected_report_kind() {
    let captured: Arc<Mutex<Vec<HarnessReport>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_buf = Arc::clone(&captured);
    let reporter = Reporter::new(Some(Arc::new(move |report| {
        if let Ok(mut guard) = sink_buf.lock() {
            guard.push(report);
        }
    })));
    let cid = ConversationId::new(7).expect("non-zero conversation id");

    reporter.emit_listener_error(Some(cid), "listener failed");

    let reports = captured.lock().expect("lock captured reports");
    assert_eq!(
        reports.len(),
        1,
        "emit_listener_error must forward exactly one report"
    );
    let report = reports.first().expect("expected one report");
    assert_eq!(
        report.kind,
        ReportKind::ListenerError,
        "report kind must be ReportKind::ListenerError"
    );
    assert_eq!(
        report.conversation_id,
        Some(cid),
        "conversation_id must match"
    );
    assert_eq!(report.task_id, None, "task_id must be None");
    assert_eq!(report.extension, None, "extension must be None");
    assert_eq!(
        report.message, "listener failed",
        "message must be preserved"
    );
}
