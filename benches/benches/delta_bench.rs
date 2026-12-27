#![expect(
    clippy::expect_used,
    reason = "benchmark setup fails loudly on invalid fixture"
)]

use pcode_delta::{NonEmptyPath, PendingOps, Segment, Tracker, apply, diff_revisions};
use pcode_harness_domain::{LiveGenerationMessage, LiveState, apply_stream_event_with_ops};
use pcode_model::ModelStreamEvent;
use serde_json::json;

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

#[divan::bench(args = [100, 1_000])]
fn tracker_streaming_append_text(bencher: divan::Bencher<'_, '_>, chunks: usize) {
    let path = NonEmptyPath::single(Segment::key("content").expect("valid key"));
    bencher
        .with_inputs(|| {
            Tracker::new(json!({
                "model": "bench/model",
                "content": "",
                "tools": []
            }))
        })
        .bench_values(|mut tracker| {
            let mut change = tracker.begin_change();
            for _ in 0..chunks {
                change.append_text(&path, "token ").expect("append chunk");
            }
            let prepared = change.prepare();
            tracker.adopt(prepared).expect("adopt");
            tracker
        });
}

#[divan::bench(args = [100, 1_000])]
fn production_pending_ops_streaming_append_text(bencher: divan::Bencher<'_, '_>, chunks: usize) {
    let path = NonEmptyPath::single(Segment::key("content").expect("valid key"));
    bencher
        .with_inputs(PendingOps::new)
        .bench_values(|mut pending| {
            for _ in 0..chunks {
                pending.push_append_text(&path, "token ");
            }
            pending.take()
        });
}

#[divan::bench(args = [50, 250])]
fn diff_and_apply_large_live_doc(bencher: divan::Bencher<'_, '_>, tool_slots: usize) {
    let make_doc = |suffix: &str| {
        let slots: Vec<_> = (0..tool_slots)
            .map(|i| {
                json!({
                    "callId": format!("call-{i}"),
                    "toolName": "read_file",
                    "status": "done",
                    "output": format!("line output {i} {suffix}"),
                })
            })
            .collect();
        json!({
            "tools": slots,
            "generationMessage": { "model": "m1", "content": format!("streaming {suffix}") }
        })
    };
    let before = make_doc("v1");
    let after = make_doc("v2-updated");

    bencher.bench(|| {
        let ops = diff_revisions(&before, &after);
        let applied = apply(Some(before.clone()), &ops).expect("apply ops");
        (ops.len(), applied)
    });
}

#[divan::bench(args = [50, 200], sample_count = 10, sample_size = 1)]
fn delta_streaming_tool_call_args(bencher: divan::Bencher<'_, '_>, chunks: usize) {
    let mut events = Vec::with_capacity(chunks.saturating_add(2));
    events.push(ModelStreamEvent::ToolCallStart {
        content_index: 0,
        id: "call-1".to_owned(),
        name: "write_file".to_owned(),
    });
    for i in 0..chunks {
        let prefix = if i == 0 { "{" } else { "," };
        let suffix = if i.saturating_add(1) == chunks {
            "}"
        } else {
            ""
        };
        events.push(ModelStreamEvent::ToolCallDelta {
            content_index: 0,
            id: "call-1".to_owned(),
            arguments_delta: format!(
                "{prefix}\"field_{i}\":\"payload chunk value {i} with representative content\"{suffix}"
            ),
        });
    }
    events.push(ModelStreamEvent::ToolCallEnd {
        content_index: 0,
        id: "call-1".to_owned(),
    });

    bencher
        .with_inputs(|| LiveState {
            generation_message: Some(LiveGenerationMessage::new(
                "fake-api",
                "fake-provider",
                "bench-model",
                None,
            )),
            ..LiveState::default()
        })
        .bench_values(|mut live| {
            let mut total_ops = 0_usize;
            for event in &events {
                let ops =
                    apply_stream_event_with_ops(&mut live, event).expect("apply stream event ops");
                total_ops = total_ops.saturating_add(ops.len());
            }
            (total_ops, live)
        });
}
