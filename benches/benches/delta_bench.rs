#![expect(
    clippy::expect_used,
    reason = "benchmark setup fails loudly on invalid fixture"
)]

use pcode_delta::{NonEmptyPath, Segment, Tracker, apply, diff_revisions};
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
