//! Algebraic and stateful property tests for `pcode-delta`.

use pcode_delta::{
    Decoder, Encoder, JsonObject, JsonValue, NonEmptyPath, Op, PendingOps, PendingTake,
    RESERVED_SEGMENTS, Segment, WireOp, apply, apply_immutable, diff_revisions, overlap, track,
};
use proptest::prelude::*;
use serde_json::json;

fn arb_safe_key() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("a".to_owned()),
        Just("b".to_owned()),
        Just("text".to_owned()),
        Just("items".to_owned()),
        Just("nested".to_owned()),
        Just("count".to_owned()),
    ]
    .prop_filter("non-reserved", |k| !RESERVED_SEGMENTS.contains(&k.as_str()))
}

fn arb_json() -> impl Strategy<Value = JsonValue> {
    let leaf = prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        (-1000i64..=1000i64).prop_map(|n| json!(n)),
        "[a-zA-Z0-9 _\n]{0,24}".prop_map(JsonValue::String),
    ];
    leaf.prop_recursive(3, 24, 5, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..5).prop_map(JsonValue::Array),
            prop::collection::btree_map(arb_safe_key(), inner, 0..5).prop_map(|map| {
                let mut obj = JsonObject::new();
                for (k, v) in map {
                    obj.insert(k, v);
                }
                JsonValue::Object(obj)
            }),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn diff_apply_roundtrip_holds_for_arbitrary_json(before in arb_json(), after in arb_json()) {
        let ops = diff_revisions(&before, &after);
        let imm = apply_immutable(Some(&before), &ops);
        let mut_res = apply(Some(before.clone()), &ops);
        prop_assert_eq!(imm.as_ref().ok(), Some(&after));
        prop_assert_eq!(mut_res.as_ref().ok(), Some(&after));
    }

    #[test]
    fn wire_codec_roundtrips_multi_batch_streams(values in prop::collection::vec(arb_json(), 2..7)) {
        let mut enc = Encoder::new();
        let mut dec = Decoder::new();
        let mut batches = Vec::new();
        for pair in values.windows(2) {
            if let (Some(a), Some(b)) = (pair.first(), pair.get(1)) {
                batches.push(diff_revisions(a, b));
            }
        }
        for batch in &batches {
            let wire = enc.encode(batch);
            let json_wire = serde_json::to_string(&wire).ok();
            prop_assert!(json_wire.is_some());
            if let Some(serialized) = json_wire {
                let parsed: Result<Vec<WireOp>, _> = serde_json::from_str(&serialized);
                prop_assert!(parsed.is_ok());
                if let Ok(wire_back) = parsed {
                    let decoded = dec.decode(&wire_back).ok();
                    prop_assert_eq!(decoded.as_ref(), Some(batch));
                }
            }
        }
    }

    #[test]
    fn pending_ops_matches_direct_replay(
        chunks in prop::collection::vec("[a-z]{0,8}", 1..12),
        nums in prop::collection::vec(-50i64..=50i64, 1..12),
    ) {
        let initial = json!({ "text": "", "n": 0 });
        let text_path = Segment::key("text").map(NonEmptyPath::single);
        let num_path = Segment::key("n").map(NonEmptyPath::single);
        prop_assert!(text_path.is_ok() && num_path.is_ok());
        if let (Ok(tp), Ok(np)) = (text_path, num_path) {
            let mut pending = PendingOps::new();
            let mut direct = initial.clone();
            for (chunk, num) in chunks.into_iter().zip(nums) {
                let batch = vec![
                    Op::AppendString { path: tp.clone(), text: chunk },
                    Op::Set { path: np.clone(), value: json!(num) },
                ];
                pending.push(&batch);
                let next = apply(Some(direct.clone()), &batch);
                prop_assert!(next.is_ok());
                if let Ok(val) = next {
                    direct = val;
                }
            }
            match pending.take() {
                PendingTake::Ops(ops) => {
                    let replayed = apply_immutable(Some(&initial), &ops);
                    prop_assert_eq!(replayed.ok(), Some(direct));
                }
                PendingTake::Replace => {
                    prop_assert!(false, "small sequence should not overflow");
                }
            }
        }
    }

    #[test]
    fn overlap_always_returns_valid_suffix_prefix(
        a in "[a-c]{0,40}",
        b in "[a-c]{0,40}",
        scan in 0usize..60,
    ) {
        let n = overlap(&a, &b, scan);
        prop_assert!(n <= a.len() && n <= b.len());
        let suffix = a.get(a.len().saturating_sub(n)..);
        let prefix = b.get(..n);
        prop_assert_eq!(suffix, prefix);
    }

    #[test]
    fn tracker_prepared_ops_reproduce_candidate(before in arb_json(), after in arb_json()) {
        let mut tracker = track(before);
        let mut change = tracker.begin_change();
        *change.state_mut() = after.clone();
        let prepared = change.prepare();
        let replayed = apply_immutable(Some(prepared.base()), prepared.ops());
        prop_assert_eq!(replayed.ok(), Some(after.clone()));
        prop_assert_eq!(prepared.value(), &after);
        let adopted = tracker.adopt(prepared);
        prop_assert!(adopted.is_ok());
        prop_assert_eq!(tracker.value(), &after);
    }
}
