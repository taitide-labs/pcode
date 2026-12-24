use pcode_delta::{
    Decoder, Encoder, JsonObject, JsonValue, NonEmptyPath, Op, Path, PathKey, PendingOps,
    PendingTake, RESERVED_SEGMENTS, Segment, WireOp, apply, apply_immutable, diff_revisions,
    overlap, track,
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

fn arb_special_safe_key() -> impl Strategy<Value = String> {
    prop_oneof![
        Just(String::new()),
        Just("/".to_owned()),
        Just("~".to_owned()),
        Just("~0".to_owned()),
        Just("~1".to_owned()),
        Just("a/b~0c~1d".to_owned()),
        Just("0".to_owned()),
        Just("quotes\"and\\slash\n\0".to_owned()),
        Just("键名😀é".to_owned()),
        ".{0,16}".prop_filter("non-reserved", |k| {
            !RESERVED_SEGMENTS.contains(&k.as_str())
        }),
    ]
}

fn arb_segment() -> impl Strategy<Value = Segment> {
    prop_oneof![
        arb_special_safe_key()
            .prop_filter_map("safe key", |k| PathKey::try_new(k).ok().map(Segment::Key)),
        (0usize..128usize).prop_map(Segment::index),
    ]
}

fn arb_path() -> impl Strategy<Value = Path> {
    prop::collection::vec(arb_segment(), 0..6).prop_map(Path::from_segments)
}

fn arb_multibyte_char() -> impl Strategy<Value = char> {
    prop_oneof![
        prop::sample::select(vec!['a', 'b', 'c', 'Z', '0', ' ', '\n']),
        prop::sample::select(vec!['é', 'ñ', 'ü', 'α', 'β']),
        prop::sample::select(vec!['中', '文', '日', '本', '☃', '✓']),
        prop::sample::select(vec!['😀', '🚀', '🔥', '✨', '💻', '🎉']),
    ]
}

fn arb_multibyte_string() -> impl Strategy<Value = String> {
    prop::collection::vec(arb_multibyte_char(), 0..48).prop_map(|chars| chars.into_iter().collect())
}

fn arb_untrusted_json() -> impl Strategy<Value = JsonValue> {
    let verb_or_reserved = prop_oneof![
        Just("define".to_owned()),
        Just("replace".to_owned()),
        Just("set".to_owned()),
        Just("delete".to_owned()),
        Just("append".to_owned()),
        Just("truncate".to_owned()),
        Just("splice".to_owned()),
        Just("permute".to_owned()),
        Just("__proto__".to_owned()),
        Just("constructor".to_owned()),
        Just("prototype".to_owned()),
        arb_multibyte_string(),
    ];
    let leaf = prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        any::<i64>().prop_map(|n| json!(n)),
        any::<u64>().prop_map(|n| json!(n)),
        (-1e6f64..1e6f64)
            .prop_filter_map("finite", serde_json::Number::from_f64)
            .prop_map(JsonValue::Number),
        verb_or_reserved.prop_map(JsonValue::String),
    ];
    leaf.prop_recursive(3, 28, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..6).prop_map(JsonValue::Array),
            prop::collection::btree_map(arb_special_safe_key(), inner, 0..4).prop_map(|map| {
                let mut obj = JsonObject::new();
                for (k, v) in map {
                    obj.insert(k, v);
                }
                JsonValue::Object(obj)
            }),
        ]
    })
}

fn arb_invalid_path_value() -> impl Strategy<Value = JsonValue> {
    prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        any::<i64>().prop_map(|n| json!(n)),
        Just(json!("/a/b")),
        Just(json!("a~1b")),
        Just(json!({})),
        Just(json!([null])),
        Just(json!([true])),
        Just(json!([-1])),
        Just(json!([1.5])),
        Just(json!([[]])),
        Just(json!([{}])),
        prop::sample::select(RESERVED_SEGMENTS.to_vec()).prop_map(|k| json!([k])),
        prop::sample::select(RESERVED_SEGMENTS.to_vec()).prop_map(|k| json!(["safe", k, 0])),
    ]
}

fn arb_invalid_op_value() -> impl Strategy<Value = JsonValue> {
    let reserved = prop::sample::select(RESERVED_SEGMENTS.to_vec());
    prop_oneof![
        Just(json!([])),
        Just(json!({})),
        Just(json!("set")),
        Just(json!([123, []])),
        Just(json!(["unknown", 1])),
        Just(json!(["replace"])),
        Just(json!(["replace", 1, 2])),
        Just(json!(["set", ["a"]])),
        Just(json!(["set", ["a"], 1, 2])),
        Just(json!(["set", [], 1])),
        Just(json!(["delete"])),
        Just(json!(["delete", ["a"], "extra"])),
        Just(json!(["delete", []])),
        Just(json!(["append", ["a"]])),
        Just(json!(["append", ["a"], 42])),
        Just(json!(["truncate", ["a"], -1])),
        Just(json!(["truncate", ["a"], "1"])),
        Just(json!(["splice", ["a"], 0, 1])),
        Just(json!(["splice", ["a"], -1, 0, []])),
        Just(json!(["splice", ["a"], 0, 0, "bad"])),
        Just(json!(["permute", ["a"], [0, 0]])),
        Just(json!(["permute", ["a"], [1, 2]])),
        Just(json!(["permute", ["a"], [-1, 0]])),
        reserved.clone().prop_map(|k| json!(["set", [k], 1])),
        reserved.prop_map(|k| json!(["delete", ["ok", k]])),
    ]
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
        let mut_res = apply(Some(before), &ops);
        prop_assert_eq!(imm.as_ref().ok(), Some(&after));
        prop_assert_eq!(mut_res.as_ref().ok(), Some(&after));
    }

    #[test]
    fn diff_apply_roundtrip_holds_for_multibyte_unicode_strings(
        before_text in arb_multibyte_string(),
        after_text in arb_multibyte_string(),
        scan in 0usize..120usize,
    ) {
        let n = overlap(&before_text, &after_text, scan);
        prop_assert!(n <= before_text.len() && n <= after_text.len(), "overlap exceeds string len");
        prop_assert!(after_text.is_char_boundary(n), "overlap must end on UTF-8 char boundary in after");
        let suffix_start = before_text.len().saturating_sub(n);
        prop_assert!(before_text.is_char_boundary(suffix_start), "overlap must start on UTF-8 char boundary in before");
        prop_assert_eq!(before_text.get(suffix_start..), after_text.get(..n), "overlap slices must match");

        let before = json!({ "text": before_text });
        let after = json!({ "text": after_text });
        let ops = diff_revisions(&before, &after);
        let imm = apply_immutable(Some(&before), &ops);
        let mut_res = apply(Some(before), &ops);
        prop_assert_eq!(imm.ok(), Some(after.clone()), "immutable apply must match after");
        prop_assert_eq!(mut_res.ok(), Some(after), "mutable apply must match after");
    }

    #[test]
    fn path_roundtrip_and_invalid_pointer_rejection(
        path in arb_path(),
        bad_path in arb_invalid_path_value(),
    ) {
        let encoded = serde_json::to_string(&path).expect("path serialization must succeed");
        let decoded: Path = serde_json::from_str(&encoded).expect("path deserialization must succeed");
        prop_assert_eq!(&decoded, &path, "path JSON roundtrip must preserve exact segments");

        if !path.is_empty() {
            let non_empty: NonEmptyPath = path
                .into_non_empty()
                .expect("non-empty path conversion must succeed");
            let ne_json = serde_json::to_string(&non_empty).expect("non-empty path serialization must succeed");
            let ne_decoded: NonEmptyPath = serde_json::from_str(&ne_json)
                .expect("non-empty path deserialization must succeed");
            prop_assert_eq!(&ne_decoded, &non_empty, "non-empty path roundtrip must preserve segments");

            let op = Op::Set { path: non_empty, value: json!(true) };
            let mut enc = Encoder::new();
            let mut dec = Decoder::new();
            let wire = enc.encode(std::slice::from_ref(&op));
            let wire_json = serde_json::to_string(&wire).expect("wire serialization must succeed");
            let wire_back: Vec<WireOp> = serde_json::from_str(&wire_json)
                .expect("wire deserialization must succeed");
            let ops_back = dec.decode(&wire_back).expect("wire decode must succeed");
            prop_assert_eq!(ops_back, vec![op], "wire roundtrip must preserve special path segments");
        }

        prop_assert!(
            serde_json::from_value::<Path>(bad_path.clone()).is_err(),
            "invalid path value must be rejected by Path: {bad_path}"
        );
        prop_assert!(
            serde_json::from_value::<NonEmptyPath>(bad_path.clone()).is_err(),
            "invalid path value must be rejected by NonEmptyPath: {bad_path}"
        );
    }

    #[test]
    fn untrusted_json_and_bytes_decoding_never_panics(
        val in arb_untrusted_json(),
        bytes in prop::collection::vec(any::<u8>(), 0..128),
        bad_op in arb_invalid_op_value(),
    ) {
        prop_assert!(
            serde_json::from_value::<Op>(bad_op.clone()).is_err(),
            "malformed op must be rejected: {bad_op}"
        );

        if let Ok(op) = serde_json::from_value::<Op>(val.clone()) {
            let reencoded = serde_json::to_string(&op);
            prop_assert!(reencoded.is_ok(), "parsed op must re-serialize cleanly");
        }

        if let Ok(wire_ops) = serde_json::from_value::<Vec<WireOp>>(val.clone()) {
            let mut dec = Decoder::new();
            if let Ok(ops) = dec.decode(&wire_ops) {
                drop(apply_immutable(Some(&json!({})), &ops));
            }
        }
        if let Ok(wire_op) = serde_json::from_value::<WireOp>(val) {
            prop_assert!(
                serde_json::to_string(&wire_op).is_ok(),
                "parsed wire op must re-serialize cleanly"
            );
        }

        drop(serde_json::from_slice::<Op>(&bytes));
        drop(serde_json::from_slice::<Vec<WireOp>>(&bytes));
        drop(serde_json::from_slice::<Path>(&bytes));
        drop(serde_json::from_slice::<NonEmptyPath>(&bytes));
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
        let mut tracker = track(before.clone());
        let mut change = tracker.begin_change();
        *change.state_mut() = after.clone();
        let prepared = change.prepare();
        let replayed = apply_immutable(Some(&before), prepared.ops());
        prop_assert_eq!(replayed.ok(), Some(after.clone()));
        prop_assert_eq!(prepared.value(), &after);
        let adopted = tracker.adopt(prepared);
        prop_assert!(adopted.is_ok());
        prop_assert_eq!(tracker.value(), &after);
    }

    #[test]
    fn diff_revisions_emits_permute_array_for_nested_json_permutations(
        (before_items, perm_indices) in arb_permutation_input()
    ) {
        let after_items: Vec<JsonValue> = perm_indices
            .iter()
            .filter_map(|&idx| before_items.get(idx).cloned())
            .collect();
        let before = json!({ "items": before_items });
        let after = json!({ "items": after_items });
        let ops = diff_revisions(&before, &after);
        let replayed = apply_immutable(Some(&before), &ops);
        prop_assert_eq!(replayed, Ok(after.clone()), "replayed ops must equal permuted array");
        if before == after {
            prop_assert!(ops.is_empty(), "identical array must emit no ops, got {ops:?}");
        } else {
            prop_assert_eq!(
                ops.len(),
                1,
                "pure array permutation must emit single op, got {:?}",
                ops
            );
            prop_assert!(
                matches!(ops.first(), Some(Op::PermuteArray { .. })),
                "pure array permutation must emit Op::PermuteArray, got {ops:?}"
            );
        }
    }
}

fn arb_perm_element() -> impl Strategy<Value = JsonValue> {
    let leaf = prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        Just(json!(1)),
        Just(json!(1.0)),
        Just(json!(0)),
        Just(json!(0.0)),
        Just(json!(-0.0)),
        Just(json!("1")),
        Just(json!("α中😀")),
        (-5i64..=5i64).prop_map(|n| json!(n)),
    ];
    leaf.prop_recursive(2, 16, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(JsonValue::Array),
            prop::collection::btree_map(
                prop_oneof![
                    Just("a".to_owned()),
                    Just("b".to_owned()),
                    Just("c".to_owned())
                ],
                inner,
                0..3,
            )
            .prop_map(|map| {
                let mut obj = JsonObject::new();
                for (k, v) in map {
                    obj.insert(k, v);
                }
                JsonValue::Object(obj)
            }),
        ]
    })
}

fn arb_permutation_input() -> impl Strategy<Value = (Vec<JsonValue>, Vec<usize>)> {
    prop::collection::vec(arb_perm_element(), 2..12).prop_flat_map(|items| {
        let len = items.len();
        let order: Vec<usize> = (0..len).collect();
        (Just(items), Just(order).prop_shuffle())
    })
}

#[test]
fn diff_revisions_distinguishes_int_float_and_string_in_permutations() {
    let mut obj_first = JsonObject::new();
    obj_first.insert("a".to_owned(), json!(1));
    obj_first.insert("b".to_owned(), json!(1.0));
    let mut obj_second = JsonObject::new();
    obj_second.insert("b".to_owned(), json!(1.0));
    obj_second.insert("a".to_owned(), json!(1));

    let before = json!({
        "arr": [1, 1.0, "1", true, null, JsonValue::Object(obj_first.clone()), JsonValue::Object(obj_second.clone())]
    });
    let after = json!({
        "arr": ["1", JsonValue::Object(obj_second), 1.0, null, JsonValue::Object(obj_first), 1, true]
    });
    let ops = diff_revisions(&before, &after);
    assert_eq!(ops.len(), 1, "expected single PermuteArray op, got {ops:?}");
    assert!(
        matches!(ops.first(), Some(Op::PermuteArray { .. })),
        "expected PermuteArray for mixed type permutation, got {ops:?}"
    );
    assert_eq!(
        apply_immutable(Some(&before), &ops),
        Ok(after),
        "mixed type permutation must roundtrip"
    );

    let non_perm_cases = [
        (json!([1, 2]), json!([1.0, 2])),
        (json!([1, 2]), json!(["1", 2])),
        (json!([0, 1]), json!([false, true])),
        (json!([1, 1.0]), json!([1.0, 1.0])),
    ];
    for (src, dst) in non_perm_cases {
        let diff_ops = diff_revisions(&src, &dst);
        assert!(
            !diff_ops
                .iter()
                .any(|op| matches!(op, Op::PermuteArray { .. })),
            "non-permutation {src} -> {dst} must not emit PermuteArray, got {diff_ops:?}"
        );
        assert_eq!(
            apply_immutable(Some(&src), &diff_ops),
            Ok(dst.clone()),
            "non-permutation {src} -> {dst} must still roundtrip"
        );
    }
}
