#![expect(
    clippy::expect_used,
    reason = "delta specification tests fail loudly on invalid fixture paths"
)]

use pcode_delta::{
    Decoder, DeltaError, JsonObject, JsonValue, NonEmptyPath, Op, Path, PathKey, Segment, WireOp,
    apply_immutable, diff_revisions,
};
use proptest::prelude::*;
use serde_json::json;

fn key_path(keys: &[&str]) -> NonEmptyPath {
    let segs: Vec<Segment> = keys
        .iter()
        .map(|k| Segment::Key(PathKey::try_new(*k).expect("safe key")))
        .collect();
    NonEmptyPath::try_from_segments(segs).expect("non-empty path")
}

#[test]
fn delete_missing_object_key_and_missing_parent_return_errors() {
    let base = json!({ "a": 1, "nested": { "present": true } });
    let err_root = apply_immutable(
        Some(&base),
        &[Op::Delete {
            path: key_path(&["missing"]),
        }],
    )
    .expect_err("deleting missing root key must error");
    assert!(
        matches!(err_root, DeltaError::UnresolvablePath { .. }),
        "expected UnresolvablePath, got {err_root:?}"
    );

    let err_nested = apply_immutable(
        Some(&base),
        &[Op::Delete {
            path: key_path(&["nested", "absent"]),
        }],
    )
    .expect_err("deleting missing nested key must error");
    assert!(
        matches!(err_nested, DeltaError::UnresolvablePath { .. }),
        "expected UnresolvablePath, got {err_nested:?}"
    );
}

#[test]
fn truncate_count_exceeding_unicode_scalar_count_returns_error() {
    let text = "é中😀a";
    assert_eq!(text.chars().count(), 4, "fixture has 4 Unicode scalars");
    assert_eq!(text.len(), 10, "fixture has 10 UTF-8 bytes");
    let base = json!({ "log": text });

    let exact = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path: key_path(&["log"]),
            count: 4,
        }],
    )
    .expect("truncating exact char count succeeds");
    assert_eq!(exact, json!({ "log": "" }), "exact truncate yields empty");

    let one_over = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path: key_path(&["log"]),
            count: 5,
        }],
    )
    .expect_err("truncating past char count must error");
    assert!(
        matches!(one_over, DeltaError::IndexOutOfBounds { index: 5, len: 4 }),
        "expected IndexOutOfBounds(5, 4), got {one_over:?}"
    );

    let byte_len_trap = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path: key_path(&["log"]),
            count: text.len(),
        }],
    )
    .expect_err("byte length exceeds Unicode scalar count and must error");
    assert!(
        matches!(
            byte_len_trap,
            DeltaError::IndexOutOfBounds { index: 10, len: 4 }
        ),
        "expected IndexOutOfBounds(10, 4), got {byte_len_trap:?}"
    );
}

#[test]
fn truncate_exact_multibyte_prefix_preserves_scalar_boundaries() {
    let base = json!({ "s": "αβ🚀中文!" });
    let out = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path: key_path(&["s"]),
            count: 3,
        }],
    )
    .expect("truncating 3 multibyte scalars succeeds");
    assert_eq!(out, json!({ "s": "中文!" }), "remaining suffix matches");
}

#[test]
fn truncate_emoji_boundary_covers_zero_exact_and_one_over() {
    let text = "😀a🌍b";
    let char_len = text.chars().count();
    assert_eq!(char_len, 4, "fixture must contain 4 Unicode scalar values");
    assert_eq!(text.len(), 10, "fixture must contain 10 UTF-8 bytes");
    let base = json!({ "s": text });
    let path = key_path(&["s"]);

    let zero = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path: path.clone(),
            count: 0,
        }],
    )
    .expect("truncate count 0 must succeed");
    assert_eq!(zero, base, "truncate count 0 must leave string unchanged");

    let one = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path: path.clone(),
            count: 1,
        }],
    )
    .expect("truncate count 1 must drop leading 4-byte emoji");
    assert_eq!(
        one,
        json!({ "s": "a🌍b" }),
        "count 1 must leave remaining scalars"
    );

    let exact = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path: path.clone(),
            count: char_len,
        }],
    )
    .expect("truncate count equal to char_len must succeed");
    assert_eq!(
        exact,
        json!({ "s": "" }),
        "exact truncate must yield empty string"
    );

    let over = apply_immutable(
        Some(&base),
        &[Op::TruncateString {
            path,
            count: char_len.saturating_add(1),
        }],
    )
    .expect_err("truncate count char_len + 1 must fail");
    assert_eq!(
        over,
        DeltaError::IndexOutOfBounds { index: 5, len: 4 },
        "one over char_len must report scalar bounds"
    );
}

#[test]
fn splice_out_of_bounds_index_or_remove_returns_error() {
    let base = json!({ "arr": [10, 20, 30] });
    let path = Path::from_segments(vec![Segment::Key(
        PathKey::try_new("arr").expect("safe key"),
    )]);

    let err_idx = apply_immutable(
        Some(&base),
        &[Op::SpliceArray {
            path: path.clone(),
            index: 4,
            remove: 0,
            items: vec![json!(99)],
        }],
    )
    .expect_err("index > len must error");
    assert!(
        matches!(err_idx, DeltaError::IndexOutOfBounds { index: 4, len: 3 }),
        "expected IndexOutOfBounds(4, 3), got {err_idx:?}"
    );

    let err_rem = apply_immutable(
        Some(&base),
        &[Op::SpliceArray {
            path: path.clone(),
            index: 2,
            remove: 2,
            items: vec![],
        }],
    )
    .expect_err("index + remove > len must error");
    assert!(
        matches!(err_rem, DeltaError::IndexOutOfBounds { index: 4, len: 3 }),
        "expected IndexOutOfBounds(4, 3), got {err_rem:?}"
    );

    let err_overflow = apply_immutable(
        Some(&base),
        &[Op::SpliceArray {
            path,
            index: 1,
            remove: usize::MAX,
            items: vec![],
        }],
    )
    .expect_err("index + remove overflow must error");
    assert!(
        matches!(
            err_overflow,
            DeltaError::IndexOutOfBounds {
                index: usize::MAX,
                len: 3
            }
        ),
        "expected overflow IndexOutOfBounds, got {err_overflow:?}"
    );
}

fn arb_strict_json() -> impl Strategy<Value = JsonValue> {
    let safe_key = prop_oneof![
        Just("k1".to_owned()),
        Just("k2".to_owned()),
        Just("text".to_owned()),
        Just("items".to_owned()),
        Just("nested".to_owned()),
        Just("unicode_😀".to_owned()),
    ];
    let text = prop::collection::vec(
        prop::sample::select(vec!['a', 'z', 'é', 'Ω', '中', '😀', '🚀', '\n']),
        0..20,
    )
    .prop_map(|cs| cs.into_iter().collect::<String>());
    let leaf = prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        any::<i64>().prop_map(|n| json!(n)),
        text.prop_map(JsonValue::String),
    ];
    leaf.prop_recursive(3, 24, 5, move |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..5).prop_map(JsonValue::Array),
            prop::collection::btree_map(safe_key.clone(), inner, 0..4).prop_map(|m| {
                let mut obj = JsonObject::new();
                for (k, v) in m {
                    obj.insert(k, v);
                }
                JsonValue::Object(obj)
            }),
        ]
    })
}

proptest! {
    #[test]
    fn fuzz_untrusted_bytes_never_panic_on_op_or_wire_decode(
        raw in prop::collection::vec(any::<u8>(), 0..256)
    ) {
        let _op_res: Result<Op, _> = serde_json::from_slice(&raw);
        let _wire_res: Result<WireOp, _> = serde_json::from_slice(&raw);
        if let Ok(wire) = serde_json::from_slice::<WireOp>(&raw) {
            let mut dec = Decoder::new();
            let _decoded = dec.decode(std::slice::from_ref(&wire));
        }
    }

    #[test]
    fn fuzz_diff_revisions_apply_immutable_roundtrip(
        before in arb_strict_json(),
        after in arb_strict_json(),
    ) {
        let ops = diff_revisions(&before, &after);
        let applied = apply_immutable(Some(&before), &ops);
        prop_assert_eq!(applied, Ok(after));
    }

    #[test]
    fn fuzz_truncate_past_multibyte_len_always_errors(
        chars in prop::collection::vec(
            prop::sample::select(vec!['a', 'é', '中', '😀']),
            0..16,
        ),
        extra in 1usize..16usize,
    ) {
        let s: String = chars.iter().collect();
        let count = chars.len().saturating_add(extra);
        let doc = json!({ "t": s });
        let res = apply_immutable(
            Some(&doc),
            &[Op::TruncateString {
                path: key_path(&["t"]),
                count,
            }],
        );
        prop_assert_eq!(
            res,
            Err(DeltaError::IndexOutOfBounds {
                index: count,
                len: chars.len(),
            })
        );
    }
}

#[test]
fn apply_delete_array_bounds_and_path_helpers_work() {
    let base = json!({ "arr": [10, 20, 30] });
    let idx_ok = NonEmptyPath::try_from_segments(vec![
        Segment::key("arr").expect("safe key"),
        Segment::Index(1),
    ])
    .expect("non-empty path");
    let deleted =
        apply_immutable(Some(&base), &[Op::Delete { path: idx_ok }]).expect("delete index 1");
    assert_eq!(deleted, json!({ "arr": [10, 30] }));

    let idx_oob = NonEmptyPath::try_from_segments(vec![
        Segment::key("arr").expect("safe key"),
        Segment::Index(3),
    ])
    .expect("non-empty path");
    let err = apply_immutable(Some(&base), &[Op::Delete { path: idx_oob }])
        .expect_err("index == len must fail");
    assert!(matches!(
        err,
        DeltaError::IndexOutOfBounds { index: 3, len: 3 }
    ));

    let pk = PathKey::try_new("alpha").expect("safe key");
    assert_eq!(pk.as_ref(), "alpha");
    let empty_path = Path::root();
    assert!(empty_path.is_empty());
    assert_eq!(empty_path.len(), 0);
    let one_path = Path::from_segments(vec![Segment::Key(pk)]);
    assert!(!one_path.is_empty());
    assert_eq!(one_path.len(), 1);

    let empty_perm = pcode_delta::Permutation::try_new(vec![]).expect("empty perm");
    assert!(empty_perm.is_empty());
    let non_empty_perm = pcode_delta::Permutation::try_new(vec![1, 0]).expect("valid perm");
    assert!(!non_empty_perm.is_empty());

    let tracker = pcode_delta::Tracker::new(json!({ "a": 1 }));
    let mut change = tracker.begin_change();
    if let Some(obj) = change.state_mut().as_object_mut() {
        obj.insert("b".to_owned(), json!(2));
    }
    let (val, ops) = change.prepare().into_value_and_ops();
    assert_eq!(val, json!({ "a": 1, "b": 2 }));
    assert_ne!(ops, []);
}

#[test]
fn pending_ops_append_text_folding_and_primitive_set_coalescing_hold() {
    let p_a = key_path(&["a"]);
    let p_b = key_path(&["b"]);

    let mut pending = pcode_delta::PendingOps::new();
    pending.push_append_text(&p_a, "he");
    pending.push_append_text(&p_a, "llo");
    assert_eq!(
        pending.take(),
        pcode_delta::PendingTake::Ops(vec![Op::AppendString {
            path: p_a.clone(),
            text: "hello".to_owned(),
        }])
    );

    let mut pending = pcode_delta::PendingOps::new();
    pending.push_append_text(&p_a, "x");
    pending.push_append_text(&p_b, "y");
    pending.push_append_text(&p_b, "z");
    assert_eq!(
        pending.take(),
        pcode_delta::PendingTake::Ops(vec![
            Op::AppendString {
                path: p_a.clone(),
                text: "x".to_owned(),
            },
            Op::AppendString {
                path: p_b.clone(),
                text: "yz".to_owned(),
            },
        ])
    );

    let mut pending = pcode_delta::PendingOps::new();
    pending.push(&[Op::Set {
        path: p_a.clone(),
        value: json!("s"),
    }]);
    pending.push_append_text(&p_a, "1");
    pending.push_append_text(&p_a, "2");
    assert_eq!(
        pending.take(),
        pcode_delta::PendingTake::Ops(vec![Op::Set {
            path: p_a.clone(),
            value: json!("s12"),
        }])
    );

    let mut pending = pcode_delta::PendingOps::new();
    pending.push(&[Op::Set {
        path: p_a.clone(),
        value: json!({ "k": 1 }),
    }]);
    pending.push(&[Op::Set {
        path: p_a.clone(),
        value: json!({ "k": 2 }),
    }]);
    let taken = pending.take();
    assert!(matches!(taken, pcode_delta::PendingTake::Ops(ref ops) if ops.len() == 2));

    let mut pending = pcode_delta::PendingOps::new();
    pending.push(&[Op::Set {
        path: p_a.clone(),
        value: json!(1),
    }]);
    for i in 0..=pcode_delta::MAX_PENDING_OPS {
        let key = format!("k{i}");
        let p = key_path(&[&key]);
        pending.push_append_text(&p, "v");
    }
    assert_eq!(pending.take(), pcode_delta::PendingTake::Replace);
}

#[test]
fn wire_op_parses_all_arities_and_op_rejects_trailing_elements() {
    let cases = vec![
        (
            json!(["set", 42]),
            WireOp::Set {
                path: None,
                value: json!(42),
            },
        ),
        (json!(["delete"]), WireOp::Delete { path: None }),
        (
            json!(["append", ["a"], "hi"]),
            WireOp::AppendString {
                path: Some(pcode_delta::PathRef::Inline(Path::from_segments(vec![
                    Segment::key("a").expect("safe key"),
                ]))),
                text: "hi".to_owned(),
            },
        ),
        (
            json!(["truncate", 2]),
            WireOp::TruncateString {
                path: None,
                count: 2,
            },
        ),
        (
            json!(["truncate", ["a"], 3]),
            WireOp::TruncateString {
                path: Some(pcode_delta::PathRef::Inline(Path::from_segments(vec![
                    Segment::key("a").expect("safe key"),
                ]))),
                count: 3,
            },
        ),
        (
            json!(["splice", 0, 1, [9]]),
            WireOp::SpliceArray {
                path: None,
                index: 0,
                remove: 1,
                items: vec![json!(9)],
            },
        ),
        (
            json!(["permute", [1, 0]]),
            WireOp::PermuteArray {
                path: None,
                permutation: pcode_delta::Permutation::try_new(vec![1, 0]).expect("perm"),
            },
        ),
        (
            json!(["permute", ["a"], [0, 1]]),
            WireOp::PermuteArray {
                path: Some(pcode_delta::PathRef::Inline(Path::from_segments(vec![
                    Segment::key("a").expect("safe key"),
                ]))),
                permutation: pcode_delta::Permutation::try_new(vec![0, 1]).expect("perm"),
            },
        ),
    ];
    for (raw, expected) in cases {
        let parsed: WireOp = serde_json::from_value(raw).expect("parse wire op");
        assert_eq!(parsed, expected);
    }

    let trailing_op = json!(["set", ["a"], 1, "extra"]);
    assert!(serde_json::from_value::<Op>(trailing_op).is_err());
}
