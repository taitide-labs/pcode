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
