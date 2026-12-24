use pcode_delta::{
    Decoder, DeltaError, JsonObject, JsonValue, NonEmptyPath, Op, Path, PathKey, RESERVED_SEGMENTS,
    Segment, WireOp, apply_immutable, diff_revisions, overlap,
};
use serde_json::json;

fn key_path(keys: &[&str]) -> Result<NonEmptyPath, DeltaError> {
    let mut segs = Vec::with_capacity(keys.len());
    for key in keys {
        segs.push(Segment::key(*key)?);
    }
    NonEmptyPath::try_from_segments(segs)
}

fn obj_with_entry(key: &str, value: JsonValue) -> JsonValue {
    let mut map = JsonObject::new();
    map.insert(key.to_owned(), value);
    JsonValue::Object(map)
}

fn assert_no_reserved_path_segments(ops: &[Op], context: &str) {
    for op in ops {
        let path_slice: &[Segment] = match op {
            Op::ReplaceRoot(_) => &[],
            Op::Set { path, .. }
            | Op::Delete { path }
            | Op::AppendString { path, .. }
            | Op::TruncateString { path, .. } => {
                assert!(
                    !path.tail().iter().chain(std::iter::once(path.head())).any(|seg| {
                        matches!(seg, Segment::Key(k) if RESERVED_SEGMENTS.contains(&k.as_str()))
                    }),
                    "{context}: emitted op path must never contain reserved segment: {op:?}"
                );
                continue;
            }
            Op::SpliceArray { path, .. } | Op::PermuteArray { path, .. } => path.as_slice(),
        };
        assert!(
            !path_slice.iter().any(|seg| {
                matches!(seg, Segment::Key(k) if RESERVED_SEGMENTS.contains(&k.as_str()))
            }),
            "{context}: emitted op path must never contain reserved segment: {op:?}"
        );
    }
}

#[test]
fn overlap_next_char_boundary_handles_2_3_4_byte_sequences_at_scan_edge() {
    let samples = [("2-byte", "é"), ("3-byte", "中"), ("4-byte", "😀")];
    for (label, ch) in samples {
        let ch_len = ch.len();
        let tail = "TAIL_MARKER_xyz";
        let before = format!("prefix_{ch}{tail}");
        let after = format!("{ch}{tail}_more");

        let exact_scan = ch_len.saturating_add(tail.len());
        let expected_exact = exact_scan;
        assert_eq!(
            overlap(&before, &after, exact_scan),
            expected_exact,
            "{label}: scan landing on byte 0 of multibyte char must include full overlap"
        );

        let after_tail = format!("{tail}_more");
        for interior in 1..ch_len {
            let scan = tail.len().saturating_add(interior);
            assert_eq!(
                overlap(&before, &after_tail, scan),
                tail.len(),
                "{label}: scan landing on interior byte {interior} must advance to next char boundary"
            );
            assert_eq!(
                overlap(&before, &after, scan),
                0,
                "{label}: overlap requiring truncated char at interior byte {interior} must be 0"
            );
        }
    }
}

#[test]
fn overlap_prev_char_boundary_handles_2_3_4_byte_sequences_at_probe_edge() {
    let probe_bytes = 64usize;
    let samples = [("2-byte", "é"), ("3-byte", "中"), ("4-byte", "😀")];
    let false_prefix = "Z".repeat(12);
    let suffix = "_END_SEGMENT_TAIL_DATA";

    for (label, ch) in samples {
        let ch_len = ch.len();
        for start_offset in probe_bytes.saturating_sub(ch_len).saturating_add(1)..probe_bytes {
            let pad_len = start_offset.saturating_sub(1);
            let head = format!("Z{}", "a".repeat(pad_len));
            assert_eq!(
                head.len(),
                start_offset,
                "{label}: head length must place multibyte char at byte {start_offset}"
            );
            let overlap_body = format!("{head}{ch}{suffix}");
            assert!(
                overlap_body.len() > probe_bytes,
                "{label}: overlap body must exceed PROBE_BYTES"
            );
            assert!(
                !overlap_body.is_char_boundary(probe_bytes),
                "{label}: byte index {probe_bytes} must fall strictly inside multibyte char"
            );
            let before = format!("{false_prefix}{overlap_body}");
            let after = format!("{overlap_body}_NEXT");
            assert_eq!(
                overlap(&before, &after, 65_536),
                overlap_body.len(),
                "{label}: prev_char_boundary must handle char straddling byte {probe_bytes} starting at {start_offset}"
            );
        }
    }
}

#[test]
fn overlap_falls_back_to_first_char_probe_for_short_multibyte_overlap() {
    let probe_bytes = 64usize;
    let samples = [("2-byte", "é"), ("3-byte", "中"), ("4-byte", "😀")];
    for (label, ch) in samples {
        let overlap_body = format!("{ch}short_overlap!");
        let before = format!("header_{overlap_body}");
        let pad_len = probe_bytes
            .saturating_sub(overlap_body.len())
            .saturating_sub(1);
        let after = format!("{overlap_body}{}{ch}trailer", "x".repeat(pad_len));
        assert!(
            after.len() > probe_bytes,
            "{label}: after must exceed PROBE_BYTES to exercise fallback"
        );
        assert_eq!(
            overlap(&before, &after, 65_536),
            overlap_body.len(),
            "{label}: short multibyte overlap must fall back to first char probe"
        );
    }
}

#[test]
fn diff_strings_sliding_window_multibyte_truncates_by_char_count_not_bytes() {
    let cases = [
        ("2-byte", "ééé", "ññ", "üü", 3usize),
        ("3-byte", "中文", "测试", "新增", 2usize),
        ("4-byte", "😀🚀", "🔥✨", "🎉", 2usize),
    ];
    let log_path = key_path(&["log"]).expect("log path must be safe");

    for (label, dropped, shared, added, expected_chars) in cases {
        let before_str = format!("{dropped}{shared}");
        let after_str = format!("{shared}{added}");
        let before = obj_with_entry("log", JsonValue::String(before_str));
        let after = obj_with_entry("log", JsonValue::String(after_str));

        let ops = diff_revisions(&before, &after);
        assert_eq!(
            ops,
            vec![
                Op::TruncateString {
                    path: log_path.clone(),
                    count: expected_chars,
                },
                Op::AppendString {
                    path: log_path.clone(),
                    text: added.to_owned(),
                },
            ],
            "{label}: diff must truncate by char count ({expected_chars}) and append suffix"
        );
        assert_eq!(
            apply_immutable(Some(&before), &ops),
            Ok(after),
            "{label}: apply must roundtrip multibyte sliding window"
        );

        let truncate_only_after = obj_with_entry("log", JsonValue::String(shared.to_owned()));
        let truncate_ops = diff_revisions(&before, &truncate_only_after);
        assert_eq!(
            truncate_ops,
            vec![Op::TruncateString {
                path: log_path.clone(),
                count: expected_chars,
            }],
            "{label}: truncate-only diff must emit only TruncateString"
        );
        assert_eq!(
            apply_immutable(Some(&before), &truncate_ops),
            Ok(truncate_only_after),
            "{label}: truncate-only diff must roundtrip"
        );
    }

    let append_before = obj_with_entry("log", JsonValue::String("你好".to_owned()));
    let append_after = obj_with_entry("log", JsonValue::String("你好😀".to_owned()));
    let append_ops = diff_revisions(&append_before, &append_after);
    assert_eq!(
        append_ops,
        vec![Op::AppendString {
            path: log_path,
            text: "😀".to_owned(),
        }],
        "multibyte append must emit single AppendString"
    );
    assert_eq!(
        apply_immutable(Some(&append_before), &append_ops),
        Ok(append_after),
        "multibyte append must roundtrip"
    );
}

#[test]
fn diff_strings_sliding_window_across_default_scan_boundary_multibyte() {
    let default_scan = 65_536usize;
    let log_path = key_path(&["log"]).expect("log path must be safe");
    for (label, ch) in [("2-byte", "é"), ("3-byte", "中"), ("4-byte", "😀")] {
        let prefix = "p".repeat(10);
        let shared = format!(
            "{ch}{}",
            "s".repeat(default_scan.saturating_sub(ch.len()).saturating_sub(1))
        );
        let before_str = format!("{prefix}{shared}");
        let added = format!("{ch}_tail");
        let after_str = format!("{shared}{added}");
        let before = obj_with_entry("log", JsonValue::String(before_str));
        let after = obj_with_entry("log", JsonValue::String(after_str));

        let ops = diff_revisions(&before, &after);
        assert_eq!(
            ops,
            vec![
                Op::TruncateString {
                    path: log_path.clone(),
                    count: prefix.chars().count(),
                },
                Op::AppendString {
                    path: log_path.clone(),
                    text: added,
                },
            ],
            "{label}: sliding window at DEFAULT_OVERLAP_SCAN boundary must emit truncate+append"
        );
        assert_eq!(
            apply_immutable(Some(&before), &ops),
            Ok(after),
            "{label}: apply must roundtrip default scan boundary sliding window"
        );
    }
}

#[test]
fn diff_objects_unsafe_keys_at_root_fallback_semantics() {
    for unsafe_key in RESERVED_SEGMENTS {
        let before_empty = json!({ "safe": 1 });
        let after_added = json!({ "safe": 1, unsafe_key: { "polluted": true } });
        let add_ops = diff_revisions(&before_empty, &after_added);
        assert_eq!(
            add_ops,
            vec![Op::ReplaceRoot(after_added.clone())],
            "adding {unsafe_key} at root must fall back to ReplaceRoot"
        );
        assert_no_reserved_path_segments(&add_ops, "root add");
        assert_eq!(
            apply_immutable(Some(&before_empty), &add_ops),
            Ok(after_added.clone()),
            "root add {unsafe_key} must roundtrip"
        );

        let remove_ops = diff_revisions(&after_added, &before_empty);
        assert_eq!(
            remove_ops,
            vec![Op::ReplaceRoot(before_empty.clone())],
            "removing {unsafe_key} at root must fall back to ReplaceRoot"
        );
        assert_no_reserved_path_segments(&remove_ops, "root remove");
        assert_eq!(
            apply_immutable(Some(&after_added), &remove_ops),
            Ok(before_empty),
            "root remove {unsafe_key} must roundtrip"
        );

        let after_modified = json!({ "safe": 1, unsafe_key: { "polluted": false } });
        let mod_ops = diff_revisions(&after_added, &after_modified);
        assert_eq!(
            mod_ops,
            vec![Op::ReplaceRoot(after_modified.clone())],
            "modifying {unsafe_key} at root must fall back to ReplaceRoot"
        );
        assert_no_reserved_path_segments(&mod_ops, "root modify");
        assert_eq!(
            apply_immutable(Some(&after_added), &mod_ops),
            Ok(after_modified),
            "root modify {unsafe_key} must roundtrip"
        );

        let after_safe_change = json!({ "safe": 2, unsafe_key: { "polluted": true } });
        let safe_ops = diff_revisions(&after_added, &after_safe_change);
        assert_eq!(
            safe_ops,
            vec![Op::Set {
                path: key_path(&["safe"]).expect("safe path must be valid"),
                value: json!(2),
            }],
            "unchanged {unsafe_key} at root must not prevent fine-grained sibling diff"
        );
        assert_eq!(
            apply_immutable(Some(&after_added), &safe_ops),
            Ok(after_safe_change),
            "sibling diff alongside unchanged {unsafe_key} must roundtrip"
        );
    }
}

#[test]
fn diff_objects_unsafe_keys_in_nested_objects_fallback_semantics() {
    for unsafe_key in RESERVED_SEGMENTS {
        let nested_before = json!({ "meta": { "safe": "a" }, "other": 0 });
        let nested_after = json!({ "meta": { "safe": "a", unsafe_key: 1 }, "other": 0 });
        let nested_add = diff_revisions(&nested_before, &nested_after);
        assert_eq!(
            nested_add,
            vec![Op::Set {
                path: key_path(&["meta"]).expect("meta path must be valid"),
                value: json!({ "safe": "a", unsafe_key: 1 }),
            }],
            "adding {unsafe_key} in nested object must replace parent object only"
        );
        assert_no_reserved_path_segments(&nested_add, "nested add");
        assert_eq!(
            apply_immutable(Some(&nested_before), &nested_add),
            Ok(nested_after.clone()),
            "nested add {unsafe_key} must roundtrip"
        );

        let nested_remove = diff_revisions(&nested_after, &nested_before);
        assert_eq!(
            nested_remove,
            vec![Op::Set {
                path: key_path(&["meta"]).expect("meta path must be valid"),
                value: json!({ "safe": "a" }),
            }],
            "removing {unsafe_key} in nested object must replace parent object only"
        );
        assert_no_reserved_path_segments(&nested_remove, "nested remove");
        assert_eq!(
            apply_immutable(Some(&nested_after), &nested_remove),
            Ok(nested_before),
            "nested remove {unsafe_key} must roundtrip"
        );

        let nested_safe_after = json!({ "meta": { "safe": "b", unsafe_key: 1 }, "other": 0 });
        let nested_safe = diff_revisions(&nested_after, &nested_safe_after);
        assert_eq!(
            nested_safe,
            vec![Op::Set {
                path: key_path(&["meta", "safe"]).expect("meta.safe path must be valid"),
                value: json!("b"),
            }],
            "unchanged {unsafe_key} in nested object must allow sibling leaf diff"
        );
        assert_eq!(
            apply_immutable(Some(&nested_after), &nested_safe),
            Ok(nested_safe_after),
            "nested sibling diff alongside {unsafe_key} must roundtrip"
        );
    }
}

#[test]
fn diff_arrays_with_unsafe_key_items_fallback_and_permute() {
    for unsafe_key in RESERVED_SEGMENTS {
        let item_path = NonEmptyPath::try_from_segments(vec![
            Segment::key("items").expect("items key must be safe"),
            Segment::index(1),
        ])
        .expect("array item path must be non-empty");
        let sibling_path = item_path.join_non_empty(&key_path(&["ok"]).expect("ok path valid"));

        let before = json!({
            "items": [
                { "id": 0 },
                { "ok": 1 },
                { "id": 2 },
            ]
        });
        let after_item_unsafe = json!({
            "items": [
                { "id": 0 },
                { "ok": 1, unsafe_key: "x" },
                { "id": 2 },
            ]
        });
        let ops = diff_revisions(&before, &after_item_unsafe);
        assert_eq!(
            ops,
            vec![Op::Set {
                path: item_path,
                value: json!({ "ok": 1, unsafe_key: "x" }),
            }],
            "single array item gaining {unsafe_key} must emit Set at item path"
        );
        assert_no_reserved_path_segments(&ops, "array item add");
        assert_eq!(
            apply_immutable(Some(&before), &ops),
            Ok(after_item_unsafe.clone()),
            "array item gaining {unsafe_key} must roundtrip"
        );

        let after_item_safe = json!({
            "items": [
                { "id": 0 },
                { "ok": 2, unsafe_key: "x" },
                { "id": 2 },
            ]
        });
        let safe_ops = diff_revisions(&after_item_unsafe, &after_item_safe);
        assert_eq!(
            safe_ops,
            vec![Op::Set {
                path: sibling_path,
                value: json!(2),
            }],
            "array item with unchanged {unsafe_key} must diff safe sibling field"
        );
        assert_eq!(
            apply_immutable(Some(&after_item_unsafe), &safe_ops),
            Ok(after_item_safe.clone()),
            "array item safe sibling diff must roundtrip"
        );

        let reordered = json!({
            "items": [
                { "id": 2 },
                { "id": 0 },
                { "ok": 2, unsafe_key: "x" },
            ]
        });
        let perm_ops = diff_revisions(&after_item_safe, &reordered);
        assert!(
            matches!(perm_ops.as_slice(), [Op::PermuteArray { .. }]),
            "reordering array items with {unsafe_key} must emit PermuteArray, got {perm_ops:?}"
        );
        assert_no_reserved_path_segments(&perm_ops, "array permute");
        assert_eq!(
            apply_immutable(Some(&after_item_safe), &perm_ops),
            Ok(reordered),
            "reordering array items with {unsafe_key} must roundtrip"
        );

        let multi_after = json!({
            "items": [
                { unsafe_key: 1 },
                { unsafe_key: 2 },
                { "id": 2 },
            ]
        });
        let splice_ops = diff_revisions(&before, &multi_after);
        assert!(
            matches!(splice_ops.as_slice(), [Op::SpliceArray { .. }]),
            "modifying multiple array items with {unsafe_key} must emit SpliceArray, got {splice_ops:?}"
        );
        assert_no_reserved_path_segments(&splice_ops, "array splice");
        assert_eq!(
            apply_immutable(Some(&before), &splice_ops),
            Ok(multi_after),
            "splicing array items with {unsafe_key} must roundtrip"
        );
    }
}

#[test]
fn unsafe_path_keys_rejected_across_op_wire_and_path_deserialization() {
    for unsafe_key in RESERVED_SEGMENTS.into_iter().chain(std::iter::once("")) {
        assert!(
            matches!(
                PathKey::try_new(unsafe_key),
                Err(DeltaError::UnsafePathSegment { .. })
            ),
            "PathKey::try_new must reject {unsafe_key}"
        );
        assert!(
            serde_json::from_value::<Path>(json!(["ok", unsafe_key])).is_err(),
            "Path deserialization must reject {unsafe_key}"
        );
        assert!(
            serde_json::from_value::<NonEmptyPath>(json!([unsafe_key])).is_err(),
            "NonEmptyPath deserialization must reject {unsafe_key}"
        );
        assert!(
            serde_json::from_value::<Op>(json!(["set", [unsafe_key], 1])).is_err(),
            "Op deserialization must reject {unsafe_key} in set path"
        );
        assert!(
            serde_json::from_value::<Op>(json!(["delete", ["a", unsafe_key]])).is_err(),
            "Op deserialization must reject {unsafe_key} in delete path"
        );
        assert!(
            serde_json::from_value::<WireOp>(json!(["define", 0, [unsafe_key]])).is_err(),
            "WireOp define must reject {unsafe_key}"
        );
        assert!(
            serde_json::from_value::<WireOp>(json!(["append", ["a", unsafe_key], "x"])).is_err(),
            "WireOp append must reject {unsafe_key}"
        );
    }

    let safe_set_with_unsafe_value: Op =
        serde_json::from_value(json!(["set", ["payload"], { "__proto__": { "a": 1 } }]))
            .expect("safe path carrying unsafe key inside value payload must deserialize");
    assert_eq!(
        apply_immutable(Some(&json!({})), &[safe_set_with_unsafe_value]),
        Ok(json!({ "payload": { "__proto__": { "a": 1 } } })),
        "unsafe key inside value payload must roundtrip untouched"
    );
}

#[test]
fn wire_decoder_rejects_short_op_after_define_and_id_cleared_by_replace() {
    let mut dec = Decoder::new();
    let define_then_short = vec![
        WireOp::DefinePath {
            id: 0,
            path: key_path(&["a"]).expect("a path valid").to_path(),
        },
        WireOp::Delete { path: None },
    ];
    assert!(
        matches!(
            dec.decode(&define_then_short),
            Err(DeltaError::InvalidWireOp { .. })
        ),
        "DefinePath must not populate previous path for shortened wire op"
    );

    let cleared = vec![
        WireOp::DefinePath {
            id: 1,
            path: key_path(&["a"]).expect("a path valid").to_path(),
        },
        WireOp::ReplaceRoot(json!({})),
        WireOp::Delete {
            path: Some(pcode_delta::PathRef::Id(1)),
        },
    ];
    assert!(
        matches!(dec.decode(&cleared), Err(DeltaError::InvalidWireOp { .. })),
        "ReplaceRoot must clear wire path dictionary"
    );
}

#[test]
fn diff_revisions_overflow_collapses_to_replace_root() {
    let mut before = JsonObject::new();
    let mut after = JsonObject::new();
    for idx in 0..4_100usize {
        before.insert(format!("k{idx}"), json!(0));
        after.insert(format!("k{idx}"), json!(1));
    }
    let before_val = JsonValue::Object(before);
    let after_val = JsonValue::Object(after);
    let ops = diff_revisions(&before_val, &after_val);
    assert_eq!(
        ops,
        vec![Op::ReplaceRoot(after_val.clone())],
        "diff exceeding MAX_DELTA_OPERATIONS must collapse to single ReplaceRoot"
    );
    assert_eq!(
        apply_immutable(Some(&before_val), &ops),
        Ok(after_val),
        "collapsed ReplaceRoot must reproduce after value"
    );
}
