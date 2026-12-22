use pcode_delta::{
    Decoder, DeltaError, Encoder, MAX_PENDING_OPS, NonEmptyPath, Op, Path, PathRef, PendingOps,
    PendingTake, Permutation, Segment, WireOp, apply, apply_immutable, apply_immutable_batches,
    diff_revisions, is_base, is_replace, op_at, overlap, track,
};
use serde_json::json;

fn key_path(keys: &[&str]) -> Result<NonEmptyPath, DeltaError> {
    let mut segs = Vec::with_capacity(keys.len());
    for key in keys {
        segs.push(Segment::key(*key)?);
    }
    NonEmptyPath::try_from_segments(segs)
}

#[test]
fn reserved_path_segments_are_rejected() {
    assert!(matches!(
        Segment::key("__proto__"),
        Err(DeltaError::UnsafePathSegment { .. })
    ));
    assert!(matches!(
        Segment::key("constructor"),
        Err(DeltaError::UnsafePathSegment { .. })
    ));
    assert!(matches!(
        Segment::key("prototype"),
        Err(DeltaError::UnsafePathSegment { .. })
    ));
}

#[test]
fn permutation_validates_bijection() {
    let valid = Permutation::try_new(vec![2, 0, 1]);
    assert!(valid.is_ok());
    if let Ok(perm) = valid {
        assert_eq!(perm.as_slice(), &[2, 0, 1]);
    }
    assert!(matches!(
        Permutation::try_new(vec![0, 0, 1]),
        Err(DeltaError::InvalidPermutation { .. })
    ));
    assert!(matches!(
        Permutation::try_new(vec![0, 1, 3]),
        Err(DeltaError::InvalidPermutation { .. })
    ));
}

#[test]
fn apply_supports_all_seven_operations() {
    let initial = json!({
        "text": "hello",
        "drop": 1,
        "arr": [10, 20, 30],
    });
    let built = (|| -> Result<Vec<Op>, DeltaError> {
        Ok(vec![
            Op::Set {
                path: key_path(&["added"])?,
                value: json!(true),
            },
            Op::Delete {
                path: key_path(&["drop"])?,
            },
            Op::AppendString {
                path: key_path(&["text"])?,
                text: " world".to_owned(),
            },
            Op::TruncateString {
                path: key_path(&["text"])?,
                count: 6,
            },
            Op::SpliceArray {
                path: key_path(&["arr"])?.to_path(),
                index: 1,
                remove: 1,
                items: vec![json!(25), json!(26)],
            },
            Op::PermuteArray {
                path: key_path(&["arr"])?.to_path(),
                permutation: Permutation::try_new(vec![3, 2, 1, 0])?,
            },
        ])
    })();
    assert!(built.is_ok());
    if let Ok(ops) = built {
        let imm = apply_immutable(Some(&initial), &ops);
        let mut_out = apply(Some(initial.clone()), &ops);
        let expected = json!({
            "text": "world",
            "added": true,
            "arr": [30, 26, 25, 10],
        });
        assert_eq!(imm, Ok(expected.clone()));
        assert_eq!(mut_out, Ok(expected));
        assert_eq!(initial.get("text"), Some(&json!("hello")));

        let replaced = apply(imm.ok(), &[Op::ReplaceRoot(json!([1, 2]))]);
        assert_eq!(replaced, Ok(json!([1, 2])));
    }
}

#[test]
fn apply_rejects_sparse_array_growth_and_invalid_targets() {
    let initial = json!({ "xs": [1, 2] });
    let sparse_path = Segment::key("xs")
        .and_then(|k| NonEmptyPath::try_from_segments(vec![k, Segment::index(5)]));
    assert!(sparse_path.is_ok());
    if let Ok(path) = sparse_path {
        let sparse_set = Op::Set {
            path,
            value: json!(9),
        };
        assert!(matches!(
            apply(Some(initial.clone()), &[sparse_set]),
            Err(DeltaError::IndexOutOfBounds { index: 5, len: 2 })
        ));
    }

    let append_path = Segment::key("xs")
        .and_then(|k| NonEmptyPath::try_from_segments(vec![k, Segment::index(2)]));
    assert!(append_path.is_ok());
    if let Ok(path) = append_path {
        let append_one = Op::Set {
            path,
            value: json!(3),
        };
        assert_eq!(
            apply(Some(initial), &[append_one]),
            Ok(json!({ "xs": [1, 2, 3] }))
        );
    }
}

#[test]
fn apply_immutable_batches_matches_sequential_replay() {
    let initial = json!({ "log": "", "items": [] });
    let built = (|| -> Result<(Vec<Op>, Vec<Op>), DeltaError> {
        let b1 = vec![Op::AppendString {
            path: key_path(&["log"])?,
            text: "line1\n".to_owned(),
        }];
        let b2 = vec![
            Op::AppendString {
                path: key_path(&["log"])?,
                text: "line2\n".to_owned(),
            },
            Op::SpliceArray {
                path: key_path(&["items"])?.to_path(),
                index: 0,
                remove: 0,
                items: vec![json!("a"), json!("b")],
            },
        ];
        Ok((b1, b2))
    })();
    assert!(built.is_ok());
    if let Ok((b1, b2)) = built {
        let batched = apply_immutable_batches(Some(&initial), [b1.as_slice(), b2.as_slice()]);
        let step1 = apply_immutable(Some(&initial), &b1);
        let step2 = step1.and_then(|v| apply_immutable(Some(&v), &b2));
        assert_eq!(batched, step2);
    }
}

#[test]
fn op_at_lifts_replace_to_set_and_prefixes_paths() {
    let prefix = key_path(&["docs", "live"]);
    let leaf = key_path(&["text"]);
    let expected_joined = key_path(&["docs", "live", "text"]);
    assert!(prefix.is_ok() && leaf.is_ok() && expected_joined.is_ok());
    if let (Ok(prefix), Ok(leaf), Ok(expected_joined)) = (prefix, leaf, expected_joined) {
        let lifted_replace = op_at(&prefix, Op::ReplaceRoot(json!({ "ok": true })));
        assert_eq!(
            lifted_replace,
            Op::Set {
                path: prefix.clone(),
                value: json!({ "ok": true }),
            }
        );
        let lifted_append = op_at(
            &prefix,
            Op::AppendString {
                path: leaf,
                text: "!".to_owned(),
            },
        );
        assert_eq!(
            lifted_append,
            Op::AppendString {
                path: expected_joined,
                text: "!".to_owned(),
            }
        );
        assert!(is_replace(&Op::ReplaceRoot(json!(1))));
        assert!(is_base(&[Op::ReplaceRoot(json!(1))]));
        assert!(!is_base(&[lifted_append]));
    }
}

#[test]
fn overlap_and_diff_detect_streaming_and_rolling_windows() {
    assert_eq!(overlap("abcdef", "defghi", 64), 3);
    assert_eq!(overlap("abc", "xyz", 64), 0);

    let before = json!({ "out": "line1\nline2\nline3\n", "items": [1, 2, 3] });
    let after = json!({ "out": "line2\nline3\nline4\n", "items": [3, 1, 2] });
    let ops = diff_revisions(&before, &after);
    assert!(ops.iter().any(|op| matches!(op, Op::TruncateString { .. })));
    assert!(ops.iter().any(|op| matches!(op, Op::AppendString { .. })));
    assert!(ops.iter().any(|op| matches!(op, Op::PermuteArray { .. })));
    assert_eq!(apply_immutable(Some(&before), &ops), Ok(after));
}

#[test]
fn pending_ops_folds_leaves_clears_on_replace_and_overflows() {
    let paths = (key_path(&["text"]), key_path(&["n"]), key_path(&["extra"]));
    assert!(paths.0.is_ok() && paths.1.is_ok() && paths.2.is_ok());
    if let (Ok(text_path), Ok(num_path), Ok(extra_path)) = paths {
        let mut pending = PendingOps::new();
        pending.push(&[Op::AppendString {
            path: text_path.clone(),
            text: "he".to_owned(),
        }]);
        pending.push(&[
            Op::Set {
                path: num_path.clone(),
                value: json!(1),
            },
            Op::AppendString {
                path: text_path.clone(),
                text: "llo".to_owned(),
            },
        ]);
        pending.push(&[Op::Set {
            path: num_path.clone(),
            value: json!(2),
        }]);

        assert!(!pending.is_empty());
        assert_eq!(pending.len(), 2);
        assert_eq!(
            pending.take(),
            PendingTake::Ops(vec![
                Op::AppendString {
                    path: text_path,
                    text: "hello".to_owned(),
                },
                Op::Set {
                    path: num_path,
                    value: json!(2),
                },
            ])
        );
        assert!(pending.is_empty());

        let mut exact_limit = PendingOps::new();
        let at_limit: Vec<Op> = (0..MAX_PENDING_OPS)
            .filter_map(|i| {
                Segment::key(format!("k{i}")).ok().map(|s| Op::Set {
                    path: NonEmptyPath::single(s),
                    value: json!(i),
                })
            })
            .collect();
        exact_limit.push(&at_limit);
        exact_limit.push(&[Op::Set {
            path: key_path(&["k0"]).unwrap_or_else(|_| extra_path.clone()),
            value: json!(999),
        }]);
        assert_eq!(exact_limit.len(), MAX_PENDING_OPS);
        assert!(
            matches!(exact_limit.take(), PendingTake::Ops(ops) if ops.len() == MAX_PENDING_OPS)
        );

        let mut overflow = PendingOps::new();
        overflow.push(&at_limit);
        overflow.push(&[Op::Set {
            path: extra_path,
            value: json!(1),
        }]);
        assert_eq!(overflow.len(), 1);
        assert_eq!(overflow.take(), PendingTake::Replace);
    }
}

#[test]
fn wire_codec_interns_on_second_use_omits_repeated_path_and_resets_on_replace() {
    let p_res = key_path(&["msg", "text"]);
    assert!(p_res.is_ok());
    if let Ok(p) = p_res {
        let mut enc = Encoder::new();
        let mut dec = Decoder::new();

        let b1 = vec![
            Op::Set {
                path: p.clone(),
                value: json!("a"),
            },
            Op::AppendString {
                path: p.clone(),
                text: "b".to_owned(),
            },
        ];
        let w1 = enc.encode(&b1);
        assert!(matches!(
            w1.get(1),
            Some(WireOp::AppendString { path: None, .. })
        ));
        assert_eq!(dec.decode(&w1), Ok(b1));

        let b2 = vec![Op::AppendString {
            path: p.clone(),
            text: "c".to_owned(),
        }];
        let w2 = enc.encode(&b2);
        assert!(matches!(w2.first(), Some(WireOp::DefinePath { id: 0, .. })));
        assert_eq!(dec.decode(&w2), Ok(b2));

        let b3 = vec![
            Op::ReplaceRoot(json!({ "msg": { "text": "" } })),
            Op::AppendString {
                path: p,
                text: "fresh".to_owned(),
            },
        ];
        let w3 = enc.encode(&b3);
        let mut fresh_dec = Decoder::new();
        assert_eq!(fresh_dec.decode(&w3), Ok(b3.clone()));
        assert_eq!(dec.decode(&w3), Ok(b3));
    }
}

#[test]
fn wire_decoder_rejects_short_first_op_and_unknown_path_id() {
    let mut dec = Decoder::new();
    assert!(matches!(
        dec.decode(&[WireOp::Delete { path: None }]),
        Err(DeltaError::InvalidWireOp { .. })
    ));
    assert!(matches!(
        dec.decode(&[WireOp::Delete {
            path: Some(PathRef::Id(7))
        }]),
        Err(DeltaError::InvalidWireOp { .. })
    ));
    assert!(matches!(
        dec.decode(&[WireOp::Set {
            path: Some(PathRef::Inline(Path::root())),
            value: json!(1)
        }]),
        Err(DeltaError::EmptyPath)
    ));
}

#[test]
fn tracker_append_text_and_stale_adoption_rules() {
    let out_path = key_path(&["output"]);
    assert!(out_path.is_ok());
    if let Ok(path) = out_path {
        let mut tracker = track(json!({ "output": "", "count": 0 }));
        let mut c1 = tracker.begin_change();
        assert_eq!(c1.append_text(path.clone(), "hello "), Ok(()));
        assert_eq!(c1.append_text(path.clone(), "world"), Ok(()));
        let p1 = c1.prepare();

        let mut c2 = tracker.begin_change();
        if let Some(obj) = c2.state_mut().as_object_mut() {
            obj.insert("count".to_owned(), json!(1));
        }
        let p2 = c2.prepare();

        assert_eq!(
            p1.ops(),
            &[Op::AppendString {
                path,
                text: "hello world".to_owned(),
            }]
        );
        assert_eq!(tracker.adopt(p1), Ok(()));
        assert_eq!(tracker.revision(), 1);
        assert_eq!(
            tracker.value(),
            &json!({ "output": "hello world", "count": 0 })
        );

        assert!(matches!(
            tracker.adopt(p2),
            Err(DeltaError::InvalidAdoption { .. })
        ));

        let same_replace = tracker.prepare_replace(json!({ "output": "hello world", "count": 0 }));
        assert_eq!(same_replace.ops(), []);
        assert_eq!(tracker.adopt(same_replace), Ok(()));
        assert_eq!(tracker.revision(), 2);

        let other_tracker = track(json!({ "output": "x" }));
        let foreign = other_tracker.prepare_replace(json!({ "output": "y" }));
        assert!(matches!(
            tracker.adopt(foreign),
            Err(DeltaError::InvalidAdoption { .. })
        ));
    }
}

#[test]
fn cloned_tracker_gets_distinct_identity_and_rejects_cross_adoption() {
    let mut t1 = pcode_delta::Tracker::new(serde_json::json!({ "text": "a" }));
    let mut t2 = t1.clone();
    let mut ch = t1.begin_change();
    let path = NonEmptyPath::single(Segment::key("text").expect("key"));
    ch.append_text(path, "b").expect("append");
    let prepared = ch.prepare();
    assert!(
        matches!(
            t2.adopt(prepared.clone()),
            Err(DeltaError::InvalidAdoption { .. })
        ),
        "cloned tracker must reject prepared change from original tracker"
    );
    t1.adopt(prepared)
        .expect("original tracker adopts its own prepared change");
    assert_eq!(t1.value(), &serde_json::json!({ "text": "ab" }));
}

#[test]
fn pending_ops_push_enforces_max_pending_ops_on_first_batch() {
    let mut pending = PendingOps::new();
    let path = NonEmptyPath::single(Segment::key("k").expect("key"));
    let oversized: Vec<Op> = (0..=MAX_PENDING_OPS)
        .map(|i| Op::Set {
            path: path.clone(),
            value: serde_json::json!(i),
        })
        .collect();
    pending.push(&oversized);
    assert_eq!(
        pending.take(),
        PendingTake::Replace,
        "single batch exceeding MAX_PENDING_OPS must collapse to Replace"
    );
}
