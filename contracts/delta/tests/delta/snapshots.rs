use pcode_delta::{DeltaError, Encoder, NonEmptyPath, Op, Permutation, Segment};
use serde_json::json;

#[test]
fn op_tuple_serialization_matches_golden_format() {
    let built = (|| -> Result<Vec<Op>, DeltaError> {
        let p_text =
            NonEmptyPath::try_from_segments(vec![Segment::key("msg")?, Segment::key("text")?])?;
        let p_arr = NonEmptyPath::single(Segment::key("items")?).to_path();
        Ok(vec![
            Op::ReplaceRoot(json!({ "ok": true })),
            Op::Set {
                path: p_text.clone(),
                value: json!("hi"),
            },
            Op::Delete {
                path: p_text.clone(),
            },
            Op::AppendString {
                path: p_text.clone(),
                text: "!".to_owned(),
            },
            Op::TruncateString {
                path: p_text,
                count: 2,
            },
            Op::SpliceArray {
                path: p_arr.clone(),
                index: 1,
                remove: 0,
                items: vec![json!(42)],
            },
            Op::PermuteArray {
                path: p_arr,
                permutation: Permutation::try_new(vec![1, 0])?,
            },
        ])
    })();
    assert!(built.is_ok(), "building golden op sequence must succeed");
    if let Ok(ops) = built {
        insta::assert_json_snapshot!("delta_op_tuple_wire_format", ops);
    }
}

#[test]
fn wire_op_interning_and_short_form_matches_golden_format() {
    let p_res = (|| -> Result<NonEmptyPath, DeltaError> {
        NonEmptyPath::try_from_segments(vec![Segment::key("msg")?, Segment::key("text")?])
    })();
    assert!(p_res.is_ok(), "building wire op path must succeed");
    if let Ok(p) = p_res {
        let mut enc = Encoder::new();
        let w1 = enc.encode(&[
            Op::Set {
                path: p.clone(),
                value: json!("a"),
            },
            Op::AppendString {
                path: p.clone(),
                text: "b".to_owned(),
            },
        ]);
        let w2 = enc.encode(&[Op::AppendString {
            path: p,
            text: "c".to_owned(),
        }]);

        insta::assert_json_snapshot!(
            "delta_wire_op_interning_and_short_form",
            json!({ "batch1": w1, "batch2": w2 })
        );
    }
}
