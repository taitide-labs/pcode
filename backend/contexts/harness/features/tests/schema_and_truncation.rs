use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::OutputRetain;
use pcode_harness_features::automations::tool_call::{
    ResolvedOutputLimits, ToolArgumentError, truncate_output, validate_arguments_against_schema,
    validate_value_against_schema,
};
use proptest::prelude::*;
use serde_json::json;

fn arb_json_value() -> impl Strategy<Value = JsonValue> {
    let leaf = prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        (-10_000i64..10_000i64).prop_map(JsonValue::from),
        ".{0,16}".prop_map(JsonValue::String),
    ];
    leaf.prop_recursive(4, 32, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..5).prop_map(JsonValue::Array),
            prop::collection::btree_map("[a-z]{1,6}", inner, 0..5).prop_map(|map| {
                let mut obj = JsonObject::new();
                for (k, v) in map {
                    obj.insert(k, v);
                }
                JsonValue::Object(obj)
            }),
        ]
    })
}

#[test]
fn validate_arguments_covers_all_json_schema_types_and_constraints() {
    let schema = json!({
        "type": "object",
        "required": ["s", "n", "i", "b", "a", "o", "z", "u"],
        "additionalProperties": false,
        "properties": {
            "s": { "type": "string", "minLength": 2, "maxLength": 5 },
            "n": { "type": "number", "minimum": 0.5, "maximum": 10.5 },
            "i": { "type": "integer", "enum": [1, 2, 3] },
            "b": { "type": "boolean", "const": true },
            "a": { "type": "array", "minItems": 1, "maxItems": 2, "items": { "type": "string" } },
            "o": { "type": "object", "required": ["k"], "properties": { "k": { "type": "integer" } } },
            "z": { "type": "null" },
            "u": { "type": ["string", "null"] }
        }
    });

    let valid_args = json!({
        "s": "abc",
        "n": 3.5,
        "i": 2,
        "b": true,
        "a": ["ok"],
        "o": { "k": 7 },
        "z": null,
        "u": null
    })
    .as_object()
    .expect("valid object")
    .clone();
    assert!(
        validate_arguments_against_schema(&valid_args, &schema).is_ok(),
        "valid object matching all JSON Schema types must pass"
    );

    let mut missing = valid_args.clone();
    let _removed = missing.remove("s");
    assert_eq!(
        validate_arguments_against_schema(&missing, &schema),
        Err(ToolArgumentError::MissingRequired {
            field: "s".to_owned()
        }),
        "missing required field must fail with MissingRequired"
    );

    let mut bad_int = valid_args.clone();
    bad_int.insert("i".to_owned(), json!(1.5));
    assert_eq!(
        validate_arguments_against_schema(&bad_int, &schema),
        Err(ToolArgumentError::TypeMismatch {
            field: "i".to_owned(),
            expected: "integer".to_owned()
        }),
        "float for integer field must fail with TypeMismatch"
    );

    let mut bad_union = valid_args.clone();
    bad_union.insert("u".to_owned(), json!(42));
    assert_eq!(
        validate_arguments_against_schema(&bad_union, &schema),
        Err(ToolArgumentError::TypeMismatch {
            field: "u".to_owned(),
            expected: "string | null".to_owned()
        }),
        "non-matching union type must fail with TypeMismatch"
    );

    let mut extra_prop = valid_args.clone();
    extra_prop.insert("unknown".to_owned(), json!(1));
    assert!(
        matches!(
            validate_arguments_against_schema(&extra_prop, &schema),
            Err(ToolArgumentError::ConstraintViolation { .. })
        ),
        "additionalProperties=false must reject undeclared field"
    );

    let mut bad_nested = valid_args.clone();
    bad_nested.insert("o".to_owned(), json!({ "k": "not-int" }));
    assert_eq!(
        validate_arguments_against_schema(&bad_nested, &schema),
        Err(ToolArgumentError::TypeMismatch {
            field: "o.k".to_owned(),
            expected: "integer".to_owned()
        }),
        "nested object type mismatch must report dotted path"
    );

    let mut bad_item = valid_args;
    bad_item.insert("a".to_owned(), json!(["ok", 123]));
    assert_eq!(
        validate_arguments_against_schema(&bad_item, &schema),
        Err(ToolArgumentError::TypeMismatch {
            field: "a[1]".to_owned(),
            expected: "string".to_owned()
        }),
        "array item type mismatch must report indexed path"
    );
}

proptest! {
    #[test]
    fn validate_value_against_arbitrary_schema_never_panics(
        val in arb_json_value(),
        schema in arb_json_value(),
    ) {
        let _res = validate_value_against_schema(&val, &schema);
        if let JsonValue::Object(obj) = &val {
            let _obj_res = validate_arguments_against_schema(obj, &schema);
        }
    }
}

#[test]
fn truncate_output_exact_50kib_and_2000_lines_boundaries() {
    let default_limits = ResolvedOutputLimits::default();
    assert_eq!(
        default_limits.max_bytes,
        50 * 1_024,
        "default max_bytes must be 50 KiB"
    );
    assert_eq!(
        default_limits.max_lines, 2_000,
        "default max_lines must be 2,000"
    );
    assert_eq!(
        default_limits.retain,
        OutputRetain::Tail,
        "default retain must be Tail"
    );

    let exact_bytes = "a".repeat(50 * 1_024);
    let exact_bytes_out = truncate_output(&exact_bytes, default_limits);
    assert_eq!(
        exact_bytes_out.dropped_bytes, 0,
        "exactly 50 KiB must not be truncated"
    );
    assert_eq!(
        exact_bytes_out.text.len(),
        50 * 1_024,
        "exactly 50 KiB text length must remain intact"
    );

    let over_by_one_byte = "a".repeat(50 * 1_024 + 1);
    let over_bytes_out = truncate_output(&over_by_one_byte, default_limits);
    assert_eq!(
        over_bytes_out.dropped_bytes, 1,
        "50 KiB + 1 byte must drop exactly 1 byte"
    );
    assert_eq!(
        over_bytes_out.text.len(),
        50 * 1_024,
        "truncated text must be at most 50 KiB"
    );

    let exact_2000_lines = (1..=2_000)
        .map(|n| format!("L{n}"))
        .collect::<Vec<_>>()
        .join("\n");
    let exact_lines_out = truncate_output(&exact_2000_lines, default_limits);
    assert_eq!(
        exact_lines_out.dropped_lines, 0,
        "exactly 2,000 lines must not be truncated"
    );
    assert_eq!(
        exact_lines_out.dropped_bytes, 0,
        "exactly 2,000 lines under 50 KiB must drop 0 bytes"
    );

    let lines_2001 = (1..=2_001)
        .map(|n| format!("L{n}"))
        .collect::<Vec<_>>()
        .join("\n");
    let over_lines_tail = truncate_output(&lines_2001, default_limits);
    assert_eq!(
        over_lines_tail.dropped_lines, 1,
        "2,001 lines must drop exactly 1 line"
    );
    assert!(
        over_lines_tail.text.starts_with("L2\n"),
        "Tail retention must drop the oldest line L1"
    );
    assert!(
        over_lines_tail.text.ends_with("L2001"),
        "Tail retention must keep the newest line L2001"
    );

    let head_limits = ResolvedOutputLimits {
        retain: OutputRetain::Head,
        ..default_limits
    };
    let over_lines_head = truncate_output(&lines_2001, head_limits);
    assert_eq!(
        over_lines_head.dropped_lines, 1,
        "Head retention on 2,001 lines must drop exactly 1 line"
    );
    assert!(
        over_lines_head.text.starts_with("L1\n"),
        "Head retention must keep the first line L1"
    );
    assert!(
        over_lines_head.text.ends_with("L2000"),
        "Head retention must stop at line L2000"
    );
}

#[test]
fn truncate_output_multibyte_utf8_respects_char_boundaries_for_head_and_tail() {
    let text = "你好世界";
    assert_eq!(text.len(), 12, "4 CJK chars must be 12 UTF-8 bytes");

    let head = truncate_output(
        text,
        ResolvedOutputLimits {
            max_bytes: 5,
            max_lines: 10,
            retain: OutputRetain::Head,
        },
    );
    assert_eq!(
        head.text, "你",
        "Head truncation at 5 bytes must floor to char boundary at 3 bytes"
    );
    assert_eq!(
        head.dropped_bytes, 9,
        "Head truncation must report 9 dropped bytes"
    );

    let tail = truncate_output(
        text,
        ResolvedOutputLimits {
            max_bytes: 5,
            max_lines: 10,
            retain: OutputRetain::Tail,
        },
    );
    assert_eq!(
        tail.text, "界",
        "Tail truncation at 5 bytes must ceil start offset to char boundary at 9 bytes"
    );
    assert_eq!(
        tail.dropped_bytes, 9,
        "Tail truncation must report 9 dropped bytes"
    );

    let tiny_tail = truncate_output(
        "你",
        ResolvedOutputLimits {
            max_bytes: 2,
            max_lines: 10,
            retain: OutputRetain::Tail,
        },
    );
    assert_eq!(
        tiny_tail.text, "",
        "Tail truncation smaller than a single char must produce empty valid UTF-8"
    );
    assert_eq!(
        tiny_tail.dropped_bytes, 3,
        "all 3 bytes of the single char must be reported dropped"
    );
}
