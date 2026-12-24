use pcode_contracts_core::BoxFuture;
use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    ExtensionError, OutputRetain, ToolDescriptor, ToolExecutionContext, ToolExecutionOutput,
    ToolHandler, WrappedToolChain,
};
use pcode_harness_features::ResolvedTool;
use pcode_harness_features::automations::tool_call::{
    CompiledJsonSchema, ResolvedOutputLimits, ToolArgumentError, compile_tool_schema,
    truncate_output, validate_arguments_against_schema, validate_value_against_schema,
};
use proptest::prelude::*;
use serde_json::json;
use std::sync::Arc;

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

struct SchemaStubTool {
    parameters_schema: JsonValue,
    structured_output_schema: Option<JsonValue>,
}

impl ToolHandler for SchemaStubTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "schema_stub".to_owned(),
            description: "schema test tool".to_owned(),
            parameters_schema: self.parameters_schema.clone(),
            structured_output_schema: self.structured_output_schema.clone(),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        _arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        Box::pin(async { Err(ExtensionError::unsupported("stub")) })
    }
}

#[expect(
    clippy::expect_used,
    reason = "test fixture helper fails loudly when given non-object JSON"
)]
fn object_from_json(value: &JsonValue) -> JsonObject {
    value
        .as_object()
        .expect("expected JSON object value")
        .clone()
}

fn assert_constraint_violation<T: std::fmt::Debug>(
    result: &Result<T, ToolArgumentError>,
    context: &str,
) {
    assert!(
        matches!(result, Err(ToolArgumentError::ConstraintViolation { .. })),
        "{context}: expected ConstraintViolation, got {result:?}"
    );
}

#[test]
fn jsonschema_complex_keywords_one_of_any_of_pattern_ref_properties_unique_items() {
    let schema = json!({
        "$defs": {
            "tag": { "type": "string", "pattern": "^[a-z]{2,8}$" }
        },
        "type": "object",
        "required": ["mode", "code", "tags", "meta"],
        "additionalProperties": false,
        "properties": {
            "mode": {
                "oneOf": [
                    { "const": "fast" },
                    { "type": "integer", "minimum": 1 }
                ]
            },
            "code": {
                "anyOf": [
                    { "type": "string", "pattern": "^[A-Z]{2}-[0-9]{2}$" },
                    { "type": "null" }
                ]
            },
            "tags": {
                "type": "array",
                "items": { "$ref": "#/$defs/tag" },
                "uniqueItems": true
            },
            "meta": {
                "type": "object",
                "minProperties": 1,
                "maxProperties": 2
            }
        }
    });
    let compiled = CompiledJsonSchema::compile(&schema).expect("compile complex schema");

    let valid = object_from_json(&json!({
        "mode": "fast",
        "code": "AB-12",
        "tags": ["alpha", "beta"],
        "meta": { "env": "dev" }
    }));
    assert!(
        compiled.validate_arguments(&valid).is_ok(),
        "valid payload satisfying oneOf/anyOf/pattern/$ref/minProperties/maxProperties/uniqueItems must pass"
    );

    let mut bad_one_of = valid.clone();
    bad_one_of.insert("mode".to_owned(), json!("slow"));
    assert_constraint_violation(
        &compiled.validate_arguments(&bad_one_of),
        "oneOf non-matching branch",
    );

    let mut bad_pattern = valid.clone();
    bad_pattern.insert("code".to_owned(), json!("ab-12"));
    assert_constraint_violation(
        &compiled.validate_arguments(&bad_pattern),
        "anyOf regex pattern mismatch",
    );

    let mut bad_ref = valid.clone();
    bad_ref.insert("tags".to_owned(), json!(["OK"]));
    assert_constraint_violation(
        &compiled.validate_arguments(&bad_ref),
        "local $ref pattern violation",
    );

    let mut duplicate_items = valid.clone();
    duplicate_items.insert("tags".to_owned(), json!(["alpha", "alpha"]));
    assert_constraint_violation(
        &compiled.validate_arguments(&duplicate_items),
        "uniqueItems violation",
    );

    let mut too_few_props = valid.clone();
    too_few_props.insert("meta".to_owned(), json!({}));
    assert_constraint_violation(
        &compiled.validate_arguments(&too_few_props),
        "minProperties violation",
    );

    let mut too_many_props = valid;
    too_many_props.insert("meta".to_owned(), json!({ "a": 1, "b": 2, "c": 3 }));
    assert_constraint_violation(
        &compiled.validate_arguments(&too_many_props),
        "maxProperties violation",
    );
}

#[test]
fn jsonschema_root_level_combinators_and_false_schema_are_enforced() {
    let sample_args = object_from_json(&json!({ "forbidden": true, "kind": "x" }));

    let false_compiled = CompiledJsonSchema::compile(&json!(false)).expect("compile false schema");
    assert_constraint_violation(
        &false_compiled.validate_arguments(&sample_args),
        "root false schema",
    );
    assert_constraint_violation(
        &validate_arguments_against_schema(&sample_args, &json!(false)),
        "root false schema one-shot",
    );

    let root_not = json!({ "not": { "required": ["forbidden"] } });
    let not_compiled = CompiledJsonSchema::compile(&root_not).expect("compile root not");
    assert_constraint_violation(
        &not_compiled.validate_arguments(&sample_args),
        "root not rejecting forbidden property",
    );
    let allowed_args = object_from_json(&json!({ "safe": true }));
    assert!(
        not_compiled.validate_arguments(&allowed_args).is_ok(),
        "root not must allow objects that do not match the negated subschema"
    );

    let root_one_of = json!({
        "oneOf": [
            { "required": ["a"], "not": { "required": ["b"] } },
            { "required": ["b"], "not": { "required": ["a"] } }
        ]
    });
    let one_of_compiled = CompiledJsonSchema::compile(&root_one_of).expect("compile root oneOf");
    assert_constraint_violation(
        &one_of_compiled.validate_arguments(&object_from_json(&json!({}))),
        "root oneOf matching zero branches",
    );
    assert_constraint_violation(
        &one_of_compiled.validate_arguments(&object_from_json(&json!({ "a": 1, "b": 2 }))),
        "root oneOf matching multiple branches",
    );
    assert!(
        one_of_compiled
            .validate_arguments(&object_from_json(&json!({ "a": 1 })))
            .is_ok(),
        "root oneOf matching exactly one branch must pass"
    );

    let root_any_of = json!({
        "anyOf": [
            { "required": ["alpha"] },
            { "required": ["beta"] }
        ]
    });
    let any_of_compiled = CompiledJsonSchema::compile(&root_any_of).expect("compile root anyOf");
    assert_constraint_violation(
        &any_of_compiled.validate_arguments(&object_from_json(&json!({ "gamma": 3 }))),
        "root anyOf matching zero branches",
    );
    assert!(
        any_of_compiled
            .validate_arguments(&object_from_json(&json!({ "beta": 2 })))
            .is_ok(),
        "root anyOf matching one branch must pass"
    );
}

#[test]
fn jsonschema_enforces_constraints_beyond_depth_32() {
    let depth = 40_usize;

    let mut obj_schema = json!({ "type": "integer", "minimum": 10 });
    let mut valid_obj_val = json!(10);
    let mut invalid_obj_val = json!(5);
    for _ in 0..depth {
        obj_schema = json!({
            "type": "object",
            "required": ["n"],
            "properties": { "n": obj_schema }
        });
        valid_obj_val = json!({ "n": valid_obj_val });
        invalid_obj_val = json!({ "n": invalid_obj_val });
    }
    let obj_compiled =
        CompiledJsonSchema::compile(&obj_schema).expect("compile deep object schema");
    assert!(
        obj_compiled
            .validate_arguments(&object_from_json(&valid_obj_val))
            .is_ok(),
        "valid 40-level nested object must pass"
    );
    assert_constraint_violation(
        &obj_compiled.validate_arguments(&object_from_json(&invalid_obj_val)),
        "40-level nested object minimum violation must not fail open",
    );

    let mut arr_schema = json!({ "type": "string", "minLength": 3 });
    let mut valid_arr_val = json!("xyz");
    let mut invalid_arr_val = json!("x");
    for _ in 0..depth {
        arr_schema = json!({
            "type": "array",
            "minItems": 1,
            "items": arr_schema
        });
        valid_arr_val = json!([valid_arr_val]);
        invalid_arr_val = json!([invalid_arr_val]);
    }
    let arr_compiled = CompiledJsonSchema::compile(&arr_schema).expect("compile deep array schema");
    assert!(
        arr_compiled.validate_value(&valid_arr_val).is_ok(),
        "valid 40-level nested array must pass"
    );
    assert_constraint_violation(
        &arr_compiled.validate_value(&invalid_arr_val),
        "40-level nested array minLength violation must not fail open",
    );
}

#[test]
fn jsonschema_compilation_and_resolved_tool_fail_fast_on_invalid_schemas() {
    let invalid_regex = json!({
        "type": "object",
        "properties": {
            "s": { "type": "string", "pattern": "[unclosed" }
        }
    });
    let invalid_type_kw = json!({ "type": 123 });

    assert_constraint_violation(
        &compile_tool_schema(&invalid_regex),
        "compile_tool_schema with invalid regex",
    );
    assert_constraint_violation(
        &CompiledJsonSchema::compile(&invalid_regex),
        "CompiledJsonSchema::compile with invalid regex",
    );
    assert_constraint_violation(
        &compile_tool_schema(&invalid_type_kw),
        "compile_tool_schema with invalid type keyword",
    );
    assert_constraint_violation(
        &CompiledJsonSchema::compile(&invalid_type_kw),
        "CompiledJsonSchema::compile with invalid type keyword",
    );

    let bad_params_tool = Arc::new(SchemaStubTool {
        parameters_schema: invalid_regex.clone(),
        structured_output_schema: None,
    });
    assert_constraint_violation(
        &ResolvedTool::try_new(WrappedToolChain::new(bad_params_tool)),
        "ResolvedTool::try_new with invalid parameters_schema",
    );

    let bad_output_tool = Arc::new(SchemaStubTool {
        parameters_schema: json!({ "type": "object" }),
        structured_output_schema: Some(invalid_regex),
    });
    assert_constraint_violation(
        &ResolvedTool::try_new(WrappedToolChain::new(bad_output_tool)),
        "ResolvedTool::try_new with invalid structured_output_schema",
    );

    let valid_tool = Arc::new(SchemaStubTool {
        parameters_schema: json!({
            "type": "object",
            "required": ["path"],
            "properties": { "path": { "type": "string" } }
        }),
        structured_output_schema: Some(json!({
            "type": "object",
            "required": ["ok"],
            "properties": { "ok": { "type": "boolean" } }
        })),
    });
    let resolved = ResolvedTool::from_handler(valid_tool).expect("compile valid ResolvedTool");
    assert_eq!(
        resolved.validate_arguments(&object_from_json(&json!({}))),
        Err(ToolArgumentError::MissingRequired {
            field: "path".to_owned()
        }),
        "ResolvedTool must report MissingRequired for missing argument"
    );
    assert!(
        resolved
            .validate_arguments(&object_from_json(&json!({ "path": "src/lib.rs" })))
            .is_ok(),
        "ResolvedTool must accept valid arguments"
    );
    assert_eq!(
        resolved.validate_structured_output(&json!({ "ok": "yes" })),
        Err(ToolArgumentError::TypeMismatch {
            field: "ok".to_owned(),
            expected: "boolean".to_owned()
        }),
        "ResolvedTool must report TypeMismatch for invalid structured output"
    );
    assert!(
        resolved
            .validate_structured_output(&json!({ "ok": true }))
            .is_ok(),
        "ResolvedTool must accept valid structured output"
    );

    let no_output_schema = Arc::new(SchemaStubTool {
        parameters_schema: json!({ "type": "object" }),
        structured_output_schema: None,
    });
    let resolved_no_out =
        ResolvedTool::from_handler(no_output_schema).expect("compile tool without output schema");
    assert!(
        resolved_no_out
            .validate_structured_output(&json!("anything"))
            .is_ok(),
        "ResolvedTool without structured_output_schema must accept any output value"
    );
}
