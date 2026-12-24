#![expect(
    clippy::expect_used,
    reason = "streaming json specification tests fail loudly on invalid fixtures"
)]

use pcode_delta::{
    DeltaError, JsonObject, JsonValue, NonEmptyPath, Op, PathKey, RESERVED_SEGMENTS, Segment,
    StreamingJsonParser, apply_immutable,
};
use proptest::prelude::*;
use serde_json::json;

fn key_path(keys: &[&str]) -> NonEmptyPath {
    let segs: Vec<Segment> = keys
        .iter()
        .map(|k| Segment::Key(PathKey::try_new(*k).expect("fixture key must be safe")))
        .collect();
    NonEmptyPath::try_from_segments(segs).expect("fixture path must be non-empty")
}

fn split_at_char_boundaries<'a>(input: &'a str, cuts: &[usize]) -> Vec<&'a str> {
    if input.is_empty() {
        return vec![""];
    }
    let char_offsets: Vec<usize> = input.char_indices().map(|(idx, _)| idx).collect();
    let total_chars = char_offsets.len();
    let modulus = total_chars.saturating_add(1);
    let mut positions: Vec<usize> = cuts.iter().map(|raw| raw.rem_euclid(modulus)).collect();
    positions.sort_unstable();

    let mut chunks = Vec::with_capacity(positions.len().saturating_add(1));
    let mut start_byte = 0usize;
    for char_pos in positions {
        let end_byte = char_offsets.get(char_pos).copied().unwrap_or(input.len());
        let slice = input
            .get(start_byte..end_byte)
            .expect("chunk boundary must stay on UTF-8 char boundary");
        chunks.push(slice);
        start_byte = end_byte;
    }
    let tail = input
        .get(start_byte..)
        .expect("tail slice must stay on UTF-8 char boundary");
    chunks.push(tail);
    chunks
}

fn split_every_char(input: &str) -> Vec<&str> {
    let mut chunks = Vec::new();
    let mut iter = input.char_indices().peekable();
    while let Some((start, _)) = iter.next() {
        let end = iter.peek().map_or(input.len(), |(next, _)| *next);
        chunks.push(
            input
                .get(start..end)
                .expect("single-char slice must be valid UTF-8"),
        );
    }
    chunks
}

fn run_stream_and_apply(
    base_keys: &[&str],
    initial: &JsonValue,
    chunks: &[&str],
) -> Result<(JsonValue, Vec<Op>), DeltaError> {
    let base_path = key_path(base_keys);
    let mut parser = StreamingJsonParser::new(base_path);
    let mut all_ops = Vec::new();
    for chunk in chunks {
        all_ops.extend(parser.push_chunk(chunk)?);
    }
    all_ops.extend(parser.finish()?);
    let doc = apply_immutable(Some(initial), &all_ops)?;
    Ok((doc, all_ops))
}

fn parse_stream_result(chunks: &[&str]) -> Result<Vec<Op>, DeltaError> {
    let mut parser = StreamingJsonParser::new(key_path(&["result"]));
    let mut ops = Vec::new();
    for chunk in chunks {
        ops.extend(parser.push_chunk(chunk)?);
    }
    ops.extend(parser.finish()?);
    Ok(ops)
}

fn arb_non_empty_safe_key() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("a".to_owned()),
        Just("b".to_owned()),
        Just("text".to_owned()),
        Just("items".to_owned()),
        Just("nested".to_owned()),
        Just("with\"quote".to_owned()),
        Just("with\\slash".to_owned()),
        Just("键名😀é".to_owned()),
        "[a-zA-Z0-9_]{1,12}".prop_filter("non-reserved", |k| {
            !RESERVED_SEGMENTS.contains(&k.as_str())
        }),
    ]
}

fn arb_streaming_string() -> impl Strategy<Value = String> {
    let piece = prop_oneof![
        Just('a'),
        Just('Z'),
        Just('0'),
        Just(' '),
        Just('"'),
        Just('\\'),
        Just('/'),
        Just('\n'),
        Just('\r'),
        Just('\t'),
        Just('\u{0008}'),
        Just('\u{000C}'),
        Just('\u{0000}'),
        Just('\u{001F}'),
        Just('é'),
        Just('Ω'),
        Just('中'),
        Just('日'),
        Just('😀'),
        Just('🚀'),
        Just('🌍'),
    ];
    prop::collection::vec(piece, 0..32).prop_map(|chars| chars.into_iter().collect())
}

fn arb_streaming_json_value() -> impl Strategy<Value = JsonValue> {
    let leaf = prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        any::<i64>().prop_map(|n| json!(n)),
        any::<u64>().prop_map(|n| json!(n)),
        prop_oneof![Just(-1.5e-12f64), Just(1.2345e15f64), (-1e8f64..1e8f64),]
            .prop_filter_map("finite json float", serde_json::Number::from_f64)
            .prop_map(JsonValue::Number),
        arb_streaming_string().prop_map(JsonValue::String),
    ];
    leaf.prop_recursive(4, 36, 6, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..5).prop_map(JsonValue::Array),
            prop::collection::btree_map(arb_non_empty_safe_key(), inner, 0..5).prop_map(|map| {
                let mut obj = JsonObject::new();
                for (k, v) in map {
                    obj.insert(k, v);
                }
                JsonValue::Object(obj)
            }),
        ]
    })
}

fn arb_escape_fragment() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("plain".to_owned()),
        Just(r#"\""#.to_owned()),
        Just(r"\\".to_owned()),
        Just(r"\/".to_owned()),
        Just(r"\b\f\n\r\t".to_owned()),
        Just(r"\u0041".to_owned()),
        Just(r"\u00e9".to_owned()),
        Just(r"\u4E2D".to_owned()),
        Just(r"\uD83D\uDE00".to_owned()),
        Just(r"\uD83D\uDE80".to_owned()),
        Just(r"\uD83C\uDF0D".to_owned()),
        Just("😀".to_owned()),
        Just("中文".to_owned()),
    ]
}

fn arb_raw_json_with_escapes() -> impl Strategy<Value = String> {
    (
        prop::collection::vec(arb_escape_fragment(), 0..8),
        prop::collection::vec(arb_escape_fragment(), 0..6),
    )
        .prop_map(|(text_parts, item_parts)| {
            let text = text_parts.concat();
            let item = item_parts.concat();
            format!(r#"{{"text":"{text}","items":["{item}",null,true,false,-12.5e2]}}"#)
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn streaming_json_differential_roundtrip_arbitrary_json_and_chunks(
        value in arb_streaming_json_value(),
        cuts in prop::collection::vec(0usize..512usize, 0..24),
    ) {
        let full_json = serde_json::to_string(&value).expect("fixture JSON must serialize");
        let expected: JsonValue = serde_json::from_str(&full_json)
            .expect("oracle serde_json must parse serialized fixture");
        let chunks = split_at_char_boundaries(&full_json, &cuts);
        let initial = json!({});

        let (doc, _ops) = run_stream_and_apply(&["result"], &initial, &chunks)
            .expect("valid streamed JSON must succeed across arbitrary chunks");

        prop_assert_eq!(
            doc.get("result"),
            Some(&expected),
            "streamed value at base_path must match serde_json::from_str for input: {}",
            full_json
        );
    }

    #[test]
    fn streaming_json_differential_roundtrip_unicode_and_surrogate_escapes(
        raw_json in arb_raw_json_with_escapes(),
        cuts in prop::collection::vec(0usize..256usize, 0..20),
    ) {
        let expected: JsonValue = serde_json::from_str(&raw_json)
            .expect("oracle serde_json must parse generated escape JSON");
        let chunks = split_at_char_boundaries(&raw_json, &cuts);
        let initial = json!({});

        let (doc, _ops) = run_stream_and_apply(&["result"], &initial, &chunks)
            .expect("streamed escape sequences and surrogate pairs must succeed");

        prop_assert_eq!(
            doc.get("result"),
            Some(&expected),
            "streamed escape payload must match oracle for input: {}",
            raw_json
        );
    }
}

#[test]
fn streaming_json_char_by_char_handles_nested_empty_and_number_forms() {
    let cases = [
        "{}",
        "[]",
        "null",
        "true",
        "false",
        "0",
        "-0",
        "-42",
        "3.14159",
        "1e10",
        "1.5e-3",
        r#"  { "empty_obj": {}, "empty_arr": [], "emoji": "\uD83D\uDE00", "esc": "\"\\\n\t\u0041", "nums": [0, -1, 2.5E+4] }  "#,
    ];
    for raw in cases {
        let expected: JsonValue =
            serde_json::from_str(raw).expect("oracle must parse deterministic fixture");
        let char_chunks = split_every_char(raw);
        let mut with_empties = Vec::with_capacity(char_chunks.len().saturating_mul(2));
        for ch in char_chunks {
            with_empties.push("");
            with_empties.push(ch);
        }
        with_empties.push("");

        let (doc, _ops) = run_stream_and_apply(&["result"], &json!({}), &with_empties)
            .expect("char-by-char stream with empty chunks must succeed");
        assert_eq!(
            doc.get("result"),
            Some(&expected),
            "char-by-char result must match oracle for {raw}"
        );
    }
}

#[test]
fn streaming_json_supports_nested_base_path() {
    let raw = r#"{"cmd":"echo","args":["hello","🌍"]}"#;
    let expected: JsonValue = serde_json::from_str(raw).expect("oracle must parse fixture");
    let initial = json!({ "call": { "id": 1 } });
    let chunks = [r#"{"cmd":"ec"#, r#"ho","args":["he"#, r#"llo","🌍"]}"#];

    let (doc, _ops) = run_stream_and_apply(&["call", "args"], &initial, &chunks)
        .expect("nested base_path streaming must succeed");
    assert_eq!(
        doc,
        json!({ "call": { "id": 1, "args": expected } }),
        "nested base_path must preserve sibling fields"
    );
}

#[test]
fn streaming_json_emits_incremental_append_string_ops_for_chunked_string() {
    let prefix = r#"{"text":""#;
    let suffix = r#""}"#;
    let text_chunks = [
        "alpha ", "beta ", "gamma ", "delta ", "epsilon ", "zeta ", "eta ", "theta ",
    ];
    let mut chunks = Vec::with_capacity(text_chunks.len().saturating_add(2));
    chunks.push(prefix);
    chunks.extend(text_chunks);
    chunks.push(suffix);

    let full_json = chunks.concat();
    let expected: JsonValue = serde_json::from_str(&full_json).expect("oracle must parse fixture");
    let text_path = key_path(&["result", "text"]);

    let (doc, ops) = run_stream_and_apply(&["result"], &json!({}), &chunks)
        .expect("chunked string stream must succeed");
    assert_eq!(
        doc.get("result"),
        Some(&expected),
        "reconstructed document must match full JSON"
    );

    let append_count = ops
        .iter()
        .filter(|op| matches!(op, Op::AppendString { path, .. } if path == &text_path))
        .count();
    let full_set_count = ops
        .iter()
        .filter(|op| {
            matches!(
                op,
                Op::Set { path, value: JsonValue::String(s) }
                    if path == &text_path && !s.is_empty()
            )
        })
        .count();

    assert!(
        append_count >= 4,
        "chunked string must emit incremental Op::AppendString ops, got {append_count} in {ops:?}"
    );
    assert!(
        full_set_count <= 1,
        "chunked string must not overwrite with repeated Op::Set ops, got {full_set_count} in {ops:?}"
    );
}

#[test]
fn streaming_json_rejects_malformed_json_inputs() {
    let malformed = [
        "{} trailing",
        "123 456",
        "true false",
        r#""\q""#,
        r#""\u123G""#,
        r#""\u12""#,
        r#""\uD800""#,
        r#""\uD83D\u0041""#,
        r#""\uD83D\""#,
        r#""\uDC00""#,
        "01",
        "-01",
        "[1,]",
        r#"{"a":1,}"#,
        "\"line1\nline2\"",
        "{a:1}",
        concat!("tr", "u"),
        concat!("fa", "ls"),
        concat!("nu", "l"),
        "NaN",
        "Infinity",
        "]",
        "}",
    ];
    for input in malformed {
        let single_res = parse_stream_result(&[input]);
        assert!(
            matches!(single_res, Err(DeltaError::InvalidStreamingJson { .. })),
            "malformed single-chunk input `{input}` must return InvalidStreamingJson, got {single_res:?}"
        );

        let split_chunks = split_every_char(input);
        let split_res = parse_stream_result(&split_chunks);
        assert!(
            matches!(split_res, Err(DeltaError::InvalidStreamingJson { .. })),
            "malformed char-by-char input `{input}` must return InvalidStreamingJson, got {split_res:?}"
        );
    }
}

#[test]
fn streaming_json_rejects_truncated_json_on_finish() {
    let truncated = [
        "",
        "   \n\t  ",
        "{",
        r#"{"a"#,
        r#"{"a":"#,
        r#"{"a":1"#,
        "[",
        "[1,",
        r#""abc"#,
        r#""abc\"#,
        r#""\u12"#,
        r#""\uD83D"#,
        "1e",
        "1.",
        "-",
    ];
    for input in truncated {
        let res = parse_stream_result(&[input]);
        assert!(
            matches!(res, Err(DeltaError::InvalidStreamingJson { .. })),
            "truncated input `{input}` must fail on finish with InvalidStreamingJson, got {res:?}"
        );
    }
}

#[test]
fn streaming_json_enforces_max_depth_limit() {
    let max_depth = 4usize;
    let base_path = key_path(&["result"]);

    for (label, ok_input) in [("depth-3", "[[[]]]"), ("depth-4", "[[[[]]]]")] {
        let mut parser = StreamingJsonParser::with_limits(base_path.clone(), max_depth, 1024);
        let mut ops = parser
            .push_chunk(ok_input)
            .expect("input within max_depth must succeed");
        ops.extend(
            parser
                .finish()
                .expect("finish within max_depth must succeed"),
        );
        let expected: JsonValue = serde_json::from_str(ok_input).expect("oracle must parse");
        let doc = apply_immutable(Some(&json!({})), &ops).expect("apply must succeed");
        assert_eq!(
            doc.get("result"),
            Some(&expected),
            "{label} must be accepted within max_depth={max_depth}"
        );
    }

    for too_deep in ["[[[[[]]]]]", r#"{"a":{"b":{"c":{"d":{"e":1}}}}}"#] {
        let mut parser = StreamingJsonParser::with_limits(base_path.clone(), max_depth, 1024);
        let res = parser.push_chunk(too_deep).and_then(|_| parser.finish());
        assert!(
            res.is_err(),
            "input exceeding max_depth={max_depth} must return Err: {too_deep}"
        );
    }
}

#[test]
fn streaming_json_enforces_max_bytes_limit() {
    let max_bytes = 32usize;
    let base_path = key_path(&["result"]);

    let exact_ok = format!(r#"{{"v":"{}"}}"#, "a".repeat(24));
    assert_eq!(
        exact_ok.len(),
        max_bytes,
        "fixture must match exact byte cap"
    );
    let mut ok_parser = StreamingJsonParser::with_limits(base_path.clone(), 64, max_bytes);
    let mut ok_ops = ok_parser
        .push_chunk(&exact_ok)
        .expect("payload at exact max_bytes must succeed");
    ok_ops.extend(
        ok_parser
            .finish()
            .expect("finish at exact cap must succeed"),
    );
    let expected: JsonValue = serde_json::from_str(&exact_ok).expect("oracle must parse");
    let doc = apply_immutable(Some(&json!({})), &ok_ops).expect("apply must succeed");
    assert_eq!(
        doc.get("result"),
        Some(&expected),
        "exact max_bytes payload must roundtrip"
    );

    let too_big = format!(r#"{{"v":"{}"}}"#, "a".repeat(25));
    assert_eq!(
        too_big.len(),
        max_bytes.saturating_add(1),
        "fixture must exceed max_bytes by 1"
    );
    let mut single_parser = StreamingJsonParser::with_limits(base_path.clone(), 64, max_bytes);
    let single_res = single_parser
        .push_chunk(&too_big)
        .and_then(|_| single_parser.finish());
    assert!(
        single_res.is_err(),
        "single chunk exceeding max_bytes must return Err"
    );

    let mut chunked_parser = StreamingJsonParser::with_limits(base_path, 64, max_bytes);
    let split = too_big
        .split_at_checked(16)
        .expect("fixture split must be valid UTF-8");
    let chunked_res = chunked_parser
        .push_chunk(split.0)
        .and_then(|_| chunked_parser.push_chunk(split.1))
        .and_then(|_| chunked_parser.finish());
    assert!(
        chunked_res.is_err(),
        "cumulative bytes exceeding max_bytes across chunks must return Err"
    );
}

#[test]
fn streaming_json_rejects_reserved_segments_and_empty_object_keys() {
    let cases = [
        r#"{"__proto__":1}"#,
        r#"{"constructor":{"x":1}}"#,
        r#"{"safe":{"prototype":true}}"#,
        r#"{"":1}"#,
        r#"{"nested":{"":"empty"}}"#,
    ];
    for input in cases {
        let single_res = parse_stream_result(&[input]);
        assert!(
            single_res.is_err(),
            "forbidden object key payload `{input}` must return Err, got {single_res:?}"
        );

        let split_chunks = split_every_char(input);
        let split_res = parse_stream_result(&split_chunks);
        assert!(
            split_res.is_err(),
            "chunked forbidden object key payload `{input}` must return Err, got {split_res:?}"
        );
    }
}
