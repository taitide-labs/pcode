use pcode_delta::{JsonObject, JsonValue, NonEmptyPath, Op, Segment};
use std::collections::BTreeMap;

const TOOL_ARGS_BASE_TAIL_LEN: usize = 3;

#[must_use]
pub(super) fn path_from_segments(segments: Vec<Segment>) -> Option<NonEmptyPath> {
    NonEmptyPath::try_from_segments(segments).ok()
}

#[must_use]
pub(super) fn key_seg(name: &str) -> Option<Segment> {
    Segment::key(name).ok()
}

#[must_use]
pub(super) fn block_field_path(block_idx: usize, field: &str) -> Option<NonEmptyPath> {
    path_from_segments(vec![
        key_seg("generationMessage")?,
        key_seg("blocks")?,
        Segment::Index(block_idx),
        key_seg(field)?,
    ])
}

fn encode_string_map(map: &BTreeMap<String, String>) -> JsonValue {
    let mut obj = JsonObject::with_capacity(map.len());
    for (k, v) in map {
        obj.insert(k.clone(), JsonValue::String(v.clone()));
    }
    JsonValue::Object(obj)
}

pub(super) enum PendingRemoval {
    Missing,
    Removed(String),
}

pub(super) fn push_pending_tool_arg_op(
    pending: &mut BTreeMap<String, String>,
    id: &str,
    delta: &str,
    ops: &mut Vec<Op>,
) -> Option<()> {
    let was_empty = pending.is_empty();
    if let Some(existing) = pending.get_mut(id) {
        existing.push_str(delta);
        if let Ok(key) = Segment::key(id) {
            let path = path_from_segments(vec![
                key_seg("generationMessage")?,
                key_seg("pendingToolArgs")?,
                key,
            ])?;
            ops.push(Op::AppendString {
                path,
                text: delta.to_owned(),
            });
            return Some(());
        }
        let path = path_from_segments(vec![
            key_seg("generationMessage")?,
            key_seg("pendingToolArgs")?,
        ])?;
        ops.push(Op::Set {
            path,
            value: encode_string_map(pending),
        });
        return Some(());
    }

    pending.insert(id.to_owned(), delta.to_owned());
    if was_empty {
        let path = path_from_segments(vec![
            key_seg("generationMessage")?,
            key_seg("pendingToolArgs")?,
        ])?;
        ops.push(Op::Set {
            path,
            value: encode_string_map(pending),
        });
        return Some(());
    }
    if let Ok(key) = Segment::key(id) {
        let path = path_from_segments(vec![
            key_seg("generationMessage")?,
            key_seg("pendingToolArgs")?,
            key,
        ])?;
        ops.push(Op::Set {
            path,
            value: JsonValue::String(delta.to_owned()),
        });
        return Some(());
    }
    let path = path_from_segments(vec![
        key_seg("generationMessage")?,
        key_seg("pendingToolArgs")?,
    ])?;
    ops.push(Op::Set {
        path,
        value: encode_string_map(pending),
    });
    Some(())
}

pub(super) fn remove_pending_tool_arg_op(
    pending: &mut BTreeMap<String, String>,
    id: &str,
    ops: &mut Vec<Op>,
) -> Option<PendingRemoval> {
    let Some(removed) = pending.remove(id) else {
        return Some(PendingRemoval::Missing);
    };
    if pending.is_empty() {
        let path = path_from_segments(vec![
            key_seg("generationMessage")?,
            key_seg("pendingToolArgs")?,
        ])?;
        ops.push(Op::Delete { path });
        return Some(PendingRemoval::Removed(removed));
    }
    if let Ok(key) = Segment::key(id) {
        let path = path_from_segments(vec![
            key_seg("generationMessage")?,
            key_seg("pendingToolArgs")?,
            key,
        ])?;
        ops.push(Op::Delete { path });
        return Some(PendingRemoval::Removed(removed));
    }
    let path = path_from_segments(vec![
        key_seg("generationMessage")?,
        key_seg("pendingToolArgs")?,
    ])?;
    ops.push(Op::Set {
        path,
        value: encode_string_map(pending),
    });
    Some(PendingRemoval::Removed(removed))
}

fn resolve_object_path_mut<'a>(
    args: &'a mut JsonObject,
    segments: &[Segment],
) -> Option<&'a mut JsonValue> {
    let (first, rest) = segments.split_first()?;
    let Segment::Key(root_key) = first else {
        return None;
    };
    let mut current = args.get_mut(root_key.as_str())?;
    for segment in rest {
        current = match (current, segment) {
            (JsonValue::Object(map), Segment::Key(key)) => map.get_mut(key.as_str())?,
            (JsonValue::Array(arr), Segment::Index(idx)) => arr.get_mut(*idx)?,
            _ => return None,
        };
    }
    Some(current)
}

pub(super) fn apply_arg_op_in_place(args: &mut JsonObject, op: &Op) -> bool {
    match op {
        Op::Set { path, value } => {
            let Some(suffix) = path.tail().get(TOOL_ARGS_BASE_TAIL_LEN..) else {
                return false;
            };
            let Some((last, prefix)) = suffix.split_last() else {
                return if let JsonValue::Object(map) = value {
                    args.clone_from(map);
                    true
                } else {
                    false
                };
            };
            if prefix.is_empty() {
                return if let Segment::Key(key) = last {
                    args.insert(key.as_str().to_owned(), value.clone());
                    true
                } else {
                    false
                };
            }
            let Some(parent) = resolve_object_path_mut(args, prefix) else {
                return false;
            };
            match (parent, last) {
                (JsonValue::Object(map), Segment::Key(key)) => {
                    map.insert(key.as_str().to_owned(), value.clone());
                    true
                }
                (JsonValue::Array(arr), Segment::Index(idx)) => {
                    if *idx == arr.len() {
                        arr.push(value.clone());
                        true
                    } else if let Some(slot) = arr.get_mut(*idx) {
                        *slot = value.clone();
                        true
                    } else {
                        false
                    }
                }
                _ => false,
            }
        }
        Op::AppendString { path, text } => {
            let Some(suffix) = path.tail().get(TOOL_ARGS_BASE_TAIL_LEN..) else {
                return false;
            };
            let Some(JsonValue::String(existing)) = resolve_object_path_mut(args, suffix) else {
                return false;
            };
            existing.push_str(text);
            true
        }
        Op::ReplaceRoot(_)
        | Op::Delete { .. }
        | Op::TruncateString { .. }
        | Op::SpliceArray { .. }
        | Op::PermuteArray { .. } => false,
    }
}
