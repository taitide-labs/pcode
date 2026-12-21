//! Structural revision diffing and rolling-window string overlap detection.

use std::collections::BTreeMap;

use crate::{JsonObject, JsonValue, NonEmptyPath, Op, Path, Permutation, Segment};

const DEFAULT_OVERLAP_SCAN: usize = 65_536;
const MAX_DELTA_OPERATIONS: usize = 4_096;
const PROBE_BYTES: usize = 64;
const MAX_CANDIDATES: usize = 8;

/// Finds the longest suffix of `before` (within the trailing `scan` bytes) that prefixes `after`.
#[must_use]
pub fn overlap(before: &str, after: &str, scan: usize) -> usize {
    if before.is_empty() || after.is_empty() || scan == 0 {
        return 0;
    }
    let tail_start = next_char_boundary(before, before.len().saturating_sub(scan));
    let Some(tail) = before.get(tail_start..) else {
        return 0;
    };

    let long_probe = prev_char_boundary(after, PROBE_BYTES.min(after.len()));
    let first_char_len = after.chars().next().map_or(0, char::len_utf8);
    let probes = [long_probe, first_char_len];

    for probe_len in probes {
        if probe_len == 0 {
            continue;
        }
        if let Some(found) = scan_overlap_with_probe(tail, after, probe_len) {
            return found;
        }
        if probe_len == first_char_len {
            break;
        }
    }
    0
}

fn scan_overlap_with_probe(tail: &str, after: &str, probe_len: usize) -> Option<usize> {
    let head = after.get(..probe_len)?;
    for (k, _) in tail.match_indices(head).take(MAX_CANDIDATES) {
        let n = tail.len().saturating_sub(k);
        if n <= after.len() && after.is_char_boundary(n) && tail.get(k..) == after.get(..n) {
            return Some(n);
        }
    }
    None
}

fn next_char_boundary(text: &str, mut index: usize) -> usize {
    while index < text.len() && !text.is_char_boundary(index) {
        index = index.saturating_add(1);
    }
    index
}

fn prev_char_boundary(text: &str, mut index: usize) -> usize {
    while index > 0 && !text.is_char_boundary(index) {
        index = index.saturating_sub(1);
    }
    index
}

struct DiffCollector {
    ops: Vec<Op>,
    overflowed: bool,
}

impl DiffCollector {
    fn new() -> Self {
        Self {
            ops: Vec::new(),
            overflowed: false,
        }
    }

    fn emit(&mut self, op: Op) {
        if self.overflowed {
            return;
        }
        if self.ops.len() >= MAX_DELTA_OPERATIONS {
            self.overflowed = true;
            return;
        }
        self.ops.push(op);
    }

    fn emit_set(&mut self, path: &Path, value: &JsonValue) {
        match path.clone().into_non_empty() {
            Ok(non_empty) => self.emit(Op::Set {
                path: non_empty,
                value: value.clone(),
            }),
            Err(_) => self.emit(Op::ReplaceRoot(value.clone())),
        }
    }
}

/// Computes an exact operation batch transforming `before` into `after`.
#[must_use]
pub fn diff_revisions(before: &JsonValue, after: &JsonValue) -> Vec<Op> {
    if before == after {
        return Vec::new();
    }
    let mut collector = DiffCollector::new();
    diff_node(&Path::root(), before, after, &mut collector);
    if collector.overflowed {
        return vec![Op::ReplaceRoot(after.clone())];
    }
    collector.ops
}

fn diff_node(path: &Path, before: &JsonValue, after: &JsonValue, out: &mut DiffCollector) {
    if out.overflowed || before == after {
        return;
    }
    match (before, after) {
        (JsonValue::String(b), JsonValue::String(a)) => diff_strings(path, b, a, out),
        (JsonValue::Object(b), JsonValue::Object(a)) => diff_objects(path, b, a, out),
        (JsonValue::Array(b), JsonValue::Array(a)) => diff_arrays(path, b, a, out),
        (_, _) => out.emit_set(path, after),
    }
}

fn diff_strings(path: &Path, before: &str, after: &str, out: &mut DiffCollector) {
    let Ok(non_empty) = path.clone().into_non_empty() else {
        out.emit(Op::ReplaceRoot(JsonValue::String(after.to_owned())));
        return;
    };
    if let Some(suffix) = after.strip_prefix(before) {
        if !suffix.is_empty() {
            out.emit(Op::AppendString {
                path: non_empty,
                text: suffix.to_owned(),
            });
        }
        return;
    }
    let ov = overlap(before, after, DEFAULT_OVERLAP_SCAN);
    if ov > 0
        && let (Some(dropped), Some(added)) = (
            before.get(..before.len().saturating_sub(ov)),
            after.get(ov..),
        )
    {
        let drop_chars = dropped.chars().count();
        if drop_chars > 0 {
            out.emit(Op::TruncateString {
                path: non_empty.clone(),
                count: drop_chars,
            });
        }
        if !added.is_empty() {
            out.emit(Op::AppendString {
                path: non_empty,
                text: added.to_owned(),
            });
        }
        return;
    }
    out.emit(Op::Set {
        path: non_empty,
        value: JsonValue::String(after.to_owned()),
    });
}

fn diff_objects(path: &Path, before: &JsonObject, after: &JsonObject, out: &mut DiffCollector) {
    if has_unsafe_diff_key(before, after) {
        out.emit_set(path, &JsonValue::Object(after.clone()));
        return;
    }
    for key in before.keys() {
        if !after.contains_key(key)
            && let Ok(seg) = Segment::key(key.clone())
        {
            out.emit(Op::Delete {
                path: path.child(seg),
            });
        }
    }
    for (key, a_val) in after {
        let Ok(seg) = Segment::key(key.clone()) else {
            continue;
        };
        let child_path = path.child(seg);
        match before.get(key) {
            Some(b_val) => diff_node(&child_path.to_path(), b_val, a_val, out),
            None => out.emit(Op::Set {
                path: child_path,
                value: a_val.clone(),
            }),
        }
    }
}

fn has_unsafe_diff_key(before: &JsonObject, after: &JsonObject) -> bool {
    for key in before.keys() {
        if !after.contains_key(key) && Segment::key(key.clone()).is_err() {
            return true;
        }
    }
    for (key, a_val) in after {
        if before.get(key) != Some(a_val) && Segment::key(key.clone()).is_err() {
            return true;
        }
    }
    false
}

fn diff_arrays(path: &Path, before: &[JsonValue], after: &[JsonValue], out: &mut DiffCollector) {
    if before.len() == after.len()
        && before.len() > 1
        && let Some(permutation) = find_permutation(before, after)
    {
        out.emit(Op::PermuteArray {
            path: path.clone(),
            permutation,
        });
        return;
    }
    let prefix = before
        .iter()
        .zip(after.iter())
        .take_while(|(a, b)| a == b)
        .count();
    let max_suffix = before.len().min(after.len()).saturating_sub(prefix);
    let suffix = before
        .iter()
        .rev()
        .zip(after.iter().rev())
        .take(max_suffix)
        .take_while(|(a, b)| a == b)
        .count();

    let remove = before.len().saturating_sub(prefix).saturating_sub(suffix);
    let add_end = after.len().saturating_sub(suffix);

    if remove == 1
        && add_end == prefix.saturating_add(1)
        && let (Some(b_elem), Some(a_elem)) = (before.get(prefix), after.get(prefix))
    {
        let child: NonEmptyPath = path.child(Segment::index(prefix));
        diff_node(&child.to_path(), b_elem, a_elem, out);
        return;
    }
    let items = after
        .get(prefix..add_end)
        .map_or_else(Vec::new, <[JsonValue]>::to_vec);
    out.emit(Op::SpliceArray {
        path: path.clone(),
        index: prefix,
        remove,
        items,
    });
}

fn find_permutation(before: &[JsonValue], after: &[JsonValue]) -> Option<Permutation> {
    let mut positions: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (idx, val) in before.iter().enumerate() {
        let key = serde_json::to_string(val).ok()?;
        positions.entry(key).or_default().push(idx);
    }
    let mut cursors: BTreeMap<String, usize> = BTreeMap::new();
    let mut mapping = Vec::with_capacity(after.len());
    for val in after {
        let key = serde_json::to_string(val).ok()?;
        let indices = positions.get(&key)?;
        let cursor = cursors.entry(key).or_insert(0);
        let &src_idx = indices.get(*cursor)?;
        *cursor = cursor.saturating_add(1);
        mapping.push(src_idx);
    }
    Permutation::try_new(mapping).ok()
}
