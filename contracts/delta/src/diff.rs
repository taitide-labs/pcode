use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};

use crate::{JsonObject, JsonValue, NonEmptyPath, Op, Path, Permutation, Segment};

const DEFAULT_OVERLAP_SCAN: usize = 65_536;
const MAX_DELTA_OPERATIONS: usize = 4_096;
const PROBE_BYTES: usize = 64;
const MAX_CANDIDATES: usize = 8;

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

#[must_use]
pub fn diff_revisions(before: &JsonValue, after: &JsonValue) -> Vec<Op> {
    let mut collector = DiffCollector::new();
    diff_node(&Path::root(), before, after, &mut collector);
    if collector.overflowed {
        return vec![Op::ReplaceRoot(after.clone())];
    }
    collector.ops
}

fn diff_node(path: &Path, before: &JsonValue, after: &JsonValue, out: &mut DiffCollector) {
    if out.overflowed {
        return;
    }
    match (before, after) {
        (JsonValue::Null, JsonValue::Null) => {}
        (JsonValue::Bool(b), JsonValue::Bool(a)) if b == a => {}
        (JsonValue::Number(b), JsonValue::Number(a)) if b == a => {}
        (JsonValue::String(b), JsonValue::String(a)) => {
            if b != a {
                diff_strings(path, b, a, out);
            }
        }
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
    let prefix = before
        .iter()
        .zip(after.iter())
        .take_while(|(a, b)| a == b)
        .count();
    if prefix == before.len() && prefix == after.len() {
        return;
    }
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

#[derive(Clone, Copy)]
struct HashableJson<'a>(&'a JsonValue);

impl PartialEq for HashableJson<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for HashableJson<'_> {}

impl Hash for HashableJson<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self.0 {
            JsonValue::Null => state.write_u8(0),
            JsonValue::Bool(b) => {
                state.write_u8(1);
                b.hash(state);
            }
            JsonValue::Number(n) => {
                state.write_u8(2);
                n.hash(state);
            }
            JsonValue::String(s) => {
                state.write_u8(3);
                s.hash(state);
            }
            JsonValue::Array(items) => {
                state.write_u8(4);
                items.len().hash(state);
                for item in items {
                    Self(item).hash(state);
                }
            }
            JsonValue::Object(map) => {
                state.write_u8(5);
                map.len().hash(state);
                let mut combined = 0u64;
                for (key, val) in map {
                    let mut entry_hasher = Fnv1aHasher::new();
                    key.hash(&mut entry_hasher);
                    Self(val).hash(&mut entry_hasher);
                    combined = combined.wrapping_add(mix_u64(entry_hasher.finish()));
                }
                state.write_u64(combined);
            }
        }
    }
}

struct Fnv1aHasher(u64);

impl Fnv1aHasher {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;

    const fn new() -> Self {
        Self(Self::OFFSET_BASIS)
    }
}

impl Hasher for Fnv1aHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 ^= u64::from(byte);
            self.0 = self.0.wrapping_mul(Self::PRIME);
        }
    }
}

const fn mix_u64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn hash_json(value: HashableJson<'_>) -> u64 {
    let mut hasher = Fnv1aHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

struct PermBucket<'a> {
    key: HashableJson<'a>,
    indices: Vec<usize>,
    cursor: usize,
}

fn find_permutation(before: &[JsonValue], after: &[JsonValue]) -> Option<Permutation> {
    let mut buckets: BTreeMap<u64, Vec<PermBucket<'_>>> = BTreeMap::new();
    for (idx, val) in before.iter().enumerate() {
        let key = HashableJson(val);
        let hash = hash_json(key);
        let entries = buckets.entry(hash).or_default();
        if let Some(bucket) = entries.iter_mut().find(|bucket| bucket.key == key) {
            bucket.indices.push(idx);
        } else {
            entries.push(PermBucket {
                key,
                indices: vec![idx],
                cursor: 0,
            });
        }
    }
    let mut mapping = Vec::with_capacity(after.len());
    for val in after {
        let key = HashableJson(val);
        let hash = hash_json(key);
        let entries = buckets.get_mut(&hash)?;
        let bucket = entries.iter_mut().find(|bucket| bucket.key == key)?;
        let &src_idx = bucket.indices.get(bucket.cursor)?;
        bucket.cursor = bucket.cursor.saturating_add(1);
        mapping.push(src_idx);
    }
    Permutation::try_new(mapping).ok()
}
