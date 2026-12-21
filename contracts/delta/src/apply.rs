//! Mutable and copy-on-write immutable operation appliers.

use crate::{DeltaError, JsonValue, NonEmptyPath, Op, Path, Permutation, Segment};

/// Applies decoded operations in place to an owned JSON value.
pub fn apply(target: Option<JsonValue>, ops: &[Op]) -> Result<JsonValue, DeltaError> {
    let mut root = target;
    for op in ops {
        apply_one(&mut root, op)?;
    }
    root.ok_or_else(|| DeltaError::UnresolvablePath {
        detail: "missing root value".to_owned(),
    })
}

/// Applies one decoded batch without mutating the input JSON value.
pub fn apply_immutable(target: Option<&JsonValue>, ops: &[Op]) -> Result<JsonValue, DeltaError> {
    apply(target.cloned(), ops)
}

/// Applies multiple decoded batches sequentially without mutating the input JSON value.
pub fn apply_immutable_batches<'a>(
    target: Option<&JsonValue>,
    batches: impl IntoIterator<Item = &'a [Op]>,
) -> Result<JsonValue, DeltaError> {
    let mut root = target.cloned();
    for ops in batches {
        for op in ops {
            apply_one(&mut root, op)?;
        }
    }
    root.ok_or_else(|| DeltaError::UnresolvablePath {
        detail: "missing root value".to_owned(),
    })
}

fn apply_one(root: &mut Option<JsonValue>, op: &Op) -> Result<(), DeltaError> {
    match op {
        Op::ReplaceRoot(value) => {
            *root = Some(value.clone());
            Ok(())
        }
        Op::Set { path, value } => apply_set(require_root_mut(root)?, path, value.clone()),
        Op::Delete { path } => apply_delete(require_root_mut(root)?, path),
        Op::AppendString { path, text } => apply_append(require_root_mut(root)?, path, text),
        Op::TruncateString { path, count } => apply_truncate(require_root_mut(root)?, path, *count),
        Op::SpliceArray {
            path,
            index,
            remove,
            items,
        } => apply_splice(require_root_mut(root)?, path, *index, *remove, items),
        Op::PermuteArray { path, permutation } => {
            apply_permute(require_root_mut(root)?, path, permutation)
        }
    }
}

fn require_root_mut(root: &mut Option<JsonValue>) -> Result<&mut JsonValue, DeltaError> {
    root.as_mut().ok_or_else(|| DeltaError::UnresolvablePath {
        detail: "operation requires an initialized root value".to_owned(),
    })
}

fn resolve_mut<'a>(root: &'a mut JsonValue, path: &Path) -> Result<&'a mut JsonValue, DeltaError> {
    let mut current = root;
    for segment in path.as_slice() {
        current = match (current, segment) {
            (JsonValue::Object(map), Segment::Key(key)) => {
                map.get_mut(key)
                    .ok_or_else(|| DeltaError::UnresolvablePath {
                        detail: format!("missing object key `{key}`"),
                    })?
            }
            (JsonValue::Array(arr), Segment::Index(idx)) => {
                let len = arr.len();
                arr.get_mut(*idx)
                    .ok_or(DeltaError::IndexOutOfBounds { index: *idx, len })?
            }
            (JsonValue::Object(_), Segment::Index(_)) => {
                return Err(DeltaError::TypeMismatch { expected: "array" });
            }
            (JsonValue::Array(_), Segment::Key(_)) => {
                return Err(DeltaError::TypeMismatch { expected: "object" });
            }
            (_, _) => {
                return Err(DeltaError::TypeMismatch {
                    expected: "object or array",
                });
            }
        };
    }
    Ok(current)
}

fn apply_set(
    root: &mut JsonValue,
    path: &NonEmptyPath,
    value: JsonValue,
) -> Result<(), DeltaError> {
    let (parent_path, last) = path.split_last();
    let parent = resolve_mut(root, &parent_path)?;
    match (parent, last) {
        (JsonValue::Object(map), Segment::Key(key)) => {
            map.insert(key.clone(), value);
            Ok(())
        }
        (JsonValue::Array(arr), Segment::Index(idx)) => {
            let len = arr.len();
            if *idx > len {
                return Err(DeltaError::IndexOutOfBounds { index: *idx, len });
            }
            if *idx == len {
                arr.push(value);
            } else if let Some(slot) = arr.get_mut(*idx) {
                *slot = value;
            }
            Ok(())
        }
        (JsonValue::Object(_), Segment::Index(_)) => {
            Err(DeltaError::TypeMismatch { expected: "array" })
        }
        (JsonValue::Array(_), Segment::Key(_)) => {
            Err(DeltaError::TypeMismatch { expected: "object" })
        }
        (_, _) => Err(DeltaError::TypeMismatch {
            expected: "object or array",
        }),
    }
}

fn apply_delete(root: &mut JsonValue, path: &NonEmptyPath) -> Result<(), DeltaError> {
    let (parent_path, last) = path.split_last();
    let parent = resolve_mut(root, &parent_path)?;
    match (parent, last) {
        (JsonValue::Object(map), Segment::Key(key)) => {
            map.remove(key);
            Ok(())
        }
        (JsonValue::Array(arr), Segment::Index(idx)) => {
            let len = arr.len();
            if *idx >= len {
                return Err(DeltaError::IndexOutOfBounds { index: *idx, len });
            }
            arr.remove(*idx);
            Ok(())
        }
        (JsonValue::Object(_), Segment::Index(_)) => {
            Err(DeltaError::TypeMismatch { expected: "array" })
        }
        (JsonValue::Array(_), Segment::Key(_)) => {
            Err(DeltaError::TypeMismatch { expected: "object" })
        }
        (_, _) => Err(DeltaError::TypeMismatch {
            expected: "object or array",
        }),
    }
}

fn apply_append(root: &mut JsonValue, path: &NonEmptyPath, text: &str) -> Result<(), DeltaError> {
    let JsonValue::String(existing) = resolve_mut(root, &path.to_path())? else {
        return Err(DeltaError::TypeMismatch { expected: "string" });
    };
    existing.push_str(text);
    Ok(())
}

fn apply_truncate(
    root: &mut JsonValue,
    path: &NonEmptyPath,
    count: usize,
) -> Result<(), DeltaError> {
    let JsonValue::String(existing) = resolve_mut(root, &path.to_path())? else {
        return Err(DeltaError::TypeMismatch { expected: "string" });
    };
    if count == 0 {
        return Ok(());
    }
    let byte_offset = existing
        .char_indices()
        .nth(count)
        .map_or(existing.len(), |(idx, _)| idx);
    existing.drain(..byte_offset);
    Ok(())
}

fn apply_splice(
    root: &mut JsonValue,
    path: &Path,
    index: usize,
    remove: usize,
    items: &[JsonValue],
) -> Result<(), DeltaError> {
    let JsonValue::Array(arr) = resolve_mut(root, path)? else {
        return Err(DeltaError::TypeMismatch { expected: "array" });
    };
    let start = index.min(arr.len());
    let end = start.saturating_add(remove).min(arr.len());
    arr.splice(start..end, items.iter().cloned());
    Ok(())
}

fn apply_permute(
    root: &mut JsonValue,
    path: &Path,
    permutation: &Permutation,
) -> Result<(), DeltaError> {
    let JsonValue::Array(arr) = resolve_mut(root, path)? else {
        return Err(DeltaError::TypeMismatch { expected: "array" });
    };
    if arr.len() != permutation.len() {
        return Err(DeltaError::InvalidPermutation {
            detail: format!(
                "permutation length {} does not match array length {}",
                permutation.len(),
                arr.len()
            ),
        });
    }
    let previous = arr.clone();
    let mut reordered = Vec::with_capacity(previous.len());
    for &src_idx in permutation.as_slice() {
        let item =
            previous
                .get(src_idx)
                .cloned()
                .ok_or_else(|| DeltaError::InvalidPermutation {
                    detail: format!("permutation index {src_idx} out of bounds"),
                })?;
        reordered.push(item);
    }
    *arr = reordered;
    Ok(())
}
