use crate::{DeltaError, JsonValue, NonEmptyPath, Op, Path, Permutation, Segment};

pub fn apply(target: Option<JsonValue>, ops: &[Op]) -> Result<JsonValue, DeltaError> {
    let mut root = target;
    for op in ops {
        apply_one(&mut root, op)?;
    }
    root.ok_or_else(|| DeltaError::UnresolvablePath {
        detail: "missing root value".to_owned(),
    })
}

pub(crate) fn apply_in_place(root: &mut JsonValue, op: &Op) -> Result<(), DeltaError> {
    match op {
        Op::ReplaceRoot(value) => {
            *root = value.clone();
            Ok(())
        }
        Op::Set { path, value } => apply_set(root, path, value.clone()),
        Op::Delete { path } => apply_delete(root, path),
        Op::AppendString { path, text } => apply_append(root, path, text),
        Op::TruncateString { path, count } => apply_truncate(root, path, *count),
        Op::SpliceArray {
            path,
            index,
            remove,
            items,
        } => apply_splice(root, path, *index, *remove, items),
        Op::PermuteArray { path, permutation } => apply_permute(root, path, permutation),
    }
}

pub fn apply_immutable(target: Option<&JsonValue>, ops: &[Op]) -> Result<JsonValue, DeltaError> {
    apply(target.cloned(), ops)
}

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
        Op::Set { .. }
        | Op::Delete { .. }
        | Op::AppendString { .. }
        | Op::TruncateString { .. }
        | Op::SpliceArray { .. }
        | Op::PermuteArray { .. } => apply_in_place(require_root_mut(root)?, op),
    }
}

fn require_root_mut(root: &mut Option<JsonValue>) -> Result<&mut JsonValue, DeltaError> {
    root.as_mut().ok_or_else(|| DeltaError::UnresolvablePath {
        detail: "operation requires an initialized root value".to_owned(),
    })
}

fn resolve_segments_mut<'a, 'p>(
    root: &'a mut JsonValue,
    segments: impl IntoIterator<Item = &'p Segment>,
) -> Result<&'a mut JsonValue, DeltaError> {
    let mut current = root;
    for segment in segments {
        current = match (current, segment) {
            (JsonValue::Object(map), Segment::Key(key)) => {
                map.get_mut(key.as_str())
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

fn resolve_non_empty_mut<'a>(
    root: &'a mut JsonValue,
    path: &NonEmptyPath,
) -> Result<&'a mut JsonValue, DeltaError> {
    resolve_segments_mut(root, std::iter::once(path.head()).chain(path.tail().iter()))
}

fn resolve_parent_and_last<'a, 'p>(
    root: &'a mut JsonValue,
    path: &'p NonEmptyPath,
) -> Result<(&'a mut JsonValue, &'p Segment), DeltaError> {
    match path.tail().split_last() {
        Some((last, prefix)) => {
            let parent =
                resolve_segments_mut(root, std::iter::once(path.head()).chain(prefix.iter()))?;
            Ok((parent, last))
        }
        None => Ok((root, path.head())),
    }
}

fn resolve_mut<'a>(root: &'a mut JsonValue, path: &Path) -> Result<&'a mut JsonValue, DeltaError> {
    resolve_segments_mut(root, path.as_slice())
}

fn apply_set(
    root: &mut JsonValue,
    path: &NonEmptyPath,
    value: JsonValue,
) -> Result<(), DeltaError> {
    let (parent, last) = resolve_parent_and_last(root, path)?;
    match (parent, last) {
        (JsonValue::Object(map), Segment::Key(key)) => {
            map.insert(key.as_str().to_owned(), value);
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
    let (parent, last) = resolve_parent_and_last(root, path)?;
    match (parent, last) {
        (JsonValue::Object(map), Segment::Key(key)) => {
            if map.remove(key.as_str()).is_none() {
                return Err(DeltaError::UnresolvablePath {
                    detail: format!("missing object key `{}`", key.as_str()),
                });
            }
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

pub(crate) fn apply_append(
    root: &mut JsonValue,
    path: &NonEmptyPath,
    text: &str,
) -> Result<(), DeltaError> {
    let JsonValue::String(existing) = resolve_non_empty_mut(root, path)? else {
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
    let JsonValue::String(existing) = resolve_non_empty_mut(root, path)? else {
        return Err(DeltaError::TypeMismatch { expected: "string" });
    };
    if count == 0 {
        return Ok(());
    }
    let mut char_len = 0usize;
    let mut cut_offset = None;
    for (byte_idx, _) in existing.char_indices() {
        if char_len == count {
            cut_offset = Some(byte_idx);
            break;
        }
        char_len = char_len.saturating_add(1);
    }
    let byte_offset = match cut_offset {
        Some(offset) => offset,
        None if char_len == count => existing.len(),
        None => {
            return Err(DeltaError::IndexOutOfBounds {
                index: count,
                len: char_len,
            });
        }
    };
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
    let len = arr.len();
    if index > len {
        return Err(DeltaError::IndexOutOfBounds { index, len });
    }
    let end = index
        .checked_add(remove)
        .ok_or(DeltaError::IndexOutOfBounds {
            index: usize::MAX,
            len,
        })?;
    if end > len {
        return Err(DeltaError::IndexOutOfBounds { index: end, len });
    }
    arr.splice(index..end, items.iter().cloned());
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
    let mut slots: Vec<Option<JsonValue>> = arr.drain(..).map(Some).collect();
    let mut reordered = Vec::with_capacity(slots.len());
    for &src_idx in permutation.as_slice() {
        let item = slots
            .get_mut(src_idx)
            .and_then(Option::take)
            .ok_or_else(|| DeltaError::InvalidPermutation {
                detail: format!("permutation index {src_idx} out of bounds"),
            })?;
        reordered.push(item);
    }
    *arr = reordered;
    Ok(())
}
