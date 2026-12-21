//! Compact wire codec with second-use path interning and intra-batch path omission.

use serde::de::{self, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::{DeltaError, JsonValue, Op, Path, Permutation};

/// Either an inline path or a dictionary ID defined earlier by `WireOp::DefinePath`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathRef {
    /// Inline path array.
    Inline(Path),
    /// Interned numeric path identifier.
    Id(u32),
}

impl Serialize for PathRef {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Inline(path) => path.serialize(serializer),
            Self::Id(id) => serializer.serialize_u32(*id),
        }
    }
}

impl<'de> Deserialize<'de> for PathRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawPathRef {
            Id(u32),
            Inline(Path),
        }
        match RawPathRef::deserialize(deserializer)? {
            RawPathRef::Id(id) => Ok(Self::Id(id)),
            RawPathRef::Inline(path) => Ok(Self::Inline(path)),
        }
    }
}

/// Compact wire operation tuple crossing storage or transport boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireOp {
    /// Defines a path dictionary entry (`["#", id, path]`).
    DefinePath { id: u32, path: Path },
    /// Root replacement (`["r", value]`).
    ReplaceRoot(JsonValue),
    /// Set with explicit or omitted previous path.
    Set {
        path: Option<PathRef>,
        value: JsonValue,
    },
    /// Delete with explicit or omitted previous path.
    Delete { path: Option<PathRef> },
    /// Append string with explicit or omitted previous path.
    AppendString { path: Option<PathRef>, text: String },
    /// Truncate string with explicit or omitted previous path.
    TruncateString { path: Option<PathRef>, count: usize },
    /// Splice array with explicit or omitted previous path.
    SpliceArray {
        path: Option<PathRef>,
        index: usize,
        remove: usize,
        items: Vec<JsonValue>,
    },
    /// Permute array with explicit or omitted previous path.
    PermuteArray {
        path: Option<PathRef>,
        permutation: Permutation,
    },
}

impl Serialize for WireOp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::DefinePath { id, path } => serialize_3(serializer, "#", id, path),
            Self::ReplaceRoot(value) => serialize_2(serializer, "r", value),
            Self::Set {
                path: Some(p),
                value,
            } => serialize_3(serializer, "s", p, value),
            Self::Set { path: None, value } => serialize_2(serializer, "s", value),
            Self::Delete { path: Some(p) } => serialize_2(serializer, "d", p),
            Self::Delete { path: None } => {
                let mut seq = serializer.serialize_seq(Some(1))?;
                seq.serialize_element("d")?;
                seq.end()
            }
            Self::AppendString {
                path: Some(p),
                text,
            } => serialize_3(serializer, "a", p, text),
            Self::AppendString { path: None, text } => serialize_2(serializer, "a", text),
            Self::TruncateString {
                path: Some(p),
                count,
            } => serialize_3(serializer, "t", p, count),
            Self::TruncateString { path: None, count } => serialize_2(serializer, "t", count),
            Self::SpliceArray {
                path,
                index,
                remove,
                items,
            } => serialize_splice(serializer, path.as_ref(), *index, *remove, items),
            Self::PermuteArray {
                path: Some(p),
                permutation,
            } => serialize_3(serializer, "m", p, permutation),
            Self::PermuteArray {
                path: None,
                permutation,
            } => serialize_2(serializer, "m", permutation),
        }
    }
}

fn serialize_2<S: Serializer, A: Serialize>(
    serializer: S,
    verb: &str,
    a: &A,
) -> Result<S::Ok, S::Error> {
    let mut seq = serializer.serialize_seq(Some(2))?;
    seq.serialize_element(verb)?;
    seq.serialize_element(a)?;
    seq.end()
}

fn serialize_3<S: Serializer, A: Serialize, B: Serialize>(
    serializer: S,
    verb: &str,
    a: &A,
    b: &B,
) -> Result<S::Ok, S::Error> {
    let mut seq = serializer.serialize_seq(Some(3))?;
    seq.serialize_element(verb)?;
    seq.serialize_element(a)?;
    seq.serialize_element(b)?;
    seq.end()
}

fn serialize_splice<S: Serializer>(
    serializer: S,
    path: Option<&PathRef>,
    index: usize,
    remove: usize,
    items: &[JsonValue],
) -> Result<S::Ok, S::Error> {
    let len = if path.is_some() { 5 } else { 4 };
    let mut seq = serializer.serialize_seq(Some(len))?;
    seq.serialize_element("p")?;
    if let Some(p) = path {
        seq.serialize_element(p)?;
    }
    seq.serialize_element(&index)?;
    seq.serialize_element(&remove)?;
    seq.serialize_element(items)?;
    seq.end()
}

struct WireOpVisitor;

impl<'de> Visitor<'de> for WireOpVisitor {
    type Value = WireOp;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a wire delta operation tuple")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut raw = Vec::new();
        while let Some(elem) = seq.next_element::<JsonValue>()? {
            raw.push(elem);
        }
        parse_wire_tuple(&raw).map_err(de::Error::custom)
    }
}

fn parse_wire_tuple(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    let verb =
        raw.first()
            .and_then(JsonValue::as_str)
            .ok_or_else(|| DeltaError::InvalidWireOp {
                detail: "missing wire op verb".to_owned(),
            })?;
    match verb {
        "#" => parse_define(raw),
        "r" => parse_replace(raw),
        "s" => parse_set(raw),
        "d" => parse_delete(raw),
        "a" => parse_append(raw),
        "t" => parse_truncate(raw),
        "p" => parse_splice(raw),
        "m" => parse_permute(raw),
        other => Err(DeltaError::InvalidWireOp {
            detail: format!("unknown wire verb `{other}`"),
        }),
    }
}

fn from_json<T: serde::de::DeserializeOwned>(
    val: &JsonValue,
    label: &str,
) -> Result<T, DeltaError> {
    serde_json::from_value(val.clone()).map_err(|err| DeltaError::InvalidWireOp {
        detail: format!("invalid {label}: {err}"),
    })
}

fn parse_define(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_, id_val, path_val] => Ok(WireOp::DefinePath {
            id: from_json(id_val, "path id")?,
            path: from_json(path_val, "path")?,
        }),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `#` arity".to_owned(),
        }),
    }
}

fn parse_replace(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_, value] => Ok(WireOp::ReplaceRoot(value.clone())),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `r` arity".to_owned(),
        }),
    }
}

fn parse_set(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_, value] => Ok(WireOp::Set {
            path: None,
            value: value.clone(),
        }),
        [_, path_val, value] => Ok(WireOp::Set {
            path: Some(from_json(path_val, "path ref")?),
            value: value.clone(),
        }),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `s` arity".to_owned(),
        }),
    }
}

fn parse_delete(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_] => Ok(WireOp::Delete { path: None }),
        [_, path_val] => Ok(WireOp::Delete {
            path: Some(from_json(path_val, "path ref")?),
        }),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `d` arity".to_owned(),
        }),
    }
}

fn parse_append(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_, text_val] => Ok(WireOp::AppendString {
            path: None,
            text: from_json(text_val, "append text")?,
        }),
        [_, path_val, text_val] => Ok(WireOp::AppendString {
            path: Some(from_json(path_val, "path ref")?),
            text: from_json(text_val, "append text")?,
        }),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `a` arity".to_owned(),
        }),
    }
}

fn parse_truncate(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_, count_val] => Ok(WireOp::TruncateString {
            path: None,
            count: from_json(count_val, "truncate count")?,
        }),
        [_, path_val, count_val] => Ok(WireOp::TruncateString {
            path: Some(from_json(path_val, "path ref")?),
            count: from_json(count_val, "truncate count")?,
        }),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `t` arity".to_owned(),
        }),
    }
}

fn parse_splice(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_, idx_val, rem_val, items_val] => Ok(WireOp::SpliceArray {
            path: None,
            index: from_json(idx_val, "splice index")?,
            remove: from_json(rem_val, "splice remove")?,
            items: from_json(items_val, "splice items")?,
        }),
        [_, path_val, idx_val, rem_val, items_val] => Ok(WireOp::SpliceArray {
            path: Some(from_json(path_val, "path ref")?),
            index: from_json(idx_val, "splice index")?,
            remove: from_json(rem_val, "splice remove")?,
            items: from_json(items_val, "splice items")?,
        }),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `p` arity".to_owned(),
        }),
    }
}

fn parse_permute(raw: &[JsonValue]) -> Result<WireOp, DeltaError> {
    match raw {
        [_, perm_val] => Ok(WireOp::PermuteArray {
            path: None,
            permutation: from_json(perm_val, "permutation")?,
        }),
        [_, path_val, perm_val] => Ok(WireOp::PermuteArray {
            path: Some(from_json(path_val, "path ref")?),
            permutation: from_json(perm_val, "permutation")?,
        }),
        _ => Err(DeltaError::InvalidWireOp {
            detail: "invalid `m` arity".to_owned(),
        }),
    }
}

impl<'de> Deserialize<'de> for WireOp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(WireOpVisitor)
    }
}

/// Stateful stream encoder that interns repeated paths on second use and omits consecutive paths.
#[derive(Debug, Default, Clone)]
pub struct Encoder {
    seen: BTreeSet<Path>,
    ids: BTreeMap<Path, u32>,
    next_id: u32,
}

impl Encoder {
    /// Creates a fresh encoder with an empty path dictionary.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Encodes one batch of decoded operations into compact wire operations.
    pub fn encode(&mut self, ops: &[Op]) -> Vec<WireOp> {
        let mut previous: Option<Path> = None;
        let mut out = Vec::with_capacity(ops.len());
        for op in ops {
            if let Op::ReplaceRoot(value) = op {
                out.push(WireOp::ReplaceRoot(value.clone()));
                self.seen.clear();
                self.ids.clear();
                self.next_id = 0;
                previous = None;
                continue;
            }
            let path = op_path(op);
            let path_ref = self.encode_path(&path, &mut previous, &mut out);
            out.push(build_wire_op(op, path_ref));
        }
        out
    }

    fn encode_path(
        &mut self,
        path: &Path,
        previous: &mut Option<Path>,
        out: &mut Vec<WireOp>,
    ) -> Option<PathRef> {
        if previous.as_ref() == Some(path) {
            return None;
        }
        let resolved = if let Some(&id) = self.ids.get(path) {
            PathRef::Id(id)
        } else if self.seen.contains(path) {
            let id = self.next_id;
            self.next_id = self.next_id.saturating_add(1);
            self.ids.insert(path.clone(), id);
            out.push(WireOp::DefinePath {
                id,
                path: path.clone(),
            });
            PathRef::Id(id)
        } else {
            self.seen.insert(path.clone());
            PathRef::Inline(path.clone())
        };
        *previous = Some(path.clone());
        Some(resolved)
    }
}

fn op_path(op: &Op) -> Path {
    match op {
        Op::ReplaceRoot(_) => Path::root(),
        Op::Set { path, .. }
        | Op::Delete { path }
        | Op::AppendString { path, .. }
        | Op::TruncateString { path, .. } => path.to_path(),
        Op::SpliceArray { path, .. } | Op::PermuteArray { path, .. } => path.clone(),
    }
}

fn build_wire_op(op: &Op, path: Option<PathRef>) -> WireOp {
    match op {
        Op::ReplaceRoot(value) => WireOp::ReplaceRoot(value.clone()),
        Op::Set { value, .. } => WireOp::Set {
            path,
            value: value.clone(),
        },
        Op::Delete { .. } => WireOp::Delete { path },
        Op::AppendString { text, .. } => WireOp::AppendString {
            path,
            text: text.clone(),
        },
        Op::TruncateString { count, .. } => WireOp::TruncateString {
            path,
            count: *count,
        },
        Op::SpliceArray {
            index,
            remove,
            items,
            ..
        } => WireOp::SpliceArray {
            path,
            index: *index,
            remove: *remove,
            items: items.clone(),
        },
        Op::PermuteArray { permutation, .. } => WireOp::PermuteArray {
            path,
            permutation: permutation.clone(),
        },
    }
}

/// Stateful stream decoder paired with one [`Encoder`].
#[derive(Debug, Default, Clone)]
pub struct Decoder {
    paths: BTreeMap<u32, Path>,
}

impl Decoder {
    /// Creates a fresh decoder with an empty path dictionary.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates and decodes one batch of wire operations into full [`Op`]s.
    pub fn decode(&mut self, wire: &[WireOp]) -> Result<Vec<Op>, DeltaError> {
        let mut previous: Option<Path> = None;
        let mut out = Vec::with_capacity(wire.len());
        for item in wire {
            match item {
                WireOp::DefinePath { id, path } => {
                    self.paths.insert(*id, path.clone());
                }
                WireOp::ReplaceRoot(value) => {
                    out.push(Op::ReplaceRoot(value.clone()));
                    self.paths.clear();
                    previous = None;
                }
                WireOp::Set { path, value } => {
                    let resolved = self.resolve_ref(path.as_ref(), &mut previous)?;
                    out.push(Op::Set {
                        path: resolved.into_non_empty()?,
                        value: value.clone(),
                    });
                }
                WireOp::Delete { path } => {
                    let resolved = self.resolve_ref(path.as_ref(), &mut previous)?;
                    out.push(Op::Delete {
                        path: resolved.into_non_empty()?,
                    });
                }
                WireOp::AppendString { path, text } => {
                    let resolved = self.resolve_ref(path.as_ref(), &mut previous)?;
                    out.push(Op::AppendString {
                        path: resolved.into_non_empty()?,
                        text: text.clone(),
                    });
                }
                WireOp::TruncateString { path, count } => {
                    let resolved = self.resolve_ref(path.as_ref(), &mut previous)?;
                    out.push(Op::TruncateString {
                        path: resolved.into_non_empty()?,
                        count: *count,
                    });
                }
                WireOp::SpliceArray {
                    path,
                    index,
                    remove,
                    items,
                } => {
                    let resolved = self.resolve_ref(path.as_ref(), &mut previous)?;
                    out.push(Op::SpliceArray {
                        path: resolved,
                        index: *index,
                        remove: *remove,
                        items: items.clone(),
                    });
                }
                WireOp::PermuteArray { path, permutation } => {
                    let resolved = self.resolve_ref(path.as_ref(), &mut previous)?;
                    out.push(Op::PermuteArray {
                        path: resolved,
                        permutation: permutation.clone(),
                    });
                }
            }
        }
        Ok(out)
    }

    fn resolve_ref(
        &self,
        path_ref: Option<&PathRef>,
        previous: &mut Option<Path>,
    ) -> Result<Path, DeltaError> {
        let Some(ref_val) = path_ref else {
            return previous.clone().ok_or_else(|| DeltaError::InvalidWireOp {
                detail: "shortened wire op has no previous path in batch".to_owned(),
            });
        };
        let resolved = match ref_val {
            PathRef::Inline(path) => path.clone(),
            PathRef::Id(id) => {
                self.paths
                    .get(id)
                    .cloned()
                    .ok_or_else(|| DeltaError::InvalidWireOp {
                        detail: format!("unknown path dictionary id {id}"),
                    })?
            }
        };
        *previous = Some(resolved.clone());
        Ok(resolved)
    }
}
