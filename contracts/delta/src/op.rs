use serde::de::{self, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

use crate::{DeltaError, JsonValue, NonEmptyPath, Path};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct Permutation {
    indices: Vec<usize>,
}

impl Permutation {
    #[must_use]
    pub fn is_valid_bijection(indices: &[usize]) -> bool {
        let len = indices.len();
        let mut seen = vec![false; len];
        for &idx in indices {
            let Some(slot) = seen.get_mut(idx) else {
                return false;
            };
            if *slot {
                return false;
            }
            *slot = true;
        }
        true
    }

    pub fn try_new(indices: Vec<usize>) -> Result<Self, DeltaError> {
        if !Self::is_valid_bijection(&indices) {
            return Err(DeltaError::InvalidPermutation {
                detail: "permutation is not a bijection".to_owned(),
            });
        }
        Ok(Self { indices })
    }

    #[must_use]
    pub fn as_slice(&self) -> &[usize] {
        &self.indices
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }
}

impl<'de> Deserialize<'de> for Permutation {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let indices = Vec::<usize>::deserialize(deserializer)?;
        Self::try_new(indices).map_err(de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    ReplaceRoot(JsonValue),
    Set {
        path: NonEmptyPath,
        value: JsonValue,
    },
    Delete {
        path: NonEmptyPath,
    },
    AppendString {
        path: NonEmptyPath,
        text: String,
    },
    TruncateString {
        path: NonEmptyPath,
        count: usize,
    },
    SpliceArray {
        path: Path,
        index: usize,
        remove: usize,
        items: Vec<JsonValue>,
    },
    PermuteArray {
        path: Path,
        permutation: Permutation,
    },
}

#[must_use]
pub const fn is_replace(op: &Op) -> bool {
    matches!(op, Op::ReplaceRoot(_))
}

#[must_use]
pub fn is_base(ops: &[Op]) -> bool {
    ops.first().is_some_and(is_replace)
}

#[must_use]
pub fn op_at(prefix: &NonEmptyPath, op: Op) -> Op {
    match op {
        Op::ReplaceRoot(value) => Op::Set {
            path: prefix.clone(),
            value,
        },
        Op::Set { path, value } => Op::Set {
            path: prefix.join_non_empty(&path),
            value,
        },
        Op::Delete { path } => Op::Delete {
            path: prefix.join_non_empty(&path),
        },
        Op::AppendString { path, text } => Op::AppendString {
            path: prefix.join_non_empty(&path),
            text,
        },
        Op::TruncateString { path, count } => Op::TruncateString {
            path: prefix.join_non_empty(&path),
            count,
        },
        Op::SpliceArray {
            path,
            index,
            remove,
            items,
        } => Op::SpliceArray {
            path: prefix.join(&path).to_path(),
            index,
            remove,
            items,
        },
        Op::PermuteArray { path, permutation } => Op::PermuteArray {
            path: prefix.join(&path).to_path(),
            permutation,
        },
    }
}

impl Serialize for Op {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::ReplaceRoot(value) => {
                let mut seq = serializer.serialize_seq(Some(2))?;
                seq.serialize_element("replace")?;
                seq.serialize_element(value)?;
                seq.end()
            }
            Self::Set { path, value } => {
                let mut seq = serializer.serialize_seq(Some(3))?;
                seq.serialize_element("set")?;
                seq.serialize_element(path)?;
                seq.serialize_element(value)?;
                seq.end()
            }
            Self::Delete { path } => {
                let mut seq = serializer.serialize_seq(Some(2))?;
                seq.serialize_element("delete")?;
                seq.serialize_element(path)?;
                seq.end()
            }
            Self::AppendString { path, text } => {
                let mut seq = serializer.serialize_seq(Some(3))?;
                seq.serialize_element("append")?;
                seq.serialize_element(path)?;
                seq.serialize_element(text)?;
                seq.end()
            }
            Self::TruncateString { path, count } => {
                let mut seq = serializer.serialize_seq(Some(3))?;
                seq.serialize_element("truncate")?;
                seq.serialize_element(path)?;
                seq.serialize_element(count)?;
                seq.end()
            }
            Self::SpliceArray {
                path,
                index,
                remove,
                items,
            } => {
                let mut seq = serializer.serialize_seq(Some(5))?;
                seq.serialize_element("splice")?;
                seq.serialize_element(path)?;
                seq.serialize_element(index)?;
                seq.serialize_element(remove)?;
                seq.serialize_element(items)?;
                seq.end()
            }
            Self::PermuteArray { path, permutation } => {
                let mut seq = serializer.serialize_seq(Some(3))?;
                seq.serialize_element("permute")?;
                seq.serialize_element(path)?;
                seq.serialize_element(permutation)?;
                seq.end()
            }
        }
    }
}

fn next_field<'de, T: Deserialize<'de>, A: SeqAccess<'de>>(
    seq: &mut A,
    expected: &'static str,
) -> Result<T, A::Error> {
    seq.next_element()?
        .ok_or_else(|| de::Error::custom(format!("missing {expected}")))
}

fn ensure_end<'de, A: SeqAccess<'de>>(seq: &mut A, verb: &str) -> Result<(), A::Error> {
    if seq.next_element::<de::IgnoredAny>()?.is_some() {
        return Err(de::Error::custom(format!("extra elements for op `{verb}`")));
    }
    Ok(())
}

struct OpVisitor;

impl<'de> Visitor<'de> for OpVisitor {
    type Value = Op;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a delta operation tuple")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let verb: String = next_field(&mut seq, "op verb")?;
        let op = match verb.as_str() {
            "replace" => Op::ReplaceRoot(next_field(&mut seq, "replacement value")?),
            "set" => Op::Set {
                path: next_field(&mut seq, "set path")?,
                value: next_field(&mut seq, "set value")?,
            },
            "delete" => Op::Delete {
                path: next_field(&mut seq, "delete path")?,
            },
            "append" => Op::AppendString {
                path: next_field(&mut seq, "append path")?,
                text: next_field(&mut seq, "append text")?,
            },
            "truncate" => Op::TruncateString {
                path: next_field(&mut seq, "truncate path")?,
                count: next_field(&mut seq, "truncate count")?,
            },
            "splice" => Op::SpliceArray {
                path: next_field(&mut seq, "splice path")?,
                index: next_field(&mut seq, "splice index")?,
                remove: next_field(&mut seq, "splice remove")?,
                items: next_field(&mut seq, "splice items")?,
            },
            "permute" => Op::PermuteArray {
                path: next_field(&mut seq, "permute path")?,
                permutation: next_field(&mut seq, "permutation")?,
            },
            unknown => {
                return Err(de::Error::custom(format!("unknown op verb: {unknown}")));
            }
        };
        ensure_end(&mut seq, &verb)?;
        Ok(op)
    }
}

impl<'de> Deserialize<'de> for Op {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(OpVisitor)
    }
}
