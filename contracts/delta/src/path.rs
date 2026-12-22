use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::DeltaError;

pub const RESERVED_SEGMENTS: [&str; 3] = ["__proto__", "constructor", "prototype"];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Segment {
    Key(String),
    Index(usize),
}

impl Segment {
    pub fn key(name: impl Into<String>) -> Result<Self, DeltaError> {
        let key = name.into();
        if RESERVED_SEGMENTS.contains(&key.as_str()) {
            return Err(DeltaError::UnsafePathSegment { segment: key });
        }
        Ok(Self::Key(key))
    }

    #[must_use]
    pub const fn index(index: usize) -> Self {
        Self::Index(index)
    }
}

impl Serialize for Segment {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Key(key) => serializer.serialize_str(key),
            Self::Index(index) => serializer.serialize_u64(*index as u64),
        }
    }
}

impl<'de> Deserialize<'de> for Segment {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawSeg {
            Key(String),
            Index(usize),
        }
        match RawSeg::deserialize(deserializer)? {
            RawSeg::Key(key) => Self::key(key).map_err(serde::de::Error::custom),
            RawSeg::Index(index) => Ok(Self::Index(index)),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct Path {
    segments: Vec<Segment>,
}

impl Path {
    #[must_use]
    pub const fn root() -> Self {
        Self {
            segments: Vec::new(),
        }
    }

    #[must_use]
    pub const fn from_segments(segments: Vec<Segment>) -> Self {
        Self { segments }
    }

    #[must_use]
    pub fn as_slice(&self) -> &[Segment] {
        &self.segments
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.segments.len()
    }

    #[must_use]
    pub fn child(&self, segment: Segment) -> NonEmptyPath {
        let mut iter = self.segments.iter().cloned();
        match iter.next() {
            Some(head) => {
                let mut tail: Vec<Segment> = iter.collect();
                tail.push(segment);
                NonEmptyPath { head, tail }
            }
            None => NonEmptyPath::single(segment),
        }
    }

    pub fn into_non_empty(self) -> Result<NonEmptyPath, DeltaError> {
        let mut iter = self.segments.into_iter();
        let head = iter.next().ok_or(DeltaError::EmptyPath)?;
        Ok(NonEmptyPath {
            head,
            tail: iter.collect(),
        })
    }
}

impl<'de> Deserialize<'de> for Path {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let segments = Vec::<Segment>::deserialize(deserializer)?;
        Ok(Self { segments })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NonEmptyPath {
    head: Segment,
    tail: Vec<Segment>,
}

impl NonEmptyPath {
    #[must_use]
    pub const fn single(segment: Segment) -> Self {
        Self {
            head: segment,
            tail: Vec::new(),
        }
    }

    pub fn try_from_segments(segments: Vec<Segment>) -> Result<Self, DeltaError> {
        Path::from_segments(segments).into_non_empty()
    }

    #[must_use]
    pub const fn head(&self) -> &Segment {
        &self.head
    }

    #[must_use]
    pub fn tail(&self) -> &[Segment] {
        &self.tail
    }

    #[must_use]
    pub fn split_last(&self) -> (Path, &Segment) {
        match self.tail.split_last() {
            Some((last, prefix)) => {
                let mut parent = Vec::with_capacity(prefix.len().saturating_add(1));
                parent.push(self.head.clone());
                parent.extend(prefix.iter().cloned());
                (Path::from_segments(parent), last)
            }
            None => (Path::root(), &self.head),
        }
    }

    #[must_use]
    pub fn to_path(&self) -> Path {
        let mut segments = Vec::with_capacity(self.tail.len().saturating_add(1));
        segments.push(self.head.clone());
        segments.extend(self.tail.iter().cloned());
        Path::from_segments(segments)
    }

    #[must_use]
    pub fn join(&self, suffix: &Path) -> Self {
        let mut tail = self.tail.clone();
        tail.extend(suffix.as_slice().iter().cloned());
        Self {
            head: self.head.clone(),
            tail,
        }
    }

    #[must_use]
    pub fn join_non_empty(&self, suffix: &Self) -> Self {
        let mut tail = self.tail.clone();
        tail.push(suffix.head.clone());
        tail.extend(suffix.tail.iter().cloned());
        Self {
            head: self.head.clone(),
            tail,
        }
    }
}

impl Serialize for NonEmptyPath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_path().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NonEmptyPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let path = Path::deserialize(deserializer)?;
        path.into_non_empty().map_err(serde::de::Error::custom)
    }
}
