//! Safe JSON path segments, paths, and compile-time non-empty paths.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::DeltaError;

/// Object keys rejected as path segments to prevent prototype-chain confusion across runtimes.
pub const RESERVED_SEGMENTS: [&str; 3] = ["__proto__", "constructor", "prototype"];

/// One validated segment of a JSON path: either an object key or an array index.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Segment {
    /// Safe object property name.
    Key(String),
    /// Non-negative array element index.
    Index(usize),
}

impl Segment {
    /// Constructs a validated object key segment, rejecting reserved segments.
    pub fn key(name: impl Into<String>) -> Result<Self, DeltaError> {
        let key = name.into();
        if RESERVED_SEGMENTS.contains(&key.as_str()) {
            return Err(DeltaError::UnsafePathSegment { segment: key });
        }
        Ok(Self::Key(key))
    }

    /// Constructs an array index segment.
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

/// A validated JSON path (possibly empty, targeting the root value).
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct Path {
    segments: Vec<Segment>,
}

impl Path {
    /// Creates an empty root path.
    #[must_use]
    pub const fn root() -> Self {
        Self {
            segments: Vec::new(),
        }
    }

    /// Creates a path from already-validated segments.
    #[must_use]
    pub const fn from_segments(segments: Vec<Segment>) -> Self {
        Self { segments }
    }

    /// Returns the underlying slice of segments.
    #[must_use]
    pub fn as_slice(&self) -> &[Segment] {
        &self.segments
    }

    /// Returns true if this path targets the root value.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    /// Returns the number of segments in the path.
    #[must_use]
    pub fn len(&self) -> usize {
        self.segments.len()
    }

    /// Returns a new path extended with one segment.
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

    /// Converts into a non-empty path or returns [`DeltaError::EmptyPath`].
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

/// A validated JSON path guaranteed at compile time to contain at least one segment.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NonEmptyPath {
    head: Segment,
    tail: Vec<Segment>,
}

impl NonEmptyPath {
    /// Creates a single-segment non-empty path.
    #[must_use]
    pub const fn single(segment: Segment) -> Self {
        Self {
            head: segment,
            tail: Vec::new(),
        }
    }

    /// Creates a non-empty path from segments, returning [`DeltaError::EmptyPath`] if empty.
    pub fn try_from_segments(segments: Vec<Segment>) -> Result<Self, DeltaError> {
        Path::from_segments(segments).into_non_empty()
    }

    /// Returns the first segment.
    #[must_use]
    pub const fn head(&self) -> &Segment {
        &self.head
    }

    /// Returns all segments after the first.
    #[must_use]
    pub fn tail(&self) -> &[Segment] {
        &self.tail
    }

    /// Returns the parent path and final segment.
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

    /// Converts into an owned [`Path`].
    #[must_use]
    pub fn to_path(&self) -> Path {
        let mut segments = Vec::with_capacity(self.tail.len().saturating_add(1));
        segments.push(self.head.clone());
        segments.extend(self.tail.iter().cloned());
        Path::from_segments(segments)
    }

    /// Joins this prefix with a suffix path.
    #[must_use]
    pub fn join(&self, suffix: &Path) -> Self {
        let mut tail = self.tail.clone();
        tail.extend(suffix.as_slice().iter().cloned());
        Self {
            head: self.head.clone(),
            tail,
        }
    }

    /// Joins this prefix with a non-empty suffix path.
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
