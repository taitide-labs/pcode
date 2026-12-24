mod escape;

use std::mem;

use escape::{EscapeState, StringStep, invalid_streaming_json, step_string_char};

use crate::{DeltaError, JsonObject, JsonValue, NonEmptyPath, Op, PathKey, Segment};

/// Default maximum container nesting depth permitted by [`StreamingJsonParser`].
pub const DEFAULT_MAX_STREAMING_JSON_DEPTH: usize = 64;

/// Default maximum cumulative UTF-8 input bytes permitted by [`StreamingJsonParser`].
pub const DEFAULT_MAX_STREAMING_JSON_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RootState {
    ExpectValue,
    InValue,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ObjExpect {
    KeyOrClose,
    Key,
    Colon,
    Value,
    CommaOrClose,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrExpect {
    ValueOrClose,
    Value,
    InValue,
    CommaOrClose,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Frame {
    Object(ObjExpect),
    Array {
        expect: ArrExpect,
        next_index: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StringTarget {
    Key,
    Value { initialized: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrimitiveKind {
    Number,
    Keyword,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Structural,
    String {
        target: StringTarget,
        escape: EscapeState,
    },
    Primitive(PrimitiveKind),
}

/// Pure incremental JSON parser emitting [`Op`] deltas rooted at a [`NonEmptyPath`]
/// without rebuilding intermediate JSON value trees per chunk.
#[derive(Debug, Clone)]
pub struct StreamingJsonParser {
    base_path: NonEmptyPath,
    max_depth: usize,
    max_bytes: usize,
    bytes_seen: usize,
    root: RootState,
    frames: Vec<Frame>,
    path_suffix: Vec<Segment>,
    mode: Mode,
    token_buf: String,
    failed: bool,
}

impl StreamingJsonParser {
    /// Creates a parser rooted at `base_path` using default depth and byte limits.
    #[must_use]
    pub const fn new(base_path: NonEmptyPath) -> Self {
        Self::with_limits(
            base_path,
            DEFAULT_MAX_STREAMING_JSON_DEPTH,
            DEFAULT_MAX_STREAMING_JSON_BYTES,
        )
    }

    /// Creates a parser rooted at `base_path` with explicit nesting depth and total byte limits.
    #[must_use]
    pub const fn with_limits(base_path: NonEmptyPath, max_depth: usize, max_bytes: usize) -> Self {
        Self {
            base_path,
            max_depth,
            max_bytes,
            bytes_seen: 0,
            root: RootState::ExpectValue,
            frames: Vec::new(),
            path_suffix: Vec::new(),
            mode: Mode::Structural,
            token_buf: String::new(),
            failed: false,
        }
    }

    /// Consumes the next UTF-8 JSON fragment and emits incremental [`Op`]s.
    pub fn push_chunk(&mut self, chunk: &str) -> Result<Vec<Op>, DeltaError> {
        if self.failed {
            return Err(invalid_streaming_json(
                "streaming json parser has already failed",
            ));
        }
        let result = self.push_chunk_inner(chunk);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Finalizes the stream, flushing any trailing primitive token and rejecting truncated JSON.
    pub fn finish(&mut self) -> Result<Vec<Op>, DeltaError> {
        if self.failed {
            return Err(invalid_streaming_json(
                "streaming json parser has already failed",
            ));
        }
        let result = self.finish_inner();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn push_chunk_inner(&mut self, chunk: &str) -> Result<Vec<Op>, DeltaError> {
        let next_bytes = self
            .bytes_seen
            .checked_add(chunk.len())
            .ok_or_else(|| invalid_streaming_json("streaming json byte count overflow"))?;
        if next_bytes > self.max_bytes {
            return Err(invalid_streaming_json(
                "streaming json input exceeds max_bytes limit",
            ));
        }
        self.bytes_seen = next_bytes;

        let mut ops = Vec::new();
        for ch in chunk.chars() {
            self.step_char(ch, &mut ops)?;
        }
        self.flush_streaming_string(&mut ops);
        Ok(ops)
    }

    fn finish_inner(&mut self) -> Result<Vec<Op>, DeltaError> {
        let mut ops = Vec::new();
        match self.mode {
            Mode::Primitive(_) => self.flush_primitive(&mut ops)?,
            Mode::String { .. } => {
                return Err(invalid_streaming_json(
                    "unterminated json string at end of stream",
                ));
            }
            Mode::Structural => {}
        }
        if !self.frames.is_empty() {
            return Err(invalid_streaming_json(
                "unterminated json container at end of stream",
            ));
        }
        match self.root {
            RootState::Done => Ok(ops),
            RootState::ExpectValue => Err(invalid_streaming_json("empty json stream")),
            RootState::InValue => Err(invalid_streaming_json(
                "incomplete json value at end of stream",
            )),
        }
    }

    fn current_path(&self) -> NonEmptyPath {
        self.base_path.join_segments(&self.path_suffix)
    }

    fn flush_streaming_string(&mut self, ops: &mut Vec<Op>) {
        let Mode::String {
            target: StringTarget::Value { initialized },
            escape,
        } = self.mode
        else {
            return;
        };
        if !initialized {
            let text = mem::take(&mut self.token_buf);
            ops.push(Op::Set {
                path: self.current_path(),
                value: JsonValue::String(text),
            });
            self.mode = Mode::String {
                target: StringTarget::Value { initialized: true },
                escape,
            };
        } else if !self.token_buf.is_empty() {
            let text = mem::take(&mut self.token_buf);
            ops.push(Op::AppendString {
                path: self.current_path(),
                text,
            });
        }
    }

    fn step_char(&mut self, ch: char, ops: &mut Vec<Op>) -> Result<(), DeltaError> {
        match self.mode {
            Mode::Structural => self.step_structural(ch, ops),
            Mode::String { target, escape } => self.step_string(target, escape, ch, ops),
            Mode::Primitive(kind) => self.step_primitive(kind, ch, ops),
        }
    }

    fn step_string(
        &mut self,
        target: StringTarget,
        mut escape: EscapeState,
        ch: char,
        ops: &mut Vec<Op>,
    ) -> Result<(), DeltaError> {
        match step_string_char(&mut escape, ch, &mut self.token_buf)? {
            StringStep::Continue => {
                self.mode = Mode::String { target, escape };
                Ok(())
            }
            StringStep::EndOfString => {
                self.mode = Mode::Structural;
                match target {
                    StringTarget::Key => self.finish_object_key(),
                    StringTarget::Value { initialized } => {
                        self.finish_string_value(initialized, ops);
                        Ok(())
                    }
                }
            }
        }
    }

    fn step_primitive(
        &mut self,
        kind: PrimitiveKind,
        ch: char,
        ops: &mut Vec<Op>,
    ) -> Result<(), DeltaError> {
        if is_json_whitespace(ch) || matches!(ch, ',' | '}' | ']') {
            self.flush_primitive(ops)?;
            return self.step_structural(ch, ops);
        }
        let valid_char = match kind {
            PrimitiveKind::Number => {
                ch.is_ascii_digit() || matches!(ch, '.' | 'e' | 'E' | '+' | '-')
            }
            PrimitiveKind::Keyword => ch.is_ascii_lowercase() && self.token_buf.len() < 5,
        };
        if !valid_char {
            return Err(invalid_streaming_json(
                "unexpected character in json primitive",
            ));
        }
        self.token_buf.push(ch);
        Ok(())
    }

    fn step_structural(&mut self, ch: char, ops: &mut Vec<Op>) -> Result<(), DeltaError> {
        if is_json_whitespace(ch) {
            return Ok(());
        }
        match self.frames.last().copied() {
            None => self.step_root(ch, ops),
            Some(Frame::Object(expect)) => self.step_object(expect, ch, ops),
            Some(Frame::Array { expect, next_index }) => {
                self.step_array(expect, next_index, ch, ops)
            }
        }
    }

    fn step_root(&mut self, ch: char, ops: &mut Vec<Op>) -> Result<(), DeltaError> {
        match self.root {
            RootState::ExpectValue => {
                self.root = RootState::InValue;
                self.begin_value(ch, ops)
            }
            RootState::InValue => Err(invalid_streaming_json(
                "unexpected structural token at root",
            )),
            RootState::Done => Err(invalid_streaming_json(
                "unexpected trailing token after root json value",
            )),
        }
    }

    fn step_object(
        &mut self,
        expect: ObjExpect,
        ch: char,
        ops: &mut Vec<Op>,
    ) -> Result<(), DeltaError> {
        match expect {
            ObjExpect::KeyOrClose => match ch {
                '}' => self.close_container(),
                '"' => {
                    self.begin_object_key();
                    Ok(())
                }
                _ => Err(invalid_streaming_json("expected object key or `}`")),
            },
            ObjExpect::Key => {
                if ch == '"' {
                    self.begin_object_key();
                    Ok(())
                } else {
                    Err(invalid_streaming_json("expected object key after `,`"))
                }
            }
            ObjExpect::Colon => {
                if ch == ':' {
                    self.set_top_frame(Frame::Object(ObjExpect::Value))
                } else {
                    Err(invalid_streaming_json("expected `:` after object key"))
                }
            }
            ObjExpect::Value => self.begin_value(ch, ops),
            ObjExpect::CommaOrClose => match ch {
                ',' => self.set_top_frame(Frame::Object(ObjExpect::Key)),
                '}' => self.close_container(),
                _ => Err(invalid_streaming_json("expected `,` or `}` in object")),
            },
        }
    }

    fn step_array(
        &mut self,
        expect: ArrExpect,
        next_index: usize,
        ch: char,
        ops: &mut Vec<Op>,
    ) -> Result<(), DeltaError> {
        match expect {
            ArrExpect::ValueOrClose => {
                if ch == ']' {
                    return self.close_container();
                }
                self.push_array_index(next_index)?;
                self.begin_value(ch, ops)
            }
            ArrExpect::Value => {
                self.push_array_index(next_index)?;
                self.begin_value(ch, ops)
            }
            ArrExpect::InValue => Err(invalid_streaming_json(
                "unexpected structural token inside array value",
            )),
            ArrExpect::CommaOrClose => match ch {
                ',' => self.set_top_frame(Frame::Array {
                    expect: ArrExpect::Value,
                    next_index,
                }),
                ']' => self.close_container(),
                _ => Err(invalid_streaming_json("expected `,` or `]` in array")),
            },
        }
    }

    fn begin_object_key(&mut self) {
        self.token_buf.clear();
        self.mode = Mode::String {
            target: StringTarget::Key,
            escape: EscapeState::None,
        };
    }

    fn finish_object_key(&mut self) -> Result<(), DeltaError> {
        let key = mem::take(&mut self.token_buf);
        if key.is_empty() {
            return Err(invalid_streaming_json("empty object key is not permitted"));
        }
        let path_key = PathKey::try_new(key)?;
        self.path_suffix.push(Segment::Key(path_key));
        self.set_top_frame(Frame::Object(ObjExpect::Colon))
    }

    fn finish_string_value(&mut self, initialized: bool, ops: &mut Vec<Op>) {
        if !initialized {
            let text = mem::take(&mut self.token_buf);
            ops.push(Op::Set {
                path: self.current_path(),
                value: JsonValue::String(text),
            });
        } else if !self.token_buf.is_empty() {
            let text = mem::take(&mut self.token_buf);
            ops.push(Op::AppendString {
                path: self.current_path(),
                text,
            });
        }
        self.complete_value();
    }

    fn begin_value(&mut self, ch: char, ops: &mut Vec<Op>) -> Result<(), DeltaError> {
        match ch {
            '{' => {
                self.check_depth()?;
                ops.push(Op::Set {
                    path: self.current_path(),
                    value: JsonValue::Object(JsonObject::new()),
                });
                self.frames.push(Frame::Object(ObjExpect::KeyOrClose));
                Ok(())
            }
            '[' => {
                self.check_depth()?;
                ops.push(Op::Set {
                    path: self.current_path(),
                    value: JsonValue::Array(Vec::new()),
                });
                self.frames.push(Frame::Array {
                    expect: ArrExpect::ValueOrClose,
                    next_index: 0,
                });
                Ok(())
            }
            '"' => {
                self.token_buf.clear();
                self.mode = Mode::String {
                    target: StringTarget::Value { initialized: false },
                    escape: EscapeState::None,
                };
                Ok(())
            }
            '-' | '0'..='9' => {
                self.token_buf.clear();
                self.token_buf.push(ch);
                self.mode = Mode::Primitive(PrimitiveKind::Number);
                Ok(())
            }
            't' | 'f' | 'n' => {
                self.token_buf.clear();
                self.token_buf.push(ch);
                self.mode = Mode::Primitive(PrimitiveKind::Keyword);
                Ok(())
            }
            _ => Err(invalid_streaming_json(
                "unexpected token while expecting json value",
            )),
        }
    }

    fn flush_primitive(&mut self, ops: &mut Vec<Op>) -> Result<(), DeltaError> {
        let token = mem::take(&mut self.token_buf);
        self.mode = Mode::Structural;
        let value: JsonValue = serde_json::from_str(&token).map_err(|err| {
            invalid_streaming_json(format!("invalid json primitive `{token}`: {err}"))
        })?;
        ops.push(Op::Set {
            path: self.current_path(),
            value,
        });
        self.complete_value();
        Ok(())
    }

    fn close_container(&mut self) -> Result<(), DeltaError> {
        if self.frames.pop().is_none() {
            return Err(invalid_streaming_json("unexpected container close token"));
        }
        self.complete_value();
        Ok(())
    }

    fn complete_value(&mut self) {
        match self.frames.last_mut() {
            None => {
                self.root = RootState::Done;
            }
            Some(Frame::Object(expect)) => {
                drop(self.path_suffix.pop());
                *expect = ObjExpect::CommaOrClose;
            }
            Some(Frame::Array { expect, .. }) => {
                drop(self.path_suffix.pop());
                *expect = ArrExpect::CommaOrClose;
            }
        }
    }

    fn push_array_index(&mut self, index: usize) -> Result<(), DeltaError> {
        let next_index = index
            .checked_add(1)
            .ok_or_else(|| invalid_streaming_json("array index overflow"))?;
        self.path_suffix.push(Segment::index(index));
        self.set_top_frame(Frame::Array {
            expect: ArrExpect::InValue,
            next_index,
        })
    }

    fn set_top_frame(&mut self, frame: Frame) -> Result<(), DeltaError> {
        let Some(top) = self.frames.last_mut() else {
            return Err(invalid_streaming_json("missing container frame"));
        };
        *top = frame;
        Ok(())
    }

    fn check_depth(&self) -> Result<(), DeltaError> {
        if self.frames.len() >= self.max_depth {
            return Err(invalid_streaming_json(
                "streaming json nesting exceeds max_depth limit",
            ));
        }
        Ok(())
    }
}

const fn is_json_whitespace(ch: char) -> bool {
    matches!(ch, ' ' | '\t' | '\n' | '\r')
}
