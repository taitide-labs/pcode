use thiserror::Error;

pub const MAX_SSE_EVENT_BYTES: usize = 4 * 1024 * 1024;
const UTF8_BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    pub event: Option<String>,
    pub data: String,
}

impl SseEvent {
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.data == "[DONE]"
    }

    #[must_use]
    pub fn is_error_event(&self) -> bool {
        self.event
            .as_deref()
            .is_some_and(|name| name.eq_ignore_ascii_case("error"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum SseParseError {
    #[error("SSE event exceeded maximum size of {max_bytes} bytes")]
    EventTooLarge { max_bytes: usize },

    #[error("SSE stream contained invalid UTF-8: {detail}")]
    InvalidUtf8 { detail: String },
}

#[derive(Debug, Clone)]
pub struct SseParser {
    line_buf: Vec<u8>,
    event_name: Option<String>,
    data_lines: Vec<String>,
    event_bytes: usize,
    max_event_bytes: usize,
    saw_cr: bool,
    at_stream_start: bool,
}

impl Default for SseParser {
    fn default() -> Self {
        Self::new(MAX_SSE_EVENT_BYTES)
    }
}

impl SseParser {
    #[must_use]
    pub const fn new(max_event_bytes: usize) -> Self {
        Self {
            line_buf: Vec::new(),
            event_name: None,
            data_lines: Vec::new(),
            event_bytes: 0,
            max_event_bytes,
            saw_cr: false,
            at_stream_start: true,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, SseParseError> {
        let mut events = Vec::new();
        let mut remaining = chunk;

        while !remaining.is_empty() {
            if self.saw_cr {
                self.saw_cr = false;
                if let Some((&first, rest)) = remaining.split_first()
                    && first == b'\n'
                {
                    remaining = rest;
                    continue;
                }
            }

            if let Some(pos) = remaining.iter().position(|&b| b == b'\n' || b == b'\r') {
                let Some((prefix, after)) = remaining.split_at_checked(pos) else {
                    break;
                };
                let Some((&term, rest)) = after.split_first() else {
                    break;
                };
                self.append_line_bytes(prefix)?;
                if term == b'\r' {
                    self.saw_cr = true;
                }
                if let Some(event) = self.finalize_line()? {
                    events.push(event);
                }
                remaining = rest;
            } else {
                self.append_line_bytes(remaining)?;
                break;
            }
        }

        Ok(events)
    }

    pub fn finish(&mut self) -> Result<Option<SseEvent>, SseParseError> {
        if !self.line_buf.is_empty()
            && let Some(event) = self.finalize_line()?
        {
            return Ok(Some(event));
        }
        Ok(self.take_event())
    }

    fn append_line_bytes(&mut self, bytes: &[u8]) -> Result<(), SseParseError> {
        let projected = self
            .event_bytes
            .saturating_add(self.line_buf.len())
            .saturating_add(bytes.len());
        if projected > self.max_event_bytes {
            return Err(SseParseError::EventTooLarge {
                max_bytes: self.max_event_bytes,
            });
        }
        self.line_buf.extend_from_slice(bytes);
        Ok(())
    }

    fn finalize_line(&mut self) -> Result<Option<SseEvent>, SseParseError> {
        let result = self.parse_current_line();
        self.line_buf.clear();
        result
    }

    fn parse_current_line(&mut self) -> Result<Option<SseEvent>, SseParseError> {
        let stripped = if self.at_stream_start {
            self.at_stream_start = false;
            self.line_buf
                .strip_prefix(&UTF8_BOM)
                .unwrap_or(&self.line_buf)
        } else {
            &self.line_buf
        };

        let line = std::str::from_utf8(stripped).map_err(|err| SseParseError::InvalidUtf8 {
            detail: err.to_string(),
        })?;

        if line.is_empty() {
            return Ok(self.take_event());
        }
        if line.starts_with(':') {
            return Ok(None);
        }

        let (field, raw_value) = line.split_once(':').unwrap_or((line, ""));
        let value = raw_value.strip_prefix(' ').unwrap_or(raw_value);
        apply_field(
            field,
            value,
            self.max_event_bytes,
            &mut self.event_bytes,
            &mut self.event_name,
            &mut self.data_lines,
        )?;
        Ok(None)
    }

    fn take_event(&mut self) -> Option<SseEvent> {
        let event = self.event_name.take();
        self.event_bytes = 0;
        if self.data_lines.is_empty() {
            return None;
        }
        let data = self.data_lines.join("\n");
        self.data_lines.clear();
        Some(SseEvent { event, data })
    }
}

fn apply_field(
    field: &str,
    value: &str,
    max_event_bytes: usize,
    event_bytes: &mut usize,
    event_name: &mut Option<String>,
    data_lines: &mut Vec<String>,
) -> Result<(), SseParseError> {
    match field {
        "data" => {
            let sep_len = usize::from(!data_lines.is_empty());
            let next_bytes = event_bytes
                .saturating_add(sep_len)
                .saturating_add(value.len());
            if next_bytes > max_event_bytes {
                return Err(SseParseError::EventTooLarge {
                    max_bytes: max_event_bytes,
                });
            }
            *event_bytes = next_bytes;
            data_lines.push(value.to_owned());
        }
        "event" => {
            let prev_len = event_name.as_ref().map_or(0, String::len);
            let next_bytes = event_bytes
                .saturating_sub(prev_len)
                .saturating_add(value.len());
            if next_bytes > max_event_bytes {
                return Err(SseParseError::EventTooLarge {
                    max_bytes: max_event_bytes,
                });
            }
            *event_bytes = next_bytes;
            *event_name = Some(value.to_owned());
        }
        _ => {}
    }
    Ok(())
}
