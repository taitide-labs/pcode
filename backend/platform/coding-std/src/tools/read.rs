use std::fmt::Write;
use std::io;
use std::sync::Arc;

use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionError, OutputRetain, ReplayPolicy, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolSubjectOutcome,
};
use serde_json::json;
use tokio::io::AsyncReadExt;

use crate::env::{BoxedAsyncRead, ExecutionEnv};
use crate::tools::read_image::{detect_image_mime, read_image_output};
use crate::tools::{error_result, path_subject, text_result_with_details};

const READ_CHUNK_SIZE: usize = 64 * 1024;
const SNIFF_BYTES: usize = 8 * 1024;
const TRUNCATION_NOTICE_RESERVE: usize = 192;

#[derive(Debug)]
pub(crate) struct ReadTool {
    env: Arc<dyn ExecutionEnv>,
    max_bytes: usize,
    max_lines: usize,
    max_image_bytes: usize,
}

impl ReadTool {
    pub(crate) fn new(
        env: Arc<dyn ExecutionEnv>,
        max_bytes: usize,
        max_lines: usize,
        max_image_bytes: usize,
    ) -> Self {
        Self {
            env,
            max_bytes,
            max_lines,
            max_image_bytes,
        }
    }
}

impl ToolHandler for ReadTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "read".to_owned(),
            description: "Reads a UTF-8 text file or image (PNG/JPEG/GIF/WebP) inside the workspace with bounded memory and optional line offset/limit.".to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["path"],
                "properties": {
                    "path": { "type": "string", "description": "File path relative to workspace root or inside workspace." },
                    "offset": { "type": "integer", "minimum": 1, "description": "1-based starting line number." },
                    "limit": { "type": "integer", "minimum": 1, "description": "Maximum number of lines to return." }
                }
            }),
            replay_policy: ReplayPolicy::Safe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(self.max_bytes),
                max_lines: Some(self.max_lines),
                retain: OutputRetain::Head,
            }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        _ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let env = Arc::clone(&self.env);
        let max_bytes = self.max_bytes;
        let max_lines = self.max_lines;
        let max_image_bytes = self.max_image_bytes;
        let raw_path = arguments
            .get("path")
            .and_then(JsonValue::as_str)
            .map(str::to_owned);
        let offset = arguments
            .get("offset")
            .and_then(JsonValue::as_u64)
            .and_then(|val| usize::try_from(val).ok());
        let limit = arguments
            .get("limit")
            .and_then(JsonValue::as_u64)
            .and_then(|val| usize::try_from(val).ok());

        Box::pin(async move {
            let Some(requested) = raw_path else {
                return Ok(error_result("missing required string argument `path`"));
            };
            let resolved = match env.resolve_path(&requested) {
                Ok(path) => path,
                Err(err) => return Ok(error_result(err.to_string())),
            };
            let meta = match env.metadata(&resolved).await {
                Ok(meta) => meta,
                Err(err) => {
                    return Ok(error_result(format!("failed to stat `{requested}`: {err}")));
                }
            };
            if meta.is_dir {
                return Ok(error_result(format!("`{requested}` is a directory")));
            }
            let reader = match env.open_read(&resolved).await {
                Ok(reader) => reader,
                Err(err) => {
                    return Ok(error_result(format!("failed to open `{requested}`: {err}")));
                }
            };
            let rel = env.display_relative(&resolved);
            let params = ReadParams {
                rel,
                file_size: meta.size,
                start_line: offset.unwrap_or(1).max(1),
                line_limit: limit.map_or(max_lines, |val| val.min(max_lines)),
                max_bytes,
                max_image_bytes,
            };
            Ok(read_file_bounded(reader, params).await)
        })
    }

    fn subject(
        &self,
        arguments: &JsonObject,
        _outcome: Option<&ToolSubjectOutcome>,
    ) -> Option<JsonObject> {
        path_subject(arguments)
    }
}

pub(crate) struct ReadParams {
    pub(crate) rel: String,
    pub(crate) file_size: u64,
    start_line: usize,
    line_limit: usize,
    max_bytes: usize,
    pub(crate) max_image_bytes: usize,
}

enum TextReadOutcome {
    Ok {
        content: String,
        lines_returned: usize,
        truncated: bool,
    },
    OffsetOutOfRange {
        total_lines: usize,
    },
}

async fn read_file_bounded(mut reader: BoxedAsyncRead, params: ReadParams) -> ToolExecutionOutput {
    let head = match read_head_bytes(&mut reader, SNIFF_BYTES).await {
        Ok(bytes) => bytes,
        Err(err) => return error_result(format!("failed to read `{}`: {err}", params.rel)),
    };
    if let Some(mime) = detect_image_mime(&head) {
        return read_image_output(reader, head, mime, &params).await;
    }
    if head.contains(&0) {
        return error_result(format!(
            "cannot read binary file `{}` (detected NUL bytes)",
            params.rel
        ));
    }

    match read_text_chunked(
        &mut reader,
        &head,
        params.start_line,
        params.line_limit,
        params.max_bytes,
    )
    .await
    {
        Ok(TextReadOutcome::OffsetOutOfRange { total_lines }) => error_result(format!(
            "offset {} exceeds end of file `{}` ({total_lines} lines total)",
            params.start_line, params.rel
        )),
        Ok(TextReadOutcome::Ok {
            content,
            lines_returned,
            truncated,
        }) => text_result_with_details(
            content,
            json!({
                "path": params.rel,
                "offset": params.start_line,
                "linesReturned": lines_returned,
                "truncated": truncated,
            }),
            false,
        ),
        Err(err) => error_result(format!("failed to read UTF-8 file `{}`: {err}", params.rel)),
    }
}

async fn read_head_bytes(reader: &mut BoxedAsyncRead, target: usize) -> io::Result<Vec<u8>> {
    let mut head = Vec::with_capacity(target.min(READ_CHUNK_SIZE));
    let mut buf = vec![0_u8; target.min(READ_CHUNK_SIZE)];
    while head.len() < target {
        let want = target.saturating_sub(head.len()).min(buf.len());
        let Some(dst) = buf.get_mut(..want) else {
            break;
        };
        let n = reader.read(dst).await?;
        if n == 0 {
            break;
        }
        if let Some(slice) = buf.get(..n) {
            head.extend_from_slice(slice);
        }
    }
    Ok(head)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TruncationKind {
    None,
    LinesOrBytes,
    FirstLine,
}

struct ChunkScanner {
    start_line: usize,
    line_limit: usize,
    max_bytes: usize,
    current_line: usize,
    lines_returned: usize,
    line_buf: Vec<u8>,
    line_overflowed: bool,
    out: String,
    truncation: TruncationKind,
    done: bool,
}

impl ChunkScanner {
    fn new(start_line: usize, line_limit: usize, max_bytes: usize) -> Self {
        Self {
            start_line,
            line_limit,
            max_bytes,
            current_line: 0,
            lines_returned: 0,
            line_buf: Vec::new(),
            line_overflowed: false,
            out: String::new(),
            truncation: TruncationKind::None,
            done: false,
        }
    }

    fn feed(&mut self, chunk: &[u8]) {
        let mut rest = chunk;
        while !self.done && !rest.is_empty() {
            if let Some(pos) = rest.iter().position(|b| *b == b'\n') {
                let seg = rest.get(..pos).unwrap_or_default();
                self.push_line_bytes(seg);
                self.finish_line();
                rest = rest.get(pos.saturating_add(1)..).unwrap_or_default();
            } else {
                self.push_line_bytes(rest);
                self.check_oversized_first_line();
                break;
            }
        }
    }

    fn push_line_bytes(&mut self, seg: &[u8]) {
        let next_line = self.current_line.saturating_add(1);
        if next_line < self.start_line {
            return;
        }
        let cap = self.max_bytes.saturating_add(8);
        if self.line_buf.len() >= cap {
            self.line_overflowed = true;
            return;
        }
        let avail = cap.saturating_sub(self.line_buf.len());
        let take = seg.len().min(avail);
        if let Some(slice) = seg.get(..take) {
            self.line_buf.extend_from_slice(slice);
        }
        if take < seg.len() {
            self.line_overflowed = true;
        }
    }

    fn check_oversized_first_line(&mut self) {
        let next_line = self.current_line.saturating_add(1);
        if next_line >= self.start_line && self.lines_returned == 0 && self.line_overflowed {
            self.emit_truncated_first_line(next_line);
        }
    }

    fn finish_line(&mut self) {
        self.current_line = self.current_line.saturating_add(1);
        let line_no = self.current_line;
        if line_no < self.start_line {
            self.line_buf.clear();
            self.line_overflowed = false;
            return;
        }
        if self.lines_returned >= self.line_limit || self.out.len() >= self.max_bytes {
            self.truncation = TruncationKind::LinesOrBytes;
            self.done = true;
            self.line_buf.clear();
            return;
        }
        let cleaned_bytes = strip_trailing_cr(&self.line_buf);
        let prefix = format!("{line_no}: ");
        let remaining = self.max_bytes.saturating_sub(self.out.len());
        if self.lines_returned == 0 {
            let line_budget = remaining.saturating_sub(prefix.len().saturating_add(1));
            if self.line_overflowed || cleaned_bytes.len() > line_budget {
                self.emit_truncated_first_line(line_no);
                return;
            }
        } else if prefix
            .len()
            .saturating_add(cleaned_bytes.len())
            .saturating_add(1)
            > remaining
        {
            self.truncation = TruncationKind::LinesOrBytes;
            self.done = true;
            self.line_buf.clear();
            return;
        }
        let line_text = String::from_utf8_lossy(cleaned_bytes);
        let _ignored = writeln!(self.out, "{prefix}{line_text}");
        self.lines_returned = self.lines_returned.saturating_add(1);
        self.line_buf.clear();
        self.line_overflowed = false;
    }

    fn emit_truncated_first_line(&mut self, line_no: usize) {
        let cleaned_bytes = strip_trailing_cr(&self.line_buf);
        let prefix = format!("{line_no}: ");
        let notice = self.first_line_notice();
        let reserve = TRUNCATION_NOTICE_RESERVE.max(notice.len().saturating_add(1));
        let budget = self
            .max_bytes
            .saturating_sub(prefix.len().saturating_add(reserve));
        let text = decode_utf8_prefix(cleaned_bytes, budget);
        let _ignored = writeln!(self.out, "{prefix}{text}");
        self.lines_returned = 1;
        self.truncation = TruncationKind::FirstLine;
        self.done = true;
        self.line_buf.clear();
    }

    fn first_line_notice(&self) -> String {
        format!(
            "[truncated: line {} exceeded {} bytes; use bash to inspect remainder]",
            self.start_line, self.max_bytes
        )
    }

    fn append_lines_notice(&mut self) {
        while self.lines_returned > 1 {
            let next_line = self.start_line.saturating_add(self.lines_returned);
            let notice = format!("[truncated: continue with offset={next_line}]");
            if self.out.len().saturating_add(notice.len()) <= self.max_bytes {
                self.out.push_str(&notice);
                return;
            }
            drop_last_line(&mut self.out);
            self.lines_returned = self.lines_returned.saturating_sub(1);
        }
        let next_line = self.start_line.saturating_add(self.lines_returned);
        let notice = format!("[truncated: continue with offset={next_line}]");
        if self.out.len().saturating_add(notice.len()) <= self.max_bytes {
            self.out.push_str(&notice);
        } else {
            let fl_notice = self.first_line_notice();
            let cap = self
                .max_bytes
                .saturating_sub(fl_notice.len().saturating_add(1));
            truncate_utf8_in_place(&mut self.out, cap);
            if !self.out.is_empty() && !self.out.ends_with('\n') {
                self.out.push('\n');
            }
            self.out.push_str(&fl_notice);
        }
    }

    fn finish(mut self) -> TextReadOutcome {
        if !self.done && (!self.line_buf.is_empty() || self.line_overflowed) {
            self.finish_line();
        }
        let truncated = self.truncation != TruncationKind::None;
        if self.lines_returned == 0 && !truncated {
            let total_lines = self.current_line;
            if self.start_line > total_lines && (total_lines > 0 || self.start_line > 1) {
                return TextReadOutcome::OffsetOutOfRange { total_lines };
            }
        }
        match self.truncation {
            TruncationKind::FirstLine => self.out.push_str(&self.first_line_notice()),
            TruncationKind::LinesOrBytes => self.append_lines_notice(),
            TruncationKind::None => {}
        }
        TextReadOutcome::Ok {
            content: self.out,
            lines_returned: self.lines_returned,
            truncated,
        }
    }
}

async fn read_text_chunked(
    reader: &mut BoxedAsyncRead,
    head: &[u8],
    start_line: usize,
    line_limit: usize,
    max_bytes: usize,
) -> io::Result<TextReadOutcome> {
    let mut scanner = ChunkScanner::new(start_line, line_limit, max_bytes);
    let initial = if head.starts_with(&[0xEF, 0xBB, 0xBF]) {
        head.get(3..).unwrap_or_default()
    } else {
        head
    };
    scanner.feed(initial);

    let mut buf = vec![0_u8; READ_CHUNK_SIZE];
    while !scanner.done {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if let Some(slice) = buf.get(..n) {
            scanner.feed(slice);
        }
    }
    Ok(scanner.finish())
}

fn strip_trailing_cr(bytes: &[u8]) -> &[u8] {
    bytes.strip_suffix(b"\r").unwrap_or(bytes)
}

fn decode_utf8_prefix(bytes: &[u8], max_bytes: usize) -> String {
    let limit = bytes.len().min(max_bytes);
    let slice = bytes.get(..limit).unwrap_or_default();
    match std::str::from_utf8(slice) {
        Ok(valid) => valid.to_owned(),
        Err(err) => {
            if err.error_len().is_none() {
                let valid = err.valid_up_to();
                let prefix = slice.get(..valid).unwrap_or_default();
                String::from_utf8_lossy(prefix).into_owned()
            } else {
                let mut lossy = String::from_utf8_lossy(slice).into_owned();
                truncate_utf8_in_place(&mut lossy, max_bytes);
                lossy
            }
        }
    }
}

fn truncate_utf8_in_place(text: &mut String, max_bytes: usize) {
    if text.len() <= max_bytes {
        return;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    text.truncate(end);
}

fn drop_last_line(out: &mut String) {
    if out.ends_with('\n') {
        out.pop();
    }
    if let Some(prev_nl) = out.rfind('\n') {
        out.truncate(prev_nl.saturating_add(1));
    } else {
        out.clear();
    }
}
