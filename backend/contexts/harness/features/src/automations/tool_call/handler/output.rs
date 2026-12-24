use pcode_delta::JsonValue;
use pcode_extension::{
    OutputRetain, ToolDescriptor, ToolDiagnostic, ToolOutputLimits, ToolWrapContext,
};
use pcode_harness_domain::ToolResultContentBlock;

const DEFAULT_MAX_OUTPUT_BYTES: usize = 50 * 1_024;
const DEFAULT_MAX_OUTPUT_LINES: usize = 2_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedOutputLimits {
    pub max_bytes: usize,
    pub max_lines: usize,
    pub retain: OutputRetain,
}

impl Default for ResolvedOutputLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_lines: DEFAULT_MAX_OUTPUT_LINES,
            retain: OutputRetain::Tail,
        }
    }
}

impl ResolvedOutputLimits {
    #[must_use]
    pub fn from_descriptor(desc: Option<&ToolDescriptor>) -> Self {
        let Some(limits) = desc.and_then(|d| d.output_limits) else {
            return Self::default();
        };
        Self {
            max_bytes: limits.max_bytes.unwrap_or(DEFAULT_MAX_OUTPUT_BYTES),
            max_lines: limits.max_lines.unwrap_or(DEFAULT_MAX_OUTPUT_LINES),
            retain: limits.retain,
        }
    }

    #[must_use]
    pub const fn to_tool_output_limits(self) -> ToolOutputLimits {
        ToolOutputLimits {
            max_bytes: Some(self.max_bytes),
            max_lines: Some(self.max_lines),
            retain: self.retain,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncatedOutput {
    pub text: String,
    pub dropped_bytes: usize,
    pub dropped_lines: usize,
}

#[must_use]
pub fn truncate_output(content: &str, limits: ResolvedOutputLimits) -> TruncatedOutput {
    let original_bytes = content.len();
    let total_lines = content.lines().count();
    if original_bytes <= limits.max_bytes && total_lines <= limits.max_lines {
        return TruncatedOutput {
            text: content.to_owned(),
            dropped_bytes: 0,
            dropped_lines: 0,
        };
    }

    let mut kept = match limits.retain {
        OutputRetain::Head => {
            if total_lines > limits.max_lines {
                content
                    .lines()
                    .take(limits.max_lines)
                    .collect::<Vec<_>>()
                    .join("\n")
            } else {
                content.to_owned()
            }
        }
        OutputRetain::Tail => {
            if total_lines > limits.max_lines {
                let skip = total_lines.saturating_sub(limits.max_lines);
                content.lines().skip(skip).collect::<Vec<_>>().join("\n")
            } else {
                content.to_owned()
            }
        }
    };

    if kept.len() > limits.max_bytes {
        match limits.retain {
            OutputRetain::Head => {
                let mut cut = limits.max_bytes;
                while cut > 0 && !kept.is_char_boundary(cut) {
                    cut = cut.saturating_sub(1);
                }
                kept.truncate(cut);
            }
            OutputRetain::Tail => {
                let mut start = kept.len().saturating_sub(limits.max_bytes);
                while start < kept.len() && !kept.is_char_boundary(start) {
                    start = start.saturating_add(1);
                }
                let _removed = kept.drain(..start);
            }
        }
    }

    let dropped_bytes = original_bytes.saturating_sub(kept.len());
    let dropped_lines = total_lines.saturating_sub(kept.lines().count());
    TruncatedOutput {
        text: kept,
        dropped_bytes,
        dropped_lines,
    }
}

pub(super) fn bound_content_blocks(
    blocks: Vec<ToolResultContentBlock>,
    limits: ResolvedOutputLimits,
) -> (Vec<ToolResultContentBlock>, usize, usize) {
    let mut joined = String::new();
    let mut first_text_idx = None;
    let mut last_text_idx = None;
    for (idx, block) in blocks.iter().enumerate() {
        if let Some(text) = block.as_text() {
            if first_text_idx.is_none() {
                first_text_idx = Some(idx);
            }
            last_text_idx = Some(idx);
            joined.push_str(text);
        }
    }
    let Some(keep_idx) = (match limits.retain {
        OutputRetain::Head => first_text_idx,
        OutputRetain::Tail => last_text_idx,
    }) else {
        return (blocks, 0, 0);
    };

    let trunc = truncate_output(&joined, limits);
    if trunc.dropped_bytes == 0 && trunc.dropped_lines == 0 {
        return (blocks, 0, 0);
    }

    let mut out = Vec::with_capacity(blocks.len());
    for (idx, block) in blocks.into_iter().enumerate() {
        if block.as_text().is_some() {
            if idx == keep_idx {
                out.push(ToolResultContentBlock::text(trunc.text.clone()));
            }
        } else {
            out.push(block);
        }
    }
    (out, trunc.dropped_bytes, trunc.dropped_lines)
}

pub(super) fn default_structured_output_from_blocks(
    blocks: &[ToolResultContentBlock],
) -> JsonValue {
    match blocks {
        [] => JsonValue::String(String::new()),
        [single] => match single.as_text() {
            Some(text) => JsonValue::String(text.to_owned()),
            None => serde_json::to_value(single).unwrap_or(JsonValue::Null),
        },
        many => serde_json::to_value(many).unwrap_or(JsonValue::Null),
    }
}

pub(super) fn resolve_output_blocks(
    explicit_output: Option<Vec<ToolResultContentBlock>>,
    ctx: &dyn ToolWrapContext,
    diagnostics: &mut Vec<ToolDiagnostic>,
) -> Vec<ToolResultContentBlock> {
    if let Some(blocks) = explicit_output {
        return blocks;
    }
    let retained = ctx.retained_output();
    if retained.truncated {
        diagnostics.push(ToolDiagnostic::warn(
            "retained output was truncated",
            Some("output_truncated".to_owned()),
        ));
    }
    if retained.text.is_empty() {
        Vec::new()
    } else {
        vec![ToolResultContentBlock::text(retained.text)]
    }
}
