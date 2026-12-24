use pcode_delta::{JsonObject, JsonValue, NonEmptyPath, Op, Segment, diff_revisions};
use pcode_model::{AssistantContentBlock, ModelStreamEvent};

use crate::{LiveGenerationMessage, LiveState};

#[must_use]
fn path_from_segments(segments: Vec<Segment>) -> Option<NonEmptyPath> {
    NonEmptyPath::try_from_segments(segments).ok()
}

#[must_use]
fn key_seg(name: &str) -> Option<Segment> {
    Segment::key(name).ok()
}

pub fn apply_stream_event_with_ops(
    live: &mut LiveState,
    event: &ModelStreamEvent,
) -> Option<Vec<Op>> {
    let generation = live.generation_message.as_mut()?;
    let block_count = generation.blocks.len();

    match event {
        ModelStreamEvent::TextDelta { delta } => {
            if delta.is_empty() {
                return Some(Vec::new());
            }
            if let Some(AssistantContentBlock::Text(block)) = generation.blocks.last_mut() {
                let last_idx = block_count.saturating_sub(1);
                block.text.push_str(delta);
                let path = path_from_segments(vec![
                    key_seg("generationMessage")?,
                    key_seg("blocks")?,
                    Segment::Index(last_idx),
                    key_seg("text")?,
                ])?;
                return Some(vec![Op::AppendString {
                    path,
                    text: delta.clone(),
                }]);
            }
            generation.apply_stream_event(event);
            let new_block = generation.blocks.last()?;
            let encoded = serde_json::to_value(new_block).ok()?;
            if block_count == 0 {
                let path =
                    path_from_segments(vec![key_seg("generationMessage")?, key_seg("blocks")?])?;
                return Some(vec![Op::Set {
                    path,
                    value: JsonValue::Array(vec![encoded]),
                }]);
            }
            let path = path_from_segments(vec![
                key_seg("generationMessage")?,
                key_seg("blocks")?,
                Segment::Index(block_count),
            ])?;
            Some(vec![Op::Set {
                path,
                value: encoded,
            }])
        }
        ModelStreamEvent::ThinkingDelta { delta } => {
            if delta.is_empty() {
                return Some(Vec::new());
            }
            if let Some(AssistantContentBlock::Thinking(block)) = generation.blocks.last_mut() {
                let last_idx = block_count.saturating_sub(1);
                block.thinking.push_str(delta);
                let path = path_from_segments(vec![
                    key_seg("generationMessage")?,
                    key_seg("blocks")?,
                    Segment::Index(last_idx),
                    key_seg("thinking")?,
                ])?;
                return Some(vec![Op::AppendString {
                    path,
                    text: delta.clone(),
                }]);
            }
            generation.apply_stream_event(event);
            let new_block = generation.blocks.last()?;
            let encoded = serde_json::to_value(new_block).ok()?;
            if block_count == 0 {
                let path =
                    path_from_segments(vec![key_seg("generationMessage")?, key_seg("blocks")?])?;
                return Some(vec![Op::Set {
                    path,
                    value: JsonValue::Array(vec![encoded]),
                }]);
            }
            let path = path_from_segments(vec![
                key_seg("generationMessage")?,
                key_seg("blocks")?,
                Segment::Index(block_count),
            ])?;
            Some(vec![Op::Set {
                path,
                value: encoded,
            }])
        }
        ModelStreamEvent::ThinkingSignature { .. }
        | ModelStreamEvent::ToolCallStart { .. }
        | ModelStreamEvent::ToolCallDelta { .. }
        | _ => {
            let before = serde_json::to_value(&*live).ok()?;
            if let Some(target) = live.generation_message.as_mut() {
                target.apply_stream_event(event);
            }
            let after = serde_json::to_value(&*live).ok()?;
            Some(diff_revisions(&before, &after))
        }
    }
}

pub fn set_generation_message_with_ops(
    live: &mut LiveState,
    next: Option<LiveGenerationMessage>,
) -> Option<Vec<Op>> {
    let had_prev = live.generation_message.is_some();
    live.generation_message = next;
    let path = path_from_segments(vec![key_seg("generationMessage")?])?;
    match &live.generation_message {
        Some(msg) => {
            let encoded = serde_json::to_value(msg).ok()?;
            Some(vec![Op::Set {
                path,
                value: encoded,
            }])
        }
        None if had_prev => Some(vec![Op::Delete { path }]),
        None => Some(Vec::new()),
    }
}

pub fn diff_json_objects(before: &JsonObject, after: &JsonObject) -> Vec<Op> {
    let before_val = JsonValue::Object(before.clone());
    let after_val = JsonValue::Object(after.clone());
    diff_revisions(&before_val, &after_val)
}
