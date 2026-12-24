mod arg_ops;

use pcode_delta::{JsonObject, JsonValue, Op, Segment, StreamingJsonParser, diff_revisions};
use pcode_model::{AssistantContentBlock, ModelStreamEvent, ThinkingBlock};

use crate::live::ActiveToolStream;
use crate::{LiveGenerationMessage, LiveState};

use arg_ops::{
    PendingRemoval, apply_arg_op_in_place, block_field_path, key_seg, path_from_segments,
    push_pending_tool_arg_op, remove_pending_tool_arg_op,
};

#[must_use]
fn push_block_op(prev_block_count: usize, block: &AssistantContentBlock) -> Option<Op> {
    let encoded = serde_json::to_value(block).ok()?;
    if prev_block_count == 0 {
        let path = path_from_segments(vec![key_seg("generationMessage")?, key_seg("blocks")?])?;
        return Some(Op::Set {
            path,
            value: JsonValue::Array(vec![encoded]),
        });
    }
    let path = path_from_segments(vec![
        key_seg("generationMessage")?,
        key_seg("blocks")?,
        Segment::Index(prev_block_count),
    ])?;
    Some(Op::Set {
        path,
        value: encoded,
    })
}

const fn is_json_whitespace(ch: char) -> bool {
    matches!(ch, ' ' | '\t' | '\n' | '\r')
}

fn active_block_index(generation: &LiveGenerationMessage, content_index: usize) -> Option<usize> {
    if generation.stream.ended_indices.contains(&content_index) {
        return None;
    }
    generation
        .stream
        .index_to_block
        .get(&content_index)
        .copied()
}

fn push_new_indexed_block(
    generation: &mut LiveGenerationMessage,
    content_index: usize,
    block: AssistantContentBlock,
) -> Option<Vec<Op>> {
    let prev_count = generation.blocks.len();
    let op = push_block_op(prev_count, &block)?;
    generation.blocks.push(block);
    generation
        .stream
        .index_to_block
        .insert(content_index, prev_count);
    generation.stream.ended_indices.remove(&content_index);
    generation.stream.active_tools.remove(&content_index);
    Some(vec![op])
}

fn apply_text_delta(
    generation: &mut LiveGenerationMessage,
    content_index: usize,
    delta: &str,
) -> Option<Vec<Op>> {
    if delta.is_empty() {
        return Some(Vec::new());
    }
    if let Some(block_idx) = active_block_index(generation, content_index)
        && let Some(AssistantContentBlock::Text(block)) = generation.blocks.get_mut(block_idx)
    {
        block.text.push_str(delta);
        let path = block_field_path(block_idx, "text")?;
        return Some(vec![Op::AppendString {
            path,
            text: delta.to_owned(),
        }]);
    }
    push_new_indexed_block(
        generation,
        content_index,
        AssistantContentBlock::text(delta.to_owned()),
    )
}

fn apply_thinking_delta(
    generation: &mut LiveGenerationMessage,
    content_index: usize,
    delta: &str,
) -> Option<Vec<Op>> {
    if delta.is_empty() {
        return Some(Vec::new());
    }
    if let Some(block_idx) = active_block_index(generation, content_index)
        && let Some(AssistantContentBlock::Thinking(block)) = generation.blocks.get_mut(block_idx)
    {
        block.thinking.push_str(delta);
        let path = block_field_path(block_idx, "thinking")?;
        return Some(vec![Op::AppendString {
            path,
            text: delta.to_owned(),
        }]);
    }
    push_new_indexed_block(
        generation,
        content_index,
        AssistantContentBlock::thinking(delta.to_owned()),
    )
}

fn apply_thinking_signature(
    generation: &mut LiveGenerationMessage,
    content_index: usize,
    signature: &str,
) -> Option<Vec<Op>> {
    if signature.is_empty() {
        return Some(Vec::new());
    }
    if let Some(block_idx) = active_block_index(generation, content_index)
        && let Some(AssistantContentBlock::Thinking(block)) = generation.blocks.get_mut(block_idx)
    {
        let path = block_field_path(block_idx, "thinkingSignature")?;
        if let Some(ref mut existing) = block.thinking_signature {
            existing.push_str(signature);
            return Some(vec![Op::AppendString {
                path,
                text: signature.to_owned(),
            }]);
        }
        block.thinking_signature = Some(signature.to_owned());
        return Some(vec![Op::Set {
            path,
            value: JsonValue::String(signature.to_owned()),
        }]);
    }
    push_new_indexed_block(
        generation,
        content_index,
        AssistantContentBlock::Thinking(ThinkingBlock {
            thinking: String::new(),
            thinking_signature: Some(signature.to_owned()),
            redacted: false,
        }),
    )
}

fn apply_tool_call_start(
    generation: &mut LiveGenerationMessage,
    content_index: usize,
    id: &str,
    name: &str,
) -> Option<Vec<Op>> {
    let mut ops = Vec::new();
    generation
        .stream
        .active_tools
        .retain(|_, active| active.id != id);
    let _removed = remove_pending_tool_arg_op(&mut generation.pending_tool_args, id, &mut ops)?;

    let prev_count = generation.blocks.len();
    let block = AssistantContentBlock::tool_call(id.to_owned(), name.to_owned(), JsonObject::new());
    let op = push_block_op(prev_count, &block)?;
    let args_base = block_field_path(prev_count, "arguments")?;

    generation.blocks.push(block);
    generation
        .stream
        .index_to_block
        .insert(content_index, prev_count);
    generation.stream.ended_indices.remove(&content_index);
    generation.stream.active_tools.insert(
        content_index,
        ActiveToolStream {
            block_idx: prev_count,
            id: id.to_owned(),
            parser: StreamingJsonParser::new(args_base),
            root_checked: false,
            parser_abandoned: false,
        },
    );
    ops.push(op);
    Some(ops)
}

fn apply_tool_call_delta(
    generation: &mut LiveGenerationMessage,
    content_index: usize,
    id: &str,
    arguments_delta: &str,
) -> Option<Vec<Op>> {
    let Some(active) = generation.stream.active_tools.get_mut(&content_index) else {
        return Some(Vec::new());
    };
    if active.id != id {
        return Some(Vec::new());
    }
    let block_idx = active.block_idx;
    let Some(AssistantContentBlock::ToolCall(call)) = generation.blocks.get_mut(block_idx) else {
        return Some(Vec::new());
    };
    if call.id != id || arguments_delta.is_empty() {
        return Some(Vec::new());
    }

    let mut ops = Vec::new();
    push_pending_tool_arg_op(
        &mut generation.pending_tool_args,
        id,
        arguments_delta,
        &mut ops,
    )?;

    if !active.parser_abandoned && !active.root_checked {
        match arguments_delta.chars().find(|ch| !is_json_whitespace(*ch)) {
            Some('{') => active.root_checked = true,
            Some(_) => active.parser_abandoned = true,
            None => {}
        }
    }

    if !active.parser_abandoned {
        match active.parser.push_chunk(arguments_delta) {
            Ok(arg_ops) => {
                let mut applied_all = true;
                for op in &arg_ops {
                    if !apply_arg_op_in_place(&mut call.arguments, op) {
                        applied_all = false;
                        break;
                    }
                }
                if applied_all {
                    ops.extend(arg_ops);
                } else {
                    active.parser_abandoned = true;
                }
            }
            Err(_) => {
                active.parser_abandoned = true;
            }
        }
    }

    Some(ops)
}

fn apply_tool_call_end(
    generation: &mut LiveGenerationMessage,
    content_index: usize,
    id: &str,
) -> Option<Vec<Op>> {
    if generation
        .stream
        .active_tools
        .get(&content_index)
        .is_none_or(|active| active.id != id)
    {
        return Some(Vec::new());
    }
    let Some(mut active) = generation.stream.active_tools.remove(&content_index) else {
        return Some(Vec::new());
    };
    generation.stream.ended_indices.insert(content_index);

    let block_idx = active.block_idx;
    let Some(AssistantContentBlock::ToolCall(call)) = generation.blocks.get_mut(block_idx) else {
        return Some(Vec::new());
    };

    let mut ops = Vec::new();
    let mut finish_ok = false;
    if !active.parser_abandoned
        && let Ok(tail_ops) = active.parser.finish()
    {
        let mut applied_all = true;
        for op in &tail_ops {
            if !apply_arg_op_in_place(&mut call.arguments, op) {
                applied_all = false;
                break;
            }
        }
        if applied_all {
            ops.extend(tail_ops);
            finish_ok = true;
        }
    }

    if let PendingRemoval::Removed(raw) =
        remove_pending_tool_arg_op(&mut generation.pending_tool_args, id, &mut ops)?
        && !raw.trim().is_empty()
        && (active.parser_abandoned || !finish_ok)
    {
        match serde_json::from_str::<JsonObject>(&raw) {
            Ok(parsed) => {
                call.arguments = parsed;
                let path = block_field_path(block_idx, "arguments")?;
                ops.push(Op::Set {
                    path,
                    value: JsonValue::Object(call.arguments.clone()),
                });
            }
            Err(err) => {
                let err_msg = format!("invalid tool arguments: {err}");
                call.arguments_error = Some(err_msg.clone());
                let path = block_field_path(block_idx, "argumentsError")?;
                ops.push(Op::Set {
                    path,
                    value: JsonValue::String(err_msg),
                });
            }
        }
    }

    Some(ops)
}

pub(crate) fn apply_stream_event_to_message(
    generation: &mut LiveGenerationMessage,
    event: &ModelStreamEvent,
) -> Option<Vec<Op>> {
    match event {
        ModelStreamEvent::TextDelta {
            content_index,
            delta,
        } => apply_text_delta(generation, *content_index, delta),
        ModelStreamEvent::TextEnd { content_index } => {
            if let Some(block_idx) = generation.stream.index_to_block.get(content_index).copied()
                && matches!(
                    generation.blocks.get(block_idx),
                    Some(AssistantContentBlock::Text(_))
                )
            {
                generation.stream.ended_indices.insert(*content_index);
            }
            Some(Vec::new())
        }
        ModelStreamEvent::ThinkingDelta {
            content_index,
            delta,
        } => apply_thinking_delta(generation, *content_index, delta),
        ModelStreamEvent::ThinkingSignature {
            content_index,
            signature,
        } => apply_thinking_signature(generation, *content_index, signature),
        ModelStreamEvent::ThinkingEnd { content_index } => {
            if let Some(block_idx) = generation.stream.index_to_block.get(content_index).copied()
                && matches!(
                    generation.blocks.get(block_idx),
                    Some(AssistantContentBlock::Thinking(_))
                )
            {
                generation.stream.ended_indices.insert(*content_index);
            }
            Some(Vec::new())
        }
        ModelStreamEvent::ToolCallStart {
            content_index,
            id,
            name,
        } => apply_tool_call_start(generation, *content_index, id, name),
        ModelStreamEvent::ToolCallDelta {
            content_index,
            id,
            arguments_delta,
        } => apply_tool_call_delta(generation, *content_index, id, arguments_delta),
        ModelStreamEvent::ToolCallEnd { content_index, id } => {
            apply_tool_call_end(generation, *content_index, id)
        }
        _ => Some(Vec::new()),
    }
}

pub fn apply_stream_event_with_ops(
    live: &mut LiveState,
    event: &ModelStreamEvent,
) -> Option<Vec<Op>> {
    let generation = live.generation_message.as_mut()?;
    apply_stream_event_to_message(generation, event)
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
