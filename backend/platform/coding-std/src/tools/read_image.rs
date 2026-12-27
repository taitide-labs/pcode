use tokio::io::AsyncReadExt;

use pcode_extension::{ToolControl, ToolExecutionOutput};
use pcode_model::ToolResultContentBlock;
use serde_json::json;

use crate::env::BoxedAsyncRead;
use crate::tools::error_result;
use crate::tools::read::ReadParams;

const PNG_MAGIC: &[u8] = &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];
const JPEG_MAGIC: &[u8] = &[0xFF, 0xD8, 0xFF];
const GIF87_MAGIC: &[u8] = b"GIF87a";
const GIF89_MAGIC: &[u8] = b"GIF89a";
const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub(crate) fn detect_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(PNG_MAGIC) {
        return Some("image/png");
    }
    if bytes.starts_with(JPEG_MAGIC) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(GIF87_MAGIC) || bytes.starts_with(GIF89_MAGIC) {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && bytes.get(..4) == Some(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        return Some("image/webp");
    }
    None
}

pub(crate) async fn read_image_output(
    reader: BoxedAsyncRead,
    mut bytes: Vec<u8>,
    mime: &'static str,
    params: &ReadParams,
) -> ToolExecutionOutput {
    let max_u64 = u64::try_from(params.max_image_bytes).unwrap_or(u64::MAX);
    if params.file_size > max_u64 {
        return error_result(format!(
            "image `{}` is {} bytes, exceeding max_image_bytes ({})",
            params.rel, params.file_size, params.max_image_bytes
        ));
    }
    let remaining_cap = u64::try_from(
        params
            .max_image_bytes
            .saturating_add(1)
            .saturating_sub(bytes.len()),
    )
    .unwrap_or(0);
    if let Err(err) = reader.take(remaining_cap).read_to_end(&mut bytes).await {
        return error_result(format!("failed to read image `{}`: {err}", params.rel));
    }
    if bytes.len() > params.max_image_bytes {
        return error_result(format!(
            "image `{}` exceeds max_image_bytes ({})",
            params.rel, params.max_image_bytes
        ));
    }
    let byte_len = bytes.len();
    let encoded = encode_base64(&bytes);
    ToolExecutionOutput::Result {
        output: Some(vec![
            ToolResultContentBlock::image(encoded, mime),
            ToolResultContentBlock::text(format!(
                "Read image {} ({mime}, {byte_len} bytes)",
                params.rel
            )),
        ]),
        structured_output: None,
        details: Some(json!({
            "path": params.rel,
            "mimeType": mime,
            "bytes": byte_len,
        })),
        diagnostics: Vec::new(),
        usage: None,
        is_error: false,
        control: ToolControl::default(),
    }
}

fn encode_base64(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3).saturating_mul(4));
    let (chunks, rem) = input.as_chunks::<3>();
    for [b0, b1, b2] in chunks {
        let n = (u32::from(*b0) << 16) | (u32::from(*b1) << 8) | u32::from(*b2);
        push_b64(&mut out, (n >> 18) & 0x3F);
        push_b64(&mut out, (n >> 12) & 0x3F);
        push_b64(&mut out, (n >> 6) & 0x3F);
        push_b64(&mut out, n & 0x3F);
    }
    match rem {
        [b0] => {
            let n = u32::from(*b0) << 16;
            push_b64(&mut out, (n >> 18) & 0x3F);
            push_b64(&mut out, (n >> 12) & 0x3F);
            out.push_str("==");
        }
        [b0, b1] => {
            let n = (u32::from(*b0) << 16) | (u32::from(*b1) << 8);
            push_b64(&mut out, (n >> 18) & 0x3F);
            push_b64(&mut out, (n >> 12) & 0x3F);
            push_b64(&mut out, (n >> 6) & 0x3F);
            out.push('=');
        }
        _ => {}
    }
    out
}

fn push_b64(out: &mut String, idx: u32) {
    if let Ok(index) = usize::try_from(idx)
        && let Some(ch) = B64_TABLE.get(index)
    {
        out.push(char::from(*ch));
    }
}
