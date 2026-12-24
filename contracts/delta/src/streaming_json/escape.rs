use crate::DeltaError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EscapeState {
    None,
    Backslash,
    UnicodeHex {
        digits_read: u8,
        value: u16,
    },
    ExpectLowBackslash {
        high: u16,
    },
    ExpectLowU {
        high: u16,
    },
    LowHex {
        high: u16,
        digits_read: u8,
        value: u16,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StringStep {
    Continue,
    EndOfString,
}

pub(super) fn invalid_streaming_json(detail: impl Into<String>) -> DeltaError {
    DeltaError::InvalidStreamingJson {
        detail: detail.into(),
    }
}

pub(super) fn step_string_char(
    state: &mut EscapeState,
    ch: char,
    buf: &mut String,
) -> Result<StringStep, DeltaError> {
    match *state {
        EscapeState::None => step_plain_char(state, ch, buf),
        EscapeState::Backslash => step_backslash(state, ch, buf),
        EscapeState::UnicodeHex { digits_read, value } => {
            step_unicode_hex(state, digits_read, value, ch, buf)
        }
        EscapeState::ExpectLowBackslash { high } => {
            if ch == '\\' {
                *state = EscapeState::ExpectLowU { high };
                Ok(StringStep::Continue)
            } else {
                Err(invalid_streaming_json("lone high surrogate in json string"))
            }
        }
        EscapeState::ExpectLowU { high } => {
            if ch == 'u' {
                *state = EscapeState::LowHex {
                    high,
                    digits_read: 0,
                    value: 0,
                };
                Ok(StringStep::Continue)
            } else {
                Err(invalid_streaming_json(
                    "lone high surrogate followed by non-unicode escape",
                ))
            }
        }
        EscapeState::LowHex {
            high,
            digits_read,
            value,
        } => step_low_hex(state, high, digits_read, value, ch, buf),
    }
}

fn step_plain_char(
    state: &mut EscapeState,
    ch: char,
    buf: &mut String,
) -> Result<StringStep, DeltaError> {
    match ch {
        '"' => Ok(StringStep::EndOfString),
        '\\' => {
            *state = EscapeState::Backslash;
            Ok(StringStep::Continue)
        }
        c if u32::from(c) < 0x20 => Err(invalid_streaming_json(
            "unescaped control character in json string",
        )),
        c => {
            buf.push(c);
            Ok(StringStep::Continue)
        }
    }
}

fn step_backslash(
    state: &mut EscapeState,
    ch: char,
    buf: &mut String,
) -> Result<StringStep, DeltaError> {
    let decoded = match ch {
        '"' => '"',
        '\\' => '\\',
        '/' => '/',
        'b' => '\u{0008}',
        'f' => '\u{000C}',
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        'u' => {
            *state = EscapeState::UnicodeHex {
                digits_read: 0,
                value: 0,
            };
            return Ok(StringStep::Continue);
        }
        _ => {
            return Err(invalid_streaming_json(
                "invalid escape sequence in json string",
            ));
        }
    };
    buf.push(decoded);
    *state = EscapeState::None;
    Ok(StringStep::Continue)
}

fn step_unicode_hex(
    state: &mut EscapeState,
    digits_read: u8,
    value: u16,
    ch: char,
    buf: &mut String,
) -> Result<StringStep, DeltaError> {
    let digit = parse_hex_digit(ch)?;
    let next_value = (value << 4) | digit;
    let next_digits = digits_read.saturating_add(1);
    if next_digits < 4 {
        *state = EscapeState::UnicodeHex {
            digits_read: next_digits,
            value: next_value,
        };
        return Ok(StringStep::Continue);
    }
    finish_unicode_unit(state, next_value, buf)
}

fn finish_unicode_unit(
    state: &mut EscapeState,
    unit: u16,
    buf: &mut String,
) -> Result<StringStep, DeltaError> {
    if (0xD800..=0xDBFF).contains(&unit) {
        *state = EscapeState::ExpectLowBackslash { high: unit };
        return Ok(StringStep::Continue);
    }
    if (0xDC00..=0xDFFF).contains(&unit) {
        return Err(invalid_streaming_json(
            "unexpected low surrogate in json string",
        ));
    }
    let decoded = char::from_u32(u32::from(unit))
        .ok_or_else(|| invalid_streaming_json("invalid unicode scalar in json string"))?;
    buf.push(decoded);
    *state = EscapeState::None;
    Ok(StringStep::Continue)
}

fn step_low_hex(
    state: &mut EscapeState,
    high: u16,
    digits_read: u8,
    value: u16,
    ch: char,
    buf: &mut String,
) -> Result<StringStep, DeltaError> {
    let digit = parse_hex_digit(ch)?;
    let next_value = (value << 4) | digit;
    let next_digits = digits_read.saturating_add(1);
    if next_digits < 4 {
        *state = EscapeState::LowHex {
            high,
            digits_read: next_digits,
            value: next_value,
        };
        return Ok(StringStep::Continue);
    }
    if !(0xDC00..=0xDFFF).contains(&next_value) {
        return Err(invalid_streaming_json(
            "high surrogate not followed by valid low surrogate",
        ));
    }
    let hi = u32::from(high.saturating_sub(0xD800));
    let lo = u32::from(next_value.saturating_sub(0xDC00));
    let scalar = 0x1_0000_u32.saturating_add((hi << 10) | lo);
    let decoded = char::from_u32(scalar)
        .ok_or_else(|| invalid_streaming_json("invalid surrogate pair scalar"))?;
    buf.push(decoded);
    *state = EscapeState::None;
    Ok(StringStep::Continue)
}

fn parse_hex_digit(ch: char) -> Result<u16, DeltaError> {
    ch.is_ascii_hexdigit()
        .then(|| ch.to_digit(16))
        .flatten()
        .and_then(|digit| u16::try_from(digit).ok())
        .ok_or_else(|| invalid_streaming_json("invalid hex digit in unicode escape"))
}
