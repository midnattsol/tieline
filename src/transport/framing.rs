//! Bounded NDJSON framing helpers (single-syscall writes, OOM-safe line reads).

use std::io::{BufRead, Write};

use super::TransportError;

/// Reads a single `\n`-terminated UTF-8 line from `reader` without ever buffering more than
/// `max_bytes` bytes (protects against OOM from malicious/buggy peers).
pub fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, TransportError> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(nl) = available.iter().position(|&b| b == b'\n') {
            if buf.len() + nl > max_bytes {
                return Err(TransportError::FrameTooLarge(max_bytes));
            }
            buf.extend_from_slice(&available[..nl]);
            reader.consume(nl + 1);
            break;
        }
        if buf.len() + available.len() > max_bytes {
            return Err(TransportError::FrameTooLarge(max_bytes));
        }
        buf.extend_from_slice(available);
        let len = available.len();
        reader.consume(len);
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
}

/// Writes a serialized NDJSON frame followed by `\n` in a single write syscall.
pub fn write_frame<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
) -> Result<(), TransportError> {
    let mut json = serde_json::to_string(value)?;
    json.push('\n');
    writer.write_all(json.as_bytes())?;
    writer.flush()?;
    Ok(())
}

/// Writes a serialized NDJSON frame only if its serialized byte length does not exceed `max_bytes`.
///
/// Returns [`TransportError::FrameTooLarge`] without writing partial bytes when the frame is too large.
pub fn write_bounded_frame<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
) -> Result<(), TransportError> {
    let mut json = serde_json::to_string(value)?;
    if json.len() > max_bytes {
        return Err(TransportError::FrameTooLarge(max_bytes));
    }
    json.push('\n');
    writer.write_all(json.as_bytes())?;
    writer.flush()?;
    Ok(())
}
