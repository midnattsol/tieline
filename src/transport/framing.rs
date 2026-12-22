//! Bounded NDJSON framing helpers (single-syscall writes, OOM-safe line reads).

use std::io;
use std::io::{BufRead, Write};

use super::TransportError;

/// Reads a single `\n`-terminated UTF-8 line from `reader` without ever buffering more than
/// `max_bytes` bytes (protects against OOM from malicious/buggy peers).
pub fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, TransportError> {
    let mut buf = Vec::new();
    if !read_into(reader, max_bytes, &mut buf)? {
        return Ok(None);
    }
    Ok(Some(String::from_utf8(buf).map_err(|e| {
        io::Error::new(io::ErrorKind::InvalidData, e)
    })?))
}

// A persistent session alternates reads and writes in the same scratch space.
// Release unusually large frames instead of pinning their capacity indefinitely.
fn reset(buf: &mut Vec<u8>) {
    if buf.capacity() > super::DEFAULT_MAX_LINE_BYTES {
        *buf = Vec::new();
    } else {
        buf.clear();
    }
}

fn read_into<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
    buf: &mut Vec<u8>,
) -> Result<bool, TransportError> {
    reset(buf);
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(false);
            }
            return Err(
                io::Error::new(io::ErrorKind::UnexpectedEof, "missing frame terminator").into(),
            );
        }
        if let Some(nl) = available.iter().position(|&b| b == b'\n') {
            if nl > max_bytes - buf.len() {
                return Err(TransportError::FrameTooLarge(max_bytes));
            }
            buf.extend_from_slice(&available[..nl]);
            reader.consume(nl + 1);
            break;
        }
        if available.len() > max_bytes - buf.len() {
            return Err(TransportError::FrameTooLarge(max_bytes));
        }
        buf.extend_from_slice(available);
        let len = available.len();
        reader.consume(len);
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    Ok(true)
}

pub(super) fn read_line<'a, R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
    buf: &'a mut Vec<u8>,
) -> Result<Option<&'a str>, TransportError> {
    if !read_into(reader, max_bytes, buf)? {
        return Ok(None);
    }
    Ok(Some(std::str::from_utf8(buf).map_err(|e| {
        io::Error::new(io::ErrorKind::InvalidData, e)
    })?))
}

pub(super) fn encode<T: serde::Serialize>(buf: &mut Vec<u8>, value: &T) -> serde_json::Result<()> {
    reset(buf);
    serde_json::to_writer(&mut *buf, value)?;
    buf.push(b'\n');
    Ok(())
}

pub(super) fn write_encoded<W: Write>(
    writer: &mut W,
    bytes: &[u8],
    max_bytes: usize,
) -> Result<(), TransportError> {
    // The limit excludes the trailing newline.
    if bytes.len() - 1 > max_bytes {
        return Err(TransportError::FrameTooLarge(max_bytes));
    }
    writer.write_all(bytes)?;
    writer.flush()?;
    Ok(())
}

pub(super) fn write_using<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
    buf: &mut Vec<u8>,
) -> Result<(), TransportError> {
    encode(buf, value)?;
    write_encoded(writer, buf, max_bytes)
}

/// Writes a serialized NDJSON frame followed by `\n` in a single write syscall.
pub fn write_frame<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
) -> Result<(), TransportError> {
    write_bounded_frame(writer, value, usize::MAX)
}

/// Writes a serialized NDJSON frame only if its serialized byte length does not exceed `max_bytes`.
///
/// Returns [`TransportError::FrameTooLarge`] without writing partial bytes when the frame is too large.
pub fn write_bounded_frame<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
) -> Result<(), TransportError> {
    write_using(writer, value, max_bytes, &mut Vec::with_capacity(128))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufReader;

    #[test]
    fn scratch_reuse_handles_fragmentation_limits_and_invalid_utf8() {
        let mut buf = Vec::with_capacity(super::super::DEFAULT_MAX_LINE_BYTES + 1);
        let mut reader = BufReader::with_capacity(2, &b"abc\r\n\xff\nx"[..]);
        assert!(matches!(
            read_line(&mut reader, 4, &mut buf).unwrap(),
            Some("abc")
        ));
        assert!(buf.capacity() <= super::super::DEFAULT_MAX_LINE_BYTES);
        let mut out = Vec::new();
        assert!(matches!(
            write_using(&mut out, &"ab", 3, &mut buf),
            Err(TransportError::FrameTooLarge(3))
        ));
        assert!(out.is_empty());
        write_using(&mut out, &"a", 3, &mut buf).unwrap();
        assert_eq!(out, b"\"a\"\n");
        assert!(read_line(&mut reader, 1, &mut buf).is_err());
        assert!(read_line(&mut reader, 1, &mut buf).is_err());
        assert!(read_line(&mut reader, 1, &mut buf).unwrap().is_none());
    }
}
