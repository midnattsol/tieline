//! Incremental cursor-based delta slicing with UTF-8 safe byte budgets.

/// Result of slicing a line stream with an optional incremental `cursor` and `max_bytes` budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaSlice {
    /// New text since `since_cursor`, trimmed from the front if it exceeded `max_bytes`.
    pub text: String,
    /// Cursor position to pass on the next incremental read.
    pub next_cursor: u64,
    /// `true` if older bytes were dropped to stay within `max_bytes`.
    pub truncated: bool,
}

/// Slices `lines` (whose first element is at absolute index `base_cursor`) starting after
/// `since_cursor` and keeping the most recent bytes within `max_bytes` (preserving UTF-8).
pub fn slice_delta_lines(
    lines: &[String],
    base_cursor: u64,
    since_cursor: Option<u64>,
    max_bytes: usize,
) -> DeltaSlice {
    let end_cursor = base_cursor.saturating_add(lines.len() as u64);
    let start_abs = since_cursor.unwrap_or(base_cursor).max(base_cursor);
    let start_idx = start_abs.saturating_sub(base_cursor) as usize;
    if start_idx >= lines.len() {
        return DeltaSlice {
            text: String::new(),
            next_cursor: end_cursor,
            truncated: false,
        };
    }

    let slice = &lines[start_idx..];
    if max_bytes == 0 {
        return DeltaSlice {
            text: slice.join("\n"),
            next_cursor: end_cursor,
            truncated: false,
        };
    }

    // Walk backwards from the tail so huge histories don't allocate a full joined string.
    let mut total_bytes = 0usize;
    let mut keep_from = slice.len();
    for (idx, line) in slice.iter().enumerate().rev() {
        let sep = usize::from(keep_from < slice.len());
        let added = line.len() + sep;
        if total_bytes + added > max_bytes {
            keep_from = idx;
            total_bytes += added;
            break;
        }
        total_bytes += added;
        keep_from = idx;
    }

    let truncated = keep_from > 0 || total_bytes > max_bytes;
    let joined = slice[keep_from..].join("\n");
    if joined.len() <= max_bytes {
        return DeltaSlice {
            text: joined,
            next_cursor: end_cursor,
            truncated,
        };
    }

    let mut cut = joined.len() - max_bytes;
    while cut < joined.len() && !joined.is_char_boundary(cut) {
        cut += 1;
    }
    DeltaSlice {
        text: joined[cut..].to_owned(),
        next_cursor: end_cursor,
        truncated: true,
    }
}

/// A forward page. Unlike a tail read, truncated means more data remains.
/// A gap means the requested prefix has already fallen out of retention.
#[derive(Debug, PartialEq, Eq)]
pub struct ForwardPage<T> {
    /// Complete UTF-8 characters or complete JSON items.
    pub data: T,
    /// Absolute position immediately after the returned data.
    pub next_cursor: u64,
    /// Whether another read can fetch more retained data.
    pub truncated: bool,
    /// Whether the requested cursor was older than the retained window.
    pub gap: bool,
}

fn offset(base: u64, cursor: Option<u64>, len: usize) -> Result<(usize, bool), &'static str> {
    let end = base.checked_add(len as u64).ok_or("cursor overflow")?;
    let cursor = cursor.unwrap_or(base);
    if cursor > end {
        return Err("cursor beyond end");
    }
    Ok((cursor.saturating_sub(base) as usize, cursor < base))
}

/// Page a UTF-8 window by absolute byte offsets, without copying. A zero
/// budget is unlimited. Never mix these offsets with line-based tail cursors.
pub fn slice_delta_forward(
    text: &str,
    base: u64,
    cursor: Option<u64>,
    max_bytes: usize,
) -> Result<ForwardPage<&str>, &'static str> {
    let (start, gap) = offset(base, cursor, text.len())?;
    let rest = text.get(start..).ok_or("cursor splits a character")?;
    let mut len = if max_bytes == 0 {
        rest.len()
    } else {
        rest.len().min(max_bytes)
    };
    while !rest.is_char_boundary(len) {
        len -= 1;
    }
    if len == 0 && !rest.is_empty() {
        return Err("budget too small for next character");
    }
    Ok(ForwardPage {
        data: &rest[..len],
        next_cursor: base + (start + len) as u64,
        truncated: len < rest.len(),
        gap,
    })
}

/// Page a stable sequence by absolute item index. The byte limit includes
/// array brackets and separators, excluding the enclosing response. Zero
/// limits are unlimited. An oversized first item is an error, never skipped.
pub fn slice_json_items<T: serde::Serialize>(
    items: &[T],
    base: u64,
    cursor: Option<u64>,
    max_items: usize,
    max_bytes: usize,
) -> Result<ForwardPage<&[T]>, &'static str> {
    let (start, gap) = offset(base, cursor, items.len())?;
    let budget = if max_bytes == 0 {
        usize::MAX
    } else {
        max_bytes
    };
    let mut remaining = budget.checked_sub(2).ok_or("budget too small for array")?;
    let mut end = start;
    for item in &items[start..] {
        if max_items != 0 && end - start == max_items {
            break;
        }
        let bytes = serde_json::to_vec(item)
            .map_err(|_| "invalid JSON item")?
            .len()
            + usize::from(end > start);
        if bytes > remaining {
            if end == start {
                return Err("budget too small for next item");
            }
            break;
        }
        remaining -= bytes;
        end += 1;
    }
    Ok(ForwardPage {
        data: &items[start..end],
        next_cursor: base + end as u64,
        truncated: end < items.len(),
        gap,
    })
}
