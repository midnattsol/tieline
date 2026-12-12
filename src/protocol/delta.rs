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
