//! Optional, bounded read batches. No automatic server routing.
use super::{ErrorCode, OpSpec, Request, Response};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    op: String,
    #[serde(default = "empty")]
    params: Value,
    cursor: Option<u64>,
    max_bytes: Option<usize>,
}
fn empty() -> Value {
    serde_json::json!({})
}

/// Validate an entire batch against an explicit list of batchable operations before dispatch.
/// The callback must authorize each read using the original peer and the
/// inherited token. Only expose this op to clients allowed to make those reads.
/// Results are in request order. No transaction or per-item streaming.
/// `limit` bounds the serialized data array, leaving framing to the transport.
pub fn read_batch(
    req: &Request,
    allowed: &[OpSpec],
    limit: usize,
    mut dispatch: impl FnMut(Request) -> Response,
) -> Response {
    let invalid = || {
        Response::err(
            ErrorCode::InvalidRequest,
            "expected 1..16 non-nested read requests",
        )
    };
    if req.op != "batch" {
        return invalid();
    }
    let Some(items) = req.params["requests"]
        .as_array()
        .filter(|v| (1..=16).contains(&v.len()))
    else {
        return invalid();
    };
    let mut reads = Vec::with_capacity(items.len());
    for item in items {
        let Ok(read) = serde_json::from_value::<Read>(item.clone()) else {
            return invalid();
        };
        if !read.params.is_object()
            || matches!(
                read.op.as_str(),
                "batch" | "subscribe" | "unsubscribe" | "cancel" | "wait"
            )
            || !allowed.iter().any(|op| op.op == read.op && !op.is_write())
        {
            return invalid();
        }
        reads.push(read);
    }
    let mut remaining = req
        .max_bytes
        .filter(|&n| n > 0)
        .unwrap_or(limit)
        .min(limit)
        .saturating_sub(2);
    let mut results = Vec::with_capacity(reads.len());
    for read in reads {
        let mut inner = Request::new(read.op, read.params);
        inner.cursor = read.cursor;
        inner.max_bytes = read.max_bytes;
        inner.token = req.token.clone();
        let reply = dispatch(inner).with_id(None);
        let value = serde_json::to_value(reply).expect("serializable response");
        let bytes = serde_json::to_vec(&value).expect("serializable JSON");
        let Some(left) = remaining.checked_sub(bytes.len() + usize::from(!results.is_empty()))
        else {
            return Response::err(ErrorCode::InvalidRequest, "batch exceeds response budget");
        };
        remaining = left;
        results.push(value);
    }
    Response::ok(Value::Array(results))
}
