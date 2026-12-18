//! Small top-level response projections for authorized JSON values.
use super::{ErrorCode, Response};
use serde_json::Value;
use std::collections::HashSet;

/// Project one object or an array of objects in place, after authorization
/// and redaction. Missing fields are omitted. No paths or expressions.
/// Pass the original request params. An absent fields parameter is a no-op.
pub fn project_fields(mut data: Value, params: &Value) -> Result<Value, Response> {
    let Some(fields) = params.get("fields") else {
        return Ok(data);
    };
    let invalid = || {
        Response::err(
            ErrorCode::InvalidRequest,
            "expected 1..64 nonempty field names",
        )
    };
    let fields = fields
        .as_array()
        .filter(|v| (1..=64).contains(&v.len()))
        .ok_or_else(invalid)?;
    let names = fields
        .iter()
        .map(|name| {
            name.as_str()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(invalid)
        })
        .collect::<Result<HashSet<_>, _>>()?;
    let select = |value: &mut Value| -> Result<(), Response> {
        let map = value.as_object_mut().ok_or_else(|| {
            Response::err(ErrorCode::InvalidRequest, "projection requires objects")
        })?;
        map.retain(|name, _| names.contains(name.as_str()));
        Ok(())
    };
    if let Some(items) = data.as_array_mut() {
        items.iter_mut().try_for_each(select)?;
    } else {
        select(&mut data)?;
    }
    Ok(data)
}
