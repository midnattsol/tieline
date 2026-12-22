//! Collect a paged catalog without publishing an incomplete operation policy.
use super::*;
use crate::Manifest;
use serde_json::Value;

const PER_OPERATION: [&str; 2] = ["projection", "idempotency"];
const MAX_PAGES: usize = 64;

fn invalid(reason: &'static str) -> TransportError {
    io::Error::new(io::ErrorKind::InvalidData, reason).into()
}

fn manifest(data: &mut Value) -> &mut Value {
    if data.get("manifest").is_some() {
        &mut data["manifest"]
    } else {
        data
    }
}

#[derive(Default)]
struct Pages {
    header: Option<Value>,
    operations: Vec<Value>,
    capabilities: [Vec<Value>; 2],
}

impl Pages {
    fn push(&mut self, mut data: Value, bytes: usize) -> Result<(), TransportError> {
        let page = Manifest::from_description(data.clone())?;
        page.validate().map_err(invalid)?;
        if page
            .capabilities()?
            .and_then(|c| c.max_frame_bytes)
            .is_some_and(|max| bytes > max)
        {
            return Err(invalid("catalog page exceeds advertised frame limit"));
        }
        let m = manifest(&mut data);
        let Some(Value::Array(ops)) = m.get_mut("ops").map(Value::take) else {
            return Err(invalid("missing catalog entries"));
        };
        if ops.is_empty() {
            return Err(invalid("empty catalog continuation"));
        }
        self.operations.extend(ops);
        if let Some(caps) = m
            .get_mut("metadata")
            .and_then(|v| v.get_mut("capabilities"))
            .and_then(Value::as_object_mut)
        {
            for (key, all) in PER_OPERATION.into_iter().zip(&mut self.capabilities) {
                if let Some(Value::Array(names)) = caps.remove(key) {
                    all.extend(names);
                }
            }
        }
        match &self.header {
            None => self.header = Some(data),
            Some(header) if header != &data => {
                return Err(invalid("catalog changed during paging"));
            }
            _ => {}
        }
        Ok(())
    }

    fn finish(self) -> Result<Value, TransportError> {
        let mut data = self
            .header
            .ok_or_else(|| invalid("missing catalog header"))?;
        let m = manifest(&mut data);
        m["ops"] = Value::Array(self.operations);
        for (key, names) in PER_OPERATION.into_iter().zip(self.capabilities) {
            if !names.is_empty() {
                m["metadata"]["capabilities"][key] = Value::Array(names);
            }
        }
        // A name can be unique within its page but repeated across pages.
        Manifest::from_description(data.clone())?
            .validate()
            .map_err(invalid)?;
        Ok(data)
    }
}

impl Session {
    /// Fetch a complete `describe` response, preserving the token and request ID.
    /// The assembled response can exceed one frame. Collection is bounded by
    /// 64 pages and the larger of 256 KiB and the client's configured frame limit.
    pub fn describe(&mut self, req: &Request) -> Result<Response, TransportError> {
        self.describe_until(req, Instant::now() + self.io_timeout)
    }

    pub(super) fn describe_until(
        &mut self,
        req: &Request,
        end: Instant,
    ) -> Result<Response, TransportError> {
        if req.op != "describe" || req.cursor.unwrap_or(0) != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected describe from the beginning",
            )
            .into());
        }
        let mut req = req.clone();
        let mut remaining = self.max_line_bytes.max(DEFAULT_MAX_LINE_BYTES);
        let mut pages = Pages::default();
        for index in 0..MAX_PAGES {
            let reply =
                self.call_with_events(&req, end.saturating_duration_since(Instant::now()), |_| {})?;
            if !reply.ok || (index == 0 && reply.truncated != Some(true)) {
                return Ok(reply);
            }
            remaining = remaining
                .checked_sub(self.last_frame_bytes)
                .ok_or_else(|| invalid("catalog exceeds aggregate byte limit"))?;
            pages.push(
                reply.data.ok_or_else(|| invalid("missing catalog page"))?,
                self.last_frame_bytes,
            )?;
            if reply.cursor != Some(pages.operations.len() as u64) {
                return Err(invalid("catalog cursor does not match operation count"));
            }
            match reply.truncated {
                Some(true) => req.cursor = reply.cursor,
                Some(false) => return Ok(Response::ok(pages.finish()?).with_id(reply.id)),
                None => return Err(invalid("missing catalog continuation flag")),
            }
        }
        Err(invalid("too many catalog pages"))
    }
}
