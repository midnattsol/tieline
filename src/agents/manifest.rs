//! One declaration drives discovery, authorization metadata and routing.
use crate::protocol::size::{json_len, serialized_len};
use crate::{Manifest, OpEffect, OpSpec, Request, Response};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Handler {
    Context,
    GetTask,
    Grant,
    Handoff,
    Identity,
    Lease,
    ListTasks,
    Message,
    Metrics,
    Offers,
    Pending,
    Presence,
    Prune,
    Queue,
    ReadResource,
    Resource,
    Snapshot,
    Trace,
    Update,
    Wait,
    Wake,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Read,
    Project,
    Write,
}

pub(super) struct Operation {
    pub(super) name: &'static str,
    args: &'static str,
    pub(super) mode: Mode,
    pub(super) handler: Handler,
}

macro_rules! catalog {
    ($($name:literal => $handler:ident, $mode:ident, $args:literal;)*) => {
        const OPS: &[Operation] = &[$(Operation {
            name:$name, args:$args, mode:Mode::$mode, handler:Handler::$handler
        }),*];
    }
}

catalog! {
    "maintenance.prune" => Prune, Write, "before_ms [answered closed_handoffs done_tasks sealed_resources]";
    "capsule.export" => Context, Read, "task";
    "capsule.import" => Context, Write, "capsule";
    "context.read" => Context, Read, "task [max_tokens priority level bytes_per_token]";
    "context.set" => Context, Write, "task revision notes";
    "trace" => Trace, Read, "[correlation]";
    "metrics" => Metrics, Read, "[sizes timings]";
    "task.enqueue" => Queue, Write, "id objective [priority depends capabilities max_attempts backoff_ms]";
    "task.claim" => Queue, Write, "ttl_ms [id key]";
    "task.heartbeat" => Queue, Write, "id fence ttl_ms [detail]";
    "task.complete" => Queue, Write, "id fence [detail]";
    "task.fail" => Queue, Write, "id fence [detail]";
    "task.abandon" => Queue, Write, "id fence [detail]";
    "task.retry" => Queue, Write, "id";
    "task.inspect" => Queue, Read, "id";
    "task.queue" => Queue, Read, "[status after]";
    "agent.identity" => Identity, Read, "";
    "grant.request" => Grant, Write, "id owner resource action ttl_ms [reason]";
    "grant.create" => Grant, Write, "id subject resource action ttl_ms [reason]";
    "grant.policy" => Grant, Write, "id subject resource action ttl_ms [reason]";
    "grant.approve" => Grant, Write, "id revision";
    "grant.deny" => Grant, Write, "id revision";
    "grant.revoke" => Grant, Write, "id revision";
    "grant.get" => Grant, Read, "id";
    "grant.list" => Grant, Read, "[after]";
    "grant.check" => Grant, Read, "subject resource action";
    "agent.ping" => Message, Write, "id to";
    "agent.wake" => Wake, Read, "epoch [kinds from]";
    "agent.snapshot" => Snapshot, Project, "[after]";
    "agent.signal" => Message, Write, "id to event text";
    "wait" => Wait, Read, "any [epoch]";
    "agent.register" => Presence, Write, "capabilities status ttl_ms";
    "agent.unregister" => Presence, Write, "";
    "agent.find" => Presence, Read, "[capabilities] [status] [after]";
    "agent.info" => Presence, Read, "name";
    "lease.acquire" => Lease, Write, "resource ttl_ms [task]";
    "lease.renew" => Lease, Write, "resource fence ttl_ms";
    "lease.release" => Lease, Write, "resource fence";
    "lease.get" => Lease, Read, "resource";
    "handoff" => Handoff, Write, "id task revision to objective [completed decisions pending refs cursor]";
    "handoff.get" => Handoff, Read, "id [generation]";
    "handoff.pending" => Offers, Read, "[after]";
    "handoff.accept" => Handoff, Write, "id [generation]";
    "handoff.decline" => Handoff, Write, "id [generation]";
    "handoff.cancel" => Handoff, Write, "id [generation]";
    "resource.put" => Resource, Write, "id text [summary readers more]";
    "resource.info" => Resource, Read, "ref";
    "resource.read" => ReadResource, Read, "ref";
    "agent.question" => Message, Write, "id to text";
    "agent.answer" => Message, Write, "id to text reply_to [reply_generation]";
    "agent.blocked" => Message, Write, "id to text";
    "agent.progress" => Message, Write, "id to text";
    "agent.done" => Message, Write, "id to text";
    "agent.ack" => Message, Write, "id [generation]";
    "agent.get" => Message, Project, "id";
    "agent.pending" => Pending, Read, "[after]";
    "task.update" => Update, Write, "id revision files progress pending_tests [status]";
    "task.get" => GetTask, Project, "id";
    "task.list" => ListTasks, Read, "[after]";
}

pub(super) fn lookup(name: &str) -> Option<&'static Operation> {
    OPS.iter().find(|op| op.name == name)
}

pub(super) fn build(mut capabilities: crate::Capabilities, history: bool) -> Manifest {
    let mut ops = Vec::new();
    capabilities.projection.clear();
    for op in OPS {
        if op.handler == Handler::Wake && !history {
            continue;
        }
        let write = op.mode == Mode::Write;
        if op.mode == Mode::Project {
            capabilities.projection.push(op.name.into());
        }
        ops.push(OpSpec {
            op: op.name.into(),
            usage: if op.handler == Handler::Identity {
                "agent.identity [session_id]".into()
            } else {
                format!("{} session_id {}", op.name, op.args)
                    .trim_end()
                    .into()
            },
            summary: String::new(),
            requires_write: write,
            effect: if write {
                OpEffect::Write
            } else {
                OpEffect::ReadOnly
            },
            idempotent: !write,
            params_schema: None,
        });
    }
    let mut manifest = Manifest::new("agents", env!("CARGO_PKG_VERSION"), ops);
    manifest
        .set_capabilities(&capabilities)
        .expect("fresh object metadata");
    manifest
}

/// Keep schemas intact when a full manifest is larger than one wire frame.
/// The immutable operation order makes each cursor a stable operation count.
pub(super) struct Catalog {
    header: Value,
    header_bytes: usize,
    entries: Vec<(Value, usize)>,
    budget: usize,
}

impl Catalog {
    pub(super) fn new(
        caps: crate::Capabilities,
        history: bool,
        max_line: usize,
    ) -> std::io::Result<Self> {
        let mut manifest = build(caps, history);
        let ops = std::mem::take(&mut manifest.ops);
        let header = json!({"manifest":manifest});
        let header_bytes = json_len(&header);
        // Include all capability names even though each page may need fewer.
        let frame = Response::ok_delta(header.clone(), u64::MAX, false).with_id(Some(u64::MAX));
        let budget = max_line.saturating_sub(serialized_len(&frame)?);
        let mut entries = Vec::with_capacity(ops.len());
        for op in ops {
            let value = json!(op);
            let cost = json_len(&value);
            if cost > budget {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "frame too small for a catalog entry",
                ));
            }
            entries.push((value, cost));
        }
        Ok(Self {
            header,
            header_bytes,
            entries,
            budget,
        })
    }

    pub(super) fn page(&self, req: &Request) -> Response {
        let start = req.cursor.unwrap_or(0);
        if start > self.entries.len() as u64 {
            return super::invalid("invalid catalog cursor");
        }
        let mut remaining = self.budget;
        if let Some(max) = req.max_bytes.filter(|max| *max != 0) {
            let Some(payload) = max.checked_sub(self.header_bytes) else {
                return super::invalid("budget too small for catalog header");
            };
            remaining = remaining.min(payload);
        }
        let mut ops = Vec::new();
        for (entry, cost) in &self.entries[start as usize..] {
            let size = cost + usize::from(!ops.is_empty());
            if size > remaining {
                if ops.is_empty() {
                    return super::invalid("budget too small for a catalog entry");
                }
                break;
            }
            remaining -= size;
            ops.push(entry.clone());
        }
        let next = start as usize + ops.len();
        let more = next < self.entries.len();
        let mut data = self.header.clone();
        if more || start != 0 {
            // Each page is independently valid, including capability references.
            let caps = &mut data["manifest"]["metadata"]["capabilities"];
            for key in ["projection", "idempotency"] {
                if let Some(names) = caps.get_mut(key).and_then(Value::as_array_mut) {
                    names.retain(|name| ops.iter().any(|op| &op["op"] == name));
                }
            }
        }
        data["manifest"]["ops"] = Value::Array(ops);
        if req.cursor.is_some() || more {
            Response::ok_delta(data, next as u64, more)
        } else {
            Response::ok(data)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_advertised_handler_has_one_effect_and_projection_policy() {
        for history in [false, true] {
            let manifest = build(crate::Capabilities::default(), history);
            manifest.validate().unwrap();
            let projected = manifest.capabilities().unwrap().unwrap().projection;
            assert_eq!(manifest.ops.len(), OPS.len() - usize::from(!history));
            for spec in manifest.ops {
                let op = lookup(&spec.op).unwrap();
                assert_eq!(op.mode == Mode::Write, spec.is_write());
                assert_eq!(op.mode == Mode::Project, projected.contains(&spec.op));
                assert_eq!(op.mode != Mode::Write, spec.idempotent);
                assert!(op.handler != Handler::Wake || history);
                assert!(spec.usage.starts_with(op.name));
            }
        }
        assert!(lookup("unknown").is_none());
    }
}
