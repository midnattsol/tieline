//! Operation catalog shared by discovery and dispatch.
use crate::{Manifest, OpEffect, OpSpec};

pub(super) const OPS: &[(&str, &str, bool)] = &[
    ("maintenance.prune", "before_ms", true),
    ("capsule.export", "task", false),
    ("capsule.import", "capsule", true),
    (
        "context.read",
        "task [max_tokens priority level bytes_per_token]",
        false,
    ),
    ("context.set", "task revision notes", true),
    ("trace", "[correlation]", false),
    ("metrics", "", false),
    (
        "task.enqueue",
        "id objective [priority depends capabilities max_attempts backoff_ms]",
        true,
    ),
    ("task.claim", "ttl_ms [id key]", true),
    ("task.heartbeat", "id fence ttl_ms [detail]", true),
    ("task.complete", "id fence [detail]", true),
    ("task.fail", "id fence [detail]", true),
    ("task.abandon", "id fence [detail]", true),
    ("task.retry", "id", true),
    ("task.inspect", "id", false),
    ("task.queue", "[status after]", false),
    ("agent.identity", "", false),
    (
        "grant.request",
        "id owner resource action ttl_ms [reason]",
        true,
    ),
    (
        "grant.create",
        "id subject resource action ttl_ms [reason]",
        true,
    ),
    (
        "grant.policy",
        "id subject resource action ttl_ms [reason]",
        true,
    ),
    ("grant.approve", "id revision", true),
    ("grant.deny", "id revision", true),
    ("grant.revoke", "id revision", true),
    ("grant.get", "id", false),
    ("grant.list", "[after]", false),
    ("grant.check", "subject resource action", false),
    ("agent.ping", "id to", true),
    ("agent.wake", "epoch [kinds from]", false),
    ("agent.snapshot", "[after]", false),
    ("agent.signal", "id to event text", true),
    ("wait", "any [epoch]", false),
    ("agent.register", "capabilities status ttl_ms", true),
    ("agent.unregister", "", true),
    ("agent.find", "[capabilities] [status] [after]", false),
    ("agent.info", "name", false),
    ("lease.acquire", "resource ttl_ms", true),
    ("lease.renew", "resource fence ttl_ms", true),
    ("lease.release", "resource fence", true),
    ("lease.get", "resource", false),
    (
        "handoff",
        "id task revision to objective [completed decisions pending refs cursor]",
        true,
    ),
    ("handoff.get", "id", false),
    ("handoff.pending", "[after]", false),
    ("handoff.accept", "id", true),
    ("handoff.decline", "id", true),
    ("handoff.cancel", "id", true),
    ("resource.put", "id text [summary readers more]", true),
    ("resource.info", "ref", false),
    ("resource.read", "ref", false),
    ("agent.question", "id to text", true),
    ("agent.answer", "id to text reply_to", true),
    ("agent.blocked", "id to text", true),
    ("agent.progress", "id to text", true),
    ("agent.done", "id to text", true),
    ("agent.ack", "id", true),
    ("agent.get", "id", false),
    ("agent.pending", "[after]", false),
    (
        "task.update",
        "id revision files progress pending_tests [status]",
        true,
    ),
    ("task.get", "id", false),
    ("task.list", "[after]", false),
];

pub(super) const PROJECTED: &[&str] = &["agent.get", "task.get", "agent.snapshot"];
pub(super) fn build(mut capabilities: crate::Capabilities, history: bool) -> Manifest {
    let ops = OPS
        .iter()
        .filter(|&&(name, _, _)| history || name != "agent.wake")
        .map(|&(name, args, write)| OpSpec {
            op: name.into(),
            usage: if name == "agent.identity" {
                "agent.identity [session_id]".into()
            } else {
                format!("{name} session_id {args}")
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
        })
        .collect();
    capabilities.projection = PROJECTED.iter().map(|name| name.to_string()).collect();
    let mut manifest = Manifest::new("agents", env!("CARGO_PKG_VERSION"), ops);
    manifest
        .set_capabilities(&capabilities)
        .expect("fresh object metadata");
    manifest
}
