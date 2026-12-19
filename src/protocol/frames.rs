//! Wire frames, capability manifests, and structured error types for `tieline/1`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Event condition for blocking `wait` operations (eliminates agent polling loops).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WaitCondition {
    /// Resolves when the target stops active work and returns to idle.
    Idle,
    /// Resolves when the target waits for interactive confirmation or password input.
    NeedsInput,
    /// Resolves when new output contains the given case-insensitive substring.
    Match {
        /// Substring to match against incoming output.
        pattern: String,
    },
}

/// Side-effect classification for a `tieline/1` operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpEffect {
    /// Pure read / query / wait with no persistent state mutation.
    #[default]
    ReadOnly,
    /// Creates a non-mutating proposal for explicit user approval (safe in Plan mode).
    Propose,
    /// Mutates state (edits, triggers, status transitions).
    Write,
    /// Irreversible or high-impact mutation (deletes, force actions).
    Destructive,
}

/// Compact 1-line operation descriptor (avoids multi-KB JSON Schema bloat in LLM context).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpSpec {
    /// Operation verb name (e.g. `"read"`, `"send"`).
    pub op: String,
    /// Short CLI-like usage signature shown in compact manifests.
    pub usage: String,
    /// Brief one-line description of the operation.
    pub summary: String,
    /// Whether the operation mutates state or sends input.
    pub requires_write: bool,
    /// Side-effect classification for policy routing and MCP tool split.
    #[serde(default)]
    pub effect: OpEffect,
    /// Whether retrying this operation after an ambiguous failure is safe.
    #[serde(default)]
    pub idempotent: bool,
    /// Optional JSON Schema for MCP/ACP bridges (omitted by [`Manifest::to_compact_text`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params_schema: Option<Value>,
}

impl OpSpec {
    /// Returns the effective side-effect classification, honoring `requires_write` for `0.1.x` manifests.
    pub const fn effective_effect(&self) -> OpEffect {
        if self.requires_write && matches!(self.effect, OpEffect::ReadOnly) {
            OpEffect::Write
        } else {
            self.effect
        }
    }

    /// Returns `true` if the operation requires write/propose/destructive privileges.
    pub const fn is_write(&self) -> bool {
        self.requires_write || !matches!(self.effect, OpEffect::ReadOnly)
    }

    /// Returns `true` if retrying after a post-send failure is safe (`ReadOnly` or `idempotent`).
    pub const fn is_retryable(&self) -> bool {
        matches!(self.effective_effect(), OpEffect::ReadOnly) || self.idempotent
    }

    /// Sets [`Self::effect`] and synchronizes [`Self::requires_write`].
    pub fn with_effect(mut self, effect: OpEffect) -> Self {
        self.effect = effect;
        self.requires_write = !matches!(effect, OpEffect::ReadOnly);
        self
    }

    /// Marks whether this operation is safe to retry on transient post-send failures.
    pub fn with_idempotent(mut self, idempotent: bool) -> Self {
        self.idempotent = idempotent;
        self
    }
}

/// Self-describing tool manifest returned by the built-in `"describe"` op.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    /// Protocol identifier (currently `"tieline/1"`).
    pub protocol: String,
    /// Tool name (e.g. `"edda"`, `"cynamon"`).
    pub tool: String,
    /// Tool semantic version string.
    pub version: String,
    /// Optional active workspace or project root path for multi-window disambiguation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    /// Optional arbitrary tool-specific metadata.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub metadata: Value,
    /// Operations exposed by this service.
    pub ops: Vec<OpSpec>,
}

impl Manifest {
    /// Creates a new `tieline/1` manifest for `tool` and `version`.
    pub fn new(tool: impl Into<String>, version: impl Into<String>, ops: Vec<OpSpec>) -> Self {
        Self {
            protocol: "tieline/1".to_owned(),
            tool: tool.into(),
            version: version.into(),
            workspace: None,
            metadata: Value::Null,
            ops,
        }
    }

    /// Attaches a workspace path to help harnesses match the right tool instance.
    pub fn with_workspace(mut self, workspace: impl Into<String>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }

    /// Attaches arbitrary JSON metadata to the manifest.
    pub fn with_metadata(mut self, metadata: Value) -> Self {
        self.metadata = metadata;
        self
    }

    /// Formats the manifest as a header and one line per operation, omitting schemas.
    pub fn to_compact_text(&self) -> String {
        let mut out = match &self.workspace {
            Some(ws) => format!(
                "{} {} ({}) [{}]\n",
                self.tool, self.version, self.protocol, ws
            ),
            None => format!("{} {} ({})\n", self.tool, self.version, self.protocol),
        };
        for spec in &self.ops {
            let mode = if !spec.is_write() {
                "ro"
            } else if spec.effective_effect() == OpEffect::Propose {
                "propose"
            } else {
                "rw"
            };
            out.push_str(&format!("- [{}] {}: {}\n", mode, spec.usage, spec.summary));
        }
        out
    }
}

/// Wire request frame (single NDJSON line).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    /// Optional caller-assigned request ID (used for correlation and `cancel`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    /// Optional retry key for handlers using an idempotency cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Operation verb to invoke.
    pub op: String,
    /// JSON parameters object for the operation.
    #[serde(default)]
    pub params: Value,
    /// Optional incremental delta cursor from a previous response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    /// Optional byte budget cap for response payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,
    /// Optional ephemeral bearer token for capability grant checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// Optional per-request timeout hint in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl Request {
    /// Builds a new request for `op` with `params`.
    pub fn new(op: impl Into<String>, params: Value) -> Self {
        Self {
            id: None,
            idempotency_key: None,
            op: op.into(),
            params,
            cursor: None,
            max_bytes: None,
            token: None,
            timeout_ms: None,
        }
    }

    /// Notify a participant without a text payload. Reuse the ID on retry.
    pub fn ping(session_id: &str, to: &str, id: &str) -> Self {
        Self::new(
            "agent.ping",
            serde_json::json!({"session_id":session_id,"to":to,"id":id}),
        )
    }

    /// Wait for a private inbox change after an agent.snapshot or agent.wake checkpoint.
    /// The client timeout should exceed the server wait deadline.
    pub fn wake(session_id: &str, epoch: &str, cursor: u64) -> Self {
        Self::new(
            "agent.wake",
            serde_json::json!({"session_id":session_id,"epoch":epoch}),
        )
        .with_cursor(cursor)
    }

    /// Identifies one logical operation across retries on a supporting server.
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Assigns a correlation/cancellation `id` to this request.
    pub fn with_id(mut self, id: u64) -> Self {
        self.id = Some(id);
        self
    }

    /// Builds a built-in `"cancel"` request targeting an in-flight request by `target_id`.
    pub fn cancel(target_id: u64) -> Self {
        Self::new("cancel", serde_json::json!({ "target_id": target_id }))
    }

    /// Requests an incremental delta starting after `cursor`.
    pub fn with_cursor(mut self, cursor: u64) -> Self {
        self.cursor = Some(cursor);
        self
    }

    /// Limits response payload size to `max_bytes`.
    pub fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = Some(max_bytes);
        self
    }

    /// Attaches an optional bearer capability token to this request.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sets an optional timeout hint in milliseconds for this request.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }
}

/// Structured error codes so clients/harnesses can branch cleanly without parsing strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// Access denied by capability grant, peer UID/PID check, or auth hook.
    Denied,
    /// Requested service, op, or resource does not exist.
    NotFound,
    /// Malformed frame or invalid arguments.
    InvalidRequest,
    /// Operation timed out.
    Timeout,
    /// Operation was aborted via `"cancel"` or client disconnect.
    Cancelled,
    /// Server reached its concurrent client limit.
    Busy,
    /// Unexpected internal or I/O failure.
    Internal,
}

/// Structured error payload returned inside a failed [`Response`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorInfo {
    /// Machine-readable error category.
    pub code: ErrorCode,
    /// Human-readable error detail.
    pub message: String,
}

/// Wire response frame (single NDJSON line).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Response {
    /// Echoed request ID when present on the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    /// `true` on success, `false` when [`Self::error`] is set.
    pub ok: bool,
    /// Operation result payload on success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    /// Error details when `ok == false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
    /// Updated incremental delta cursor when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    /// Indicates whether the response payload was trimmed to fit `max_bytes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
}

impl Response {
    /// Creates a successful response with `data`.
    pub fn ok(data: Value) -> Self {
        Self {
            id: None,
            ok: true,
            data: Some(data),
            error: None,
            cursor: None,
            truncated: None,
        }
    }

    /// Creates a successful incremental delta response with `cursor` and `truncated` flag.
    pub fn ok_delta(data: Value, cursor: u64, truncated: bool) -> Self {
        Self {
            id: None,
            ok: true,
            data: Some(data),
            error: None,
            cursor: Some(cursor),
            truncated: Some(truncated),
        }
    }

    /// Creates an error response with structured `code` and `message`.
    pub fn err(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            id: None,
            ok: false,
            data: None,
            error: Some(ErrorInfo {
                code,
                message: message.into(),
            }),
            cursor: None,
            truncated: None,
        }
    }

    /// Sets the echoed request correlation ID.
    pub fn with_id(mut self, id: Option<u64>) -> Self {
        self.id = id;
        self
    }
}

/// Push event frame emitted by a server on a subscribed persistent session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// Event topic name (e.g. `"output"`, `"status"`).
    pub event: String,
    /// Event payload.
    #[serde(default)]
    pub data: Value,
    /// Optional incremental cursor associated with this event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    /// Optional monotonic sequence number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

impl Event {
    /// Creates a new push event with topic `event` and `data`.
    pub fn new(event: impl Into<String>, data: Value) -> Self {
        Self {
            event: event.into(),
            data,
            cursor: None,
            seq: None,
        }
    }

    /// Attaches an incremental cursor to this event.
    pub fn with_cursor(mut self, cursor: u64) -> Self {
        self.cursor = Some(cursor);
        self
    }

    /// Attaches a monotonic sequence number to this event.
    pub fn with_seq(mut self, seq: u64) -> Self {
        self.seq = Some(seq);
        self
    }

    /// Creates a `"heartbeat"` keep-alive event for long-running operations.
    pub fn heartbeat(phase: impl Into<String>, elapsed_ms: u64) -> Self {
        Self::new(
            "heartbeat",
            serde_json::json!({
                "phase": phase.into(),
                "elapsed_ms": elapsed_ms,
            }),
        )
    }

    /// Creates a `"progress"` event reporting incremental progress for a phase.
    pub fn progress(
        phase: impl Into<String>,
        message: impl Into<String>,
        current: u64,
        total: u64,
    ) -> Self {
        Self::new(
            "progress",
            serde_json::json!({
                "phase": phase.into(),
                "message": message.into(),
                "current": current,
                "total": total,
            }),
        )
    }
}

/// Either a request-reply [`Response`] or an asynchronous push [`Event`] on a persistent session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StreamFrame {
    /// Synchronous reply to a [`Request`].
    Response(Response),
    /// Asynchronous push [`Event`] from the server.
    Event(Event),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn op_spec_effect_helpers_preserve_backwards_compat() {
        let legacy_rw: OpSpec = serde_json::from_value(serde_json::json!({
            "op": "send",
            "usage": "send",
            "summary": "Legacy write",
            "requires_write": true
        }))
        .expect("deserialize legacy op");
        assert_eq!(legacy_rw.effective_effect(), OpEffect::Write);
        assert!(legacy_rw.is_write());
        assert!(!legacy_rw.is_retryable());

        let propose = OpSpec {
            op: "proposal.create".to_owned(),
            usage: "proposal.create".to_owned(),
            summary: "Create proposal".to_owned(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: false,
            params_schema: None,
        }
        .with_effect(OpEffect::Propose);
        assert!(propose.requires_write);
        assert_eq!(propose.effective_effect(), OpEffect::Propose);
        assert!(propose.is_write());
        assert!(!propose.is_retryable());

        let idempotent_rw = OpSpec {
            op: "set".to_owned(),
            usage: "set".to_owned(),
            summary: "Idempotent write".to_owned(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: false,
            params_schema: None,
        }
        .with_effect(OpEffect::Write)
        .with_idempotent(true);
        assert!(idempotent_rw.is_retryable());

        let m = Manifest::new("cynamon", "0.1.0", vec![legacy_rw, propose]);
        let txt = m.to_compact_text();
        assert!(txt.contains("- [rw] send: Legacy write"));
        assert!(txt.contains("- [propose] proposal.create: Create proposal"));
    }

    #[test]
    fn request_timeout_and_event_helpers_serialize_cleanly() {
        let req = Request::new("review.wait", serde_json::json!({}))
            .with_id(9)
            .with_timeout_ms(45_000);
        let raw = serde_json::to_value(&req).expect("serialize request");
        assert_eq!(raw["timeout_ms"], 45_000);

        let hb = Event::heartbeat("review.wait", 1_500);
        assert_eq!(hb.event, "heartbeat");
        assert_eq!(hb.data["phase"], "review.wait");
        assert_eq!(hb.data["elapsed_ms"], 1_500);

        let prog = Event::progress("reviewing", "checking diff", 1, 2);
        assert_eq!(prog.event, "progress");
        assert_eq!(prog.data["current"], 1);
        assert_eq!(prog.data["total"], 2);
    }
}
