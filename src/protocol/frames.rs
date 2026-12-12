//! Wire frames, capability manifests, and structured error types for `skald/1`.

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
    /// Optional JSON Schema for MCP/ACP bridges (omitted by [`Manifest::to_compact_text`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params_schema: Option<Value>,
}

/// Self-describing tool manifest returned by the built-in `"describe"` op.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    /// Protocol identifier (currently `"skald/1"`).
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
    /// Creates a new `skald/1` manifest for `tool` and `version`.
    pub fn new(tool: impl Into<String>, version: impl Into<String>, ops: Vec<OpSpec>) -> Self {
        Self {
            protocol: "skald/1".to_owned(),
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

    /// Formats the manifest into a compact, token-efficient summary (~60–100 tokens total).
    pub fn to_compact_text(&self) -> String {
        let mut out = match &self.workspace {
            Some(ws) => format!(
                "{} {} ({}) [{}]\n",
                self.tool, self.version, self.protocol, ws
            ),
            None => format!("{} {} ({})\n", self.tool, self.version, self.protocol),
        };
        for spec in &self.ops {
            let mode = if spec.requires_write { "rw" } else { "ro" };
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
}

impl Request {
    /// Builds a new request for `op` with `params`.
    pub fn new(op: impl Into<String>, params: Value) -> Self {
        Self {
            id: None,
            op: op.into(),
            params,
            cursor: None,
            max_bytes: None,
            token: None,
        }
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
