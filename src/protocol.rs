//! Core `skald` wire protocol: compact capability manifests, NDJSON request/response frames,
//! per-resource capability grants (`ReadOnly` / `ReadWrite` + optional TTL), and bounded
//! incremental delta slicing.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Event condition for blocking `wait` operations (eliminates agent polling loops).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WaitCondition {
    /// Resolves when the target stops active work / returns to idle.
    Idle,
    /// Resolves when the target waits for interactive confirmation or password input.
    NeedsInput,
    /// Resolves when new output contains the given case-insensitive substring.
    Match { pattern: String },
}

/// Compact 1-line operation descriptor (avoids multi-KB JSON Schema bloat in LLM context).
/// `params_schema` is optional and omitted by `Manifest::to_compact_text()`, enabling MCP/ACP
/// bridges to expose typed schemas without penalizing direct `skald` LLM clients.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpSpec {
    pub op: String,
    pub usage: String,
    pub summary: String,
    pub requires_write: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params_schema: Option<Value>,
}

/// Self-describing tool manifest returned by the built-in `"describe"` op.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub protocol: String,
    pub tool: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub metadata: Value,
    pub ops: Vec<OpSpec>,
}

impl Manifest {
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

    pub fn with_workspace(mut self, workspace: impl Into<String>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }

    pub fn with_metadata(mut self, metadata: Value) -> Self {
        self.metadata = metadata;
        self
    }

    /// Formats the manifest into a compact, token-efficient summary (~60–100 tokens total).
    /// Intentionally omits `params_schema` to keep LLM prompt overhead minimal.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    pub op: String,
    #[serde(default)]
    pub params: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

impl Request {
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

    pub fn with_id(mut self, id: u64) -> Self {
        self.id = Some(id);
        self
    }

    /// Builds a built-in `"cancel"` request targeting an in-flight request by `target_id`.
    pub fn cancel(target_id: u64) -> Self {
        Self::new("cancel", serde_json::json!({ "target_id": target_id }))
    }

    pub fn with_cursor(mut self, cursor: u64) -> Self {
        self.cursor = Some(cursor);
        self
    }

    pub fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = Some(max_bytes);
        self
    }
}

/// Structured error codes so clients/harnesses can branch cleanly without parsing strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Denied,
    NotFound,
    InvalidRequest,
    Timeout,
    Cancelled,
    Busy,
    Internal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorInfo {
    pub code: ErrorCode,
    pub message: String,
}

/// Wire response frame (single NDJSON line).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Response {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
}

impl Response {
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

    pub fn with_id(mut self, id: Option<u64>) -> Self {
        self.id = id;
        self
    }
}

/// Push event frame emitted by a server on a subscribed persistent `Session`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub event: String,
    #[serde(default)]
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

impl Event {
    pub fn new(event: impl Into<String>, data: Value) -> Self {
        Self {
            event: event.into(),
            data,
            cursor: None,
            seq: None,
        }
    }

    pub fn with_cursor(mut self, cursor: u64) -> Self {
        self.cursor = Some(cursor);
        self
    }

    pub fn with_seq(mut self, seq: u64) -> Self {
        self.seq = Some(seq);
        self
    }
}

/// Either a request-reply `Response` or an asynchronous push `Event` on a persistent `Session`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StreamFrame {
    Response(Response),
    Event(Event),
}

/// Per-resource capability permission level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityScope {
    #[default]
    None,
    ReadOnly,
    ReadWrite,
}

impl CapabilityScope {
    pub fn allows_read(self) -> bool {
        matches!(self, Self::ReadOnly | Self::ReadWrite)
    }

    pub fn allows_write(self) -> bool {
        matches!(self, Self::ReadWrite)
    }
}

/// Active capability grant for a resource (e.g. a pane ID, workspace, or DB handle)
/// with optional Unix-epoch expiration, ephemeral bearer token, and peer PID binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub scope: CapabilityScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_pid: Option<u32>,
}

impl Grant {
    pub fn permanent(scope: CapabilityScope) -> Self {
        Self {
            scope,
            expires_at_unix: None,
            token: None,
            allowed_pid: None,
        }
    }

    pub fn with_ttl_secs(scope: CapabilityScope, ttl_secs: u64) -> Self {
        Self {
            scope,
            expires_at_unix: Some(unix_now_secs().saturating_add(ttl_secs)),
            token: None,
            allowed_pid: None,
        }
    }

    /// Binds this grant to an ephemeral session token (validated in constant time).
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Binds this grant strictly to a kernel-verified peer PID (`SO_PEERCRED`).
    pub fn with_pid(mut self, pid: u32) -> Self {
        self.allowed_pid = Some(pid);
        self
    }

    pub fn is_active_at(&self, now_unix: u64) -> bool {
        self.scope != CapabilityScope::None && self.expires_at_unix.is_none_or(|exp| now_unix < exp)
    }

    pub fn matches_token(&self, provided: Option<&str>) -> bool {
        match (&self.token, provided) {
            (None, _) => true,
            (Some(expected), Some(actual)) => {
                constant_time_eq(expected.as_bytes(), actual.as_bytes())
            }
            (Some(_), None) => false,
        }
    }

    pub fn matches_pid(&self, peer_pid: Option<u32>) -> bool {
        match (self.allowed_pid, peer_pid) {
            (None, _) => true,
            (Some(expected), Some(actual)) => expected == actual,
            (Some(_), None) => false,
        }
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Manages per-resource capability grants with automatic expiration and token validation.
#[derive(Debug, Default, Clone)]
pub struct GrantTable {
    grants: HashMap<String, Grant>,
}

impl GrantTable {
    pub fn set(&mut self, resource: impl Into<String>, grant: Grant) {
        let key = resource.into();
        if grant.scope == CapabilityScope::None {
            self.grants.remove(&key);
        } else {
            self.grants.insert(key, grant);
        }
    }

    pub fn revoke(&mut self, resource: &str) -> bool {
        self.grants.remove(resource).is_some()
    }

    pub fn scope_for(&self, resource: &str) -> CapabilityScope {
        self.scope_for_at_with_token(resource, unix_now_secs(), None)
    }

    pub fn scope_for_at(&self, resource: &str, now_unix: u64) -> CapabilityScope {
        self.scope_for_at_with_token(resource, now_unix, None)
    }

    pub fn scope_for_with_token(&self, resource: &str, token: Option<&str>) -> CapabilityScope {
        self.scope_for_at_with_token(resource, unix_now_secs(), token)
    }

    pub fn scope_for_at_with_token(
        &self,
        resource: &str,
        now_unix: u64,
        token: Option<&str>,
    ) -> CapabilityScope {
        self.scope_for_full(resource, now_unix, token, None)
    }

    /// Evaluates the grant checking TTL, constant-time bearer token, AND optional kernel peer PID.
    pub fn scope_for_full(
        &self,
        resource: &str,
        now_unix: u64,
        token: Option<&str>,
        peer_pid: Option<u32>,
    ) -> CapabilityScope {
        self.grants
            .get(resource)
            .filter(|g| {
                g.is_active_at(now_unix) && g.matches_token(token) && g.matches_pid(peer_pid)
            })
            .map_or(CapabilityScope::None, |g| g.scope)
    }

    pub fn allows_read(&self, resource: &str) -> bool {
        self.scope_for(resource).allows_read()
    }

    pub fn allows_write(&self, resource: &str) -> bool {
        self.scope_for(resource).allows_write()
    }

    pub fn allows_read_with_token(&self, resource: &str, token: Option<&str>) -> bool {
        self.scope_for_with_token(resource, token).allows_read()
    }

    pub fn allows_write_with_token(&self, resource: &str, token: Option<&str>) -> bool {
        self.scope_for_with_token(resource, token).allows_write()
    }

    pub fn prune_expired(&mut self) {
        let now = unix_now_secs();
        self.grants.retain(|_, g| g.is_active_at(now));
    }
}

/// Result of slicing a line stream with an optional incremental `cursor` and `max_bytes` budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaSlice {
    pub text: String,
    pub next_cursor: u64,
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

    // Walk backwards from the tail so huge histories don't allocate a full joined string
    // only to discard the prefix.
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

    // Keep the tail (most recent output/errors) on a clean UTF-8 char boundary.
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

pub fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
