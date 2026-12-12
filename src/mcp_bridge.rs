//! Optional zero-dependency MCP JSON-RPC 2.0 compatibility bridge (`feature = "mcp-bridge"`).
//!
//! Projects a `skald::Hub` (any number of local `skald` services) as a **single** ultra-compact
//! MCP meta-tool (`skald_call`) with combined `Hub::compact_instructions()` in `initialize` —
//! giving ACP / MCP-only agents full access to local `skald` tools with ~80 tokens of schema
//! overhead instead of multi-KB per-tool schemas.

use std::io::{self, Write};

use serde_json::{Value, json};

use crate::hub::{Hub, HubService};
use crate::protocol::{OpSpec, Request};
use crate::transport::{DEFAULT_MAX_LINE_BYTES, TransportError, read_bounded_line};

/// Processes a single NDJSON MCP JSON-RPC 2.0 request line against `hub` and an optional
/// harness authorization hook. Returns `None` for notifications (no reply expected).
pub fn handle_mcp_line<F>(hub: &mut Hub, line: &str, mut authorize: F) -> Option<String>
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
{
    let req: Value = match serde_json::from_str(line.trim()) {
        Ok(v) => v,
        Err(e) => {
            return Some(
                json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                })
                .to_string(),
            );
        }
    };

    let id = req.get("id").cloned();
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    // JSON-RPC notifications omit `id` and must not receive a response.
    let id = id?;

    let resp = match method {
        "ping" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {}
        }),
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2024-11-05",
                "serverInfo": {
                    "name": "skald-hub",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": { "tools": {} },
                "instructions": hub.compact_instructions(),
            }
        }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [
                    {
                        "name": "skald_call",
                        "description": "Invoke a local skald/1 service op (see instructions for services/ops, or use service='hub', op='list'|'refresh' to discover newly started tools).",
                        "inputSchema": {
                            "type": "object",
                            "required": ["service", "op"],
                            "properties": {
                                "service": { "type": "string", "description": "Target skald service id (e.g. 'edda')." },
                                "op": { "type": "string", "description": "Operation name (e.g. 'list', 'read', 'wait', 'send')." },
                                "params": { "type": "object", "description": "Operation parameters." },
                                "cursor": { "type": "integer", "description": "Optional incremental delta cursor." },
                                "max_bytes": { "type": "integer", "description": "Optional response byte budget." }
                            }
                        }
                    }
                ]
            }
        }),
        "tools/call" => {
            let params = req.get("params").cloned().unwrap_or(Value::Null);
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            if name != "skald_call" {
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32602, "message": format!("unknown tool: {name}") }
                })
            } else {
                let args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let Some(service) = args.get("service").and_then(Value::as_str) else {
                    return Some(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32602, "message": "missing string 'service'" }
                        })
                        .to_string(),
                    );
                };
                let Some(op) = args.get("op").and_then(Value::as_str) else {
                    return Some(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32602, "message": "missing string 'op'" }
                        })
                        .to_string(),
                    );
                };
                if service == "hub" && matches!(op, "list" | "refresh") {
                    if op == "refresh" {
                        hub.refresh();
                    }
                    let list: Vec<Value> = hub
                        .services()
                        .iter()
                        .map(|s| {
                            json!({
                                "id": s.id,
                                "tool": s.endpoint.tool,
                                "pid": s.endpoint.pid,
                                "workspace": s.manifest.workspace,
                            })
                        })
                        .collect();
                    let text = serde_json::to_string(&json!({
                        "ok": true,
                        "services": list,
                        "instructions": hub.compact_instructions(),
                    }))
                    .unwrap_or_default();
                    return Some(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": text }],
                                "isError": false,
                            }
                        })
                        .to_string(),
                    );
                }

                // Auto-refresh once if a newly started local tool isn't in the cached table yet.
                if hub.find(service).is_none() {
                    hub.refresh();
                }

                let op_params = args.get("params").cloned().unwrap_or_else(|| json!({}));
                let mut skald_req = Request::new(op, op_params);
                if let Some(c) = args.get("cursor").and_then(Value::as_u64) {
                    skald_req = skald_req.with_cursor(c);
                }
                if let Some(mb) = args.get("max_bytes").and_then(Value::as_u64) {
                    skald_req = skald_req.with_max_bytes(mb as usize);
                }

                let skald_resp = hub.call_with_auth(service, &skald_req, &mut authorize);
                let text = serde_json::to_string(&skald_resp).unwrap_or_default();
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": text }],
                        "isError": !skald_resp.ok,
                    }
                })
            }
        }
        other => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("method not found: {other}") }
        }),
    };

    Some(resp.to_string())
}

/// Runs a blocking stdio MCP JSON-RPC 2.0 server backed by `hub` with bounded line reads.
pub fn run_mcp_stdio<F>(hub: &mut Hub, mut authorize: F) -> io::Result<()>
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
{
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = stdin.lock();
    let mut out = stdout.lock();
    loop {
        match read_bounded_line(&mut reader, DEFAULT_MAX_LINE_BYTES) {
            Ok(Some(line)) => {
                if line.trim().is_empty() {
                    continue;
                }
                if let Some(reply) = handle_mcp_line(hub, &line, &mut authorize) {
                    let mut frame = reply;
                    frame.push('\n');
                    out.write_all(frame.as_bytes())?;
                    out.flush()?;
                }
            }
            Ok(None) => break,
            Err(TransportError::FrameTooLarge(limit)) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32600, "message": format!("frame exceeds {limit} bytes") }
                });
                let mut frame = err.to_string();
                frame.push('\n');
                out.write_all(frame.as_bytes())?;
                out.flush()?;
            }
            Err(TransportError::Io(e)) => return Err(e),
            Err(e) => return Err(io::Error::other(e.to_string())),
        }
    }
    Ok(())
}
