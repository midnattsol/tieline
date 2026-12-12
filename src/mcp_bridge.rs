//! Optional zero-dependency MCP JSON-RPC 2.0 compatibility bridge (`feature = "mcp-bridge"`).
//!
//! Projects a [`Hub`] as a single compact MCP meta-tool (`skald_call`) with combined
//! [`Hub::compact_instructions`] in `initialize`.

use std::io::{self, Write};

use serde_json::{Value, json};

use crate::hub::{Hub, HubService};
use crate::protocol::{OpSpec, Request};
use crate::transport::{DEFAULT_MAX_LINE_BYTES, TransportError, read_bounded_line};

/// Processes a single NDJSON MCP JSON-RPC 2.0 request line against `hub` and an optional
/// harness authorization hook. Returns `None` for notifications (no reply expected).
pub fn handle_mcp_line<F>(hub: &mut Hub, line: &str, authorize: F) -> Option<String>
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
{
    let req: Value = match serde_json::from_str(line.trim()) {
        Ok(v) => v,
        Err(e) => {
            return Some(jsonrpc_error(
                Value::Null,
                -32700,
                format!("parse error: {e}"),
            ));
        }
    };

    let id = req.get("id")?.clone();
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");

    let resp = match method {
        "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        "initialize" => build_initialize_response(&id, hub),
        "tools/list" => build_tools_list_response(&id),
        "tools/call" => {
            let params = req.get("params").cloned().unwrap_or(Value::Null);
            handle_tools_call(hub, &id, &params, authorize)
        }
        other => {
            return Some(jsonrpc_error(
                id,
                -32601,
                format!("method not found: {other}"),
            ));
        }
    };

    Some(resp.to_string())
}

fn jsonrpc_error(id: Value, code: i32, message: String) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
    .to_string()
}

fn build_initialize_response(id: &Value, hub: &Hub) -> Value {
    json!({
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
    })
}

fn build_tools_list_response(id: &Value) -> Value {
    json!({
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
                            "service": { "type": "string", "description": "Target skald service id (e.g. 'edda' or 'hub')." },
                            "op": { "type": "string", "description": "Operation name (e.g. 'list', 'read', 'wait', 'send', 'refresh')." },
                            "params": { "type": "object", "description": "Operation parameters." },
                            "cursor": { "type": "integer", "description": "Optional incremental delta cursor." },
                            "max_bytes": { "type": "integer", "description": "Optional response byte budget." }
                        }
                    }
                }
            ]
        }
    })
}

fn handle_hub_meta_op(hub: &mut Hub, id: &Value, op: &str) -> Value {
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
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{ "type": "text", "text": text }],
            "isError": false,
        }
    })
}

fn handle_tools_call<F>(hub: &mut Hub, id: &Value, params: &Value, mut authorize: F) -> Value
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
{
    let name = params.get("name").and_then(Value::as_str).unwrap_or("");
    if name != "skald_call" {
        return json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32602, "message": format!("unknown tool: {name}") }
        });
    }

    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let Some(service) = args.get("service").and_then(Value::as_str) else {
        return json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32602, "message": "missing string 'service'" }
        });
    };
    let Some(op) = args.get("op").and_then(Value::as_str) else {
        return json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32602, "message": "missing string 'op'" }
        });
    };

    if service == "hub" && matches!(op, "list" | "refresh") {
        return handle_hub_meta_op(hub, id, op);
    }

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
                if let Some(mut frame) = handle_mcp_line(hub, &line, &mut authorize) {
                    frame.push('\n');
                    out.write_all(frame.as_bytes())?;
                    out.flush()?;
                }
            }
            Ok(None) => break,
            Err(TransportError::FrameTooLarge(limit)) => {
                let mut frame =
                    jsonrpc_error(Value::Null, -32600, format!("frame exceeds {limit} bytes"));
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
