//! Optional zero-dependency MCP JSON-RPC 2.0 compatibility bridge (`feature = "mcp-bridge"`).
//!
//! Projects a [`Hub`] as `tieline_read` (`readOnlyHint: true`) and `tieline_write`
//! (`readOnlyHint: false`) MCP tools with optional legacy `tieline_call` support,
//! embedded [`Hub::compact_instructions`] in `initialize` and `tools/list`,
//! `notifications/progress` forwarding, and `notifications/cancelled` propagation.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use serde_json::{Value, json};

use crate::hub::{Hub, HubService};
use crate::protocol::{ErrorCode, Event, OpSpec, Request, Response};
use crate::transport::{Client, DEFAULT_MAX_LINE_BYTES, TransportError, read_bounded_line};

static NEXT_MCP_TIELINE_REQ_ID: AtomicU64 = AtomicU64::new(1);

/// Configuration options for the MCP JSON-RPC 2.0 compatibility bridge.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct McpBridgeConfig {
    /// Whether to also expose the legacy unified `tieline_call` tool (`false` by default).
    pub expose_legacy_tieline_call: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToolKind {
    Read,
    Write,
    Legacy,
}

#[derive(Default)]
struct CancelSlot {
    cancelled: AtomicBool,
    finished: AtomicBool,
    target: Mutex<Option<(PathBuf, u64)>>,
}

type ActiveCalls = Arc<Mutex<HashMap<String, Arc<CancelSlot>>>>;

struct ActiveCallGuard {
    active_calls: ActiveCalls,
    key: String,
    slot: Arc<CancelSlot>,
}

impl Drop for ActiveCallGuard {
    fn drop(&mut self) {
        self.slot.finished.store(true, Ordering::Release);
        let mut map = self
            .active_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = map.get(&self.key)
            && Arc::ptr_eq(existing, &self.slot)
        {
            map.remove(&self.key);
        }
    }
}

struct ToolCallTask {
    id: Value,
    params: Value,
    slot: Arc<CancelSlot>,
}

/// Processes a single NDJSON MCP JSON-RPC 2.0 request line against `hub` and an optional
/// harness authorization hook using default [`McpBridgeConfig`]. Returns `None` for notifications.
pub fn handle_mcp_line<F>(hub: &mut Hub, line: &str, authorize: F) -> Option<String>
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
{
    handle_mcp_line_with_config(hub, line, McpBridgeConfig::default(), authorize)
}

/// Processes a single NDJSON MCP JSON-RPC 2.0 request line against `hub` with explicit
/// [`McpBridgeConfig`] and authorization hook. Returns `None` for notifications.
pub fn handle_mcp_line_with_config<F>(
    hub: &Hub,
    line: &str,
    config: McpBridgeConfig,
    mut authorize: F,
) -> Option<String>
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
{
    let req: Value = match serde_json::from_str(line.trim()) {
        Ok(v) => v,
        Err(e) => {
            return Some(
                jsonrpc_err(&Value::Null, -32700, format!("parse error: {e}")).to_string(),
            );
        }
    };

    let id = req.get("id")?.clone();
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or(Value::Null);

    let resp = match method {
        "tools/call" => execute_tools_call(hub, &id, &params, config, &mut authorize, None, |_| {}),
        _ => handle_non_call_method(hub, &id, method, config),
    };
    Some(resp.to_string())
}

/// Runs a blocking stdio MCP JSON-RPC 2.0 server backed by `hub` with bounded line reads,
/// progress notifications, and `notifications/cancelled` propagation.
pub fn run_mcp_stdio<F>(hub: &mut Hub, authorize: F) -> io::Result<()>
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String> + Send,
{
    run_mcp_stdio_with_config(hub, McpBridgeConfig::default(), authorize)
}

/// Runs a blocking stdio MCP JSON-RPC 2.0 server backed by `hub` with explicit [`McpBridgeConfig`].
pub fn run_mcp_stdio_with_config<F>(
    hub: &mut Hub,
    config: McpBridgeConfig,
    authorize: F,
) -> io::Result<()>
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String> + Send,
{
    run_mcp_io(hub, io::stdin(), io::stdout(), config, authorize)
}

fn run_mcp_io<R, W, F>(
    hub: &Hub,
    reader: R,
    writer: W,
    config: McpBridgeConfig,
    mut authorize: F,
) -> io::Result<()>
where
    R: io::Read,
    W: io::Write + Send,
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String> + Send,
{
    let stdout = Arc::new(Mutex::new(writer));
    let active_calls: ActiveCalls = Arc::new(Mutex::new(HashMap::new()));
    let (tx, rx) = mpsc::channel::<ToolCallTask>();

    std::thread::scope(|scope| {
        let out_worker = Arc::clone(&stdout);
        let active_worker = Arc::clone(&active_calls);
        let worker = scope.spawn(move || -> io::Result<()> {
            while let Ok(task) = rx.recv() {
                let _guard = ActiveCallGuard {
                    active_calls: Arc::clone(&active_worker),
                    key: task.id.to_string(),
                    slot: Arc::clone(&task.slot),
                };
                let progress_token = task.params.pointer("/_meta/progressToken").cloned();
                let reply = execute_tools_call(
                    hub,
                    &task.id,
                    &task.params,
                    config,
                    &mut authorize,
                    Some(&task.slot),
                    |ev| {
                        if let Some(ref tok) = progress_token
                            && let Some(note) = format_progress_notification(tok, &ev)
                        {
                            let _ = write_json_line(&out_worker, &note.to_string());
                        }
                    },
                );
                write_json_line(&out_worker, &reply.to_string())?;
            }
            Ok(())
        });

        let reader_res = read_mcp_loop(hub, reader, &stdout, &active_calls, &tx, config, scope);
        drop(tx);
        let worker_res = worker
            .join()
            .map_err(|_| io::Error::other("mcp worker thread panicked"))?;
        reader_res?;
        worker_res
    })
}

fn read_mcp_loop<'scope, 'env, R, W>(
    hub: &Hub,
    reader: R,
    stdout: &Arc<Mutex<W>>,
    active_calls: &ActiveCalls,
    tx: &mpsc::Sender<ToolCallTask>,
    config: McpBridgeConfig,
    scope: &'scope std::thread::Scope<'scope, 'env>,
) -> io::Result<()>
where
    R: io::Read,
    W: io::Write,
{
    let mut buf = io::BufReader::new(reader);
    loop {
        match read_bounded_line(&mut buf, DEFAULT_MAX_LINE_BYTES) {
            Ok(Some(line)) => {
                if line.trim().is_empty() {
                    continue;
                }
                let req: Value = match serde_json::from_str(line.trim()) {
                    Ok(v) => v,
                    Err(e) => {
                        let err = jsonrpc_err(&Value::Null, -32700, format!("parse error: {e}"))
                            .to_string();
                        write_json_line(stdout, &err)?;
                        continue;
                    }
                };
                let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                if method == "notifications/cancelled" {
                    cancel_active_call(&req, active_calls, scope);
                    continue;
                }
                let Some(id) = req.get("id").cloned() else {
                    continue;
                };
                if method == "tools/call" {
                    let params = req.get("params").cloned().unwrap_or(Value::Null);
                    let slot = Arc::new(CancelSlot::default());
                    active_calls
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(id.to_string(), Arc::clone(&slot));
                    let _ = tx.send(ToolCallTask { id, params, slot });
                } else {
                    let resp = handle_non_call_method(hub, &id, method, config);
                    write_json_line(stdout, &resp.to_string())?;
                }
            }
            Ok(None) => break,
            Err(TransportError::FrameTooLarge(limit)) => {
                let err = jsonrpc_err(&Value::Null, -32600, format!("frame exceeds {limit} bytes"))
                    .to_string();
                write_json_line(stdout, &err)?;
            }
            Err(TransportError::Io(e)) => return Err(e),
            Err(e) => return Err(io::Error::other(e.to_string())),
        }
    }
    Ok(())
}

fn cancel_active_call<'scope, 'env>(
    req: &Value,
    active_calls: &ActiveCalls,
    scope: &'scope std::thread::Scope<'scope, 'env>,
) {
    let Some(rid) = req.pointer("/params/requestId") else {
        return;
    };
    let Some(slot) = active_calls
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&rid.to_string())
        .cloned()
    else {
        return;
    };
    slot.cancelled.store(true, Ordering::SeqCst);
    let target = slot
        .target
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    if let Some((socket_path, tieline_req_id)) = target {
        scope.spawn(move || dispatch_cancel_with_retry(&slot, &socket_path, tieline_req_id));
    }
}

fn dispatch_cancel_with_retry(slot: &CancelSlot, socket_path: &Path, tieline_req_id: u64) {
    for _ in 0..15 {
        if slot.finished.load(Ordering::Acquire) {
            return;
        }
        if let Ok(resp) = Client::new(socket_path)
            .with_timeout(Duration::from_secs(2))
            .cancel(tieline_req_id)
            && resp.ok
            && resp
                .data
                .as_ref()
                .and_then(|d| d.get("cancelled"))
                .and_then(Value::as_bool)
                == Some(true)
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn write_json_line<W: io::Write>(out: &Arc<Mutex<W>>, frame: &str) -> io::Result<()> {
    let mut guard = out.lock().unwrap_or_else(PoisonError::into_inner);
    guard.write_all(frame.as_bytes())?;
    guard.write_all(b"\n")?;
    guard.flush()
}

fn format_progress_notification(progress_token: &Value, ev: &Event) -> Option<Value> {
    match ev.event.as_str() {
        "heartbeat" => {
            let phase = ev
                .data
                .get("phase")
                .and_then(Value::as_str)
                .unwrap_or("wait");
            let elapsed_ms = ev
                .data
                .get("elapsed_ms")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            Some(json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": {
                    "progressToken": progress_token,
                    "progress": elapsed_ms,
                    "message": format!("heartbeat: {phase} ({elapsed_ms}ms)"),
                }
            }))
        }
        "progress" => {
            let phase = ev
                .data
                .get("phase")
                .and_then(Value::as_str)
                .unwrap_or("work");
            let message = ev.data.get("message").and_then(Value::as_str).unwrap_or("");
            let current = ev.data.get("current").and_then(Value::as_u64).unwrap_or(0);
            let total = ev.data.get("total").and_then(Value::as_u64).unwrap_or(0);
            Some(json!({
                "jsonrpc": "2.0",
                "method": "notifications/progress",
                "params": {
                    "progressToken": progress_token,
                    "progress": current,
                    "total": total,
                    "message": format!("[{phase}] {message}"),
                }
            }))
        }
        _ => None,
    }
}

fn handle_non_call_method(hub: &Hub, id: &Value, method: &str, config: McpBridgeConfig) -> Value {
    match method {
        "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        "initialize" => build_initialize_response(id, hub),
        "tools/list" => build_tools_list_response(id, hub, config),
        other => jsonrpc_err(id, -32601, format!("method not found: {other}")),
    }
}

fn jsonrpc_err(id: &Value, code: i32, message: String) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

fn tool_err_json(id: &Value, req_id: u64, code: ErrorCode, msg: impl Into<String>) -> Value {
    tool_result_json(id, &Response::err(code, msg).with_id(Some(req_id)))
}

fn tool_result_json(id: &Value, resp: &Response) -> Value {
    let text = serde_json::to_string(resp).unwrap_or_default();
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{ "type": "text", "text": text }],
            "isError": !resp.ok,
        }
    })
}

fn build_initialize_response(id: &Value, hub: &Hub) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "protocolVersion": "2024-11-05",
            "serverInfo": {
                "name": "tieline-hub",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": { "tools": {} },
            "instructions": hub.compact_instructions(),
        }
    })
}

fn tool_input_schema() -> Value {
    json!({
        "type": "object",
        "required": ["service", "op"],
        "properties": {
            "service": { "type": "string", "description": "Target tieline service id (e.g. 'cynamon', 'edda', or 'hub')." },
            "op": { "type": "string", "description": "Operation name (e.g. 'list', 'search', 'review.wait', 'proposal.create')." },
            "params": { "type": "object", "description": "Operation parameters." },
            "cursor": { "type": "integer", "description": "Optional incremental delta cursor." },
            "idempotency_key": { "type": "string", "description": "Retry key for supporting servers only." },
            "max_bytes": { "type": "integer", "description": "Optional response byte budget." },
            "timeout_ms": { "type": "integer", "description": "Optional call timeout in milliseconds (max 600000)." }
        }
    })
}

fn build_tools_list_response(id: &Value, hub: &Hub, config: McpBridgeConfig) -> Value {
    let instructions = hub.compact_instructions();
    let schema = tool_input_schema();
    let mut tools = vec![
        json!({
            "name": "tieline_read",
            "description": format!(
                "Invoke a read-only local tieline/1 service op (or service='hub', op='list'|'refresh').\n\n{instructions}"
            ),
            "annotations": { "readOnlyHint": true },
            "inputSchema": schema.clone(),
        }),
        json!({
            "name": "tieline_write",
            "description": format!(
                "Invoke a state-mutating or proposal local tieline/1 service op (Propose/Write/Destructive).\n\n{instructions}"
            ),
            "annotations": { "readOnlyHint": false },
            "inputSchema": schema.clone(),
        }),
    ];
    if config.expose_legacy_tieline_call {
        tools.push(json!({
            "name": "tieline_call",
            "description": format!(
                "Invoke a local tieline/1 service op (legacy unified tool; prefer tieline_read/tieline_write).\n\n{instructions}"
            ),
            "inputSchema": schema,
        }));
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": { "tools": tools }
    })
}

fn handle_hub_meta_op(hub: &Hub, id: &Value, op: &str) -> Value {
    if op == "refresh" {
        hub.refresh();
    }
    let list: Vec<Value> = hub
        .services()
        .into_iter()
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

fn execute_tools_call<F, E>(
    hub: &Hub,
    id: &Value,
    params: &Value,
    config: McpBridgeConfig,
    authorize: &mut F,
    cancel_slot: Option<&Arc<CancelSlot>>,
    on_event: E,
) -> Value
where
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
    E: FnMut(Event),
{
    let name = params.get("name").and_then(Value::as_str).unwrap_or("");
    let kind = match name {
        "tieline_read" => ToolKind::Read,
        "tieline_write" => ToolKind::Write,
        "tieline_call" if config.expose_legacy_tieline_call => ToolKind::Legacy,
        _ => return jsonrpc_err(id, -32602, format!("unknown tool: {name}")),
    };

    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let Some(service) = args.get("service").and_then(Value::as_str) else {
        return jsonrpc_err(id, -32602, "missing string 'service'".to_owned());
    };
    let Some(op) = args.get("op").and_then(Value::as_str) else {
        return jsonrpc_err(id, -32602, "missing string 'op'".to_owned());
    };

    let tieline_req_id = NEXT_MCP_TIELINE_REQ_ID.fetch_add(1, Ordering::Relaxed);
    if cancel_slot.is_some_and(|s| s.cancelled.load(Ordering::SeqCst)) {
        return tool_err_json(
            id,
            tieline_req_id,
            ErrorCode::Cancelled,
            "cancelled by client",
        );
    }
    if let Some(early) = preflight_tool_call(hub, id, kind, service, op, tieline_req_id) {
        return early;
    }

    let op_params = args.get("params").cloned().unwrap_or_else(|| json!({}));
    let mut tieline_req = Request::new(op, op_params).with_id(tieline_req_id);
    if let Some(key) = args.get("idempotency_key") {
        let Some(key) = key.as_str() else {
            return jsonrpc_err(id, -32602, "invalid idempotency_key".to_owned());
        };
        tieline_req = tieline_req.with_idempotency_key(key);
    }
    if let Some(c) = args.get("cursor").and_then(Value::as_u64) {
        tieline_req = tieline_req.with_cursor(c);
    }
    if let Some(mb) = args.get("max_bytes").and_then(Value::as_u64) {
        tieline_req = tieline_req.with_max_bytes(mb as usize);
    }
    if let Some(ms) = args.get("timeout_ms").and_then(Value::as_u64) {
        tieline_req = tieline_req.with_timeout_ms(ms.min(600_000));
    }

    let client_timeout = tieline_req
        .timeout_ms
        .map(|ms| Duration::from_millis(ms.min(600_000)).saturating_add(Duration::from_secs(2)))
        .unwrap_or_else(|| hub.timeout().max(Duration::from_secs(62)));

    if let Some(slot) = cancel_slot {
        if let Some(sock) = hub.socket_for(service) {
            *slot.target.lock().unwrap_or_else(PoisonError::into_inner) =
                Some((sock, tieline_req_id));
        }
        if slot.cancelled.load(Ordering::SeqCst) {
            return tool_err_json(
                id,
                tieline_req_id,
                ErrorCode::Cancelled,
                "cancelled by client",
            );
        }
    }

    let tieline_resp =
        hub.call_with_events(service, &tieline_req, client_timeout, authorize, on_event);
    tool_result_json(id, &tieline_resp)
}

fn preflight_tool_call(
    hub: &Hub,
    id: &Value,
    kind: ToolKind,
    service: &str,
    op: &str,
    tieline_req_id: u64,
) -> Option<Value> {
    if service == "hub" {
        return Some(match kind {
            ToolKind::Read | ToolKind::Legacy if matches!(op, "list" | "refresh") => {
                handle_hub_meta_op(hub, id, op)
            }
            ToolKind::Write => tool_err_json(
                id,
                tieline_req_id,
                ErrorCode::InvalidRequest,
                "service 'hub' is only supported via tieline_read",
            ),
            _ => tool_err_json(
                id,
                tieline_req_id,
                ErrorCode::Denied,
                format!(
                    "operation 'hub.{op}' denied in tieline_read: only 'list' and 'refresh' are allowed"
                ),
            ),
        });
    }
    if hub.find(service).is_none() {
        hub.refresh();
    }
    if kind == ToolKind::Read
        && !matches!(op, "describe" | "ping")
        && let Some(svc) = hub.find(service)
        && !svc
            .manifest
            .ops
            .iter()
            .find(|o| o.op == op)
            .is_some_and(|s| !s.is_write())
    {
        return Some(tool_err_json(
            id,
            tieline_req_id,
            ErrorCode::Denied,
            format!(
                "operation '{service}.{op}' denied in tieline_read: only read-only ops are allowed"
            ),
        ));
    }
    None
}
