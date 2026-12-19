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

mod format;
use format::{
    format_progress_notification, handle_non_call_method, jsonrpc_err, tool_err_json,
    tool_result_json,
};
mod tools;
use tools::execute_tools_call;
