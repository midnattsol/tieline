//! Optional zero-dependency MCP JSON-RPC 2.0 compatibility bridge (`feature = "mcp-bridge"`).
//!
//! Projects a [`Hub`] as `tieline_read` (`readOnlyHint: true`) and `tieline_write`
//! (`readOnlyHint: false`) MCP tools with optional legacy `tieline_call` support,
//! bounded service and operation names in `initialize` and `tools/list`,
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

const WORKERS: usize = 4;
const QUEUE_DEPTH: usize = 8;

#[derive(Default)]
struct CancelSlot {
    service: String,
    worker: usize,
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
    guard: ActiveCallGuard,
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
    if line.len() > DEFAULT_MAX_LINE_BYTES {
        return Some(jsonrpc_err(&Value::Null, -32600, "frame too large".into()).to_string());
    }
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

type Queue = mpsc::SyncSender<ToolCallTask>;

fn run_mcp_io<R, W, F>(
    hub: &Hub,
    reader: R,
    writer: W,
    config: McpBridgeConfig,
    authorize: F,
) -> io::Result<()>
where
    R: io::Read,
    W: io::Write + Send,
    F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String> + Send,
{
    let stdout = Mutex::new(writer);
    let authorize = Mutex::new(authorize);
    let active_calls = Arc::new(Mutex::new(HashMap::new()));
    std::thread::scope(|scope| {
        let mut queues = Vec::new();
        let mut workers = Vec::new();
        for _ in 0..WORKERS {
            let (tx, rx) = mpsc::sync_channel::<ToolCallTask>(QUEUE_DEPTH);
            queues.push(tx);
            let out = &stdout;
            let auth = &authorize;
            workers.push(scope.spawn(move || {
                for task in rx {
                    let token = task.params.pointer("/_meta/progressToken");
                    let reply = execute_tools_call(
                        hub,
                        &task.id,
                        &task.params,
                        config,
                        &mut |svc, req, op| auth.lock().unwrap()(svc, req, op),
                        Some(&task.guard.slot),
                        |ev| {
                            if let Some(tok) = token
                                && let Some(note) = format_progress_notification(tok, &ev)
                            {
                                let _ = write_json_line(out, &note.to_string());
                            }
                        },
                    );
                    write_json_line(out, &reply.to_string())?;
                }
                Ok::<_, io::Error>(())
            }));
        }
        let result = read_mcp_loop(hub, reader, &stdout, &active_calls, &queues, config, scope);
        drop(queues);
        for worker in workers {
            worker
                .join()
                .map_err(|_| io::Error::other("mcp worker thread panicked"))??;
        }
        result
    })
}

// Preserve request order for each service name. Independent services can
// progress concurrently and the reader remains free to handle cancellations.
fn admit(
    active: &ActiveCalls,
    queues: &[Queue],
    id: Value,
    params: Value,
) -> io::Result<Option<Value>> {
    let service = params
        .pointer("/arguments/service")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut calls = active.lock().unwrap_or_else(PoisonError::into_inner);
    let key = id.to_string();
    if calls.contains_key(&key) {
        return Ok(Some(jsonrpc_err(
            &Value::Null,
            -32600,
            "duplicate active request id".into(),
        )));
    }
    let mut loads = [0; WORKERS];
    for slot in calls.values() {
        loads[slot.worker] += 1;
    }
    let worker = calls.values().find(|c| c.service == service).map_or_else(
        || (0..queues.len()).min_by_key(|i| loads[*i]).unwrap(),
        |c| c.worker,
    );
    let slot = Arc::new(CancelSlot {
        service: service.into(),
        worker,
        ..CancelSlot::default()
    });
    calls.insert(key.clone(), slot.clone());
    drop(calls);
    let guard = ActiveCallGuard {
        active_calls: active.clone(),
        key,
        slot,
    };
    match queues[worker].try_send(ToolCallTask { id, params, guard }) {
        Ok(()) => Ok(None),
        Err(mpsc::TrySendError::Full(task)) => Ok(Some(tool_err_json(
            &task.id,
            NEXT_MCP_TIELINE_REQ_ID.fetch_add(1, Ordering::Relaxed),
            ErrorCode::Busy,
            "bridge queue full",
        ))),
        Err(mpsc::TrySendError::Disconnected(_)) => Err(io::Error::other("mcp worker stopped")),
    }
}

fn read_mcp_loop<'scope, 'env, R, W>(
    hub: &Hub,
    reader: R,
    stdout: &Mutex<W>,
    active_calls: &ActiveCalls,
    queues: &[Queue],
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
                    if let Some(reply) = admit(active_calls, queues, id, params)? {
                        write_json_line(stdout, &reply.to_string())?;
                    }
                } else if active_calls
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .contains_key(&id.to_string())
                {
                    let reply =
                        jsonrpc_err(&Value::Null, -32600, "duplicate active request id".into());
                    write_json_line(stdout, &reply.to_string())?;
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
                break;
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
    if slot.cancelled.swap(true, Ordering::SeqCst) {
        return;
    }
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
    let start = std::time::Instant::now();
    for _ in 0..15 {
        if slot.finished.load(Ordering::Acquire) {
            return;
        }
        let left = Duration::from_secs(2).saturating_sub(start.elapsed());
        if left.is_zero() {
            return;
        }
        if let Ok(resp) = Client::new(socket_path)
            .with_timeout(left)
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

fn write_json_line<W: io::Write>(out: &Mutex<W>, frame: &str) -> io::Result<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_stdio_input_terminates_without_parsing_the_suffix() {
        let mut bytes = vec![b'x'; DEFAULT_MAX_LINE_BYTES + 1];
        bytes.extend_from_slice(b"{\"id\":12,\"method\":\"ping\"}\n");
        let mut reply = Vec::new();
        run_mcp_io(
            &Hub::new(),
            bytes.as_slice(),
            &mut reply,
            McpBridgeConfig::default(),
            |_, _, _| Ok(()),
        )
        .unwrap();
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(reply["error"]["code"], -32600);
    }

    #[test]
    fn full_queue_keeps_the_original_cancellation_slot_and_releases_capacity() {
        let active = ActiveCalls::default();
        let (tx, rx) = mpsc::sync_channel(1);
        let queues = [tx];
        let put = |n| {
            admit(
                &active,
                &queues,
                json!(n),
                json!({"arguments":{"service":"svc"}}),
            )
            .unwrap()
        };
        assert!(put(1).is_none());
        assert_eq!(put(1).unwrap()["error"]["code"], -32600);
        let busy = put(2).unwrap();
        let body: Value =
            serde_json::from_str(busy["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(body["error"]["code"], "busy");
        assert_eq!(active.lock().unwrap().len(), 1);
        std::thread::scope(|scope| {
            for _ in 0..10 {
                cancel_active_call(&json!({"params":{"requestId":1}}), &active, scope);
            }
        });
        assert!(
            rx.try_recv()
                .unwrap()
                .guard
                .slot
                .cancelled
                .load(Ordering::Acquire)
        );
        assert!(active.lock().unwrap().is_empty());
        assert!(put(2).is_none());
        drop(rx);
        assert!(admit(&active, &queues, json!(3), Value::Null).is_err());
        assert!(active.lock().unwrap().is_empty());
    }
}
