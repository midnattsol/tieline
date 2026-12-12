//! Acceptance tests for the `tieline` 0.1.0 MCP bridge (`tieline_read`/`tieline_write`,
//! `tools/list`, `notifications/progress`, and `notifications/cancelled`).

#![cfg(all(unix, feature = "mcp-bridge"))]

use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tieline::mcp_bridge::{self, McpBridgeConfig};
use tieline::{ErrorCode, Event, Hub, Manifest, OpEffect, OpSpec, Response, Server, ServerConfig};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(1);
const CHILD_ENV: &str = "TIELINE_HARDENING_MCP_STDIO_DIR";

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(prefix: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("{prefix}-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create test dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn make_op(op: &str, effect: OpEffect, idempotent: bool) -> OpSpec {
    OpSpec {
        op: op.to_owned(),
        usage: op.to_owned(),
        summary: format!("{op} op"),
        requires_write: !matches!(effect, OpEffect::ReadOnly),
        effect,
        idempotent,
        params_schema: None,
    }
}

fn setup_split_bridge_harness() -> (TestDir, Server, Hub, Arc<Mutex<Vec<String>>>) {
    let dir = TestDir::new("tieline-split");
    let sock = dir
        .path()
        .join(format!("cynamon-{}.sock", std::process::id()));
    let legacy_rw: OpSpec = serde_json::from_value(json!({
        "op": "legacy_rw",
        "usage": "legacy_rw",
        "summary": "Legacy 0.1.x write op",
        "requires_write": true
    }))
    .unwrap();
    let manifest = Manifest::new(
        "cynamon",
        "0.1.0",
        vec![
            make_op("search", OpEffect::ReadOnly, true),
            make_op("proposal.create", OpEffect::Propose, false),
            make_op("review.triage", OpEffect::Write, false),
            make_op("danger.purge", OpEffect::Destructive, false),
            legacy_rw,
        ],
    );
    let m_clone = manifest.clone();
    let server_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let calls_bg = Arc::clone(&server_calls);
    let server = Server::bind(ServerConfig::new(&sock), move |req| {
        if req.op == "describe" {
            return Response::ok(json!({ "manifest": m_clone }));
        }
        calls_bg.lock().unwrap().push(req.op.clone());
        match req.op.as_str() {
            "ping" | "search" | "proposal.create" | "review.triage" | "danger.purge"
            | "legacy_rw" => Response::ok(json!({ "op": req.op })),
            _ => Response::err(ErrorCode::NotFound, "unknown"),
        }
    })
    .expect("bind");

    let hub = Hub::new();
    assert_eq!(hub.refresh_in(dir.path()), 1);
    (dir, server, hub, server_calls)
}

fn mcp_tool_call(hub: &Hub, id: u64, tool: &str, service: &str, op: &str) -> Value {
    let req = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {
            "name": tool,
            "arguments": { "service": service, "op": op, "params": {} }
        }
    });
    let raw = mcp_bridge::handle_mcp_line_with_config(
        hub,
        &req.to_string(),
        McpBridgeConfig::default(),
        |_, _, _| Ok(()),
    )
    .unwrap();
    serde_json::from_str(&raw).unwrap()
}

#[test]
fn mcp_bridge_tieline_read_fail_closed_vs_tieline_write_and_tools_list() {
    let (_dir, server, hub, server_calls) = setup_split_bridge_harness();

    let list_raw = mcp_bridge::handle_mcp_line_with_config(
        &hub,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
        McpBridgeConfig::default(),
        |_, _, _| Ok(()),
    )
    .unwrap();
    let list: Value = serde_json::from_str(&list_raw).unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0]["name"], "tieline_read");
    assert_eq!(tools[0]["annotations"]["readOnlyHint"], true);
    assert!(
        tools[0]["description"]
            .as_str()
            .unwrap()
            .contains("## service: cynamon")
    );
    assert_eq!(tools[1]["name"], "tieline_write");
    assert_eq!(tools[1]["annotations"]["readOnlyHint"], false);
    assert!(
        tools[1]["description"]
            .as_str()
            .unwrap()
            .contains("- [propose] proposal.create")
    );

    for (id, svc, op) in [
        (10, "hub", "list"),
        (11, "hub", "refresh"),
        (12, "cynamon", "describe"),
        (13, "cynamon", "ping"),
        (14, "cynamon", "search"),
    ] {
        let resp = mcp_tool_call(&hub, id, "tieline_read", svc, op);
        assert_eq!(
            resp["result"]["isError"], false,
            "expected ok for {svc}.{op}"
        );
    }

    let before_denied = server_calls.lock().unwrap().len();
    for (id, svc, op) in [
        (20, "hub", "delete"),
        (21, "cynamon", "proposal.create"),
        (22, "cynamon", "review.triage"),
        (23, "cynamon", "danger.purge"),
        (24, "cynamon", "legacy_rw"),
        (25, "cynamon", "totally_unknown"),
    ] {
        let resp = mcp_tool_call(&hub, id, "tieline_read", svc, op);
        assert_eq!(
            resp["result"]["isError"], true,
            "expected deny for {svc}.{op}"
        );
        let payload: Value =
            serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(payload["error"]["code"], "denied");
    }
    assert_eq!(
        server_calls.lock().unwrap().len(),
        before_denied,
        "denied tieline_read ops must not hit server"
    );

    let hub_write = mcp_tool_call(&hub, 30, "tieline_write", "hub", "list");
    assert_eq!(hub_write["result"]["isError"], true);
    let hub_err: Value =
        serde_json::from_str(hub_write["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(hub_err["error"]["code"], "invalid_request");

    for (id, op) in [
        (31, "proposal.create"),
        (32, "review.triage"),
        (33, "danger.purge"),
        (34, "legacy_rw"),
    ] {
        let resp = mcp_tool_call(&hub, id, "tieline_write", "cynamon", op);
        assert_eq!(
            resp["result"]["isError"], false,
            "expected write ok for {op}"
        );
    }

    drop(server);
}

#[test]
fn mcp_stdio_child_entrypoint() {
    let Ok(dir) = std::env::var(CHILD_ENV) else {
        return;
    };
    let mut hub = Hub::new();
    let count = hub.refresh_in(Path::new(&dir));
    assert!(count >= 1, "child hub failed to discover test service");
    mcp_bridge::run_mcp_stdio(&mut hub, |_, _, _| Ok(())).expect("run_mcp_stdio");
}

fn spawn_mcp_stdio_child(dir: &Path) -> Child {
    let exe = std::env::current_exe().expect("current_exe");
    Command::new(exe)
        .args(["--exact", "mcp_stdio_child_entrypoint", "--nocapture"])
        .env(CHILD_ENV, dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn stdio child")
}

fn read_next_json_line(reader: &mut BufReader<impl io::Read>) -> Value {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read child stdout");
        assert!(n > 0, "child stdout reached EOF before expected JSON frame");
        let trimmed = line.trim();
        if trimmed.starts_with('{')
            && let Ok(val) = serde_json::from_str::<Value>(trimmed)
        {
            return val;
        }
    }
}

#[test]
fn run_mcp_stdio_forwards_progress_notifications() {
    let dir = TestDir::new("tieline-stdio-prog");
    let sock = dir
        .path()
        .join(format!("cynamon-{}.sock", std::process::id()));
    let manifest = Manifest::new(
        "cynamon",
        "0.1.0",
        vec![make_op("review.wait", OpEffect::ReadOnly, true)],
    );
    let m_clone = manifest.clone();
    let server = Server::bind_streaming(ServerConfig::new(&sock), move |req, _peer, events| {
        if req.op == "describe" {
            return Response::ok(json!({ "manifest": m_clone }));
        }
        if req.op == "review.wait" {
            let _ = events.send(&Event::heartbeat("review.wait", 250));
            let _ = events.send(&Event::progress("reviewing", "checking diff", 1, 2));
            return Response::ok(json!({ "status": "completed" }));
        }
        Response::err(ErrorCode::NotFound, "unknown")
    })
    .expect("bind");

    let mut child = spawn_mcp_stdio_child(dir.path());
    let mut child_in = child.stdin.take().expect("stdin");
    let mut child_out = BufReader::new(child.stdout.take().expect("stdout"));

    let call = json!({
        "jsonrpc": "2.0",
        "id": 10,
        "method": "tools/call",
        "params": {
            "name": "tieline_read",
            "arguments": { "service": "cynamon", "op": "review.wait", "params": {} },
            "_meta": { "progressToken": "tok-42" }
        }
    });
    writeln!(child_in, "{call}").unwrap();
    child_in.flush().unwrap();

    let n1 = read_next_json_line(&mut child_out);
    assert_eq!(n1["method"], "notifications/progress");
    assert_eq!(n1["params"]["progressToken"], "tok-42");
    assert_eq!(n1["params"]["progress"], 250);
    assert!(
        n1["params"]["message"]
            .as_str()
            .unwrap()
            .contains("review.wait")
    );

    let n2 = read_next_json_line(&mut child_out);
    assert_eq!(n2["method"], "notifications/progress");
    assert_eq!(n2["params"]["progressToken"], "tok-42");
    assert_eq!(n2["params"]["progress"], 1);
    assert_eq!(n2["params"]["total"], 2);
    assert_eq!(n2["params"]["message"], "[reviewing] checking diff");

    let resp = read_next_json_line(&mut child_out);
    assert_eq!(resp["id"], 10);
    assert_eq!(resp["result"]["isError"], false);
    assert!(
        resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("completed")
    );

    drop(child_in);
    assert!(child.wait().unwrap().success());
    drop(server);
}

#[test]
fn run_mcp_stdio_notifications_cancelled_aborts_blocking_wait() {
    let dir = TestDir::new("tieline-stdio-cancel");
    let sock = dir
        .path()
        .join(format!("cynamon-{}.sock", std::process::id()));
    let manifest = Manifest::new(
        "cynamon",
        "0.1.0",
        vec![make_op("review.wait", OpEffect::ReadOnly, true)],
    );
    let m_clone = manifest.clone();
    let entered_wait = Arc::new(AtomicBool::new(false));
    let saw_cancel = Arc::new(AtomicBool::new(false));
    let entered_bg = Arc::clone(&entered_wait);
    let cancel_bg = Arc::clone(&saw_cancel);

    let server = Server::bind_streaming(ServerConfig::new(&sock), move |req, _peer, events| {
        if req.op == "describe" {
            return Response::ok(json!({ "manifest": m_clone }));
        }
        if req.op == "review.wait" {
            entered_bg.store(true, Ordering::Release);
            for _ in 0..1_000 {
                if events.is_cancelled() {
                    cancel_bg.store(true, Ordering::Release);
                    return Response::err(
                        ErrorCode::Cancelled,
                        "aborted by notifications/cancelled",
                    );
                }
                thread::sleep(Duration::from_millis(10));
            }
            return Response::ok(json!({ "timed_out": true }));
        }
        Response::err(ErrorCode::NotFound, "unknown")
    })
    .expect("bind");

    let mut child = spawn_mcp_stdio_child(dir.path());
    let mut child_in = child.stdin.take().expect("stdin");
    let mut child_out = BufReader::new(child.stdout.take().expect("stdout"));

    let call = json!({
        "jsonrpc": "2.0",
        "id": 77,
        "method": "tools/call",
        "params": {
            "name": "tieline_read",
            "arguments": {
                "service": "cynamon",
                "op": "review.wait",
                "timeout_ms": 10_000,
                "params": {}
            }
        }
    });
    writeln!(child_in, "{call}").unwrap();
    child_in.flush().unwrap();

    let wait_start = Instant::now();
    while !entered_wait.load(Ordering::Acquire) {
        assert!(
            wait_start.elapsed() < Duration::from_secs(3),
            "server never entered review.wait"
        );
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(20));

    let cancel_note = json!({
        "jsonrpc": "2.0",
        "method": "notifications/cancelled",
        "params": { "requestId": 77 }
    });
    writeln!(child_in, "{cancel_note}").unwrap();
    child_in.flush().unwrap();

    let resp = read_next_json_line(&mut child_out);
    assert!(
        wait_start.elapsed() < Duration::from_secs(2),
        "cancellation took too long instead of aborting immediately"
    );
    assert!(
        saw_cancel.load(Ordering::Acquire),
        "CancelToken was not triggered"
    );
    assert_eq!(resp["id"], 77);
    assert_eq!(resp["result"]["isError"], true);
    let payload: Value =
        serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["error"]["code"], "cancelled");

    drop(child_in);
    assert!(child.wait().unwrap().success());
    drop(server);
}

fn spawn_cancel_race_server(sock: &Path) -> Server {
    let manifest = Manifest::new(
        "cynamon",
        "0.1.0",
        vec![
            make_op("short_wait", OpEffect::ReadOnly, true),
            make_op("review.wait", OpEffect::ReadOnly, true),
        ],
    );
    Server::bind_streaming(
        ServerConfig::new(sock),
        move |req, _peer, events| match req.op.as_str() {
            "describe" => Response::ok(json!({ "manifest": manifest })),
            "short_wait" => {
                thread::sleep(Duration::from_millis(150));
                Response::ok(json!({ "done": "short" }))
            }
            "review.wait" => {
                for _ in 0..300 {
                    if events.is_cancelled() {
                        return Response::err(
                            ErrorCode::Cancelled,
                            "aborted by notifications/cancelled",
                        );
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Response::ok(json!({ "timed_out": true }))
            }
            _ => Response::err(ErrorCode::NotFound, "unknown"),
        },
    )
    .expect("bind")
}

fn assert_cancelled_tool_response(resp: &Value, expected_id: u64, context: &str) {
    assert_eq!(resp["id"], expected_id, "{context}");
    assert_eq!(resp["result"]["isError"], true, "{context}");
    let payload: Value =
        serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["error"]["code"], "cancelled", "{context}");
}

#[test]
fn run_mcp_stdio_immediate_and_queued_notifications_cancelled_do_not_race() {
    let dir = TestDir::new("tieline-stdio-cancel-race");
    let sock = dir
        .path()
        .join(format!("cynamon-{}.sock", std::process::id()));
    let server = spawn_cancel_race_server(&sock);

    let mut child = spawn_mcp_stdio_child(dir.path());
    let mut child_in = child.stdin.take().expect("stdin");
    let mut child_out = BufReader::new(child.stdout.take().expect("stdout"));

    let wait_call = |id: u64, op: &str| {
        json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {
                "name": "tieline_read",
                "arguments": { "service": "cynamon", "op": op, "timeout_ms": 3_000, "params": {} }
            }
        })
    };
    let cancel_note = |id: u64| json!({ "jsonrpc": "2.0", "method": "notifications/cancelled", "params": { "requestId": id } });

    // 1. Immediate cancellation: tools/call + notifications/cancelled back-to-back without sleeping.
    let start_imm = Instant::now();
    writeln!(
        child_in,
        "{}\n{}",
        wait_call(101, "review.wait"),
        cancel_note(101)
    )
    .unwrap();
    child_in.flush().unwrap();
    let imm_resp = read_next_json_line(&mut child_out);
    assert!(
        start_imm.elapsed() < Duration::from_millis(1_500),
        "immediate cancel raced"
    );
    assert_cancelled_tool_response(&imm_resp, 101, "immediate cancel");

    // 2. Queued cancellation: id=2 queued behind id=1, cancelled before worker dequeues id=2.
    let start_q = Instant::now();
    writeln!(
        child_in,
        "{}\n{}",
        wait_call(1, "short_wait"),
        wait_call(2, "review.wait")
    )
    .unwrap();
    child_in.flush().unwrap();
    thread::sleep(Duration::from_millis(30));
    writeln!(child_in, "{}", cancel_note(2)).unwrap();
    child_in.flush().unwrap();

    assert_eq!(read_next_json_line(&mut child_out)["id"], 1);
    let r2 = read_next_json_line(&mut child_out);
    assert!(
        start_q.elapsed() < Duration::from_millis(1_500),
        "queued cancel dropped"
    );
    assert_cancelled_tool_response(&r2, 2, "queued cancel");

    drop(child_in);
    assert!(child.wait().unwrap().success());
    drop(server);
}
