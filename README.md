# skald-ipc (`skald/1`)

[![CI](https://github.com/midnattsol/skald-ipc/actions/workflows/ci.yml/badge.svg)](https://github.com/midnattsol/skald-ipc/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/skald-ipc.svg)](https://crates.io/crates/skald-ipc)
[![Docs.rs](https://docs.rs/skald-ipc/badge.svg)](https://docs.rs/skald-ipc)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

A fast, zero-bloat, capability-scoped local NDJSON IPC protocol for tools and AI agent harnesses (terminals, editors, daemons, dev servers).

## Why `skald/1` instead of MCP for local tools?

| Dimension | MCP | `skald/1` |
| :--- | :--- | :--- |
| **Context cost** | Multi-KB JSON Schema per tool loaded every turn | Compact `describe` manifest (~70 tokens total) |
| **Output reads** | Often re-sends full history on every poll | Incremental `cursor` deltas + UTF-8 `max_bytes` tail budget |
| **Waiting** | Agent polling loops burn LLM turns | `wait` / persistent push `Event` frames + in-flight `cancel` (0 tokens while waiting) |
| **Security** | Binary connection trust | `0700`/`0600` sockets + kernel `SO_PEERCRED` / `getpeereid` + per-resource `ReadOnly`/`ReadWrite` `GrantTable` with TTL, constant-time tokens & PID binding |
| **Transport** | Heavy JSON-RPC 2.0 handshake / per-client stdio spawns | Single NDJSON line over Unix sockets (Linux/macOS) or Named Pipes (Windows), < 1 ms |
| **Dependencies** | Large SDKs | `serde` + `serde_json` (+ `libc` on Unix) |

## Installation

```bash
cargo add skald-ipc
```

With the optional zero-dependency MCP compatibility bridge (`skald_call` meta-tool):

```bash
cargo add skald-ipc --features mcp-bridge
```

## Wire Format (`skald/1`)

Every message is a single UTF-8 JSON line terminated by `\n` (bounded to `256 KiB` by default).

### Request
```json
{"id":1,"op":"read","params":{"pane_id":2},"cursor":40,"max_bytes":4096,"token":"optional-secret"}
```

### Response
```json
{"id":1,"ok":true,"data":{"text":"new output..."},"cursor":52,"truncated":false}
```

### Push Event (streaming sessions)
```json
{"event":"output","data":{"line":"build finished"},"cursor":53,"seq":1}
```

### Service Discovery
Tools register live endpoints under `$XDG_RUNTIME_DIR/skald/<tool>-<pid>.sock` (Linux/macOS) or `\\.\pipe\skald-<tool>-<pid>` (Windows). Any harness calls `skald_ipc::discover_services()` (or uses `Hub::refresh()`) to find live local tools automatically.

## Quick Examples

### Server (Rust)
```rust
use serde_json::json;
use skald_ipc::{ErrorCode, Event, Response, Server, ServerConfig};

let server = Server::bind_streaming(
    ServerConfig::new("/tmp/skald-demo.sock"),
    |req, _peer, events| match req.op.as_str() {
        "ping" => Response::ok(json!({ "pong": true })),
        "watch" => {
            let _ = events.send(&Event::new("tick", json!({ "n": 1 })));
            Response::ok(json!({ "done": true }))
        }
        _ => Response::err(ErrorCode::NotFound, "unknown op"),
    },
)?;
```

### Client (Rust)
```rust
use serde_json::json;
use skald_ipc::{Client, Request};

let mut session = Client::new("/tmp/skald-demo.sock").connect_session()?;
let resp = session.call(&Request::new("ping", json!({})))?;
assert!(resp.ok);
```

### Multi-Service `Hub` (for Agent Harnesses)
```rust
use serde_json::json;
use skald_ipc::{Hub, Request};

let mut hub = Hub::new();
hub.refresh();

// Inject into the agent's system prompt (~70 tokens per tool)
let instructions = hub.compact_instructions();

// Route calls with pooled persistent sessions & custom authorization hook
let resp = hub.call_with_auth("edda", &Request::new("list", json!({})), |_svc, _req, _spec| {
    Ok(())
});
assert!(resp.ok);
```

### Optional MCP Bridge (`feature = "mcp-bridge"`)
Project every discovered `skald/1` service behind a single compact MCP JSON-RPC 2.0 meta-tool (`skald_call`) over stdio—ideal for sandboxed agents that only speak MCP:

```rust
use skald_ipc::{Hub, mcp_bridge::run_mcp_stdio};

let mut hub = Hub::new();
hub.refresh();
run_mcp_stdio(&mut hub, |_svc, _req, _spec| Ok(()))?;
```

### Python Client (zero dependencies)
```python
import json, socket

with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
    s.connect("/run/user/1000/skald/edda-1234.sock")
    s.sendall((json.dumps({"op": "list", "params": {}}) + "\n").encode())
    print(json.loads(s.recv(65536).decode()))
```

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
