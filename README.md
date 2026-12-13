# tieline (`tieline/1`)

[![CI](https://github.com/midnattsol/tieline/actions/workflows/ci.yml/badge.svg)](https://github.com/midnattsol/tieline/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/tieline.svg)](https://crates.io/crates/tieline)
[![Docs.rs](https://docs.rs/tieline/badge.svg)](https://docs.rs/tieline)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

A fast, zero-bloat, capability-scoped local NDJSON IPC protocol for tools and AI agent harnesses (terminals, editors, daemons, dev servers).

See the full RFC-style protocol specification in [docs/tieline-1.md](docs/tieline-1.md).

## Why `tieline/1` instead of MCP for local tools?

| Dimension | MCP | `tieline/1` |
| :--- | :--- | :--- |
| **Context cost** | Multi-KB JSON Schema per tool loaded every turn | Compact `describe` manifest (~70 tokens total) |
| **Output reads** | Often re-sends full history on every poll | Incremental `cursor` deltas + UTF-8 `max_bytes` tail budget |
| **Waiting** | Agent polling loops burn LLM turns | `wait` / persistent push `Event` frames + in-flight `cancel` (0 tokens while waiting) |
| **Security** | Binary connection trust | `0700`/`0600` sockets + kernel `SO_PEERCRED` / `getpeereid` + per-resource `ReadOnly`/`ReadWrite` `GrantTable` with TTL, constant-time tokens & PID binding |
| **Transport** | Heavy JSON-RPC 2.0 handshake / per-client stdio spawns | Single NDJSON line over Unix sockets (Linux/macOS) or Named Pipes (Windows), < 1 ms |
| **Dependencies** | Large SDKs | `serde` + `serde_json` (+ `libc` on Unix) |

## Installation

```bash
cargo add tieline
```

With the optional zero-dependency MCP compatibility bridge (`tieline_read` / `tieline_write` meta-tools):

```bash
cargo add tieline --features mcp-bridge
```

## Wire Format (`tieline/1`)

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
Tools register live endpoints under `$XDG_RUNTIME_DIR/tieline/<tool>-<pid>.sock` (Linux/macOS) or `\\.\pipe\tieline-<tool>-<pid>` (Windows). Any harness calls `tieline::discover_services()` (or uses `Hub::refresh()`) to find live local tools automatically.

## Quick Examples

### Server (Rust)
```rust
use serde_json::json;
use tieline::{ErrorCode, Event, Response, Server, ServerConfig};

let server = Server::bind_streaming(
    ServerConfig::new("/tmp/tieline-demo/demo.sock"),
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
use tieline::{Client, Request};

let mut session = Client::new("/tmp/tieline-demo/demo.sock").connect_session()?;
let resp = session.call(&Request::new("ping", json!({})))?;
assert!(resp.ok);
```

### Multi-Service `Hub` (for Agent Harnesses)
```rust
use serde_json::json;
use tieline::{Hub, Request};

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
Project every discovered `tieline/1` service behind compact MCP JSON-RPC 2.0 meta-tools (`tieline_read` / `tieline_write`) over stdio—ideal for sandboxed agents that only speak MCP:

```rust
use tieline::{Hub, mcp_bridge::run_mcp_stdio};

let mut hub = Hub::new();
hub.refresh();
run_mcp_stdio(&mut hub, |_svc, _req, _spec| Ok(()))?;
```

### Python Client (zero dependencies)
```python
import json, socket

with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
    s.connect("/run/user/1000/tieline/edda-1234.sock")
    s.sendall((json.dumps({"op": "list", "params": {}}) + "\n").encode())
    print(json.loads(s.recv(65536).decode()))
```

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
