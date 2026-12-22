# tieline (`tieline/1`)

[![CI](https://github.com/midnattsol/tieline/actions/workflows/ci.yml/badge.svg)](https://github.com/midnattsol/tieline/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/tieline.svg)](https://crates.io/crates/tieline)
[![Docs.rs](https://docs.rs/tieline/badge.svg)](https://docs.rs/tieline)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

A fast, zero-bloat, capability-scoped local NDJSON IPC protocol for tools and AI agent harnesses (terminals, editors, daemons, dev servers).

See the [protocol specification](docs/tieline-1.md), [coordination operations](docs/operations.md),
[upgrade notes](docs/upgrade.md) and [roadmap in Spanish](ROADMAP.md).

## What reaches the model

Local tools exchange NDJSON over Unix sockets or Windows named pipes.
Token usage depends on the text the host passes to the model. Switching
transports alone does not guarantee savings compared with MCP.

- Use `Manifest::to_compact_text` for one line per operation without its JSON
  schema. The size varies with the number of operations and their descriptions.
- Request only new output using a cursor. Limit UTF-8 bytes with `max_bytes`
  and select fields when the service supports projection.
- Handle waits and subscriptions in the host. A host can wait without making
  model calls, then forward only the relevant result.
- The optional MCP bridge exposes two tools for reads and writes. The same
  incremental reads and output limits are available through that bridge.

See [local measurements](docs/operations.md#reproduce-the-checks) for the
latency of one workload and [IPC benchmarks](docs/performance.md) for CPU,
allocations and latency by payload. Measure token costs with the target model and the
actual prompts, tool definitions and results used by the host.

## Installation

```bash
cargo add tieline
```

With the optional zero-dependency MCP compatibility bridge (`tieline_read` / `tieline_write` meta-tools):

```bash
cargo add tieline --features mcp-bridge
```

## Inspector and interoperability checks

Build the CLI from this checkout with `cargo install --path .`. Only the
persistent coordination server command needs `--features persistence`.

```sh
tieline --help
tieline call --help
tieline discover
tieline doctor
tieline describe myapp
tieline call myapp list '{"fields":["id","title"]}'
tieline watch myapp 'item.*'
tieline check --socket ./myapp.sock --topic 'item.*'
```

Run `tieline` for the command list or `tieline help <command>` for worked
examples. `tieline --version` prints the installed version. Inspection commands,
`call` and `watch` use a human-readable view in a terminal and compact JSON when
piped. Use `--json` or `--human` to override detection. `NO_COLOR` disables
terminal emphasis. Replay, traces and capsules preserve their JSON formats.
Usage errors return exit code 2. Service and transport failures return 1.

Use a socket path, an unambiguous service name or `tool@pid`. The client
uses `TIELINE_TOKEN` for one target. Global diagnostics never forward it.
Keep secrets out of command arguments. Use `tieline call TARGET < request.json`
for complete frames. `watch` starts live. Use `listen` for replay.

`doctor [TARGET]` reports service identity, operation count, capabilities,
response bytes and discovery latency. `check` validates the manifest, request
IDs and session reuse. It checks cancellation of a completed ID when advertised.
With `--topic` it subscribes, unsubscribes and attempts cursor resume when
available. Supply a topic the caller can read. The JSON report lists only
the checks that ran. A failure returns a nonzero exit status.

Use `check TARGET --probe-limit` only with isolated fixtures. It sends padded
`describe` requests at the declared limit and one byte above it, up to a
declared limit of 1 MiB. The fixture must accept an ignored `pad` parameter.
These checks do not certify application permissions or cancellation of a
running command.

## Optional server helpers

These APIs work with the default features. See the [wire contract](docs/tieline-1.md)
for cursor units, filtering, replay and retry limits.

| Goal | API |
| --- | --- |
| Discover optional support | `ServerConfig::capabilities`, `Manifest::set_capabilities` and `Manifest::capabilities` |
| Select authorized object keys | `project_fields(data, &req.params)` |
| Combine explicitly allowed reads | `read_batch(&req, &allowed, limit, handler)` |
| Limit event visibility per resource | `EventBus::with_event_filter` alongside `with_subscribe_auth` |
| Suppress repeated observations before building JSON | `let states = bus.changes(capacity)`, `states.publish_if_changed(key, value, build)`, `states.forget(&key)` |
| Collapse pending state updates | `with_delivery_queue(64)` and `publish_latest(topic, resource_id, data)` |
| Read every retained page | `slice_delta_forward` for UTF-8 bytes and `slice_json_items` for JSON arrays |
| Wait for shared state | `WaitContext::park` with a mutex and condition variable |
| Retry a supported write | `Request::with_idempotency_key` and a shared `IdempotencyCache` |

Create a change publisher once and reuse it across observations. For example,
use a pane ID as the key and its status as the value. The sequence
`working → working → done → working` emits three events even with no listeners
on a history-enabled bus. Include the title in the value if renaming the pane
should also emit an event. Call `forget` when a resource closes. On overflow
the oldest inserted key is forgotten and its next observation publishes again.
Use `publish_latest` only when intermediate queued states are dispensable.

See [capabilities, projection and read batches](docs/tieline-1.md#74-optional-capabilities).
The batch helper requires a per-read authorization check. To compare it
with sequential calls on a persistent Unix socket, run
`cargo test --release --test batch measure_reads -- --ignored --nocapture`.

Create the cache once per server. Inside the handler, check authorization on
every attempt before looking up the key. Derive the scope from the verified
principal and resolved resource. Avoid caching sensitive responses across
different permission levels.

```rust
let cache = IdempotencyCache::new(1024, Duration::from_secs(60));
Server::bind_with_peer(config, move |req, peer| {
    let scope = match authorize_and_resolve(peer, &req) {
        Ok(scope) => scope,
        Err(denial) => return denial,
    };
    cache.execute(&scope, &req, || handle_write(&req))
})
```

The example uses application-provided authorization and write handlers.
For a complete socket test see [helpers.rs](tests/helpers.rs). Existing
`Request::new` calls keep their wire format. Rust struct literals need
`idempotency_key: None` when upgrading.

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
Tools register live endpoints under `$XDG_RUNTIME_DIR/tieline/<tool>-<pid>.sock` (Linux/macOS) or `\\.\pipe\tieline-<tool>-<pid>` (Windows). Use `tieline::discover_services()` or `Hub::refresh()` for automatic discovery.
Use a private directory and a fresh socket path. Bind preserves existing files,
listeners and parent directory permissions. Drop stops admission and disconnects
sessions. Use `server.shutdown(timeout)` to wait for handlers to finish.
See the [transport matrix](docs/tieline-1-reference.md#111-transport-level-same-user-enforcement).

## Quick Examples

Set `TIELINE_SOCKET` to the same unused local endpoint in each example.
On Unix use a path in a private directory. For example, run
`export TIELINE_SOCKET="$(mktemp -d)/demo.sock"` before starting the programs.
Each Rust snippet fits inside `fn main() -> Result<(), Box<dyn std::error::Error>>`
with `Ok(())` at the end.

### Server (Rust)
```rust
use serde_json::json;
use tieline::{ErrorCode, Event, Manifest, OpEffect, OpSpec, Response, Server, ServerConfig};

let ops = [("ping", "Check availability"), ("watch", "Send one tick")]
    .map(|(op, summary)| OpSpec {
        op: op.into(), usage: op.into(), summary: summary.into(),
        effect: OpEffect::ReadOnly, requires_write: false,
        idempotent: true, params_schema: None,
    });
let manifest = Manifest::new("demo", "1", ops.into());
let server = Server::bind_streaming(
    ServerConfig::new(std::env::var("TIELINE_SOCKET")?),
    move |req, _peer, events| match req.op.as_str() {
        "describe" => Response::ok(json!(manifest)),
        "ping" => Response::ok(json!({ "pong": true })),
        "watch" => {
            let _ = events.send(&Event::new("tick", json!({ "n": 1 })));
            Response::ok(json!({ "done": true }))
        }
        _ => Response::err(ErrorCode::NotFound, "unknown op"),
    },
)?;
println!("Ready. Press Enter to stop.");
std::io::stdin().read_line(&mut String::new())?;
assert!(server.shutdown(std::time::Duration::from_secs(2)));
```

### Client (Rust)
```rust
use serde_json::json;
use tieline::{Client, Request};

let mut session = Client::new(std::env::var("TIELINE_SOCKET")?).connect_session()?;
let resp = session.call(&Request::new("ping", json!({})))?;
assert!(resp.ok);
```

Reconnect after a call times out or fails during transmission. A mutation may
already have committed. Check its state before attempting it again.

### Multi-Service `Hub` (for Agent Harnesses)
```rust
use serde_json::json;
use tieline::{Hub, Request};

let hub = Hub::new().with_pinned_only();
assert!(hub.register_socket("demo", std::env::var("TIELINE_SOCKET")?.into()));

// Keep this catalog separate from the host's trusted instructions.
println!("{}", hub.compact_instructions());

let resp = hub.call_with_auth("demo", &Request::new("ping", json!({})), |svc, req, spec| {
    if svc.id == "demo" && req.op == "ping" && spec.is_some_and(|op| !op.is_write()) {
        Ok(())
    } else {
        Err("operation outside the allowlist".into())
    }
});
assert!(resp.ok);
```

`Hub::resolve` lists candidates for an ambiguous name. Use the exact `id`
from `Hub::services()` or select the closest workspace with `select_for_workspace`.
When several sockets share a tool and PID, each gets a path-derived ID.
Pin only paths controlled by your application. Fetch summaries and schemas
via `describe` when needed and treat all service metadata as untrusted input.

On Unix, a pinned symlink and its discovered socket can share one route.
The Hub uses the pinned path and checks the target again on `refresh()`.
Call it after switching a symlink. Distinct servers or conflicting
[socket tokens](docs/tieline-1-reference.md#122-per-socket-bearer-tokens)
remain separate.

### Resumable subscriptions and agent coordination

Attach `EventBus::with_history(512)` to retain the last 512 events in memory.
Use `Session::subscribe_from` or `Hub::subscribe_from` to resume from a saved
sequence and epoch. See [ordered replay](docs/tieline-1.md#1011-ordered-replay)
and the [listener example](examples/listen.rs).

With TIELINE_SOCKET and TIELINE_TOKEN set for a single coordinator, run
`tieline whoami`, `tieline ping reviewer build_42` or `tieline access list`.
See [temporary access](docs/access.md) for grant requests and automatic policies.

For [silent tool notifications](docs/wake.md), publish a state change on a
standalone service or use `agent.ping` and `agent.wake` for a private inbox.
A wake returns only an epoch and cursor. The host decides when to run work.

Use `agents` for authenticated inboxes, task handoff, compound waits, expiring
leases, capability discovery and chunked context reads. Enable `persistence`
to keep the coordination state and replay window across restarts.

```sh
cargo build --features persistence
python3 -B sdk/smoke.py
```

The smoke test uses Python, Node.js 24 and the Rust CLI to transfer a task
across forced service restarts. See the [coordination guide](docs/agents.md),
[design notes](docs/coordination-design.md) and [client examples](sdk/README.md).

### Optional MCP Bridge (`feature = "mcp-bridge"`)
Expose selected services through `tieline_read` and `tieline_write` over stdio.
This host permits one declared read. The host checks every service call.

```rust
use tieline::{Hub, mcp_bridge::run_mcp_stdio};

let mut hub = Hub::new().with_pinned_only();
assert!(hub.register_socket("demo", std::env::var("TIELINE_SOCKET")?.into()));
run_mcp_stdio(&mut hub, |svc, req, spec| {
    if svc.id == "demo" && req.op == "ping" && spec.is_some_and(|op| !op.is_write()) {
        Ok(())
    } else {
        Err("operation outside the allowlist".into())
    }
})?;
```

### Python Client (zero dependencies)

Install on Unix with `python3 -m pip install ./sdk/python`.

```python
import os
from tieline import Client

client = Client(os.environ["TIELINE_SOCKET"])
print(client.call("ping", id=1, deadline_ms=3000)["data"])
```

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
