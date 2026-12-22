# `tieline/1` Protocol Specification

| Field | Value |
| :--- | :--- |
| **Protocol Identifier** | `tieline/1` |
| **Document Status** | Draft Standard (Reference Implementation: `tieline` v0.5.2) |
| **Encoding** | UTF-8 Newline-Delimited JSON (NDJSON) |
| **Transports** | Unix Domain Sockets (`AF_UNIX`, `SOCK_STREAM`), Windows Named Pipes |
| **Repository** | `https://github.com/midnattsol/tieline` |

---

## Table of Contents

1. [Introduction & Design Goals](#1-introduction--design-goals)
2. [Conventions & Terminology](#2-conventions--terminology)
3. [Transport & Framing](#3-transport--framing)
4. [Service Discovery & Addressing](#4-service-discovery--addressing)
5. [Wire Frames](#5-wire-frames)
6. [Error Model](#6-error-model)
7. [Self-Describing Manifest (`describe`)](#7-self-describing-manifest-describe)
8. [Delta Cursors & Byte Budgets](#8-delta-cursors--byte-budgets)
9. [Session Lifecycle, Streaming & Cooperative Cancellation](#9-session-lifecycle-streaming--cooperative-cancellation)
10. [Topic-Filtered Pub-Sub (`subscribe` / `unsubscribe`)](#10-topic-filtered-pub-sub-subscribe--unsubscribe)
11. [Capability Grants & Local Security Model](tieline-1-reference.md#11-capability-grants--local-security-model)
12. [Multi-Service Hub & Retry Semantics](tieline-1-reference.md#12-multi-service-hub--retry-semantics)
13. [Optional MCP Compatibility Bridge (`mcp-bridge`)](tieline-1-reference.md#13-optional-mcp-compatibility-bridge-mcp-bridge)
14. [Default Constants & Operational Limits](tieline-1-reference.md#14-default-constants--operational-limits)
15. [Security Considerations](tieline-1-reference.md#15-security-considerations)
16. [Minimal Conformance Checklist](tieline-1-reference.md#16-minimal-conformance-checklist)

---

## 1. Introduction & Design Goals

`tieline/1` is a local, language-agnostic Inter-Process Communication (IPC) protocol designed for connecting local developer tools (terminals, editors, code indexers, build daemons, task ledgers) to AI agent harnesses and CLIs.

It is explicitly optimized for the constraints of LLM-driven harnesses:

1. **Compact discovery** lets hosts summarize operations and omit schemas from model context. Prompt size varies by service and tokenizer.
2. **Incremental output reads**: First-class `cursor` deltas and UTF-8-safe `max_bytes` tail budgets to avoid re-reading stale output.
3. **Zero-polling asynchronous signaling**: In-flight push `Event` frames (`heartbeat`, `progress`), topic-filtered pub-sub (`subscribe` / `unsubscribe`), and out-of-band cooperative `cancel`.
4. **Local access control** combines Unix peer checks or local-only Windows pipes with optional per-resource grants, expiry, bearer tokens and PID binding.
5. **Implementation simplicity**: Plain UTF-8 JSON lines over standard OS local streams; implementable in any language with no external SDKs.

`tieline/1` is **strictly a local IPC protocol**. Network transport, remote authentication, and internet exposure are explicitly out of scope.

---

## 2. Conventions & Terminology

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHALL NOT**, **SHOULD**, **SHOULD NOT**, **RECOMMENDED**, **NOT RECOMMENDED**, **MAY**, and **OPTIONAL** in this document are to be interpreted as described in BCP 14 (RFC 2119 and RFC 8174) when, and only when, they appear in all capitals.

- **Server**: A local process listening on a Unix domain socket or Windows Named Pipe that exposes `tieline/1` operations.
- **Client**: A local process connecting to a Server for one-shot or persistent calls.
- **Session**: A persistent full-duplex connection between a Client and a Server carrying zero or more `Request` / `Response` exchanges and asynchronous `Event` push frames.
- **Hub**: A client-side multi-service router that discovers local Servers, caches their `Manifest`, pools persistent `Session` connections, and enforces harness-level authorization hooks.
- **Op**: A named operation verb invoked via `Request.op` (e.g., `"describe"`, `"read"`, `"review.wait"`).

---

## 3. Transport & Framing

### 3.1 Supported Transports

A `tieline/1` Server MUST listen on a local stream-oriented IPC endpoint:

- **Unix (Linux, macOS, BSD)**: `AF_UNIX`, `SOCK_STREAM`.
- **Windows**: Duplex byte-mode Named Pipe created with `PIPE_ACCESS_DUPLEX | PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS`.

### 3.2 NDJSON Line Framing

All protocol messages are encoded as **UTF-8 JSON objects** serialized on a single line terminated by a single ASCII Line Feed (`0x0A`, `\n`).

1. Senders MUST NOT embed unescaped raw `\n` (`0x0A`) or `\r` (`0x0D`) bytes inside a JSON frame.
2. Senders SHOULD write the serialized JSON payload and trailing `\n` in a single write operation and flush immediately.
3. Receivers MUST strip a single optional trailing Carriage Return (`0x0D`, `\r`) preceding `\n` for CRLF tolerance.
4. Receivers MUST ignore empty or whitespace-only lines.
5. An EOF (`0` bytes read) on a frame boundary terminates the Session cleanly.
6. EOF before LF, invalid UTF-8 and timeouts with an incomplete frame MUST NOT dispatch a request. Discard the connection unless the reader can preserve the complete prefix.

### 3.3 Bounded Frame Length

To prevent unbounded memory growth (OOM) from buggy or hostile peers:

1. Receivers MUST enforce a maximum byte length `max_line_bytes` (excluding the terminating `\n`) while reading incrementally, **before** allocating or deserializing the full line.
2. The default `max_line_bytes` is **262,144 bytes (256 KiB)**. Implementations MUST clamp configured limits to a minimum of **1,024 bytes**.
3. If an incoming `Request` exceeds `max_line_bytes`, the Server MUST NOT buffer further bytes for that frame, SHOULD emit a `Response` with `error.code = "invalid_request"`, and MUST close the Session (because the stream framing boundary is lost).
4. Senders SHOULD also validate outbound frames against `max_line_bytes` before writing any bytes to the stream:
   - If an outbound `Response` exceeds `max_line_bytes`, the Server SHOULD replace it with a `Response` carrying `ok: false`, `error.code = "internal"`, and the original request `id`, keeping the Session alive.
   - If an outbound `Event` exceeds `max_line_bytes`, the Server MUST NOT write partial bytes and SHOULD return a framing error to the caller without closing the Session.

---

## 4. Service Discovery & Addressing

### 4.1 Runtime Directory & Endpoint Naming

Tools exposing a discoverable `tieline/1` service SHOULD bind their endpoint using the standard naming scheme:

- **Unix**:
  - Runtime directory: `$XDG_RUNTIME_DIR/tieline` when `XDG_RUNTIME_DIR` is set and non-empty; otherwise `<temp_dir>/tieline-<euid>`.
  - Socket filename: `<tool>-<pid>.sock` (where `<tool>` is a non-empty tool identifier and `<pid>` is the decimal OS process ID).
  - Servers MAY additionally maintain an atomic symlink (e.g., `latest.sock` or `<tool>.sock`) updated via temporary symlink + `rename(2)`.
  - Discovery scans MUST ignore `latest.sock`, symlinks, non-sockets and entries owned by other users.
- **Windows**:
  - Canonical Named Pipe path: `\\.\pipe\tieline-<tool>-<pid>`.

### 4.2 Liveness & Stale Socket Hygiene

1. On Unix, when a filename matches `<tool>-<pid>.sock`, discovery SHOULD verify process liveness via `kill(pid, 0)` (treating `0` and `EPERM` as alive, and `ESRCH` as dead) to avoid waking idle server threads on every scan.
2. When no PID is present in the filename, discovery MAY probe liveness via `connect(2)`.
3. Bind MUST preserve existing entries. On shutdown the Server SHOULD remove its own socket and alias after checking their identities. It MUST preserve replacement entries.
4. After a crash, implementations MAY prune `<tool>-<pid>.sock` entries only under these conditions
   - The path is a Unix socket (`S_IFSOCK`, checked via `lstat` / `symlink_metadata`, never following symlinks).
   - The socket is owned by the current effective UID (`meta.uid == geteuid()`).
   - `kill(pid, 0)` fails with `ESRCH`.
   - A local connection is refused and a second check confirms the same device and inode.
5. A persistent coordinator holding its exclusive writer lock can instead verify the exact path and socket identity recorded by the last writer. It still checks type, owner, connection refusal and identity before removal.

### 4.3 Multi-Instance Disambiguation

When a Hub discovers multiple live instances of the same `<tool>`:

1. If only one instance of `<tool>` is live, its routing `id` MUST be `<tool>`.
2. With multiple instances use `<tool>@<pid>` only when it uniquely identifies a route and does not shadow a tool name. Otherwise use `<tool>#<path-derived suffix>`. All IDs MUST be unique in the current catalog and preserve bare tool names. Resolve exact IDs first. Reject ambiguous names with candidate IDs.
3. Match a workspace by path components, preferring the exact path, then the closest ancestor, then a unique descendant. Ties and unrelated paths yield no selection.

---

## 5. Wire Frames

Every JSON object on the wire is one of three frame types: `Request` (Client -> Server), `Response` (Server -> Client), or `Event` (Server -> Client).

On the Server -> Client stream, `Response` and `Event` frames are multiplexed as an untagged `StreamFrame`:

- A frame containing a boolean `"ok"` field is a **`Response`**.
- A frame containing a string `"event"` field is an **`Event`**.
- Producers MUST NOT emit frames containing both `"ok"` and `"event"` at the top level.

### 5.1 `Request` Frame (Client -> Server)

```json
{
  "id": 1,
  "op": "read",
  "params": { "pane_id": 2 },
  "cursor": 40,
  "max_bytes": 4096,
  "token": "optional-bearer-secret",
  "timeout_ms": 30000
}
```

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `id` | `u64` | No | Caller-assigned correlation ID. Used to match responses and target in-flight `cancel` requests. |
| `op` | `string` | **Yes** | Operation verb to invoke. |
| `params` | JSON value | No | Operation parameters. Defaults to `null` if omitted; callers SHOULD pass a JSON object `{}` when no parameters are needed. |
| `cursor` | `u64` | No | Incremental delta cursor returned by a previous `Response` or `Event`. |
| `max_bytes` | `usize` | No | Requested payload byte budget cap for the response. |
| `token` | `string` | No | Optional ephemeral bearer token for capability grant checks. |
| `idempotency_key` | `string` | No | Optional logical retry key for supporting handlers (§12). |
| `timeout_ms` | `u64` | No | Optional per-request timeout hint in milliseconds. |

### 5.2 `Response` Frame (Server -> Client)

Success example:

```json
{
  "id": 1,
  "ok": true,
  "data": { "text": "new output..." },
  "cursor": 52,
  "truncated": false
}
```

Error example:

```json
{
  "id": 1,
  "ok": false,
  "error": {
    "code": "denied",
    "message": "write access required for pane:2"
  }
}
```

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `id` | `u64` | No | Echoed `Request.id`. Servers MUST echo `Request.id` verbatim when present on the request. |
| `ok` | `bool` | **Yes** | `true` on success; `false` on error. |
| `data` | JSON value | No | Operation result on success. Errors may supply a machine-readable `data.reason` in addition to the required error. |
| `error` | `ErrorInfo` | No | Structured error object when `ok == false`. MUST be present when `ok == false`. |
| `cursor` | `u64` | No | Updated incremental delta cursor when applicable. |
| `truncated` | `bool` | No | `true` if older content was trimmed to fit `max_bytes`; `false` otherwise. |

### 5.3 `Event` Frame (Server -> Client)

```json
{
  "event": "output",
  "data": { "line": "build finished" },
  "cursor": 53,
  "seq": 1
}
```

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `event` | `string` | **Yes** | Topic / event name (e.g., `"output"`, `"heartbeat"`, `"progress"`, `"review.completed"`). |
| `data` | JSON value | No | Event payload. Defaults to `null` if omitted. |
| `cursor` | `u64` | No | Optional incremental cursor associated with this event. |
| `seq` | `u64` | No | Optional monotonically increasing sequence number (1-based on `EventBus`). |

#### Standard Well-Known Events

Servers executing long-running operations SHOULD emit the following standard `Event` shapes on the calling Session:

1. **`heartbeat`** (keep-alive during waits):
   ```json
   {"event":"heartbeat","data":{"phase":"review.wait","elapsed_ms":1500}}
   ```
2. **`progress`** (bounded work progress):
   ```json
   {"event":"progress","data":{"phase":"indexing","message":"parsing crates","current":12,"total":40}}
   ```

---

## 6. Error Model

When `Response.ok` is `false`, `Response.error` MUST be an object with:

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `code` | `ErrorCode` | **Yes** | Machine-readable snake_case error category. |
| `message` | `string` | **Yes** | Human-readable diagnostic detail. |

### 6.1 Standard `ErrorCode` Values

| `code` | Meaning |
| :--- | :--- |
| `denied` | Rejected by peer UID check, `GrantTable`, `subscribe_auth`, or harness authorization hook. |
| `not_found` | Requested service, operation verb, or domain resource does not exist. |
| `invalid_request` | Malformed JSON, oversized inbound frame, or invalid operation arguments. |
| `timeout` | Operation or IPC I/O deadline expired. |
| `cancelled` | In-flight operation was cooperatively aborted via `cancel` or peer disconnect. |
| `busy` | Server reached its `max_concurrent_clients` or `max_subscribers` capacity limit. |
| `internal` | Unexpected internal failure, transport error, handler panic, or oversized outbound response. |

Clients and harnesses MUST branch on `error.code` rather than parsing `error.message`.

---

## 7. Self-Describing Manifest (`describe`)

Every discoverable `tieline/1` Server MUST implement the `"describe"` operation.

- Request: `{"op":"describe","params":{}}`
- Response: `Response.ok == true`, where `data` is either a `Manifest` object directly OR `{"manifest": <Manifest>}`. Clients and Hubs MUST accept both forms.

Large catalogs MAY use forward pages of whole operations (`8). When
`truncated` is true, repeat `describe` on the same connection with `cursor`
set to the cumulative number of operations returned. Every page includes the
same header and the capability lists `projection` and `idempotency` refer
only to operations on that page. Concatenate those lists and `ops` in order.
The final continuation MUST return `truncated: false` and the final count.
Reject changes to the header, duplicate operations, empty continuations or
inconsistent cursors. Use the complete catalog for routing and policy checks.
Single-frame responses can omit both paging fields.

### 7.1 `Manifest` Schema

```json
{
  "protocol": "tieline/1",
  "tool": "edda",
  "version": "0.2.1",
  "workspace": "/home/user/repo",
  "metadata": {},
  "ops": [
    {
      "op": "list",
      "usage": "list",
      "summary": "List tabs and panes",
      "requires_write": false,
      "effect": "read_only",
      "idempotent": true
    }
  ]
}
```

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `protocol` | `string` | **Yes** | MUST be `"tieline/1"`. |
| `tool` | `string` | **Yes** | Tool name (e.g., `"edda"`, `"cynamon"`). |
| `version` | `string` | **Yes** | Tool semantic version string. |
| `workspace` | `string` | No | Active workspace or project root path for multi-window disambiguation. |
| `metadata` | JSON value | No | Arbitrary tool-specific metadata (omitted when `null`). |
| `ops` | `OpSpec[]` | **Yes** | List of operations exposed by the service. |

### 7.2 `OpSpec` & `OpEffect` Classification

| Field | Type | Required | Default | Description |
| :--- | :--- | :---: | :---: | :--- |
| `op` | `string` | **Yes** | — | Operation verb name. |
| `usage` | `string` | **Yes** | — | Concise CLI-like usage signature. |
| `summary` | `string` | **Yes** | — | One-line description of the operation. |
| `requires_write` | `bool` | **Yes** | — | Backwards-compatible write flag (`false` only for `read_only`). |
| `effect` | `OpEffect` | No | `"read_only"` | Side-effect classification (`"read_only"`, `"propose"`, `"write"`, `"destructive"`). |
| `idempotent` | `bool` | No | `false` | Whether retrying after an ambiguous post-send failure is safe. |
| `params_schema` | JSON value | No | `null` | Optional JSON Schema for external bridges; omitted in compact text. |

#### Side-Effect & Backwards-Compatibility Rules

| `effect` | Meaning | `is_write` | Retryable after send |
| :--- | :--- | :---: | :---: |
| `read_only` | Pure query or wait with no persistent mutation | `false` (unless `requires_write == true`) | Yes |
| `propose` | Creates a non-mutating proposal awaiting explicit approval | `true` | Only if `idempotent == true` |
| `write` | Mutates state (edits, triggers, status transitions) | `true` | Only if `idempotent == true` |
| `destructive` | Irreversible or high-impact mutation | `true` | Only if `idempotent == true` |

For compatibility with `0.1.x` manifests that omit `effect`, if `requires_write == true` and `effect == "read_only"`, consumers MUST treat the effective `OpEffect` as `"write"`.

### 7.3 Compact Text Rendering (LLM Prompt Format)

To minimize LLM context consumption, `Manifest` renders to a deterministic compact text format:

```text
edda 0.2.1 (tieline/1) [/home/user/repo]
- [ro] list: List tabs and panes
- [propose] proposal.create <title>: Create a change proposal
- [rw] send <pane> <text>: Write text to a shared pane
```

Rules:
1. Header line: `<tool> <version> (<protocol>) [<workspace>]\n` (omitting ` [<workspace>]` if `workspace` is absent).
2. One line per `OpSpec`: `- [<mode>] <usage>: <summary>\n` where `<mode>` is:
   - `ro` when `!spec.is_write()`,
   - `propose` when `spec.effective_effect() == propose`,
   - `rw` otherwise (`write` or `destructive`).
3. `params_schema` MUST NOT be included in compact text.

### 7.4 Optional capabilities

Services can advertise support in `manifest.metadata.capabilities`. Clients
can continue using a plain manifest and the same connection setup. An absent
declaration leaves support unknown. Ignore unknown capability names.

```json
{"subscriptions":true,"replay":true,"cancellation":true,"max_frame_bytes":262144,"idempotency":["create"],"projection":["list"]}
```

`replay` requires `subscriptions`. `cancellation` indicates transport support
for cancel frames. Handlers still need to cooperate. The frame limit excludes
the line terminator. The last two lists name supported operations. Retry
keys never change [Hub retry rules](tieline-1-reference.md#12-multi-service-hub--retry-semantics).
Neither discovery nor capability declarations grant access.

### 7.5 Field selection

An operation advertising projection accepts `params.fields`, a list of
1–64 nonblank names. Return only matching top-level keys of the authorized
object or each object in an array. Missing keys are omitted. Names are literal,
including dots. Preserve array order and response envelope fields. Omission
of `fields` preserves the usual result. Perform permission checks and redaction
before selection. Callers must never rely on selection to hide sensitive data.

### 7.6 Optional read batches

A service can explicitly register a read-only `batch` operation.

```json
{"op":"batch","params":{"requests":[{"op":"status"},{"op":"list","params":{"fields":["id"]},"max_bytes":2048}]}}
```

The reference helper accepts 1–16 allowed reads and validates the whole
list before executing the first one. Each item takes `op` and optional
`params`, `cursor` and `max_bytes`. Authentication comes from the outer
request. Authorize **every** item for the same peer and resource scope.
A bridge with per-operation policy must also check every item or deny batch.
Exclude streaming operations, waits and commands with side effects.

The outer `data` array contains a response for each item in order, including
individual failures. There are no nested IDs, parallelism or atomicity
guarantees. An invalid list or oversized aggregate returns an outer
`invalid_request`. Leave space for the response envelope when setting the
server byte limit. Servers without an explicit handler keep their existing
behavior.

---

## 8. Delta Cursors & Byte Budgets

Operations returning growing logs, terminal scrollback, task histories, or large lists SHOULD support `Request.cursor` and `Request.max_bytes`:

1. **Cursor semantics**: A `cursor` is an opaque, monotonically non-decreasing `u64` position (e.g., absolute line index or event offset) within a resource's lifetime.
   - When `Request.cursor` is provided, the Server MUST return only items strictly after that cursor position and set `Response.cursor` to the new end position.
   - For default tail reads, if `Request.cursor` is already at or beyond the current end position, the Server MUST return an empty payload with `truncated: false` and the current `cursor`.
   - **Evicted / expired cursors**: If `Request.cursor` falls behind the Server's retained window (`cursor < base_cursor`, e.g., ring-buffer eviction), the Server SHOULD clamp to `base_cursor` and return the available retained tail (or MAY return `error.code = "invalid_request"` if the operation requires lossless continuity).
   - **Stream reset**: If a resource restarts and resets its cursor epoch such that `Response.cursor < client_cursor`, clients SHOULD treat the response as a stream reset and adopt the new `Response.cursor`.
2. **Byte budget (`max_bytes`) for default tail reads**: When `Request.max_bytes` is non-zero and a text/line delta exceeds `max_bytes` UTF-8 bytes:
   - The Server MUST keep the **most recent tail** bytes that fit within `max_bytes` (so agents see the latest state/errors rather than stale headers).
   - Slicing MUST occur on a valid **UTF-8 character boundary** (never splitting multi-byte characters).
   - The Server MUST set `Response.truncated = true` and still advance `Response.cursor` to the latest position.
3. **Byte budget (`max_bytes`) for structured JSON payloads**: When `Response.data` is a structured JSON object or array (e.g., search hits, task records, review findings), the Server MUST preserve valid JSON structure — it MUST drop whole items/elements or truncate specific operation-defined text fields to stay within `max_bytes` and set `Response.truncated = true`, rather than slicing serialized JSON bytes mid-token. If an operation cannot truncate its payload and the serialized `Response` exceeds `max_line_bytes`, the Server falls back to Section 3.3 (`error.code = "internal"`).
4. **Envelope headroom**: Servers SHOULD cap effective `max_bytes` below `max_line_bytes` (leaving room for JSON framing and escaping overhead) so truncated responses never trigger `FrameTooLarge`.

An operation MAY explicitly offer forward paging, for example through
`params.mode = "forward"`. The cursor advances only over returned bytes or
items. Here `truncated` indicates that another page remains. Report lost
prefixes explicitly (for example `data.gap = true`). The reference helpers
`slice_delta_forward` and `slice_json_items` reject future cursors and budgets
too small for one complete character or item. A zero budget is unlimited.
Keep byte, line and item cursors separate. Preserve the same snapshot or
append-only order across pages.

### 8.1 Standard `WaitCondition` Encoding

Blocking `wait` operations MAY accept a tagged `WaitCondition` parameter:

- `{"kind": "idle"}` — resolves when the target stops active work and becomes idle.
- `{"kind": "needs_input"}` — resolves when the target awaits interactive confirmation or input.
- `{"kind": "match", "pattern": "<text>"}` — resolves when new output contains the value of the `pattern` field as a case-insensitive literal substring (the field is named `pattern` for ergonomics; globbing and regular expressions are not implied unless an operation explicitly documents otherwise).

---

## 9. Session Lifecycle, Streaming & Cooperative Cancellation

### 9.1 Request-Response Ordering, Single In-Flight Op & Interleaved Events

1. Within a single `Session`, requests are processed strictly sequentially in FIFO order, with **at most one `Request` active (in-flight) per `Session` at a time**.
2. Consequently, a long-running or blocking operation (e.g., `wait`, `review.wait`) blocks any subsequent requests pipelined on that same `Session` until it finishes. Clients needing concurrent operations or out-of-band `cancel` MUST open a separate `Session` / connection.
3. While executing the active request, a Server MAY emit zero or more `Event` frames on the same Session prior to sending the final `Response`.
4. A Client waiting for a `Response` MUST accept and dispatch (or skip) interleaved `Event` frames until the `Response` arrives.
5. If the Client supplied a `Request.id`, it MUST verify that `Response.id == Request.id`; a mismatch MUST be treated as a protocol error (`InvalidData`) and the Session MUST be discarded.
6. Clients MUST enforce a bounded total call deadline (clamped to at most **600 seconds** in the reference implementation) even when heartbeats or events arrive continuously.
7. Check the remaining deadline before sending, between fragments and after decoding. Zero budget sends nothing. After an ambiguous failure discard the session and check application state before retrying a mutation. Rejecting an oversized request locally leaves the stream aligned.

### 9.2 Out-of-Band Cooperative `cancel`

Because a persistent Session is blocked while executing a long-running operation (Section 9.1), cancellation is sent over a **separate connection** to the same Server:

- Request:
  ```json
  {"op": "cancel", "params": {"target_id": 77}}
  ```
- Response (when matched):
  ```json
  {"ok": true, "data": {"cancelled": true, "target_id": 77}}
  ```
- Response (when not matched — already completed, unknown, missing `target_id`, or owned by another `peer.pid`):
  ```json
  {"ok": true, "data": {"cancelled": false, "target_id": 77}}
  ```

Rules:
1. Servers track in-flight requests keyed by `(peer.pid, Request.id)` (when `Request.id` is present).
2. A `cancel` request MUST only cancel in-flight operations whose registered `peer.pid` matches the cancelling peer's kernel-verified `peer.pid`, preventing cross-process cancellation spoofing on platforms providing kernel PIDs.
3. If `target_id` has already completed, never existed, is omitted/invalid, or belongs to a different `peer.pid`, the Server MUST still return `ok: true` with `data.cancelled = false` (rather than `not_found` or `denied`). This keeps `cancel` idempotent across completion races, aligns with bridge retry loops (Section 13.3), and avoids leaking information about other processes' active request IDs.
4. On platforms without a peer PID, same-user clients share the `(null, target_id)` cancellation scope. Windows uses the named pipe client PID.
5. Cancellation is **cooperative**: the Server signals the in-flight `CancelToken`, and the operation handler SHOULD check cancellation promptly, clean up child processes or domain state, and return `Response` with `error.code = "cancelled"`.
6. Servers SHOULD surface abrupt disconnects as cancellation. Linux supports reading a response after `SHUT_WR`. Portable clients should keep both directions open through the response. See the [transport matrix](tieline-1-reference.md#111-transport-level-same-user-enforcement).
7. At capacity the Rust server reserves one additional connection for a single cancel frame of at most 4096 bytes within 100 ms. Further overflow may receive `busy`.
8. Server drop stops admission, signals active calls and disconnects open sessions. `Server::shutdown(timeout)` also waits for connection workers and returns false if their cleanup exceeds the wait. Application handlers must cooperate.

### 9.3 Handler Fault Isolation

Servers SHOULD isolate panics/exceptions thrown by individual operation handlers so that:
1. Active concurrency slots and `EventBus` subscriptions are always released via RAII cleanup.
2. The Client receives a structured `Response` with `error.code = "internal"` rather than an abrupt socket drop whenever the stream is still writable.

---

## 10. Topic-Filtered Pub-Sub (`subscribe` / `unsubscribe`)

Servers attaching an `EventBus` support built-in `"subscribe"` and `"unsubscribe"` operations on persistent Sessions.

### 10.1 `subscribe`

- Request:
  ```json
  {"id": 1, "op": "subscribe", "params": {"topics": ["review.*", "proposal.created"]}, "token": "optional-secret"}
  ```
- Success Response:
  ```json
  {"id": 1, "ok": true, "data": {"subscription_id": 1, "topics": ["proposal.created", "review.*"]}}
  ```
- Error Responses:
  - `denied`: rejected by server-configured `subscribe_auth(&Request, PeerCred)`.
  - `busy`: active subscriber capacity (`DEFAULT_MAX_SUBSCRIBERS = 64`) reached even after pruning closed subscribers.

#### 10.1.1 Ordered replay

Servers using `EventBus::with_history(n)` with positive capacity keep the last
`n` published events in memory, including events published without subscribers.
The bus assigns every event its own increasing `seq`, overriding any provided
sequence. Publisher-defined resource cursors remain intact.

```json
{"op":"subscribe","params":{"topics":["review.*"],"epoch":"example"},"cursor":40}
{"ok":true,"data":{"subscription_id":2,"topics":["review.*"],"epoch":"example","head":42,"replayed":1}}
{"event":"review.ready","data":{},"seq":41}
```

Use a fresh dedicated connection. The request cursor is the last processed
bus sequence. Omit it for live delivery only. Zero requests the entire stream
if still retained. Supply the returned epoch on reconnect so that a new bus
with overlapping sequence numbers can detect a reset. Without an epoch a
cursor is interpreted in the current bus lifetime.

After authorization, registration and snapshot selection occur atomically.
The acknowledgement precedes exactly `replayed` matching frames with sequences
in `(cursor, head]`, followed by matching live frames above `head`. Sequence
gaps from filtering are normal. Save the epoch and sequence after processing
each frame. Advance to `head` only after consuming the entire snapshot.
On interruption reconnect with the last processed checkpoint. Use idempotent
consumers since a crash before saving can repeat delivery.

An expired or future cursor, mismatched epoch, replay on an already subscribed
connection, or replay on a bus without history returns `invalid_request`.
The first three cases include `data.reason` of `cursor_expired`, `cursor_future`
or `stream_reset` respectively. Use `Response::error_reason` or, for Rust
subscription helpers, `TransportError::error_reason`. Older peers can omit it.
Reconcile with application state before starting over. Older servers may ignore
a cursor. Clients requiring replay must verify the acknowledgement fields.
The Rust helpers `Session::subscribe_from` and `Hub::subscribe_from` check them.
Keep frames within the negotiated line limit. The replay write budget defaults
to the bus publish timeout. Both Unix sockets and Windows pipes enforce write timeouts.

#### 10.1.2 Coordination profile

The optional [agent coordination service](agents.md) uses this subscription
contract. With durable storage it restores the bus epoch, sequence and retained
events from the same checkpoint as application state. Clients can obtain a
consistent starting sequence using `agent.snapshot`. The [design notes](coordination-design.md)
describe recovery, access scope and timeouts.

#### 10.1.3 Optional delivery policies

`EventBus::with_event_filter` receives the peer, subscribe request and event.
A false result skips that event. The replay count includes only visible
events. The server rechecks permissions before queued and replay writes.
If access changes during replay and the advertised count can no longer be
fulfilled, the server disconnects. Resume from the last processed sequence.
Global sequence gaps and the head can reveal activity on other resources.
Use separate buses when that metadata is sensitive. Direct in-process
subscriptions without a peer and request cannot receive filtered events.

With `with_delivery_queue(n)` enabled, `publish_latest(topic, key, data)`
replaces pending state for the same topic and key in each session. Include
the resource scope in the key. Replacement goes to the back of the queue.
History retains every publication up to its configured limit. Synchronous
delivery sends every event. Use ordinary `publish` for questions, approvals
and other transitions that must remain distinct.

### 10.2 `unsubscribe`

- Request (single subscription):
  ```json
  {"id": 2, "op": "unsubscribe", "params": {"subscription_id": 1}}
  ```
- Request (all subscriptions on the calling Session):
  ```json
  {"id": 2, "op": "unsubscribe", "params": {}}
  ```
- Response:
  ```json
  {"id": 2, "ok": true, "data": {"removed": 1}}
  ```

### 10.3 Topic Matching & Delivery Rules

1. **Normalization**: Each topic string is trimmed of leading/trailing whitespace, empty strings are dropped, an empty list defaults to `["*"]`, and the result is sorted and deduplicated.
2. **Matching semantics**:
   - `"*"` matches every topic.
   - `"<prefix>.*"` matches when `topic == "<prefix>"` OR `topic` starts with `"<prefix>."`. (Thus `"review.*"` matches `"review"`, `"review.completed"`, and `"review.triaged.batch"`, but MUST NOT match `"reviewer.started"`.)
   - Any other pattern matches exact string equality (`pattern == topic`).
3. **Session isolation**: `unsubscribe` with `subscription_id` MUST only remove subscriptions owned by the calling Session; a client MUST NOT be able to unsubscribe another Session's subscription ID.
4. **Per-session deduplication**: If a Session holds multiple subscriptions matching the same published event, the Server MUST deliver that `Event` **at most once** to that Session.
5. **Monotonic sequence numbers**: When publishing an `Event` with `seq == null`, the bus MUST assign a strictly increasing `u64` sequence number starting at `1`.
6. While a Session holds at least one active subscription and the Server is running, idle read timeouts before the first byte of a frame MUST NOT terminate the Session.
   - Because each subscribed Session keeps its connection open, it continues to occupy **1 slot** of `max_concurrent_clients` (default `16`) until the client disconnects, unsubscribes all topics, or fails a publish write.
   - A single Session MAY hold multiple subscriptions (which is why `DEFAULT_MAX_SUBSCRIBERS = 64` exceeds `DEFAULT_MAX_CONCURRENT_CLIENTS = 16`). Servers expecting many simultaneous long-lived subscriber connections alongside request/response traffic SHOULD increase `max_concurrent_clients` accordingly.
7. **Slow-consumer isolation**: Fan-out writes SHOULD use a bounded per-subscriber write timeout (`DEFAULT_PUBLISH_TIMEOUT = 1s`). Subscribers whose writes fail or time out MUST be marked closed and pruned so they do not stall healthy subscribers.
8. **Disconnect cleanup**: When a subscribed Session disconnects, all of its subscriptions MUST be removed automatically.
9. A present `subscription_id` must be a nonnegative integer. Only omission removes all subscriptions. Once removal is acknowledged, queued delivery for the removed subscription must stop.

---

[Continue with sections 11–16](tieline-1-reference.md)
