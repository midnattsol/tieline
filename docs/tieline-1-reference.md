# tieline/1 · Security, retry and interoperability

[Back to the protocol specification](tieline-1.md)

## 11. Capability Grants & Local Security Model

### 11.1 Transport-Level Same-User Enforcement

1. **Unix**:
   - When creating a new socket parent directory (or when the parent directory is owned by `geteuid()` and does not have the sticky bit `01000` set), the Server MUST set directory permissions to `0700`. Shared sticky directories such as `/tmp` MUST NOT have their permissions altered.
   - Immediately after `bind(2)`, the Server MUST set socket file permissions to `0600`. If setting permissions fails, the Server MUST unlink the socket and fail closed.
   - On every accepted connection, the Server MUST verify the peer's kernel UID via `SO_PEERCRED` (Linux) or `getpeereid` (macOS/BSD; with `LOCAL_PEERPID` on macOS). If `peer.uid != geteuid()`, the Server MUST send `error.code = "denied"` and close the connection.
2. **Windows**:
   - Named Pipes MUST be created with `PIPE_REJECT_REMOTE_CLIENTS` so remote SMB clients are rejected by the OS kernel.

### 11.2 Per-Resource Capability Grants (`GrantTable`)

Servers protecting sensitive resources (e.g., terminal panes, workspaces, git operations) SHOULD enforce per-resource grants with ordered scopes:

```text
none < read_only < read_write
```

Each `Grant` specifies:

| Field | Type | Description |
| :--- | :--- | :--- |
| `scope` | `CapabilityScope` | `"none"`, `"read_only"`, or `"read_write"`. |
| `expires_at_unix` | `Option<u64>` | Optional Unix epoch expiration in seconds. Active strictly while `now_unix < expires_at_unix`. |
| `token` | `Option<string>` | Optional bearer secret. MUST be compared in **constant time** against `Request.token`. |
| `allowed_pid` | `Option<u32>` | Optional kernel-verified peer PID. If set, the check MUST **fail closed** (`denied`) whenever `PeerCred.pid` is unavailable (`None`, e.g., on Windows or BSDs without `LOCAL_PEERPID`) or does not equal `allowed_pid`. |

Evaluation rules:
1. A Server MAY hold both single-resource grants (`set`/`revoke`) and isolated named grants keyed by a `grant_id` (`insert_grant`/`revoke_grant`) so multiple concurrent agent sessions can hold independent TTL/token/PID-bound grants on the same resource without interfering with one another.
2. When multiple grants exist for a resource, evaluation MUST check `is_active_at(now) && matches_token(req.token) && matches_pid(peer.pid)` and return the **maximum** matching `CapabilityScope` (`none` if none match).
3. On platforms where kernel peer PIDs are not available (`PeerCred.pid == None`), Servers SHOULD rely on high-entropy bearer `token` grants rather than `allowed_pid`, since any grant requiring `allowed_pid` will fail closed.
4. Setting a grant with `scope == "none"` MUST remove that grant entry.

---

## 12. Multi-Service Hub & Retry Semantics

The optional `idempotency_key` identifies one logical request across
connections. Clients MUST verify that the operation supports deduplication
before relying on it. Older servers may ignore the field. The key alone
never changes the Hub's automatic retry policy.

The reference `IdempotencyCache` accepts nonblank keys up to 256 UTF-8 bytes.
Handlers authorize every attempt and supply a trusted identity and target
scope. Reusing the key in that scope with a different operation, params,
cursor or byte budget returns `invalid_request`. In-flight duplicates and
new keys at capacity receive `busy`. Completed responses, including errors,
are reused with the current request ID. Streaming frames are not repeated.
The retention window starts at completion and ends on TTL expiry or cache
loss, including restart. Expired entries are reclaimed lazily.

### 12.1 Session Pooling & Safe Reconnect/Retry

A Hub MAY pool idle persistent `Session` connections per socket path, removing a `Session` from the pool for the duration of a call so concurrent callers to the same service never interleave frames on one socket.

When a pooled `Session` fails during a call, the Hub MUST classify the failure conservatively:

1. **Before-send failure** (writing the `Request` to a stale cached socket fails cleanly before transmission, e.g., `EPIPE` / `ECONNRESET` on an already-closed peer):
   - The Hub MUST discard the stale session, open a fresh connection, and execute the request once — even for non-idempotent `write` / `destructive` operations.
2. **After-send or ambiguous failure** (the `Request` was transmitted, or delivery is uncertain — including partial writes, write timeouts, or any post-send read/EOF/timeout error):
   - If the operation is retryable (`"describe"`, `"ping"`, effective `OpEffect == "read_only"`, or `OpSpec.idempotent == true`), the Hub MAY open a fresh connection and retry once.
   - If the operation is **not** retryable (`propose`, `write`, or `destructive` with `idempotent == false`), the Hub **MUST NOT** retry under any ambiguity; it MUST return an error `Response` (`timeout` or `internal`) so side effects are never duplicated.

### 12.2 Per-Socket Bearer Tokens

A Hub MAY bind a default bearer token to a specific `socket_path`:

1. Tokens MUST be keyed strictly by `socket_path` and MUST NEVER be sent to any other service or socket.
2. If an incoming `Request` already specifies `Request.token`, the Hub MUST preserve the caller's token rather than overwriting it.
3. Socket tokens MUST be applied to `call*`, `describe` manifest fetches, and `subscribe` requests targeting that socket.
4. Debug representations and logs MUST NOT expose stored socket tokens.

### 12.3 Concurrency & Async Runtime Integration

Because local IPC round-trips complete in sub-millisecond time, `tieline/1` clients can be purely synchronous. Applications using async runtimes (e.g., Tokio) or UI event loops SHOULD offload blocking `Hub::call*` operations to blocking worker threads and run long-lived `Session::read_event` loops on dedicated OS threads forwarding events over channels.

---

## 13. Optional MCP Compatibility Bridge (`mcp-bridge`)

To interoperate with agent harnesses that only speak Model Context Protocol (MCP), implementations MAY provide an MCP JSON-RPC 2.0 stdio bridge (protocol version `"2024-11-05"`) backed by a `Hub`.

### 13.1 Compact Meta-Tool Projection

Instead of exposing one MCP tool per underlying operation, the bridge projects all discovered `tieline/1` services behind two meta-tools:

| MCP Tool Name | `annotations.readOnlyHint` | Allowed Operations |
| :--- | :---: | :--- |
| `tieline_read` | `true` | **Fail-closed**: only `service="hub"` (`"list"` \| `"refresh"`), `"describe"`, `"ping"`, or ops explicitly present in the target service's `Manifest` with `!spec.is_write()`. Unknown ops and write/propose/destructive ops MUST be rejected with `error.code = "denied"`. |
| `tieline_write` | `false` | State-mutating / proposal ops (`propose`, `write`, `destructive`) on any non-`"hub"` service. `service="hub"` MUST be rejected with `invalid_request`. |
| `tieline_call` *(optional, disabled by default)* | *(none)* | Legacy unified tool; disabled unless explicitly enabled via configuration. |

All tools share the same compact input schema:

- Required: `service` (`string`), `op` (`string`)
- Optional: `idempotency_key` (`string`), `params` (`object`), `cursor` (`integer`), `max_bytes` (`integer`), `timeout_ms` (`integer`, clamped to `600000`)

The Hub's combined `compact_instructions()` SHOULD be embedded in both `initialize.result.instructions` and the tool descriptions returned by `tools/list`.

### 13.2 `hub` Meta-Service

Calls with `service = "hub"` via `tieline_read`:
- `op = "list"`: returns currently discovered services (`id`, `tool`, `pid`, `workspace`) and updated `instructions`.
- `op = "refresh"`: rescans discovery endpoints and returns the refreshed list and `instructions`.
- Any other op on `"hub"` MUST be denied.

### 13.3 Progress & Cancellation Bridging

1. **Progress**: When a `tools/call` request includes `params._meta.progressToken`, the bridge SHOULD forward incoming `tieline/1` `"heartbeat"` and `"progress"` `Event` frames as MCP `notifications/progress` JSON-RPC notifications.
2. **Cancellation**: When the MCP client sends `notifications/cancelled` with `params.requestId`, the bridge SHOULD mark the corresponding in-flight call cancelled and dispatch out-of-band `tieline/1` `"cancel"` calls (with short retries while the call is still active) to the target service socket.
3. **Result wrapping**: Each `tieline/1` `Response` is serialized as JSON text inside `result.content[0].text` with `result.isError = !response.ok`.

---

## 14. Default Constants & Operational Limits

| Parameter | Reference Default | Minimum / Clamp |
| :--- | :--- | :--- |
| `DEFAULT_MAX_LINE_BYTES` | `262,144` bytes (256 KiB) | `1,024` bytes |
| `DEFAULT_MAX_CONCURRENT_CLIENTS` | `16` | `1` |
| `DEFAULT_MAX_SUBSCRIBERS` | `64` | `1` |
| `DEFAULT_PUBLISH_TIMEOUT` | `1,000 ms` (1 s) | `1 ms` |
| `ServerConfig.io_timeout` | `35 s` | — |
| `Client` / `Hub` default timeout | `30 s` | — |
| `Hub` manifest fetch timeout | `min(hub.timeout, 2 s)` | — |
| `Session::MAX_CALL_TIMEOUT` | `600 s` (10 min) | — |

**Timeout invariant**: `ServerConfig.io_timeout` SHOULD always remain strictly greater than the default `Client` / `Hub` timeout (e.g., `35 s` vs `30 s`, providing a 5-second buffer) so the Server does not drop legitimate idle or slow-turn connections right at the client's timeout boundary. Operations expected to run longer than `io_timeout` SHOULD emit periodic `heartbeat` / `progress` events or configure `io_timeout` accordingly.

---

## 15. Security Considerations

1. **Local privilege boundary**: `tieline/1` assumes same-UID trust at the OS socket layer. Processes running under the same OS user account can connect unless the Server also enforces `GrantTable` bearer tokens and/or `allowed_pid` bindings.
2. **Secret handling**: Bearer tokens SHOULD be high-entropy random strings (at least 128 bits), transmitted only over `0600` local sockets or local-only Named Pipes, compared in constant time, and never logged.
3. **Symlink & shared-directory attacks**: Servers MUST NOT `chmod` shared sticky directories (like `/tmp`), and stale-socket pruners MUST use `lstat` (non-following) and verify `S_IFSOCK` + `uid == geteuid()` + `ESRCH` before unlinking.
4. **Denial of service**: Bounded line reads (`max_line_bytes`), bounded concurrency (`max_concurrent_clients`), bounded subscriber counts (`max_subscribers`), bounded publish write timeouts (`publish_timeout`), and bounded total call deadlines (`MAX_CALL_TIMEOUT`) protect servers and clients against memory exhaustion, thread exhaustion, and slow-consumer stalls.
5. **Non-idempotent writes**: Harnesses MUST set `effect` accurately (`write` / `destructive` / `propose`) and `idempotent: false` on non-idempotent operations so Hubs never duplicate side effects on post-send disconnects.

---

## 16. Minimal Conformance Checklist

A minimal compliant **`tieline/1` Server** MUST:
- [ ] Speak UTF-8 NDJSON (`\n`-delimited) with bounded line reads (`max_line_bytes`).
- [ ] Enforce `0600` permissions and same-UID peer credentials on Unix, or `PIPE_REJECT_REMOTE_CLIENTS` on Windows.
- [ ] Implement `"describe"` returning a valid `Manifest` with `"protocol": "tieline/1"`.
- [ ] Echo `Request.id` on every `Response` when present.
- [ ] Return a valid structured `ErrorInfo` (`code` + `message`) on **every** `ok == false` `Response` it emits, including malformed JSON (`invalid_request`), oversized inbound frames (`invalid_request`, best-effort before closing per Section 3.3), oversized outbound responses (`internal`), handler panics (`internal`), capacity exhaustion (`busy`), and peer/grant rejection (`denied`).
- [ ] Clean up its socket file on graceful shutdown.

A minimal compliant **`tieline/1` Client** MUST:
- [ ] Write single-line UTF-8 JSON terminated by `\n` and read bounded lines.
- [ ] Handle interleaved `Event` frames before the final `Response` on a persistent Session.
- [ ] Validate `Response.id == Request.id` whenever `Request.id` is set.
- [ ] Never blindly retry non-idempotent operations after an ambiguous post-send failure.
