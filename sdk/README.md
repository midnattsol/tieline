# Tieline clients

Start the [local coordination service](../docs/agents.md#start-the-cli).
The examples use the worker token, project session and socket path in that
guide. Supply `TIELINE_TOKEN` and `TIELINE_SOCKET` through the environment.
Python and TypeScript clients open a fresh connection per call. Subscriptions
use a separate persistent connection. No runtime packages are required.

## Python 3.10+ on Unix

Install from the checkout with `python3 -m pip install ./sdk/python`.

```python
import os
from tieline import Client

client = Client(os.environ["TIELINE_SOCKET"], os.environ["TIELINE_TOKEN"], "project")
with client.lease("src/parser.rs", ttl_ms=30000) as fence:
    current = client.call("lease.get", {"resource": "src/parser.rs"})
    assert current["data"]["fence"] == fence

snapshot = client.call("agent.snapshot")["data"]
for frame in client.subscribe(["agent.project.worker.*", "coordination.project.*"],
                              snapshot["cursor"], snapshot["epoch"]):
    print(frame)
```

The lease context renews every third of the TTL and releases on exit.
If renewal fails it reports the error on exit. A protected write must still
verify ownership and the fence. Leases are independent by default. To link
an acquisition to a manual task use `client.lease(..., task="parser")`.
Keep that task open until the context exits. Completion or handoff of the
linked task can release the lease early.

## TypeScript on Node.js

From the checkout run `npm --prefix sdk/typescript ci` and
`npm --prefix sdk/typescript run build`. Import the built module in an ES module.

```ts
import { Client } from "./sdk/typescript/dist/tieline.js";

const client = new Client(process.env.TIELINE_SOCKET!, process.env.TIELINE_TOKEN, "project");
const result = await client.call("agent.find", { capabilities: ["rust"] });
console.log(result.data.agents);
const snapshot = await client.call<{ cursor: number; epoch: string }>("agent.snapshot");
const { cursor, epoch } = snapshot.data;
for await (const frame of client.subscribe(["agent.project.worker.*"], cursor, epoch)) {
  console.log(frame);
}
```

Both subscription iterators yield the replay acknowledgement first. Save
its epoch, then checkpoint each event sequence once processed. An interrupted
stream raises an error. Reopen using the saved cursor and epoch. Check
`ProtocolError.code` for rejected requests. When `reason` is `stream_reset`,
`cursor_expired` or `cursor_future`, reconcile pending work from a new snapshot.

For a `busy` message send, `ProtocolError.reason` distinguishes `sender_quota`
from `session_capacity` on servers running 0.5.1 or later. Compare
`data.capacity.sender_messages` with `data.capacity.sender_limit` in the
`metrics` reply. Acknowledged messages count until pruned.

Both clients accept `id`, `cursor`, `timeout_ms`, `deadline_ms` and `max_bytes`
as Python keywords or a third options object in TypeScript. A supplied
`id` must match the reply. JavaScript integers must be safe. `timeout_ms`
is the server's wait hint. `deadline_ms` is the client's total budget,
defaulting to the hint plus 2000 ms and capped at 600000 ms. Heartbeats,
blank lines and fragmented reads share the same deadline. A subscription
listens without an idle deadline after its acknowledgement. Check the
effect of a timed-out write before retrying it.

## Catalogs and small frames

Use `client.describe()` in Python or `await client.describe()` in TypeScript
to get the manifest directly, including every operation and its capabilities.
Both methods keep a single connection and deadline, with a total limit of
64 pages and 256 KiB. Use `max_bytes` to request smaller pages. A raw
`call("describe")` returns one wire response, which can have `truncated` set.
For ID lists, send the last ID as `after` when `data.more` is true or the
page contains 100 IDs. See [snapshot paging](../docs/agents.md#durable-recovery).

## Rust

Use the crate's `Client`, `Request` and `Session` with the same wire operations.
`Client::describe(&request)` and `Session::describe(&request)` collect an
entire `describe` response. Decode its data with `Manifest::from_description`.
`Client::call` and `Session::call` return one page at a time.

```rust
use serde_json::json;
use tieline::{Client, Request};

fn snapshot(socket: &str, token: &str) -> Result<tieline::Response, tieline::TransportError> {
    Client::new(socket).call(
        &Request::new("agent.snapshot", json!({"session_id":"project"})).with_token(token)
    )
}
```

See [the subscription listener](../examples/listen.rs) and
[coordination tests](../tests/coordination.rs) for more examples.

## Interoperability test

Run `cargo build --features persistence` then `python3 -B sdk/smoke.py` from
the repository root with Node.js 24 available. The test creates a temporary
service, forcibly stops it twice and checks restored messages, task ownership,
handoff deduplication and replay across all three clients.
