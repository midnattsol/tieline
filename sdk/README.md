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
verify ownership and the fence. Do not mix automatic release with task
completion or handoff that releases the same file while the context is active.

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
`ProtocolError.code` for rejected requests. Both clients support
`cursor`, `timeout_ms` and `max_bytes` as call options, passed by keyword
in Python or in a third options object in TypeScript. JavaScript sequence
numbers must fit the safe integer range.

## Rust

Use the crate's `Client`, `Request` and `Session` with the same wire operations.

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
