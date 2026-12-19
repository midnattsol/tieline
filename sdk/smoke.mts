import { Client } from "./typescript/tieline.ts";
import assert from "node:assert/strict";
const [, , path, cursor, epoch] = process.argv;
const bob = new Client(path, "bob", "test");
const wake = await bob.wake({ epoch, cursor: Number(cursor) },
  { senders: ["alice"], kinds: ["ping"], timeout_ms: 1000 });
assert.deepEqual(wake, { epoch, cursor: Number(cursor) + 2 });
let count = 0;
for await (const frame of bob.subscribe(["agent.test.bob.*"], Number(cursor), epoch)) {
  count++;
  if ("head" in frame) {
    assert.equal(frame.epoch, epoch);
    assert.equal(frame.replayed, 2);
  } else {
    assert.equal(frame.event, "agent.test.bob.handoff");
    const result = await bob.call("handoff.get", { id: frame.data.id });
    assert.equal(result.data.status, "pending");
    const text = await bob.call("resource.read", { ref: "tieline://test/log" });
    assert.equal(text.data.text, "test failed");
    await bob.call("handoff.accept", { id: frame.data.id });
    break;
  }
}
assert.equal(count, 2);
await bob.call("agent.ack", { id: "build1" });
assert.equal((await bob.ping("alice", "review1")).status, "accepted");
assert.equal((await bob.identity()).address, "test/bob");
assert.equal((await bob.requestAccess("alice", "index", "inspect", "access", 30000)).status, "active");
assert.equal(await bob.allows("alice", "index", "inspect"), false);
