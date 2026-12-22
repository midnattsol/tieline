import assert from "node:assert/strict";
import { Client } from "./typescript/tieline.ts";

const client = new Client(process.argv[2]);
await assert.rejects(client.describe({id: 51}), /catalog cursor/);
await assert.rejects(client.describe({id: 52}), /duplicate operation/);
await assert.rejects(client.describe({id: 53, deadline_ms: 280}), {code: "ETIMEDOUT"});
await assert.rejects(client.describe({id: 54}), /catalog changed/);
await assert.rejects(client.describe({id: 55}), /id mismatch/);
assert.equal((await client.call("blank", {}, {id: 27})).data, "🐈");
await assert.rejects(client.call("mismatch", {}, {id: 27}), /id mismatch/);
await assert.rejects(client.call("partial"), /incomplete/);
await assert.rejects(client.call("invalid"), /encoded data/);
await assert.rejects(client.call("large"), /frame exceeds/);
await assert.rejects(client.call("number"), SyntaxError);
await assert.rejects(client.subscribe(["malformed"]).next(), /acknowledgement/);
await assert.rejects(client.call("trickle", {}, {deadline_ms: 150}), {code: "ETIMEDOUT"});
await assert.rejects(client.call("late", {}, {timeout_ms: 100}), {code: "ETIMEDOUT"});
for (const topic of ["live", "old"]) {
  const frames = client.subscribe([topic], 0, "e", undefined, 250);
  try {
    assert.equal((await frames.next()).value.head, 1);
    if (topic === "live") assert.equal((await frames.next()).value.seq, 2);
    else await assert.rejects(frames.next(), /sequence/);
  } finally {
    await frames.return(undefined);
  }
}
