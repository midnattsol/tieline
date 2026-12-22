import { Client, ProtocolError } from "./typescript/tieline.ts";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const vectors = JSON.parse(readFileSync(new URL("../conformance/agents.json", import.meta.url), "utf8"));
const client = new Client(process.argv[2], "bob", "test");
const expected = (await client.call("describe")).data.manifest;
assert.equal((await client.call("describe", {}, { max_bytes: 1024 })).truncated, true);
assert.deepEqual(await client.describe({ max_bytes: 1024, id: 31 }), expected);
for (const vector of vectors) {
  try {
    const response = await client.call(vector.op, vector.params, vector.options);
    const { data } = response;
    for (const [k,v] of Object.entries(vector.response ?? {})) assert.deepEqual(response[k], v);
    assert.ok(!vector.error);
    for (const [k,v] of Object.entries(vector.expect)) assert.deepEqual(data[k], v);
  } catch (error) {
    if (!(error instanceof ProtocolError)) throw error;
    assert.equal(error.code, vector.error);
    assert.equal(error.reason, vector.reason);
  }
}
