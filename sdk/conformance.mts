import { Client, ProtocolError } from "./typescript/tieline.ts";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const vectors = JSON.parse(readFileSync(new URL("../conformance/agents.json", import.meta.url), "utf8"));
const client = new Client(process.argv[2], "bob", "test");
for (const vector of vectors) {
  try {
    const { data } = await client.call(vector.op, vector.params);
    assert.ok(!vector.error);
    for (const [k,v] of Object.entries(vector.expect)) assert.deepEqual(data[k], v);
  } catch (error) {
    if (!(error instanceof ProtocolError)) throw error;
    assert.equal(error.code, vector.error);
  }
}
