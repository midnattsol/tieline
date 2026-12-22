"""Run common API vectors and cross-process reconnect checks on a disposable service."""
import json
import os
from pathlib import Path
import subprocess as sp
import tempfile
import time
from smoke import BIN, ROOT, serve, Client
from python.tieline import ProtocolError
from check_frames import check_frames


def vectors(path, bob):
    expected = bob.call("describe")["data"]["manifest"]
    assert bob.call("describe", max_bytes=1024)["truncated"] is True
    assert bob.describe(max_bytes=1024, id=31) == expected
    for vector in json.loads((ROOT / "conformance/agents.json").read_text()):
        try:
            response = bob.call(vector["op"], vector["params"], **vector.get("options", {}))
            data = response["data"]
            assert vector.get("response", {}).items() <= response.items()
            assert "error" not in vector and vector["expect"].items() <= data.items()
        except ProtocolError as error:
            assert error.code == vector["error"]
            assert error.reason == vector.get("reason")
        request = dict(op=vector["op"], params=dict(vector["params"], session_id="test"), **vector.get("options", {}))
        p = sp.run([BIN, "call", path], input=json.dumps(request).encode(), capture_output=True,
                   env={**os.environ, "TIELINE_TOKEN":"bob"}, timeout=5)
        reply = json.loads(p.stdout)
        if "error" in vector:
            assert reply["error"]["code"] == vector["error"]
            assert reply.get("data", {}).get("reason") == vector.get("reason")
        else:
            assert vector["expect"].items() <= reply["data"].items()
            assert vector.get("response", {}).items() <= reply.items()
    sp.run(["node", ROOT/"sdk/conformance.mts", path], check=True, timeout=10)


def run(root):
    path, state = root/"a.sock", root/"db"
    bob = Client(path, "bob", "test")
    alice = Client(path, "alice", "test")
    env = {**os.environ, "TIELINE_TOKEN":"bob"}
    topic = "agent.test.bob.*"
    code = f'''import {{Client}} from "./sdk/typescript/tieline.ts";
    for await (const item of new Client(process.argv[1],"bob").follow(["{topic}"])) {{
        console.log(JSON.stringify(item));
    }}'''
    procs = []
    try:
        for i in range(2):
            with serve(path, state):
                if not i:
                    frames = bob.follow([topic])
                    for cmd in ([BIN,"listen",path,topic], ["node","--input-type=module","-e",code,path]):
                        procs.append(sp.Popen(cmd, cwd=ROOT, env=env, stdout=sp.PIPE))
                alice.call("agent.done", {"id":f"m{i}","to":"bob","text":"ok"})
                assert next(frames)["frame"]["seq"] == i+1
                for p in procs:
                    assert json.loads(p.stdout.readline())["frame"]["seq"] == i+1
            time.sleep(0.1)
    finally:
        for p in procs:
            p.terminate()
            p.wait(timeout=3)


if __name__ == "__main__":
    check_frames()
    with tempfile.TemporaryDirectory() as work:
        path = Path(work)/"vectors.sock"
        with serve(path, Path(work)/"state"):
            Client(path, "alice", "test").call("resource.put", {"id":"text", "readers":["bob"], "text":"a🐈b"})
            vectors(path, Client(path, "bob", "test"))
        run(Path(work))
    print("Rust, Python, TypeScript: vectors and restart ok")
