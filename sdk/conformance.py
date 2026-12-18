"""Run common API vectors and cross-process reconnect checks on a disposable service."""
import json
import os
from pathlib import Path
import subprocess as sp
import tempfile
import time
from smoke import BIN, ROOT, serve, Client
from python.tieline import ProtocolError


def vectors(path, bob):
    for vector in json.loads((ROOT / "conformance/agents.json").read_text()):
        try:
            data = bob.call(vector["op"], vector["params"])["data"]
            assert "error" not in vector and vector["expect"].items() <= data.items()
        except ProtocolError as error:
            assert error.code == vector["error"]
        request = dict(op=vector["op"], params=dict(vector["params"], session_id="test"))
        p = sp.run([BIN, "call", path], input=json.dumps(request).encode(), capture_output=True,
                   env={**os.environ, "TIELINE_TOKEN":"bob"}, timeout=5)
        reply = json.loads(p.stdout)
        if "error" in vector:
            assert reply["error"]["code"] == vector["error"]
        else:
            assert vector["expect"].items() <= reply["data"].items()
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
                    vectors(path, bob)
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
    with tempfile.TemporaryDirectory() as work:
        run(Path(work))
    print("Rust, Python, TypeScript: vectors and restart ok")
