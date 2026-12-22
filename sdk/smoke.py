"""Cross-language crash/restart test. Run after cargo build --features persistence."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
from contextlib import contextmanager
from python.tieline import Client

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/debug/tieline"


@contextmanager
def serve(path, state, *, credentials=None, binary=None):
    if credentials is None:
        credentials = [dict(session_id="test", agent=agent, token=agent)
                       for agent in ("alice", "bob")]
    daemon = subprocess.Popen([binary or BIN, "serve", path, state],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    try:
        daemon.stdin.write(json.dumps(credentials).encode())
        daemon.stdin.close()
        assert daemon.stdout.readline() == b"ready\n"
        yield daemon
    finally:
        daemon.kill()
        daemon.wait()
        daemon.stdout.close()


def run():
    with tempfile.TemporaryDirectory() as work:
        path = Path(work) / "agents.sock"
        state = Path(work) / "state"
        alice = Client(path, "alice", "test")
        bob = Client(path, "bob", "test")
        proposal = dict(id="h", task="parser", revision=1, to="bob",
                        objective="Fix parser", pending=["tests"],
                        refs=["tieline://test/log"])
        with serve(path, state):
            with alice.lease("parser.rs", 3000) as fence:
                assert bob.call("lease.get", {"resource": "parser.rs"})["data"]["fence"] == fence
            alice.call("task.update", dict(id="parser", files=["parser.rs"], progress="started",
                                           pending_tests=["unit"], revision=0))
            alice.call("resource.put", dict(id="log", readers=["bob"], text="test failed"))
            alice.call("agent.question", dict(id="q", to="bob", text="Ready?"))
            assert alice.identity()["address"] == "test/alice"
            rule = alice.call("grant.policy", dict(id="rule", subject="bob", resource="index",
                                             action="inspect", ttl_ms=60000))
            snapshot = bob.call("agent.snapshot")["data"]
            alice.call("handoff", proposal)
            assert alice.ping("bob", "build1")["status"] == "accepted"
            before_reply = alice.call("agent.snapshot")["data"]
        with serve(path, state):
            assert alice.call("agent.question", dict(id="q", to="bob", text="Ready?"))["data"]["status"] == "accepted"
            assert alice.call("handoff", proposal)["data"]["status"] == "pending"
            subprocess.run(["node", ROOT / "sdk/smoke.mts", path, str(snapshot["cursor"]),
                            snapshot["epoch"]], check=True, timeout=10)
        with serve(path, state):
            wake = alice.wake(before_reply, senders=["bob"], kinds=["ping"], timeout_ms=1000)
            assert set(wake) == {"cursor", "epoch"}
            assert alice.ping("bob", "build1")["status"] == "delivered"
            reply = subprocess.check_output([BIN, "call", path], env={**os.environ, "TIELINE_TOKEN":"bob"},
                    input=b'{"op":"task.get","params":{"session_id":"test","id":"parser"}}')
            assert json.loads(reply)["data"]["owner"] == "bob"
            events = alice.subscribe(["agent.test.alice.*"])
            try:
                assert next(events)["replayed"] == 4
                assert next(events)["data"]["status"] == "accepted"
            finally:
                events.close()
            assert alice.allows("bob", "index", "inspect")
            alice.call("grant.revoke", {"id": "rule", "revision": rule["data"]["revision"]})
            assert bob.call("handoff.accept", {"id":"h"})["data"]["status"] == "accepted"
            assert alice.call("task.get", {"id":"parser"})["data"]["task"]["revision"] == 2

        with serve(path, state):
            assert not alice.allows("bob", "index", "inspect")
            assert bob.request_access("alice", "index", "inspect", "access", 30000)["status"] == "revoked"


if __name__ == "__main__":
    run()
