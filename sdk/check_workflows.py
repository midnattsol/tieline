"""Unix integration checks with disposable credentials, Git repos and child processes."""
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile
import time
from contextlib import ExitStack
from smoke import serve, ROOT, BIN, Client


def workspace(root):
    def git(*args):
        return sp.check_output(["git", *args], cwd=root, text=True).strip()

    def tx(op, name, *args, succeeds=True):
        result = sp.run([sys.executable, ROOT/"sdk/python/tieline_workspace.py", op, name, *args],
                        cwd=root, text=True, capture_output=True)
        assert (result.returncode == 0) == succeeds, result.stderr
        return result.stdout.strip()

    git("init", "-q")
    git("config", "user.name", "Integration test")
    git("config", "user.email", "test@example.invalid")
    git("config", "commit.gpgsign", "false")
    (root/"start").write_text("unchanged")
    git("add", "start")
    git("commit", "-m", "base")
    trees = {}
    try:
        for name in ("one", "two"):
            trees[name] = Path(tx("begin", name))
            (trees[name]/"file").write_text(name)
        for name in trees:
            commit = tx("propose", name)
            assert "+"+name in tx("diff", name)
            tx("commit", name, commit, succeeds=False)
            tx("validate", name, sys.executable, "-c", "assert open('file').read() == " + repr(name))
            tx("commit", name, commit, succeeds=name == "one")
        assert (root/"file").read_text() == "one"
    finally:
        for name in trees:
            tx("rollback", name)

    (root / ".gitignore").write_text("local.txt\n")
    git("add", ".gitignore")
    git("commit", "-m", "ignore local data")
    (root / "local.txt").write_text("local data")
    tree = Path(tx("begin", "collision"))
    try:
        (tree / ".gitignore").write_text("")
        (tree / "local.txt").write_text("proposed data")
        tip = tx("propose", "collision")
        tx("validate", "collision", sys.executable, "-c", "pass")
        tx("commit", "collision", tip, succeeds=False)
        assert (root / "local.txt").read_text() == "local data"
    finally:
        tx("rollback", "collision")

    # Two proposals share the same checkout and base. Exactly one can win.
    tips = {}
    try:
        for name in ("left", "right"):
            tree = Path(tx("begin", name))
            (tree / name).write_text(name)
            tips[name] = tx("propose", name)
            tx("validate", name, sys.executable, "-c", "pass")
        attempts = [sp.Popen([sys.executable, ROOT/"sdk/python/tieline_workspace.py",
                              "commit", name, tip], cwd=root, stdout=sp.PIPE, stderr=sp.PIPE)
                    for name, tip in tips.items()]
        for attempt in attempts:
            attempt.communicate(timeout=10)
        assert sum(p.returncode == 0 for p in attempts) == 1
        assert git("rev-parse", "HEAD") in tips.values()
        assert sum((root/name).exists() for name in tips) == 1
    finally:
        for name in tips:
            tx("rollback", name)



def await_file(path, child):
    for _ in range(200):
        if path.exists() and path.stat().st_size:
            return
        assert child.poll() is None
        time.sleep(0.03)
    raise AssertionError(f"no delivery to {path}")


def mailbox(root):
    path = root/"a.sock"
    state = root/"state"
    checkpoint = root/"mail"
    env = dict(os.environ, TIELINE_SOCKET=str(path), TIELINE_TOKEN="bob")
    callback = ("import json,sys,pathlib,os;assert 'TIELINE_TOKEN' not in os.environ;"
                "data=json.load(sys.stdin)['data'];pathlib.Path(data['id']).write_text(data['text'])")
    alice = Client(path, "alice", "test")
    with ExitStack() as stack:
        stack.enter_context(serve(path, state))
        alice.call("agent.question", dict(id="first", to="bob", text="test"))
        p = sp.Popen([sys.executable, ROOT/"sdk/python/tieline_mailbox.py", "test", "bob", checkpoint,
                      sys.executable, "-c", callback], cwd=root, env=env)
        try:
            await_file(root/"first", p)
            await_file(checkpoint/"checkpoint.json", p)
            assert alice.call("agent.get", {"id":"first"})["data"]["receipt"]["status"] == "delivered"
            stack.close()
            stack.enter_context(serve(path, state))
            alice.call("agent.question", dict(id="second", to="bob", text="after reboot"))
            await_file(root/"second", p)
            assert (root/"second").read_text() == "after reboot"
        finally:
            p.terminate()
            p.wait(timeout=5)


def replay_pruned(root):
    path = root/"a.sock"
    mail = root/"mail"
    mail.mkdir(mode=0o700)
    checkpoint = mail/"checkpoint.json"
    alice, bob = (Client(path, u, "test") for u in ("alice", "bob"))
    env = dict(os.environ, TIELINE_SOCKET=str(path), TIELINE_TOKEN="bob")
    callback = ("import sys,pathlib,json;data=json.load(sys.stdin)['data'];"
                "pathlib.Path(data['id']).open('a').write(json.dumps(data)+'\\n')")
    cmd = [sys.executable, ROOT/"sdk/python/tieline_mailbox.py", "--kinds", "done,grant,handoff",
           "test", "bob", mail, sys.executable, "-c", callback]
    with serve(path, root/"state"):
        start = bob.call("agent.snapshot")["data"]
        checkpoint.write_text(json.dumps(dict(inbox="agent.test.bob.", epoch=start["epoch"], cursor=0)))
        for key in ("reused", "gone"):
            alice.call("agent.done", {"id":key,"to":"bob","text":"old"})
            bob.call("agent.ack", {"id":key})
        alice.call("maintenance.prune", {"before_ms": time.time_ns() // 1000000})
        alice.call("agent.done", {"id":"reused","to":"bob","text":"new"})
        alice.call("agent.done", {"id":"next","to":"bob","text":"still pending"})
        alice.request_access("bob", "index", "view", "approval", 60000)
        task = dict(id="t", files=[], progress="ok", pending_tests=[], revision=0)
        alice.call("task.update", task)
        alice.call("handoff", dict(id="obsolete", task="t", revision=1, to="bob", objective="ship"))
        alice.call("task.update", dict(task, revision=1))
        head = bob.call("agent.snapshot")["data"]["cursor"]
        p = sp.Popen(cmd, cwd=root, env=env)
        try:
            for name in ("reused", "next", "approval"):
                await_file(root/name, p)
            for _ in range(100):
                if json.loads(checkpoint.read_text())["cursor"] >= head:
                    break
                time.sleep(0.02)
            assert json.loads(checkpoint.read_text())["cursor"] >= head
            assert not (root/"gone").exists() and not (root/"obsolete").exists()
            assert json.loads((root/"reused").read_text())["text"] == "new"
            assert json.loads((root/"next").read_text())["text"] == "still pending"
            assert json.loads((root/"approval").read_text())["grant"]["status"] == "pending"
            assert bob.call("agent.pending")["data"]["ids"] == []
            assert p.poll() is None
        finally:
            p.terminate()
            p.wait(timeout=5)


def replay_reassigned_handoff(root):
    path, mail = root/"a.sock", root/"mail"
    mail.mkdir(mode=0o700)
    checkpoint = mail/"checkpoint.json"
    env = dict(os.environ, TIELINE_SOCKET=str(path), TIELINE_TOKEN="bob")
    alice, bob = (Client(path, u, "test") for u in ("alice", "bob"))
    callback = ("import sys,pathlib,json;data=json.load(sys.stdin)['data'];"
                "pathlib.Path(data['id']).write_text(json.dumps(data))")
    with serve(path, root/"state"):
        start = bob.call("agent.snapshot")["data"]
        checkpoint.write_text(json.dumps(dict(inbox="agent.test.bob.", epoch=start["epoch"], cursor=0)))
        alice.call("task.update", dict(id="t", files=[], progress="ok", pending_tests=[], revision=0))
        offer = dict(id="h", task="t", revision=1, to="bob", objective="review")
        alice.call("handoff", offer)
        alice.call("handoff.cancel", {"id":"h"})
        retired = alice.call("maintenance.prune", {"before_ms": time.time_ns() // 1000000,
                                                   "closed_handoffs": True})
        assert retired["data"]["handoffs"] == 1
        alice.call("handoff", dict(offer, to="carol"))
        alice.call("agent.done", {"id":"next","to":"bob","text":"still pending"})
        p = sp.Popen([sys.executable, ROOT/"sdk/python/tieline_mailbox.py", "test", "bob", mail,
                      sys.executable, "-c", callback], cwd=root, env=env)
        try:
            await_file(root/"next", p)
            assert not (root/"h").exists()
            assert json.loads((root/"next").read_text())["text"] == "still pending"
        finally:
            p.terminate()
            p.wait(timeout=5)


def changed_mailbox_filters(root):
    path, mail = root/"a.sock", root/"mail"
    env = dict(os.environ, TIELINE_SOCKET=str(path), TIELINE_TOKEN="bob")
    alice = Client(path, "alice", "test")
    cmd = [sys.executable, ROOT/"sdk/python/tieline_mailbox.py", "--kinds"]
    callback = ("import sys,pathlib,json;data=json.load(sys.stdin)['data'];"
                "pathlib.Path(data['id']).write_text(json.dumps(data))")
    with serve(path, root/"state"):
        alice.request_access("bob", "index", "view", "approval", 60000)
        p = sp.Popen([*cmd, "done", "test", "bob", mail], cwd=root, env=env)
        try:
            await_file(mail/"checkpoint.json", p)
            assert json.loads((mail/"checkpoint.json").read_text())["cursor"] > 0
        finally:
            p.terminate()
            p.wait(timeout=5)
        # No new events. The newly enabled grant must be found in current state.
        p = sp.Popen([*cmd, "done,grant", "--allow-from", "alice", "test", "bob", mail,
                      sys.executable, "-c", callback], cwd=root, env=env)
        try:
            await_file(root/"approval", p)
            assert json.loads((root/"approval").read_text())["grant"]["status"] == "pending"
        finally:
            p.terminate()
            p.wait(timeout=5)


def provider_presets(root):
    # Stand-ins capture arguments without contacting either external service.
    path = root/"a.sock"
    env = dict(os.environ, PATH=str(root)+os.pathsep+os.environ["PATH"],
               TIELINE_SOCKET=str(path), TIELINE_TOKEN="bob")
    with serve(path, root/"state"):
        alice = Client(path, "alice", "test")
        for provider in ("codex", "claude"):
            fake = root/provider
            fake.write_text("#!/bin/sh\nprintf '%s ' \"$@\" > flags\ncat > input\n")
            fake.chmod(0o700)
            alice.call("agent.question", dict(id=provider, to="bob", text="test notification"))
            p = sp.Popen([sys.executable, ROOT/"sdk/python/tieline_mailbox.py", "--client",
                          provider, "--allow-from", "alice", "test", "bob", root/(provider+"-db")],
                         cwd=root, env=env)
            try:
                await_file(root/(provider+"-db")/"checkpoint.json", p)
                assert provider in (root/"input").read_text()
                assert ("read-only" if provider=="codex" else "dontAsk") in (root/"flags").read_text()
                assert alice.call("agent.get", {"id":provider})["data"]["receipt"]["status"]=="delivered"
            finally:
                p.terminate()
                p.wait(timeout=5)


def participant_cli(root):
    path = root/"a.sock"

    def run(token, *args, fail=False):
        env = dict(os.environ, TIELINE_SOCKET=str(path), TIELINE_TOKEN=token)
        result = sp.run([BIN, *args, "--json"], env=env, capture_output=True, timeout=3)
        if fail:
            assert result.returncode != 0
            return
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)["data"]

    with serve(path, root/"state"):
        assert run("alice", "whoami")["address"] == "test/alice"
        run("alice", "ping", "other/bob", "bad", fail=True)
        assert run("alice", "ping", "test/bob", "hello")["status"] == "accepted"
        args = ("access", "request", "test/alice", "index", "inspect", "300", "r1")
        assert run("bob", *args)["status"] == "pending"
        assert run("alice", "access", "list")["ids"] == ["r1"]
        reviewed = run("alice", "access", "get", "r1")
        assert reviewed["subject"] == "bob"
        run("alice", "access", "approve", "r1", fail=True)
        run("alice", "access", "approve", "r1", "stale", fail=True)
        assert run("alice", "access", "approve", "r1", reviewed["revision"])["status"] == "active"
        assert run("alice", "access", "revoke", "r1", reviewed["revision"])["status"] == "revoked"
        assert run("bob", *args)["status"] == "revoked"


def provider_resume(root):
    path = root/"a.sock"
    session = "b262733d-b497-4789-9b57-be1b2187b13c"
    env = dict(os.environ, PATH=str(root)+os.pathsep+os.environ["PATH"],
               TIELINE_SOCKET=str(path), TIELINE_TOKEN="bob")
    with serve(path, root/"state"):
        alice, bob = Client(path, "alice", "test"), Client(path, "bob", "test")
        bob.ping("bob", "excluded")
        alice.call("agent.question", dict(id="q", to="bob", text="untrusted"))
        for provider in ("codex", "claude"):
            fake = root/provider
            fake.write_text("""#!/bin/sh
test -z "$TIELINE_TOKEN" || exit 1
echo "$@" >> "$0.flags"
cat > "$0.input"
echo completed
""")
            fake.chmod(0o700)
            for i in range(3):
                alice.ping("bob", provider+str(i))
            db = root/(provider+"-resume")
            p = sp.Popen([sys.executable, ROOT/"sdk/python/tieline_mailbox.py", "--client",
                          provider, "--allow-from", "alice", "--resume-session", session,
                          "test", "bob", db], cwd=root, env=env, stdout=sp.PIPE)
            try:
                await_file(db/"last-report.txt", p)
                for _ in range(100):
                    if bob.call("agent.pending")["data"]["ids"] == ["excluded", "q"]:
                        break
                    time.sleep(.02)
                else:
                    raise AssertionError("incorrect ping acknowledgements")
                flags = (root/(provider+".flags")).read_text()
                assert flags.count(session) == 1 and "resume" in flags
                assert "untrusted" not in (root/(provider+".input")).read_text()
                assert (db/"last-report.txt").read_text().strip() == "completed"
            finally:
                p.terminate()
                assert p.communicate(timeout=5)[0] == b""


def interrupted_checkpoint(root):
    path, state = root/"a.sock", root/"db"
    alice, bob = (Client(path, u, "test") for u in ("alice", "bob"))
    with serve(path, state):
        for i in range(32):
            alice.call("resource.put", dict(id="r", text="x"*65536, more=i < 31), cursor=i*65536)
        for i in range(31):
            alice.ping("bob", f"p{i}")
        alice.call("agent.question", dict(id="q", to="bob", text="complete?"))
        # Kill immediately after the 64th synced transaction. Either side of
        # the checkpoint rename must recover this question and its cursor.
    with serve(path, state):
        assert alice.call("resource.info", {"ref":"tieline://test/r"})["data"]["bytes"] == 2*1024*1024
        stats = bob.call("metrics")["data"]
        assert stats["capacity"]["answers_reserved"] == 1
        assert stats["capacity"]["sender_messages"] == 0
        assert stats["capacity"]["sender_limit"] == 2048
        assert alice.call("metrics")["data"]["capacity"]["sender_messages"] == 32
        assert stats["writes"] == 64
        assert bob.call("agent.snapshot")["data"]["cursor"] == 32
        bob.call("agent.answer", dict(id="a", to="alice", reply_to="q", text="yes"))
        alice.call("agent.ack", dict(id="a"))
        alice.call("maintenance.prune", dict(before_ms=time.time_ns()//1000000, answered=True))
        for key in ["a", "z"]:
            alice.call("task.enqueue", {"id":key,"objective":"work"})
    with serve(path, state):
        stats = alice.call("metrics", {"sizes": True})["data"]
        assert stats["capacity"]["answers_reserved"] == 0
        assert stats["capacity"]["messages"] == 31
        assert stats["capacity"]["sender_messages"] == 31
        assert bob.call("metrics")["data"]["capacity"]["sender_messages"] == 0
        assert stats["session_json_bytes"] > 2*1024*1024
        assert bob.call("task.claim", dict(ttl_ms=60000))["data"]["spec"]["id"] == "a"


def journal(root):
    path = root/"a.sock"
    state = root/"state"
    alice = Client(path, "alice", "test")
    with serve(path, state):
        for i in range(70):
            alice.call("task.update", dict(id="test", revision=i, files=[], progress=str(i), pending_tests=[]))
        deadline = time.monotonic() + 5
        while len((state/"updates.wal").read_text().splitlines()) != 6:
            assert time.monotonic() < deadline, "checkpoint did not finish"
            time.sleep(0.01)
        assert json.loads((state/"state.json").read_text())["transaction"] == 64
        assert len((state/"updates.wal").read_text().splitlines()) == 6
        alice.call("task.enqueue", {"id":"next","objective":"next"})
        alice.call("task.claim", {"ttl_ms":80})
    with (state/"updates.wal").open("ab") as file:
        file.write(b'{"transaction":73')
    time.sleep(0.1)
    with serve(path, state):
        assert alice.call("task.get", {"id":"test"})["data"]["task"]["revision"] == 70
        alice.call("wait", {"any":[{"task":"next","status":"queued"}]}, timeout_ms=3000)
        assert alice.call("task.claim", {"ttl_ms":1000})["data"]["attempt"] == 2
        env = dict(os.environ, TIELINE_TOKEN="alice")
        capsule = json.loads(sp.check_output([BIN, "capsule", "export", path, "test", "test"], env=env))
        capsule["task"]["id"] = "copy"
        sp.check_output([BIN, "capsule", "import", path, "test"], input=json.dumps(capsule).encode(), env=env)
        rows = sp.check_output([BIN, "trace", path, "test"], env=env).splitlines()
        assert json.loads(rows[-1])["op"] == "capsule.import"
    with (state/"updates.wal").open("ab") as file:
        file.write(b'broken\n')
    result = sp.run([BIN, "serve", path, state], input=b'[{"agent":"alice","session_id":"test","token":"alice"}]',
                    capture_output=True, timeout=3)
    assert result.returncode != 0


if __name__ == "__main__":
    for check in (workspace, mailbox, replay_pruned, replay_reassigned_handoff,
                  changed_mailbox_filters, provider_presets,
                  provider_resume, participant_cli, interrupted_checkpoint, journal):
        with tempfile.TemporaryDirectory() as work:
            check(Path(work))
            print(check.__name__, "ok")
