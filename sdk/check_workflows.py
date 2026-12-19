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


def journal(root):
    path = root/"a.sock"
    state = root/"state"
    alice = Client(path, "alice", "test")
    with serve(path, state):
        for i in range(70):
            alice.call("task.update", dict(id="test", revision=i, files=[], progress=str(i), pending_tests=[]))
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
    for check in (workspace, mailbox, provider_presets, provider_resume, participant_cli, journal):
        with tempfile.TemporaryDirectory() as work:
            check(Path(work))
            print(check.__name__, "ok")
