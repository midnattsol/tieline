"""Common Python and TypeScript framing, deadline and replay checks."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from smoke import Client, ROOT


def catalog(connection, request):
    rid = request["id"]
    for i in [1, 2]:
        if rid == 53:
            time.sleep(0.18)
        op = "one" if i == 1 or rid == 52 else "two"
        spec = dict(op=op, requires_write=i == 2, summary="", usage=op)
        data = dict(protocol="tieline/1", tool="fixture", version="1", ops=[spec])
        if rid == 54 and i == 2:
            data["tool"] = "changed"
        response = dict(ok=True, data=data, cursor=0 if rid == 51 else i, truncated=i == 1,
                        id=0 if rid == 55 and i == 2 else rid)
        connection.sendall(json.dumps(response).encode() + b"\n")
        if i == 1 and rid != 51:
            with connection.makefile("rb") as stream:
                line = stream.readline()
                if rid == 53 and not line:
                    return
                assert json.loads(line) == dict(request, cursor=1)
        else:
            return


def reply(connection):
    with connection:
        connection.settimeout(4)
        with connection.makefile("rb") as stream:
            request = json.loads(stream.readline())
        op = request["op"]
        try:
            if op == "describe":
                catalog(connection, request)
            elif op == "subscribe":
                if request["params"]["topics"] == ["malformed"]:
                    connection.sendall(b'{"ok":true,"data":{"head":1,"epoch":"e","replayed":0}}\n')
                    return
                connection.sendall(b'{"ok":true,"data":{"subscription_id":17,"head":1,"epoch":"e","replayed":0}}\n')
                time.sleep(0.35)  # Only the acknowledgement is deadline-bound.
                seq = 1 if request["params"]["topics"] == ["old"] else 2
                connection.sendall(json.dumps({"event":"live","seq":seq}).encode() + b"\n")
            elif op == "blank":
                connection.sendall(b'   \r\n\n{"ok":true,"id":27,"data":"\xf0')
                time.sleep(0.02)
                connection.sendall(b'\x9f\x90\x88"}\n')
            elif op == "mismatch":
                connection.sendall(b'{"ok":true,"id":28}\n')
            elif op == "partial":
                connection.sendall(b'{"ok":true}')
            elif op == "invalid":
                connection.sendall(b'{"ok":true,"data":"\xff"}\n')
            elif op == "number":
                connection.sendall(b'{"ok":true,"data":NaN}\n')
            elif op == "large":
                connection.sendall(b'{"ok":true,"data":"' + b"x"*262144 + b'"}\n')
            elif op in ("late", "trickle"):
                for _ in range(12):
                    connection.sendall(b'{"event":"heartbeat"}\n' if op == "late" else b' ')
                    time.sleep(0.2 if op == "late" else 0.03)
                connection.sendall(b'{"ok":true}\n')
            else:
                raise AssertionError(op)
        except (BrokenPipeError, ConnectionResetError):
            pass


def python_checks(path):
    client = Client(path)
    for rid in (51, 52, 53, 54, 55):
        try:
            client.describe(id=rid, deadline_ms=280 if rid == 53 else 1500)
        except (ValueError, TimeoutError) as error:
            assert isinstance(error, TimeoutError) == (rid == 53)
            continue
        raise AssertionError("invalid catalog accepted")
    assert client.call("blank", id=27)["data"] == "🐈"
    for op in ("mismatch", "partial", "invalid", "large", "number"):
        try:
            client.call(op, id=27 if op == "mismatch" else None)
        except ValueError:
            continue
        raise AssertionError(op)
    for op, options in (("trickle", {"deadline_ms": 150}), ("late", {"timeout_ms": 100})):
        try:
            client.call(op, **options)
        except TimeoutError:
            continue
        raise AssertionError(op)
    try:
        next(client.subscribe(["malformed"]))
    except ValueError as error:
        assert "acknowledgement" in str(error)
    else:
        raise AssertionError("missing subscription id")
    for topic in ("live", "old"):
        frames = client.subscribe([topic], 0, "e", deadline_ms=250)
        try:
            assert next(frames)["head"] == 1
            if topic == "live":
                assert next(frames)["seq"] == 2
            else:
                try:
                    next(frames)
                except ValueError:
                    continue
                raise AssertionError("sequence went backwards")
        finally:
            frames.close()


def check_frames():
    with tempfile.TemporaryDirectory() as work, socket.socket(socket.AF_UNIX) as server:
        path = str(Path(work) / "frames.sock")
        server.bind(path)
        server.listen()
        server.settimeout(6)
        with ThreadPoolExecutor(max_workers=8) as pool:
            node = pool.submit(subprocess.run, ["node", ROOT/"sdk/check_frames.mts", path],
                               check=True, timeout=12)
            python = pool.submit(python_checks, path)
            replies = [pool.submit(reply, server.accept()[0]) for _ in range(32)]
            python.result()
            node.result()
            for item in replies:
                item.result()
    print("Python and TypeScript framing, deadlines and replay ok")


if __name__ == "__main__":
    check_frames()
