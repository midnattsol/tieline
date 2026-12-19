"""Small synchronous Unix socket client for tieline/1 (Python 3.10+)."""
import json
import socket
import threading
from contextlib import contextmanager

LIMIT = 256 * 1024


class ProtocolError(Exception):
    def __init__(self, error):
        self.code = error["code"]
        super().__init__(error["message"])


def _receive(stream):
    line = stream.readline(LIMIT + 2)
    if not line:
        raise EOFError("Tieline connection closed")
    if len(line) > LIMIT + 1 or not line.endswith(b"\n"):
        raise ValueError("invalid frame length")
    return json.loads(line.decode("utf-8"))


class Client:
    def __init__(self, path, token=None, session_id=None):
        self.path, self.token, self.session_id = str(path), token, session_id

    @contextmanager
    def _open(self, op, params, timeout_ms=30000, cursor=None, max_bytes=None):
        params = dict(params or {})
        if self.session_id and op not in ("subscribe", "describe"):
            params["session_id"] = self.session_id
        req = dict(op=op, params=params, timeout_ms=timeout_ms,
                   token=self.token, cursor=cursor, max_bytes=max_bytes)
        frame = json.dumps({k: v for k, v in req.items() if v is not None},
                           ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
        if len(frame) > LIMIT:
            raise ValueError("request exceeds frame limit")
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(timeout_ms / 1000 + 2)
            sock.connect(self.path)
            sock.sendall(frame + b"\n")
            with sock.makefile("rb") as stream:
                response = _receive(stream)
                while "event" in response:
                    response = _receive(stream)
                if not response["ok"]:
                    raise ProtocolError(response["error"])
                yield response, sock, stream

    def call(self, op, params=None, **options):
        """Return the full response, including cursor and truncation metadata."""
        with self._open(op, params, **options) as (response, _, __):
            return response

    def identity(self):
        """Return the authenticated session address."""
        return self.call("agent.identity")["data"]

    def request_access(self, owner, resource, action, request_id, ttl_ms, reason=""):
        """Request one operation. Only an active response grants access."""
        return self.call("grant.request", dict(owner=owner, resource=resource, action=action,
                         id=request_id, ttl_ms=ttl_ms, reason=reason))["data"]

    def allows(self, subject, resource, action):
        """Host check for a subject previously authenticated by the application."""
        return self.call("grant.check", dict(subject=subject, resource=resource,
                         action=action))["data"]["allowed"] is True

    def ping(self, to, message_id):
        """Notify a peer without text. Reuse message_id on retry."""
        return self.call("agent.ping", {"to": to, "id": message_id})["data"]

    def wake(self, point, *, senders=None, kinds=None, timeout_ms=30000):
        """Wait for a private change since a snapshot or previous wake."""
        params = {"epoch": point["epoch"]}
        if senders is not None:
            params["from"] = list(senders)
        if kinds is not None:
            params["kinds"] = list(kinds)
        return self.call("agent.wake", params, cursor=point["cursor"], timeout_ms=timeout_ms)["data"]

    def subscribe(self, topics, cursor=0, epoch=None):
        """Yield the replay acknowledgement first, followed by events."""
        params = {"topics": list(topics)}
        if epoch is not None:
            params["epoch"] = epoch
        with self._open("subscribe", params, cursor=cursor) as (response, sock, stream):
            data = response["data"]
            if not {"head", "epoch", "replayed"} <= data.keys():
                raise ValueError("replay unavailable")
            sock.settimeout(None)
            yield data
            while True:
                yield _receive(stream)

    @contextmanager
    def lease(self, resource, ttl_ms=30000):
        """Renew while in scope. Check the fence at the protected write."""
        params = dict(resource=resource, ttl_ms=ttl_ms)
        record = self.call("lease.acquire", params)["data"]
        params["fence"] = record["fence"]
        stop = threading.Event()
        errors = []

        def renew():
            while not stop.wait(ttl_ms / 3000):
                try:
                    self.call("lease.renew", params, timeout_ms=min(ttl_ms, 30000))
                except Exception as error:
                    errors.append(error)
                    return

        thread = threading.Thread(target=renew, daemon=True)
        thread.start()
        try:
            yield record["fence"]
        finally:
            stop.set()
            thread.join()
            try:
                self.call("lease.release", params)
            finally:
                if errors:
                    raise errors[0]

    def follow(self, topics, cursor=0, epoch=None, retries=8):
        """Reconnect on transport failure. Consume a frame before requesting the next."""
        import time

        failures = 0
        while True:
            try:
                frames = self.subscribe(topics, cursor, epoch)
                header = next(frames)
                epoch = header["epoch"]
                remaining = header["replayed"]
                if not remaining:
                    cursor = header["head"]
                for frame in frames:
                    failures = 0
                    yield {"epoch": epoch, "frame": frame}
                    cursor = frame["seq"]
                    if remaining:
                        remaining -= 1
                        if not remaining:
                            cursor = header["head"]
            except (OSError, EOFError, ProtocolError) as error:
                if isinstance(error, ProtocolError) and error.code != "busy":
                    raise
                if isinstance(error, PermissionError) or failures >= retries:
                    raise
                time.sleep(min(2, 0.05 * 2 ** min(failures, 6)))
                failures += 1
            finally:
                frames.close()
