"""Small synchronous Unix socket client for tieline/1 (Python 3.10+)."""
import json
import socket
import threading
import time
from contextlib import contextmanager

LIMIT = 256 * 1024


class ProtocolError(Exception):
    def __init__(self, error, reason=None):
        self.code = error["code"]
        self.reason = reason
        super().__init__(error["message"])


def _unsigned(value):
    return type(value) is int and 0 <= value < 2**64


def _invalid_constant(value):
    raise ValueError(f"invalid JSON number {value}")


def _remaining(deadline):
    if deadline is None:
        return None
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError("Tieline call deadline exceeded")
    return left


class _Reader:
    """Keep surplus bytes after LF and bound every recv by the same deadline."""

    def __init__(self, sock):
        self.sock = sock
        self.buffer = bytearray()

    def receive(self, deadline=None):
        start = 0
        while True:
            _remaining(deadline)
            end = self.buffer.find(b"\n", start)
            if end < 0:
                start = len(self.buffer)
                if start > LIMIT:
                    raise ValueError("frame exceeds limit")
                self.sock.settimeout(_remaining(deadline))
                part = self.sock.recv(min(65536, LIMIT + 1 - start))
                if not part:
                    if start:
                        raise ValueError("incomplete frame")
                    raise EOFError("Tieline connection closed")
                self.buffer.extend(part)
                continue
            line = self.buffer[:end]
            del self.buffer[:end + 1]
            start = 0
            if not line.strip():
                continue
            value = json.loads(line.decode("utf-8"), parse_constant=_invalid_constant)
            _remaining(deadline)
            if not isinstance(value, dict):
                raise ValueError("expected a frame object")
            self.last_bytes = len(line)
            return value

    def exchange(self, frame, request_id, deadline):
        self.sock.settimeout(_remaining(deadline))
        self.sock.sendall(frame + b"\n")
        response = self.receive(deadline)
        while isinstance(response.get("event"), str) and "ok" not in response:
            response = self.receive(deadline)
        if request_id is not None and (not _unsigned(response.get("id")) or response["id"] != request_id):
            raise ValueError("response id mismatch")
        if response.get("ok") is False:
            data = response.get("data")
            reason = data.get("reason") if isinstance(data, dict) else None
            raise ProtocolError(response["error"], reason)
        if response.get("ok") is not True:
            raise ValueError("expected a response")
        return response


def _encode(req):
    frame = json.dumps({k: v for k, v in req.items() if v is not None},
                       ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
    if len(frame) > LIMIT:
        raise ValueError("request exceeds frame limit")
    return frame


def _catalog(stream, req, response, deadline):
    header, ops, names = None, [], set()
    extras = {"projection": [], "idempotency": []}
    remaining = LIMIT
    for index in range(64):
        remaining -= stream.last_bytes
        data = response.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("manifest", data), dict):
            raise ValueError("invalid catalog page")
        page = data.get("manifest", data)
        entries = page.pop("ops", None)
        caps = page.get("metadata", {})
        caps = caps.get("capabilities", {}) if isinstance(caps, dict) else {}
        if (not isinstance(caps, dict) or not _unsigned(caps.get("max_frame_bytes", LIMIT))
                or remaining < 0 or stream.last_bytes > caps.get("max_frame_bytes", LIMIT)
                or page.get("protocol") != "tieline/1" or not page.get("tool") or not page.get("version")
                or not isinstance(entries, list)):
            raise ValueError("invalid catalog page")
        local = set()
        for item in entries:
            name = item.get("op") if isinstance(item, dict) else None
            if (not isinstance(name, str) or not name.strip() or name in names
                    or not isinstance(item.get("usage"), str) or not isinstance(item.get("summary"), str)
                    or not isinstance(item.get("requires_write"), bool)):
                raise ValueError("invalid or duplicate operation")
            local.add(name)
            names.add(name)
        ops.extend(entries)
        for key, all_names in extras.items():
            fields = caps.pop(key, [])
            if not isinstance(fields, list) or any(not isinstance(s, str) or s not in local for s in fields):
                raise ValueError("unknown capability target")
            all_names.extend(fields)
        if header is None:
            header = page
        if page != header:
            raise ValueError("catalog changed during paging")
        if index or "truncated" in response:
            if (not entries or type(response.get("truncated")) is not bool
                    or not _unsigned(response.get("cursor")) or response["cursor"] != len(ops)):
                raise ValueError("invalid catalog cursor")
        if not response.get("truncated"):
            page["ops"] = ops
            caps.update({key: values for key, values in extras.items() if values})
            _remaining(deadline)
            return page
        if index < 63:
            req["cursor"] = len(ops)
            response = stream.exchange(_encode(req), req["id"], deadline)
    raise ValueError("too many catalog pages")


class Client:
    def __init__(self, path, token=None, session_id=None):
        self.path, self.token, self.session_id = str(path), token, session_id

    @contextmanager
    def _open(self, op, params, timeout_ms=30000, cursor=None, max_bytes=None,
              deadline_ms=None, id=None, _describe=False):
        for value in (timeout_ms, cursor, max_bytes, deadline_ms, id):
            if value is not None and not _unsigned(value):
                raise ValueError("expected an unsigned integer")
        if deadline_ms is None:
            deadline_ms = (30000 if timeout_ms is None else timeout_ms) + 2000
        deadline = time.monotonic() + min(deadline_ms, 600000) / 1000
        params = dict(params or {})
        if self.session_id and op not in ("subscribe", "describe"):
            params["session_id"] = self.session_id
        req = dict(op=op, params=params, timeout_ms=timeout_ms, id=id,
                   token=self.token, cursor=cursor, max_bytes=max_bytes)
        frame = _encode(req)
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(_remaining(deadline))
            sock.connect(self.path)
            stream = _Reader(sock)
            response = stream.exchange(frame, id, deadline)
            if _describe and op == "describe":
                response = _catalog(stream, req, response, deadline)
            yield response, sock, stream

    def describe(self, *, id=None, max_bytes=None, deadline_ms=None):
        """Return the manifest, following operation pages on one connection."""
        with self._open("describe", {}, id=id, max_bytes=max_bytes, deadline_ms=deadline_ms,
                        _describe=True) as (manifest, _, __):
            return manifest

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
        result = self.call("agent.wake", params, cursor=point["cursor"], timeout_ms=timeout_ms)["data"]
        if (result["epoch"] != point["epoch"] or not _unsigned(result["cursor"])
                or result["cursor"] < point["cursor"]):
            raise ValueError("invalid wake checkpoint")
        return result

    def subscribe(self, topics, cursor=0, epoch=None, *, deadline_ms=None):
        """Yield the replay acknowledgement first, followed by events."""
        params = {"topics": list(topics)}
        if epoch is not None:
            params["epoch"] = epoch
        with self._open("subscribe", params, cursor=cursor, deadline_ms=deadline_ms) as (response, sock, stream):
            data = response.get("data")
            if (not isinstance(data, dict) or not _unsigned(data.get("subscription_id"))
                    or not _unsigned(data.get("head")) or not _unsigned(data.get("replayed"))
                    or not isinstance(data.get("epoch"), str) or not data["epoch"]
                    or (epoch is not None and data["epoch"] != epoch)
                    or data["head"] < cursor + data["replayed"]):
                raise ValueError("invalid replay acknowledgement")
            sock.settimeout(None)
            remaining = data["replayed"]
            head = data["head"]
            yield data
            while True:
                frame = stream.receive()
                seq = frame.get("seq")
                if ("ok" in frame or not isinstance(frame.get("event"), str) or not _unsigned(seq) or seq <= cursor
                        or (seq <= head) != (remaining > 0)):
                    raise ValueError("invalid event sequence")
                cursor = seq
                remaining = max(0, remaining - 1)
                yield frame

    @contextmanager
    def lease(self, resource, ttl_ms=30000, *, task=None):
        """Renew while in scope. Check the fence at the protected write."""
        params = dict(resource=resource, ttl_ms=ttl_ms)
        acquire = params if task is None else dict(params, task=task)
        record = self.call("lease.acquire", acquire)["data"]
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
        topics = list(topics)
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
