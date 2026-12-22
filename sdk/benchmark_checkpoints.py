"""Measure cross-session checkpoint latency with identical durable writes."""
import argparse
import json
from pathlib import Path
from statistics import median
import tempfile
import time

from smoke import Client, ROOT, serve


def measure(binary, mib, root):
    path, state = root/"a.sock", root/"db"
    identities = [dict(session_id=name, agent="agent", token=name) for name in ("a", "b")]
    a, b = [Client(path, name, name) for name in ("a", "b")]
    with serve(path, state, binary=binary, credentials=identities):
        chunk = "A" * (mib * 16384)
        for i in range(64):
            a.call("resource.put", dict(id="r", text=chunk, more=i != 63), cursor=i*len(chunk))
        samples = []
        for i in range(1, 321):
            start = time.monotonic_ns()
            b.call("agent.ping", dict(to="agent", id=f"p{i}"))
            samples.append((time.monotonic_ns()-start)/1e6)
        start = time.monotonic()
        metrics = b.call("metrics", {"timings": True})["data"]
        assert metrics["writes"] == 320
        while (state/"updates.wal").stat().st_size:
            assert time.monotonic()-start < 10, "last checkpoint still pending"
            time.sleep(0.002)
        drain = (time.monotonic()-start)*1000
        assert json.loads((state/"state.json").read_bytes())["transaction"] == 384
        size = (state/"state.json").stat().st_size
    with serve(path, state, binary=binary, credentials=identities):
        assert b.call("metrics")["data"]["writes"] == 320
        assert a.call("resource.info", {"ref":"tieline://a/r"})["data"]["bytes"] == mib*1024*1024
    normal = [v for i, v in enumerate(samples, 1) if i % 64]
    scheduled = samples[63::64]
    return dict(binary=str(binary), resource_mib=mib, writes=len(samples),
                median_ms=round(median(normal), 3), trigger_median_ms=round(median(scheduled), 3),
                trigger_ms=[round(x, 3) for x in scheduled], p99_ms=round(sorted(samples)[316], 3),
                max_ms=round(max(samples), 3), max_call=samples.index(max(samples))+1,
                drain_ms=round(drain, 3), checkpoint_bytes=size, commits=metrics.get("commits"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", default=1, type=int)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--binary", type=Path, default=ROOT/"target/release/tieline")
    args = parser.parse_args()
    binaries = [args.binary] if not args.baseline else [args.baseline, args.binary]
    for _ in range(args.rounds):
        for binary in binaries:
            for mib in (0, 8):
                with tempfile.TemporaryDirectory() as work:
                    print(json.dumps(measure(binary, mib, Path(work))), flush=True)
        binaries.reverse()
