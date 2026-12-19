"""Measure end-to-end wake latency, server CPU and peak RSS under local bursts."""
import json
import os
from pathlib import Path
import resource
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
import smoke

smoke.BIN = Path(os.environ.get("TIELINE_BENCH_BIN", smoke.ROOT/"target/release/tieline"))
rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 100
burst = int(sys.argv[2]) if len(sys.argv) > 2 else 4
if not (1 <= rounds <= 2000 and 1 <= burst <= 32 and rounds * burst <= 2048):
    raise SystemExit("use 1..2000 rounds and bursts of 1..32 up to 2048 total pings")

with tempfile.TemporaryDirectory() as work:
    path = Path(work)/"agent.sock"
    producer = smoke.Client(path, "alice", "test")
    listener = smoke.Client(path, "bob", "test")
    latency = []
    with smoke.serve(path, Path(work)/"state") as daemon, ThreadPoolExecutor(max_workers=burst+1) as pool:
        point = listener.call("agent.snapshot")["data"]
        initial = point["cursor"]
        start = time.monotonic()
        for i in range(rounds):
            def wait(point):
                next_point = listener.wake(point, senders=["alice"], kinds=["ping"], timeout_ms=3000)
                return next_point, time.monotonic_ns()

            waiter = pool.submit(wait, point)
            before = time.monotonic_ns()
            writes = [pool.submit(producer.ping, "bob", f"b{i}_{n}") for n in range(burst)]
            point, ready = waiter.result()
            latency.append((ready-before)/1e6)
            for future in writes:
                assert future.result()["status"] == "accepted"
            # Reconcile the remaining burst before arming another wait.
            point = listener.call("agent.snapshot")["data"]
            assert point["cursor"] == initial + (i+1)*burst
        elapsed = time.monotonic() - start
        peak = None
        if sys.platform == "linux":
            status = Path(f"/proc/{daemon.pid}/status").read_text().splitlines()
            peak = next(int(line.split()[1])*1024 for line in status if line.startswith("VmHWM:"))
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    latency.sort()
    print(json.dumps(dict(rounds=rounds, burst=burst, pings_per_second=round(rounds*burst/elapsed),
        p50_ms=round(latency[rounds//2],3), p95_ms=round(latency[int(rounds*.95)],3),
        max_ms=round(max(latency),3), server_cpu_s=round(usage.ru_utime+usage.ru_stime,3),
        peak_rss_bytes=peak or usage.ru_maxrss*(1 if sys.platform=="darwin" else 1024))))
