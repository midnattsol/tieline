"""Local throughput and latency, including Python overhead and one socket per request."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import platform
import sys
import tempfile
import time
import smoke

smoke.BIN = Path(os.environ.get("TIELINE_BENCH_BIN", smoke.ROOT/"target/release/tieline"))
workers = int(sys.argv[1]) if len(sys.argv)>1 else 4
count = int(sys.argv[2]) if len(sys.argv)>2 else 500
assert 1 <= workers <= 12 and 1 <= count <= 2000

with tempfile.TemporaryDirectory() as work:
    path, state = Path(work)/"agents.sock", Path(work)/"data"
    with smoke.serve(path,state):
        client = smoke.Client(path,"alice","test")
        for operation in ("agent.find","agent.progress"):
            def run(i):
                params = {} if operation=="agent.find" else dict(id=str(i),to="bob",text="build")
                start = time.perf_counter_ns()
                client.call(operation,params)
                return (time.perf_counter_ns()-start)/1e6

            start = time.perf_counter()
            with ThreadPoolExecutor(max_workers=workers) as pool:
                timings = sorted(pool.map(run, range(count)))
            elapsed = time.perf_counter()-start
            print(json.dumps(dict(system=platform.system(),machine=platform.machine(),
                workers=workers,op=operation,calls=count,rps=round(count/elapsed),
                p50_ms=round(timings[count//2],3),p95_ms=round(timings[int(count*.95)],3),
                p99_ms=round(timings[int(count*.99)],3),max_ms=round(max(timings),3))))
    with smoke.serve(path,state):
        assert client.call("metrics")["data"]["writes"]==count

        for i in {0, count // 2, count - 1}:
            record = client.call("agent.get", {"id": str(i)})["data"]["message"]
            assert record["text"] == "build" and record["to"] == "bob"
        rows = client.call("trace", cursor=count - 1)["data"]["rows"]
        assert len(rows) == 1 and rows[0]["seq"] == count
