# Local IPC benchmarks

Run on Unix with `cargo bench --locked --features agents --bench ipc`.
The harness prints one JSON record per workload. It uses a temporary socket
and starts the server and clients in the same process.

For the comparison below, build the same harness against commit `9f0cef4`
by copying `benches/ipc.rs` and the corresponding `[[bench]]` block in
`Cargo.toml` into a clean checkout of that revision. Build each with
`cargo bench --locked --features agents --bench ipc --no-run`.
Run the two executables with `taskset -c 0-3 <executable> --bench` on Linux,
alternating which goes first in each of seven pairs.

## Results

Each cell gives the median of seven runs, baseline → optimized. Measurements
used Linux x86_64, an Intel Core i9-13900H and rustc 1.100.0. CPU includes
user and system time across all threads. CPU and latency are in microseconds
per operation. Allocation counts include reallocations at their requested
size. Bytes reflect total allocation requests per operation. Live memory
and peak memory require separate measurements.

| Workload | Allocations | Bytes | CPU | Ops/s | p50 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `batch16` | 428 → 188 | 372416 → 188160 | 118.27 → 77.02 | 8455 → 12979 | 117.38 → 76.75 | 119.63 → 78.31 | 131.78 → 87.83 |
| `echo_32` | 16 → 10 | 2388 → 1876 | 15.05 → 14.37 | 88401 → 93046 | 11.16 → 10.97 | 12.96 → 12.30 | 13.84 → 13.32 |
| `echo_16384` | 24 → 10 | 280834 → 34580 | 74.64 → 55.96 | 14044 → 19036 | 70.88 → 51.13 | 82.35 → 63.39 | 94.01 → 70.30 |
| `fanout_1` | 23 → 15 | 91687 → 49855 | 21.14 → 16.29 | 51683 → 68024 | 19.04 → 14.13 | 20.50 → 15.94 | 21.42 → 16.67 |
| `fanout_8` | 130 → 66 | 613602 → 167168 | 163.48 → 100.91 | 6762 → 11329 | 146.81 → 84.89 | 155.65 → 93.12 | 163.56 → 98.53 |
| `coord_16k` | 35 → 20 | 208072 → 19027 | 56.85 → 50.82 | 18850 → 21439 | 53.32 → 45.82 | 63.27 → 50.12 | 74.51 → 60.49 |

Each workload warms up for 100 operations, times 3,000 operations (1,500
for broadcasts), then counts allocations over a separate 100 operations.

- `batch16` dispatches 16 reads in memory and serializes the final response.
  Each result includes escaped characters and multibyte UTF-8.
- `echo_32` and `echo_16384` round-trip strings over a persistent connection.
- `fanout_1` and `fanout_8` time synchronous publication of an 8 KiB string
  with a 32-event history, including reading and decoding every delivery.
- `coord_16k` sends an `agent.find` request with a synthetic 16 KiB
  capability filter over a persistent connection with persistence disabled.

Small request latency is sensitive to scheduling. Treat differences below
one microsecond with caution. These measurements cover local IPC only.

## Memory trade-offs

Persistent sessions reuse a buffer for incoming and outgoing frames. Buffers
larger than 256 KiB are released on the next use. Live broadcasts share
one encoding across matching subscribers. Queued subscribers can extend the
lifetime of those bytes until the last delivery is processed or discarded.
History retains the structured event and replay encodes it on demand.

JSON byte budgets include escaping and punctuation. Generic serializers
still run against a counting writer when their exact output size is needed.
The protocol and model-visible payloads are unchanged.

## Concurrency and saturation

The initial measurements below predate the change to per-session cancellation.
See the [three-way comparison](session-cancellation.md) for updated results.

On Linux, `cargo bench --locked --bench load` defaults to four connections
and 100 scheduled calls/s in total for three seconds. The server library
still defaults to at most 16 connections. Setting `TL_CLIENTS` explicitly
selects a dedicated workload, which is unpaced unless `TL_RATE` is set.
`TL_SWEEP=1` with no `TL_CLIENTS` selects the original saturation suite.
Reserve that suite for a dedicated host with capacity for 2,000 worker
threads and enough file descriptors. It includes the stalled-reader test.

The client opens persistent Unix sockets, verifies one warm-up per connection
and checks that an extra connection receives `Busy`. Each client thread
keeps one echo call in flight, validates the response ID and payload, then
immediately sends another. IDs are distinct across connections and reused
sequentially within each connection. A failed call aborts the benchmark.
The server must return to its original thread and descriptor counts within
five seconds of disconnect and accept another call.

The table reports medians of three 3-second windows per concurrency level,
using 32-byte strings on the same Linux machine as above, with all 20 logical
CPUs available. Each percentile is computed per window. The maximum spans
all three windows. Server CPU and context switches per call come from
`getrusage` in the server process.

| Clients | Calls/s | p50 µs | p95 µs | p99 µs | p99.9 µs | Max ms | CPU µs/call | Switches/call |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 16 | 563166 | 22 | 58 | 88 | 257 | 30.0 | 12.06 | 1.53 |
| 100 | 556259 | 132 | 423 | 910 | 3685 | 32.8 | 15.34 | 1.37 |
| 1000 | 623956 | 1401 | 3971 | 6254 | 11742 | 58.0 | 15.97 | 1.38 |

All 16,055,046 timed calls passed. At 1,000 connections the server used
1,002 threads and 3,004 descriptors. After disconnect it returned to two
threads and four descriptors. Sampled resident memory rose from 2.6 MiB to
17.6 MiB and was still 10.1 MiB immediately after disconnect. Allocator
and thread stack caches can retain memory. RSS excludes kernel socket buffers.

These are closed-loop measurements. A waiting client sends no new work, so
the results cannot predict queue growth under a fixed external arrival rate.
The handler only echoes data. Scheduling, competing processes and the
load generator all affect the result.

### Stalled reader

The explicit saturation suite also publishes 1,000 sequenced 64 KiB strings with a
50 ms write timeout. One subscribed client stops reading. The next publish
starts after the healthy subscriber validates the previous event.
Both modes delivered all 1,000 events in order to the healthy client.

| Delivery | Stalled client removed by event | Worst healthy delivery |
|---|---:|---:|
| Synchronous | 4 | 114.47 ms |
| Queue of four | 9 | 0.79 ms |

A socket write timeout applies to individual writes. A partially completed
frame can require several writes. For latency-sensitive notifications, a
bounded queue isolates the publisher from this delay at the cost of a
delivery worker per subscribed session. A disconnected subscriber needs to
resume from its checkpoint.

### Repeating the checks

```sh
TL_CLIENTS=100 TL_MIXED=1 TL_ROUNDS=40 cargo bench --locked --bench load > mixed.jsonl
TL_CLIENTS=100 TL_NO_IDS=1 cargo bench --locked --bench load > no-ids.jsonl
python3 -B benches/compare_load.py baseline.jsonl candidate.jsonl --tolerance 15
```

`TL_ROUNDS` controls the number of three-second windows for a specified
client count. Set it to 2400 for approximately two hours. Allow extra
time for sorting, sampling and setup between windows. On glibc 2.33+
the records include allocator arena and free space statistics in KiB.
The mixed workload starts each window with a 64 KiB echo per connection,
then sends one large request every 64 calls.

The comparator checks median throughput, p99.9 latency and server CPU per
call for matching workloads with at least three samples. It exits with
status 1 on a regression beyond the supplied percentage. Pick a tolerance
using repeated runs on the target machine. Shared CI checks correctness
and cleanup with 100 connections, including a cancellation pair, in one window. Timing comparisons belong on
a controlled host.

### Mixed traffic and memory

With 100 connections, 40 windows covered 120 seconds of timed load and
55,976,667 validated calls. Median throughput was 466,318 calls/s with
4.18 ms p99.9 latency. Server RSS measured 18,352 KiB after the first
window, peaked at 18,356 KiB among samples and ended at 18,356 KiB.
After disconnect it fell to 11,036 KiB. Other builds ran during part
of this memory test. Use the dedicated echo runs for speed comparisons.
This short run cannot establish long-term memory stability or quantify
fragmentation.

### Cancellation registry experiment

At 100 connections, omitting request IDs yielded 1,238,377 calls/s.
Omitting IDs changes both the wire payload and cancellation tracking.
To separate those effects, a temporary build kept the same requests and
split the shared in-flight map into 32 independently locked maps. It
routed registration, cleanup and cancellation by request ID modulo 32.
Four pairs of three-second runs alternated which build ran first.

| Registry | Calls/s | p99.9 ms | Worst ms | Server CPU µs/call |
|---|---:|---:|---:|---:|
| Shared | 626139 | 3.17 | 20.42 | 14.01 |
| 32 partitions | 1128616 | 1.59 | 43.96 | 7.76 |

The experiment points to contention around the shared registry. The worst
sample increased even as p99.9 improved. Sequential IDs distributed across
partitions favor the prototype. Clients reusing the same IDs can concentrate
on one lock. These echo runs exercise registration and cleanup without
issuing cancellation requests.

See [cancellation registry measurements](registry.md) for a follow-up with
patterned IDs, actual cancellations, fixed arrival rates and tail counts.

## Scaling and scheduler diagnostics

An interrupted Linux sweep before descriptor sharing completed 27
three-second windows. Median throughput was 923k calls/s at 16 connections,
1.069M at 100 and 1.069M at 512. The corresponding median p99.9 values were
0.10, 1.48 and 5.30 ms. Each of those counts had three completed windows.
These numbers include the client generator on the same host. Extra clients
beyond 100 yielded little throughput here. A fixed handler pool can block
cancellation when all workers wait for events. Multiplexing idle connections
would require separate capacity for cancellation and bounded handler work.

The Unix client and server now share a single socket descriptor per endpoint.
With four idle connections the server used four additional descriptors
(previously twelve) and four worker threads. Over two seconds it consumed
158 µs of CPU including measurement overhead. Resource exhaustion at accept
now incurs a 25 ms pause before retrying.

For Linux echo diagnostics, set `TL_SCHED_EVERY=1` to sample every worker
or a larger stride for a subset. This reads the client's and server worker's
Linux schedstat counters around calls. Timings are intrusive. The diagnostic
writes one record per sampled worker to stderr. It excludes scheduled
arrival delays before the call. For calls taking at least 5 ms, it counts
a scheduler majority when one thread spent at least half the call waiting
to run, after subtracting measurement overhead. The two waits may overlap.
Samples with over 100 µs of probe overhead are marked uncertain.

In a four-client, low-priority, single-CPU run at 100 calls/s, 33 of 38
calls taking at least 5 ms met that criterion. This explains delays under
CPU contention in that run. It cannot establish the cause of the earlier
unrestricted peaks.
