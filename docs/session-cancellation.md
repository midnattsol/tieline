# Per-session cancellation

The server uses per-session state. It removes shared map updates from
ordinary calls, including when many clients reuse the same request ID.
For a service dominated by hundreds of simultaneous cancellations from a
single process, the partitioned map performed better.

## How the server tracks requests

A session runs one handler at a time. The server stores its current request
ID and cancellation token in the same slot used by the event sender. A
session joins the directory for its peer PID when it first handles a request
with an ID. It leaves on disconnect. Subsequent requests update only that
session's slot. A control connection that only sends cancel frames stays
out of the directory.

Each handler receives a fresh token. On return or unwind, the request guard
clears the ID before writing a reply. This prevents a delayed cancel for a
completed operation from matching an idle session. Holding a token after
the handler returns cannot cancel a later request. Clients should still
choose distinct IDs across outstanding requests in the same process and
avoid reusing an ID while an earlier cancellation may be in transit.

The cost of cancelling is linear in registered sessions for the calling
PID. A per-session atomic ID lets the scan skip unrelated slots. Before
signalling a match the server verifies the live ID under that slot's mutex,
including for ID zero. A cancel checks each slot in turn. Concurrent requests
may start or finish during the scan. Duplicate IDs live on several sessions
can all receive the signal. Platforms without peer PIDs retain the shared
unknown-PID scope described in [the protocol](tieline-1.md#92-out-of-band-cooperative-cancel).

## Comparison

The 99 windows completed 182,441,575 verified operations, counting each
pair of a blocking request and its cancellation as one operation.

The Linux harness compares three implementations on the same host and
protocol revision. Global is the original shared map, Hash uses 32 maps
selected by a hash of the full PID and ID, and Session uses the design above.
Each workload ran in three independent three-second windows per build. The
first build rotated every round. Measurements are medians of window rates
and percentiles. Maximum latency covers all three windows. One process
drives all clients, so the session scan sees the largest possible group for
each connection count. These are synthetic local workloads on a shared
Intel Core i9-13900H host.

### Saturation

Fixed echoes a 32-byte string with a distinct ID per connection. Same sends
the same ID on all connections. Sequential starts a counter at zero on each
connection. Cancel uses half the connections to start blocking handlers and
half to cancel them after a ready event. Its rate includes setup and its
latency spans the cancel request through both final replies. Handler polling
adds a nominal 50 µs plus scheduling delay.

| Clients and workload | Global ops/s | Hash ops/s | Session ops/s | Global p99.9 ms | Hash p99.9 ms | Session p99.9 ms |
|---|---:|---:|---:|---:|---:|---:|
| 16 fixed | 502433 | 875326 | 884471 | 0.552 | 0.278 | 0.270 |
| 100 fixed | 571474 | 1082475 | 1126768 | 2.767 | 0.981 | 1.071 |
| 1000 fixed | 569900 | 930969 | 971887 | 12.290 | 10.470 | 10.661 |
| 100 sequential | 543984 | 992724 | 1049634 | 3.409 | 1.784 | 0.920 |
| 100 same | 731012 | 718878 | 1159002 | 2.019 | 2.270 | 1.273 |
| 16 cancel | 62602 | 62616 | 62847 | 0.444 | 0.441 | 0.444 |
| 100 cancel | 236522 | 248345 | 266225 | 1.940 | 2.295 | 1.701 |
| 1000 cancel | 237761 | 304655 | 257383 | 12.607 | 7.530 | 9.534 |

With 100 fixed IDs, Session used 7.26 µs of server CPU per call, compared
with 17.32 for Global and 7.79 for Hash. Its latency over 10 ms occurred
8.0 times per million calls, compared with 5.7 and 6.2 respectively.
Maximum latencies were 26.8, 17.4 and 39.8 ms respectively. The higher
capacity and lower typical latency still leave occasional long pauses.

With 1,000 fixed IDs, Session reached a 174 ms maximum against 109.7 ms
for Global and 208.2 ms for Hash. Under continuous cancellation by 500
pairs, Session handled 15.5% fewer operations per second than Hash.
The rate above 10 ms was 867 per million for Session, 403 for Hash and
2,306 for Global. The 1,000-client workload requires an explicit increase
from the default limit of 16 connections.

### Occasional cancellation under load

Background reserves one pair of connections for repeated cancellations.
The other connections issue continuous small echoes with changing IDs. The
harness reports echo throughput separately from cancellation latency. Each
completed cancellation requires both an acknowledgement and a matching
cancelled response. This exercise models concurrent work without assuming
a particular application-level cancellation frequency.

| Clients | Global echoes/s | Hash echoes/s | Session echoes/s | Global cancel p99 ms | Hash cancel p99 ms | Session cancel p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| 100 | 594954 | 1106420 | 1168019 | 0.763 | 0.520 | 0.512 |
| 1000 | 614689 | 922336 | 1008283 | 6.203 | 2.565 | 1.372 |

At 100 connections the session implementation improved echo throughput
by 96% over Global and 5.6% over Hash. Echo p99.9 was 0.819 ms compared
with 2.101 ms for Global and 1.795 ms for Hash. At 1,000 connections,
Session had the highest rate of echoes over 10 ms in this mixed workload
(1,557 per million compared with 1,331 for Global and 952 for Hash).
The advantage depends on which latency threshold matters to the application.

### Scheduled traffic

The paced test schedules exactly 100,000 calls/s across 100 clients. It
measures from scheduled arrival through completion, including delays in
the load generator. Every implementation must return 900,000 verified
responses across its three windows.

| Metric in ms | Global | Hash | Session |
|---|---:|---:|---:|
| p99.9 | 0.207 | 0.245 | 0.207 |
| Maximum | 5.1 | 5.6 | 5.2 |

## Reproduction on Linux

Run each command with the desired build and rotate build order for repeated
comparisons. The default window count is three. Use one window per process
with `TL_ROUNDS=1` to reproduce the rotation. The machine needs sufficient
threads and file descriptors for the [load harness](performance.md#concurrency-and-saturation).

```sh
TL_CLIENTS=100 TL_PATTERN=fixed cargo bench --locked --bench load
TL_CLIENTS=1000 TL_PATTERN=cancel cargo bench --locked --bench load
TL_CLIENTS=100 TL_PATTERN=background cargo bench --locked --bench load
TL_CLIENTS=100 TL_RATE=100000 cargo bench --locked --bench load
```

For background runs the JSON record includes a separate `cancel` object.
Server CPU per echo includes the cost of the concurrent cancellation work.
The comparison script also checks cancellation p99 for this workload.
