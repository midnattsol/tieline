# Cancellation registry measurements

## Scope

This initial study compared a shared map with partitioned maps. The
[follow-up study](session-cancellation.md) adds per-session cancellation,
which the server now uses. The results below describe the earlier builds.

## Saturation

The [Linux load harness](performance.md#concurrency-and-saturation) ran on a
Core i9-13900H with all 20 logical CPUs available. The client and server ran
on the same machine in separate processes. Three 3-second windows per case
used fresh processes with rotating case order and alternating or rotating
build order. They covered 125,011,801 operations across 57 windows including
controls. Results use the median of window rates and percentiles. Maxima
and exceedance counts cover all three windows. Latencies are milliseconds.
Some compilation took place during the sweep. The machine was shared and
the sample of windows is small.

The candidate uses one Rust RandomState per server to select one of 32 maps
from the full key. Registration, cancellation and guard cleanup use the same
map. Each map still checks the exact key. All test connections share a PID.
Each cell lists the original result followed by the candidate.

| Clients and ID pattern | Ops/s | p99 | p99.9 | p99.99 | Maximum | Over 10 ms per million |
|---|---:|---:|---:|---:|---:|---:|
| 16 fixed | 559585 → 862002 | 0.095 → 0.043 | 0.504 → 0.260 | 3.093 → 2.478 | 9.6 → 9.0 | 0.00 → 0.00 |
| 100 fixed | 597777 → 1017843 | 0.774 → 0.463 | 3.228 → 1.893 | 6.237 → 5.539 | 19.1 → 43.6 | 12.91 → 11.12 |
| 100 sequential | 541311 → 1030340 | 0.896 → 0.418 | 3.261 → 2.352 | 6.438 → 6.707 | 19.9 → 52.3 | 23.20 → 29.90 |
| 100 scattered | 569341 → 1008304 | 0.915 → 0.413 | 3.438 → 2.290 | 6.752 → 6.385 | 21.3 → 38.6 | 18.72 → 41.04 |
| 100 stride | 580541 → 1026678 | 0.893 → 0.535 | 3.511 → 1.698 | 6.638 → 4.995 | 24.3 → 58.8 | 17.01 → 11.72 |
| 100 same | 718037 → 702600 | 0.629 → 0.629 | 2.690 → 3.105 | 6.049 → 6.543 | 31.3 → 20.0 | 19.47 → 13.83 |
| 100 cancel | 218870 → 246662 | 0.467 → 0.410 | 2.655 → 2.923 | 5.330 → 5.417 | 24.8 → 17.8 | 1.53 → 3.60 |
| 1000 fixed | 578049 → 866660 | 7.634 → 6.683 | 14.144 → 9.613 | 24.785 → 20.042 | 99.2 → 132.5 | 3875.15 → 1120.53 |

- Fixed gives each connection a distinct constant ID. Sequential uses local
  counters starting at zero. Scattered permutes a counter and connection
  index into a 64-bit ID. Stride assigns multiples of 32. Same reuses 7
  everywhere, which necessarily puts every request on one partition.
- With stride IDs, the earlier modulo prototype reached 592,414 ops/s
  compared with 1,026,678 for the full-key hash. With fixed IDs the two
  reached 1,004,835 and 1,017,843 respectively.
- At 100 clients with fixed IDs, median server CPU fell from 15.3 to
  7.9 µs per call. One of 9,260,342 candidate calls exceeded 40 ms.
  The original had zero over 40 ms in 5,342,837 calls. Scattered IDs
  showed a worse rate over 10 ms despite a better p99.9.
- Cancel uses 50 pairs of connections. A ready event confirms registration.
  Timing starts before sending cancel and ends after reading both the
  acknowledgement and the cancelled reply. The handler checks its token
  every 50 µs plus scheduling delay. Throughput includes setup. All
  4,180,251 cancellations completed. The candidate improved throughput
  while adding 0.268 ms to median window p99.9.

## Matched load and slow calls

At 100,000 scheduled echoes/s, each configuration processed exactly 900,000
requests across three windows. Fixed IDs were used. Timing starts at each
scheduled arrival, including time lost when the generator wakes late or
waits for a previous call on the same connection. Delayed requests catch up
in order. Neither build had a response over 10 ms in these windows.

| Clients | p99.9 ms | p99.99 ms | Maximum ms | Over 5 ms | Already 5 ms late before sending |
|---|---:|---:|---:|---:|---:|
| 16 | 1.730 → 1.596 | 4.826 → 3.516 | 6.8 → 8.2 | 80 → 119 | 71 → 108 |
| 100 | 0.377 → 0.517 | 2.333 → 2.664 | 7.0 → 6.0 | 31 → 3 | 25 → 2 |

The fixed-rate p99.9 varied markedly between runs. With 100 clients the
candidate ranged from 0.278 to 1.359 ms and the original from 0.341 to
1.886 ms. This sample supports a capacity gain under saturation. It cannot
establish a latency improvement at this offered rate.

A separate diagnostic build timed insertion and guard cleanup around the
partitioned maps, including lock acquisition. The client and server logged
intervals of at least 5 ms with a shared monotonic clock and a distinct
fixed ID per connection. Of 9,702,613 saturated calls at 100 clients,
110 took over 10 ms. Three overlapped a logged registry interval.
None of the 11 over 20 ms, including the 46.3 ms maximum, overlapped
one. Smaller intervals are invisible to this test. Thread scheduling,
socket waits and client delays remain possible contributors.
Instrumentation affects timing, so these calls are excluded from the tables.

## Repeating a case

Run on Linux with the same build settings for each candidate.

```sh
TL_CLIENTS=100 TL_PATTERN=stride cargo bench --locked --bench load
TL_CLIENTS=100 TL_PATTERN=cancel cargo bench --locked --bench load
TL_CLIENTS=100 TL_RATE=100000 cargo bench --locked --bench load
```

`TL_PATTERN` accepts fixed, same, stride, sequential, scattered and cancel.
Use an even number of connections for cancel. Set `TL_NO_IDS=1` for the
anonymous echo control. `TL_RATE` is the aggregate number of scheduled
echo calls per second. Omit it for saturation. Each result includes counts
above 5, 10, 20 and 40 ms. Compare these as rates across the total number
of calls. Use `TL_ROUNDS=1` and alternate independent builds to reduce
order effects. The integration test
`cancel_matches_only_live_requests_from_the_same_peer` checks duplicate
IDs, unrelated requests, cleanup, ID reuse and Linux process isolation.
