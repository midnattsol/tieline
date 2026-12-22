# Operating Tieline coordination

Start with the [local daemon](agents.md#start-the-cli). The commands here
assume `target/debug` is on PATH, `TIELINE_SOCKET` names its socket and
`TIELINE_TOKEN` holds one participant's credential. Except for identity lookup, each application operation
requires `params.session_id`. Examples omit the token because `tieline call`
adds it from the environment. The two local tools install with
`python3 -m pip install ./sdk/python` on Unix.

## Compatibility and recovery

```json
{"op":"hello","params":{"versions":["tieline/1"],"require":["queue","persistence"]}}
```

Check the returned protocol, capabilities, history and maximum frame length.
Unsupported requirements return `invalid_request`. The handshake is optional.
Use `describe` for operations. The [common API vectors](../conformance/agents.json)
exercise this profile against the Rust CLI, Python client and TypeScript client.
The runner creates a private test session with two identities.

Use `Client::follow` in Rust or `client.follow` in Python and TypeScript for
automatic subscription recovery. Consumers advance the cursor after returning
from the callback or requesting the next item. Save the epoch and sequence
externally for process restarts. Eight consecutive transient errors exhaust
the retry budget. Expired cursors and changed epochs require a new snapshot.
Clients do not automatically repeat writes. Identifiers must be stable across retries.

## Work queue

```json
{"op":"task.enqueue","params":{"session_id":"project","id":"compile","objective":"Compile library","priority":5,"max_attempts":3,"backoff_ms":1000}}
{"op":"task.enqueue","params":{"session_id":"project","id":"review","objective":"Review result","depends":["compile"],"capabilities":["rust"]}}
{"op":"task.claim","params":{"session_id":"project","key":"worker-request-17","ttl_ms":30000}}
{"op":"task.heartbeat","params":{"session_id":"project","id":"compile","fence":1,"ttl_ms":30000,"detail":"Linking"}}
{"op":"task.complete","params":{"session_id":"project","id":"compile","fence":1,"detail":"Passed","_meta":{"correlation":"build-17","parent":"compile","tokens":100}}}
```

Use the fence returned by the claim. The following rules apply.

- Enqueue uses the job ID as its deduplication key. Changing the specification
  under the same ID fails. Dependencies must already exist and must finish
  successfully. A dead dependency blocks its dependents until it is retried.
- Claim selects the highest priority eligible job. Equal priorities use
  durable enqueue order. An explicit `task.retry` puts a dead job at the
  end of its priority group. Supply `id` to target one.
  Workers must have all required capabilities in a live registration.
  No eligible work returns `not_found`. At most eight jobs run per session
  and two per agent. A stable optional `key` replays the same active claim
  for that worker. Use a fresh key for each new attempt.
- Heartbeats extend the deadline. Failure, abandonment or a missed heartbeat
  schedules exponential backoff capped at one hour. The default is three attempts.
  `task.fail` and `task.abandon` take the same fields as completion. Only a
  current worker with the matching fence can change a running job. Repeating
  the same successful completion is safe.
- Inspect with `task.inspect` and `id`. Filter `task.queue` by `status` and
  paginate using `after`. States are `queued`, `running`, `delayed`, `done`
  and `dead`. Only the creator can `task.retry` a dead job. Watch
  `coordination.project.task.changed` or use `wait` to avoid polling.
- The daemon coordinates claims. A worker runs the actual job. Execution is
  at least once under retries. Protect external side effects with idempotent
  operations. Queued tasks cannot also be reassigned with `handoff`.

## Retention

`maintenance.prune` takes an inclusive UTC cutoff in Unix milliseconds.
It removes the caller's completed or dead jobs without dependents, delivered
informational messages and unfinished uploads up to the cutoff, plus eligible
past-deadline grants. These defaults also apply when adding any flag below.

Ordinary pruning also archives resolved pairs when the caller asked the
question, acknowledged its answer and both messages were created by the
cutoff. The pair leaves active quotas together. `agent.get`, receipts,
generations, access checks and duplicate detection continue to work.
The archive holds up to the configured per-collection limit in messages and
16 MiB of UTF-8 message text per session. A pair that does not fit remains
active. No earlier pair is evicted. The result reports the number of messages
moved in `archived` and sets `archive_full` if any eligible pair did not fit.
`messages` counts actual removals only.

| Opt-in flag | Additional records retired |
| --- | --- |
| `answered` | Delete eligible question and answer pairs belonging to the asker from both the active set and the archive. |
| `closed_handoffs` | The caller's accepted, declined, cancelled and stale offers by last stored update. |
| `done_tasks` | The caller's completed manual tasks and their notes, unless an offer or a linked lease still refers to them. |
| `sealed_resources` | The caller's sealed resources with no remaining reference in notes, offers or grants. |

```json
{"op":"maintenance.prune","params":{"session_id":"project","before_ms":1700000000000,"answered":true,"closed_handoffs":true}}
```

Choose a cutoff older than the retry window and export anything you still
need. Removing records releases deduplication keys. Keep IDs unique and
include generation checks when acting on historical notifications. Pruning
does not erase copies in replay, backups or external systems.

## Portable context

```json
{"op":"context.set","params":{"session_id":"project","task":"parser","revision":1,"notes":{"objective":"Finish parser","decisions":["Keep API"],"tests":["unit passed"],"questions":["Who handles errors?"],"max_tokens":800}}}
{"op":"context.read","params":{"session_id":"project","task":"parser","priority":["blockers","decisions"],"level":2,"max_tokens":250,"bytes_per_token":3}}
```

Only the task owner can access the notes. Setting them replaces the previous
notes and increments the task revision. The budget applies to serialized
`data.context`. The server estimates tokens by dividing UTF-8 bytes by a
configurable ratio from 1 to 8, rounded up. This is a deterministic estimate,
not an exact tokenizer. Whole fields are included in priority order if they fit.
The levels are cumulative. Explicit priorities can promote fields from any level.

| Level | Added fields |
| --- | --- |
| 0 | id, status, revision |
| 1 | objective, progress |
| 2 | blockers, errors, decisions, questions |
| 3 | pending, pending_tests, files, tests, refs |
| 4 | completed, history |

```sh
umask 077
tieline capsule export "$TIELINE_SOCKET" project parser > parser.tl
tieline capsule import "$DEST_SOCKET" other_project < parser.tl
```

Use the destination credential for import. A capsule is a single task and
its curated notes in `tieline-capsule/1` format. It excludes transport tokens,
grants, leases, ownership, queue claims and full conversation logs. References
are inert strings and referenced content stays at its source. Review free text
for secrets before sharing. Import refuses an existing task ID and starts an
active task at revision one under the importing identity. The export limit
is 240000 serialized bytes, further limited by the configured frame budget.
Treat file names and free text as untrusted data.

## Mailbox and activation

```sh
tieline-mailbox project worker "$HOME/.worker-mail" /absolute/path/to/adapter
```

The foreground listener reconciles pending messages and transfers, then follows
the private inbox. It keeps a locked checkpoint directory. A fixed executable
receives a JSON notification on stdin. The listener strips Tieline environment
variables from the child. Exit zero confirms delivery for messages. It never
automatically accepts a transfer or answers a question. Without an executable
it prints notifications without acknowledging them. The default kinds are
question, blocked, answer, handoff and done. Use `--kinds` with a comma-separated
list and repeat `--allow-from` to restrict senders. Include `grant` explicitly
to reconcile pending owner decisions through `grant.list` and `grant.get`.
The listener rechecks the sender, kind, current status and generation or
grant revision. A pruned historical item triggers fresh reconciliation before
advancing the cursor. A missing item during a pending scan is skipped.
Changing kinds, the sender allowlist or whether an adapter is enabled causes
a pending scan on the next start, even with no new events. The first use of
an older checkpoint preserves its cursor and records the current filters.

A failed adapter gets three attempts with a 60-second timeout each. Inspect
`failed-*.json` in the private directory after exhaustion. To retry a failed
delivery, verify its current status and pass the saved frame to the trusted
adapter. Consumers should deduplicate by message ID, generation and kind because a crash
between execution and acknowledgement can cause a repeat.

For an existing session, see [explicit session resume](wake.md#resume-an-existing-provider-session).

Optional command presets without `--resume-session` start a separate read-only review turn. They require
an explicit sender allowlist. Invoking a preset can send notification content
to the configured provider and incur charges. It does not resume a particular
interactive pane. Run only in a trusted working directory with credentials you
intend to use. The provider's answer goes to stdout.

```sh
tieline-mailbox --client codex --allow-from lead project worker "$HOME/.worker-codex"
tieline-mailbox --client claude --allow-from lead project worker "$HOME/.worker-claude"
```

## Reviewed workspaces

Run from the target Git repository with a checked-out branch. Each transaction
uses its own detached worktree. Only the local operator can invoke commands.
Use trusted code because a worktree shares Git metadata and is not a sandbox.

```sh
tree=$(tieline-workspace begin parser)
# Edit inside the printed directory, then propose all nonignored changes.
tip=$(tieline-workspace propose parser)
tieline-workspace diff parser
tieline-workspace validate parser cargo test
tieline-workspace commit parser "$tip"
tieline-workspace rollback parser
```

Commit requires a clean checkout, unchanged base and branch, exact validated
hash and a fast-forward. The helper serializes transactions per checkout and
passes `--no-overwrite-ignore` to Git. A tracked addition that collides with
a local ignored file stops integration. Other Git clients do not take the
helper's lock. A competing update requires a fresh review. Rollback
removes a clean transaction worktree and archives the proposed commit under
`refs/tieline/archive/`. It refuses unreviewed changes and ignored files.
Preserve or remove build outputs before cleanup. Rollback never undoes
already integrated changes on the main branch.

## Trace and metrics

`tieline trace "$TIELINE_SOCKET" project` prints a chronological NDJSON replay
of retained write metadata. The `trace` operation supports `cursor` and
`params.correlation`. It returns up to 100 rows per page. The trace cursor
is separate from event sequences. The service retains 1024 rows per session.
Task, registration and lease operations are shared. Other rows are visible
only to the actor. No message bodies are logged. `_meta.correlation` and
`_meta.parent` are caller-provided labels. `duration_us` measures handler
processing before persistence. `metrics` reports write attempts, errors and
caller-reported token counts. Reads and unauthenticated requests are excluded.

`metrics.data.capacity` includes active `messages`, `archived_messages`,
`archived_text_bytes`, `archive_text_limit`, other collection counts, the
per-collection limit, reserved answer slots and resource bytes. Add `"sizes":true` for
`session_json_bytes`. It serializes the session for sizing and can be costly.
Add `"timings":true` on a persistent server for `commits`, a rolling window
of up to 256 samples per session. Check `lock_wait_us`, `wal_bytes`, `sync_us`,
`append_us` and `checkpoint_requested_us` for sample count, p50, p99 and max.
The last group measures commits requesting a checkpoint. The asynchronous
worker may still be running after the reply.

### Message quotas

For a `busy` reply to a message send, check `Response::error_reason()`
in Rust, `ProtocolError.reason` in the SDKs or `data.reason` on the wire.
The `metrics` operation reports the following values in `data.capacity`.

| Reason | What to check |
| --- | --- |
| `sender_quota` | `sender_messages` counts the caller's active messages, including acknowledged ones. The normal `sender_limit` is half of `per_collection` rounded up, with a minimum of 8. |
| `session_capacity` | Check `messages` and `answers_reserved` against `per_collection`. A question needs two free slots. The session check takes precedence when both limits apply. |

With the defaults, a sender with 2048 acknowledged messages and zero
pending can reach its limit while the session has used only 2048 of 4096
slots. An answer can still use its reserved slot and take the sender above
the normal limit. [Pruning](#retention) eligible records frees space.
Archived messages no longer count toward either active limit.

## Reproduce the checks

```sh
cargo test --all-features
cargo build --features persistence
python3 -B sdk/conformance.py
python3 -B sdk/check_workflows.py
cargo build --release --features persistence
python3 -B sdk/benchmark.py 4 500
python3 -B sdk/benchmark_checkpoints.py --rounds 5
cargo run --quiet --example mcp_catalog --features mcp-bridge
```

The benchmark uses a new Unix socket per call and includes Python overhead.
Set `TIELINE_BENCH_BIN` to an alternative release binary to compare builds.
The script starts each run with an empty store and verifies the write count,
sampled messages and last trace sequence after killing and restarting the server.

On Linux x86-64, three alternating runs per build with four workers and
500 calls per operation gave these medians for durable `agent.progress` writes.

| Measurement | Full JSON comparison | Changed records |
| --- | ---: | ---: |
| Calls per second | 437 | 6189 |
| Median latency | 8.704 ms | 0.542 ms |
| 95th percentile latency | 17.640 ms | 0.997 ms |

A separate 2000-write run reached 6195 calls/s with a 1.32 ms p95.
Storage, payload sizes and checkpoint costs affect these results. The
benchmark measures the local service and client together.

### Checkpoint interference

Pass `--baseline /path/to/older/tieline` to alternate two release binaries.
Each run writes a resource in session A and 320 pings in B, opening a new
socket per request. It waits for the final checkpoint and checks both
sessions after restart. With an 8 MiB resource, the following medians came
from five runs per build on one Linux x86-64 host.

| Session B, milliseconds | Synchronous at `8c69317` | Background |
| --- | ---: | ---: |
| Ordinary write median | 0.306 | 0.254 |
| All writes p99 | 17.635 | 0.737 |
| Maximum per run | 18.662 | 1.291 |
| Time after last reply to confirm compaction | 0.518 | 38.138 |

The last row includes a metrics call and waiting for an empty journal.
This work moved off the response path. Every acknowledged mutation still
requires a synced journal write. The control with an empty resource gave
0.363 ms and 0.398 ms for ordinary writes, respectively. Results depend on
the machine and storage.

### MCP catalog

The example emits `initialize` and `tools/list` responses for three synthetic
services with 20 operations each. Join `result.instructions` and the two
`result.tools[].description` strings with LF. With `gpt-tokenizer` 3.4.0
and `o200k_base` this fixture went from 20,256 bytes and 5,250 tokens at
`8c69317` to 1,706 bytes and 590 tokens. Complete JSON-RPC frames with LF
went from 22,239 to 3,561 bytes. Schema lookups, subsequent calls and the
host's prompt formatting have their own costs.
