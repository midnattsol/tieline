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
- Claim selects the highest priority eligible job. Supply `id` to target one.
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
- `maintenance.prune` takes a UTC `before_ms` cutoff. It removes the caller's
  completed or dead jobs without dependents, delivered informational messages
  and unfinished resource uploads up to the cutoff. Questions and answers
  remain linked. Pruning releases deduplication keys. Avoid reusing IDs.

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
is 240000 serialized bytes. Treat file names and free text as untrusted data.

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
list and repeat `--allow-from` to restrict senders.

A failed adapter gets three attempts with a 60-second timeout each. Inspect
`failed-*.json` in the private directory after exhaustion. To retry a failed
delivery, verify its current status and pass the saved frame to the trusted
adapter. Consumers should deduplicate by message ID and kind because a crash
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
hash and a fast-forward. A competing update requires a fresh review. Rollback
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

## Reproduce the checks

```sh
cargo test --all-features
cargo build --features persistence
python3 -B sdk/conformance.py
python3 -B sdk/check_workflows.py
cargo build --release --features persistence
python3 -B sdk/benchmark.py 4 500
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
