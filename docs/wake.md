# Silent notifications for local tools

A participant can be a build watcher, a review tool, an editor or an agent
adapter. No terminal, model provider or UI is required. Choose the delivery
guarantee before choosing the transport operation.

| Need | Producer | Consumer |
| --- | --- | --- |
| Refresh current state while connected | EventBus::publish_latest | Subscribe, then read the current state |
| Notify a specific participant across disconnects | agent.ping | agent.wake and reconcile the inbox |
| Request feedback | agent.question or agent.blocked | agent.wake, agent.get and optionally agent.answer |
| Assign work with retries and ownership | task.enqueue | task.claim, heartbeat and complete |

## A standalone service

Use the default library features. A watcher can publish an invalidation on a
topic scoped to the resource, with a bounded delivery queue. The service must
authorize both subscription and the subsequent read. Keep confidential data
out of topic names and check visibility on replay too.

```rust
let bus = tieline::EventBus::with_history(256).with_delivery_queue(32);
// Retain the bus attached to the server and reuse it across updates.
bus.publish_latest("build.changed", "library", serde_json::json!({"id":"library"}));
```

The key groups unsent updates on a connection. Retained history still sees
every publication. Use a change publisher to suppress identical samples at
the source. Refresh state on reconnect if a replay gap occurs. No coordination
daemon is required for this path.

## A private inbox

Use a coordination service with nonzero history. Check for `wake` in
`hello` or `agent.wake` in the manifest. Only the server needs the
`agents` feature. Enable `persistence` for restart recovery. Give each
participant a separate credential bound to the same session by the host.
The server resolves the sender and inbox owner from the caller's identity.

A tool writes its result first, then sends one ping with a stable message ID.
Reuse that ID for retries. A ping has no user text, command or permission.
It uses the regular mailbox capacity, receipts, deduplication and pruning.
An accepted ping can target an offline name. It does not prove a listener exists.

```json
{"op":"agent.ping","params":{"session_id":"project","to":"reviewer","id":"build_42"}}
```

A listener first calls `agent.snapshot`, processes pending work, then passes
the snapshot epoch and top-level cursor to a cancellable wait. Example frames
omit the token. Set the client deadline above the wait timeout.

```json
{"op":"agent.wake","cursor":12,"timeout_ms":30000,"params":{"session_id":"project","epoch":"example","from":["builder"],"kinds":["ping"]}}
{"ok":true,"data":{"epoch":"example","cursor":19}}
```

The result contains only a checkpoint. A single response covers all matching
notifications through that cursor. No message is consumed. The filter selects
what wakes the caller, not what the caller may access. Use separate checkpoints
for different filters. Changing a filter requires a fresh reconciliation.

- Default kinds are grant, ping, question, answer, blocked, done and handoff.
  Progress, signal and ack require explicit selection. Signal covers all
  named signals. Use ordinary subscriptions when every event matters.
- The optional `from` list accepts 1–64 authenticated names. The optional
  `kinds` list accepts 1–10 entries. Both match within the caller's inbox.
- On wake, page through `agent.pending` and `handoff.pending` with `after`.
  Check `grant.list` for permission changes. Fetch records, recheck sender and kind, and apply local policy. Acknowledge
  handled messages with `agent.ack`. Unanswered questions can remain pending
  after acknowledgement. Inspect receipts separately for delivery status.
- Save the returned checkpoint after reconciliation. Retry timeouts with the
  same checkpoint. For `invalid_request` with `data.reason` equal to
  `stream_reset`, `cursor_expired` or `cursor_future`, take a fresh snapshot
  before reconciling. Only pending work can be recovered this way. Preserve
  other errors, including authorization failures.
- An adapter can set a local dirty flag while a worker is busy. Drain pending
  work before sleeping again. Deduplicate side effects by ID across retries.
  No wake call prints to the display, writes a PTY or starts a model turn.
  An offline process needs a running host or supervisor to start it.
- Treat requests for access as untrusted input. An answer or acknowledgement
  cannot change permissions. Only the resource host can authorize an operation.
  Use an explicit policy before starting paid turns or running external tools.

## Client examples

The two clients below have separate session credentials. The receiving host
keeps the checkpoint and decides when to schedule work.

```python
point = reviewer.call("agent.snapshot")["data"]
# Reconcile pending work before sleeping.
builder.ping("reviewer", "build_42")
point = reviewer.wake(point, senders=["builder"], kinds=["ping"])
```

```typescript
await builder.ping("reviewer", "build_42");
const next = await reviewer.wake(point, { senders: ["builder"], kinds: ["ping"] });
```

```rust
let ping = tieline::Request::ping("project", "reviewer", "build_42").with_token(builder_token);
let wake = tieline::Request::wake("project", epoch, cursor)
    .with_timeout_ms(1000).with_token(reviewer_token);
```

See [the restart test](../sdk/smoke.py) and [the Node receiver](../sdk/smoke.mts)
for a working cross-process exchange. The [mailbox adapter](operations.md#mailbox-and-activation)
is a separate full-frame consumer. It ignores pings by default.


## Resume an existing provider session

For an explicitly selected local Codex or Claude session, the optional
Unix listener can coalesce pending pings into one provider turn.

```sh
tieline-mailbox --client codex --resume-session "$SESSION_UUID" --allow-from builder project reviewer "$HOME/.reviewer-mail"
```

Select `--client claude` for Claude. Use a provider CLI supporting the
specified resume options and a dedicated, idle session in a trusted working
directory. This mode handles only pings from allowed senders. It ignores
the normal full-message kind selection. It uses a fixed review prompt and
strips TIELINE_* environment variables. Provider output replaces
`last-report.txt` inside the private directory. No PTY input is synthesized.
This starts a provider turn, which can use saved conversation context,
contact an external service and incur charges. It does not attach to an
existing interactive display. A failed provider invocation stops the listener
and leaves pings pending. Restart after correcting the failure. A crash
before acknowledgement can repeat a turn.

## Measure local delivery

```sh
cargo build --release --features persistence
python3 -B sdk/benchmark_wake.py 150 1
python3 -B sdk/benchmark_wake.py 150 8
```

The benchmark schedules a wait, submits a burst of durable pings, measures
time to the first wake and reconciles the checkpoint before the next burst.
It includes Python scheduling and fresh Unix connections. Throughput includes
reconciliation. Server CPU and peak RSS cover the daemon lifetime. No provider
process runs. A burst can arrive before the wait is parked.
