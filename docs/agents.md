# Agent coordination

The coordination service advertises transport support in
`describe.manifest.metadata.capabilities`. The optional [field selection](tieline-1.md#75-field-selection)
on `agent.get`, `task.get` and `agent.snapshot` runs after access checks.
For example, `{"op":"agent.get","params":{"session_id":"project","id":"q","fields":["receipt"]}}`
requests only a message receipt. The service-specific `hello` remains available.


See also [durable jobs, capsules, mailbox, Git and tracing](operations.md).

Enable `agents` to run a dedicated local coordination service. The host supplies
a resolver from bearer credentials and peer credentials to a logical identity.
Keep the service alive independently of terminal panes. Reconnecting clients
can use new credentials mapped to the same identity.

```rust
use tieline::{agents, PeerCred, Server, ServerConfig, TransportError};

fn start(
    config: ServerConfig,
    authenticate: impl Fn(Option<&str>, PeerCred) -> Option<agents::Identity>
        + Send + Sync + 'static,
) -> Result<Server, TransportError> {
    agents::bind(config, 512, 4096, authenticate)
}
```

This retains the last 512 notifications across all inboxes and up to 4096
active messages and 4096 tasks per session. The [archive](operations.md#retention)
has its own limit of 4096 messages and 16 MiB of text. Choose limits for your expected payload
sizes. The service returns `busy` at capacity and retains existing records,
including deduplication keys, until pruning or disposal of the store. A new
question requires two free slots. One stays reserved for its answer until
the recipient answers. The coordinator needs at least 4096 frame bytes,
including 2048 bytes reserved for metadata. Small frames use forward pages
for [`describe`](tieline-1.md#7-self-describing-manifest-describe) and shorter
ID lists. Use the SDK `describe` helper to get all operations.
This `bind` variant keeps state in memory. For durable operation, use
`agents::bind_persistent(config, 512, 4096, directory, authenticate)`
with the `persistence` feature. Keep the resolver's set of sessions bounded and use a separate
credential per participant. Close existing subscriptions when retiring an
identity. Authorization runs when subscribing, before event delivery and on each application request. Call `server.revoke_unauthorized()` after changing the resolver to disconnect revoked subscriptions immediately.

## Temporary access

See [local identities and temporary access](access.md) for owner decisions,
automatic policies and handling single-use tickets.

## Silent notifications

See [silent notifications](wake.md) for private pings, filtered waits and
recovery. A ping is stored as a message of kind `ping` with empty text.
Use `agent.ping` with only `session_id`, `id` and `to` for application data.

## Ask, acknowledge and answer

The following frames use illustrative token placeholders. Names and IDs contain
1–128 ASCII letters, digits, underscores or hyphens. The service derives
`from` and the task owner from the resolver. Every application operation except
`describe` and `agent.identity` requires the matching `params.session_id`. Request IDs are independent
of message IDs.

```json
{"op":"agent.question","token":"WORKER","params":{"session_id":"project","id":"q1","to":"lead","text":"May I change the parser?"}}
{"op":"agent.ack","token":"LEAD","params":{"session_id":"project","id":"q1"}}
{"op":"agent.answer","token":"LEAD","params":{"session_id":"project","id":"a1","to":"worker","reply_to":"q1","text":"Yes, keep the public API stable."}}
{"op":"agent.get","token":"WORKER","params":{"session_id":"project","id":"q1"}}
```

- `agent.question`, `agent.blocked`, `agent.progress` and `agent.done` accept
  the same fields. Acceptance stores the message even if the recipient is
  offline. Check recipient names carefully as the resolver authenticates senders
  and does not provide a recipient directory.
- `agent.ack` confirms receipt by the named recipient and emits one notification
  to the sender. A socket write alone never sets `delivered`.
- Only the addressed identity can answer a question, once, back to its author.
  Answering also confirms delivery. The answer has its own receipt.
- Get the message's `generation` from its event or `agent.get`. Pass it to
  `agent.ack` as `generation` or to `agent.answer` as `reply_generation`.
  A stale generation returns `not_found` even if the ID has been reused.
  These checks are optional for compatibility. Avoid recycling IDs.
- Repeating the same send with the same ID returns the current receipt without
  another event. Conflicting reuse within the session fails. Use unique IDs.
- `agent.get` returns the message and current receipt to either participant.
  Status progresses from `accepted` to `delivered` or `answered`. Use
  `answer_id` to fetch an answer. Historical events reflect their original state.
- `agent.pending` lists incoming unacknowledged messages and all unanswered
  questions, including acknowledged questions. It and `task.list` return
  `data.ids` in lexical order, up to 100 at once. Pass the last ID as `after`
  when `data.more` is true or the list contains 100 IDs. This also applies
  to `handoff.pending`, `task.queue`, `grant.list` and the names in `agent.find`.

## Subscribe and recover

Use a dedicated connection. Request exactly `[Identity::inbox()]` for private
messages or `[Identity::inbox(), Identity::changes()]` in that order to include
session-wide task and lease changes. Send commands over a second connection.
The event topic ends in `question`, `answer`, `ack`, `progress`, `blocked` or
`done`. Messages carry the session, sender, recipient and message ID.

```json
{"op":"subscribe","token":"LEAD","params":{"topics":["agent.project.lead.*"]},"cursor":0}
```

Follow the [replay contract](tieline-1.md#1011-ordered-replay).
On first use or after eviction, subscribe live without a cursor, save the
returned epoch and head, and reconcile `agent.pending` and outstanding
`agent.get` calls before checkpointing that head. Deduplicate overlapping
notifications by ID, kind and generation. Check current status before acting on old questions.
If a historical record disappeared after pruning, take a fresh snapshot and
process current pending records before saving its watermark.
After a restart of a memory-only service, restore any externally saved state.
For durable services, resume from the last processed sequence and epoch.

`Session::listen` blocks until a frame arrives and invokes a callback. The
[listener example](../examples/listen.rs) forwards each event and epoch as
NDJSON to stdout. Set `TIELINE_TOKEN` in the listener environment and run
`cargo run --example listen -- SOCKET 'agent.project.lead.*'`. To resume,
append the processed sequence and epoch. The listener exits on disconnect.
A supervising harness can restart it with its saved checkpoint and dispatch
incoming frames to a supported wake-up API. Starting a Codex turn requires
support from that host. The example never executes incoming text.

## Task snapshots

```json
{"op":"task.update","token":"WORKER","params":{"session_id":"project","id":"parser","revision":0,"files":["src/parser.rs"],"progress":"Parser updated","pending_tests":["cargo test"]}}
{"op":"task.get","token":"LEAD","params":{"session_id":"project","id":"parser"}}
```

Create with revision zero. The first writer owns the task. All participants
in the session can read it. Only the owner can replace the snapshot, supplying
the current revision. A stale write fails. Fetch the latest revision after
an ambiguous failure. Set optional `status` to a name such as `active`, `blocked` or `done`.
Omission means `active`. The service publishes `coordination.project.task.changed`
with the ID. Fetch the latest snapshot on receipt.

## Start the CLI

Build with `cargo build --features persistence`. The CLI reads a JSON array
of credentials on stdin. The example creates two independent tokens in a
private directory and starts the server in the foreground on Unix.

```sh
work=$(mktemp -d)
echo "$work"
python3 - "$work" <<'PY'
import json, pathlib, secrets, sys
directory = pathlib.Path(sys.argv[1])
entries = []
for agent in ("worker", "lead"):
    token = secrets.token_hex(32)
    entries.append(dict(session_id="project", agent=agent, token=token))
    (directory / agent).write_text(token)
(directory / "credentials.json").write_text(json.dumps(entries))
PY
target/debug/tieline serve "$work/agents.sock" "$work/state" < "$work/credentials.json"
```

In another shell set `work` to the printed directory. Keep credentials private.
Give each client only its own token. Use a persistent private directory outside
temporary storage for real projects. Restart with the same state and identities.

```sh
export TIELINE_TOKEN=$(cat "$work/worker")
echo '{"op":"agent.snapshot","params":{"session_id":"project"}}' |
  target/debug/tieline call "$work/agents.sock"
target/debug/tieline listen "$work/agents.sock" 'agent.project.worker.*'
```

The CLI reads one complete request from stdin for `call`. The environment token
overrides any token in the request. Server errors print the response and set exit
code 1. For a resumed subscription append the sequence and epoch to `listen`.

## Durable recovery

`agent.snapshot` returns the current `epoch`, `cursor` and the first page of
incoming `messages`, pending `handoffs` and shared `tasks` as IDs. Open a
subscription from that cursor and epoch. Include both topics to observe changes
to tasks. Fetch records by ID. Check `data.more.messages`, `data.more.handoffs`
and `data.more.tasks` independently. When a flag is true or an array contains
100 IDs, continue the corresponding list with its last ID as `after`. The
`more` object is optional. Keep the initial watermark while paging.
Apply overlapping notifications idempotently. Reconcile sent questions by
their saved IDs. A cursor outside the retained window requires another snapshot.

The CLI keeps 512 notifications globally and at most 4096 records per collection
per session. The normal sender limit is 2048 messages under these defaults.
Acknowledgements leave messages in the count until pruning. Replies can
consume reserved slots even at the sender limit. Inspect `sender_messages`
and `sender_limit` in `metrics.data.capacity` for the authenticated sender.
See [message quotas](operations.md#message-quotas) for the two `busy` reasons.

The single writer syncs each transaction to `updates.wal` before acknowledging it.
Recovery loads `state.json` and replays completed transactions. Startup compacts
the store. During operation a background worker checkpoints synced journal
prefixes. A malformed complete record stops startup. A failed
commit stops application requests until restart. Check the last saved state
after an ambiguous failure. Use a private local filesystem with locking and
atomic rename. Back up the entire stopped directory. Both files contain
plaintext application data. The service excludes transport credentials.
Regular writes serialize changed records in the affected session. A checkpoint
still serializes the entire state. See the
[design notes](coordination-design.md).

## Context and task handoff

The following requests assume the task in the earlier example has revision 1.
The client attaches the appropriate token. The owner sends the first two
requests. The recipient fetches the context and accepts the offer.

```json
{"op":"resource.put","params":{"session_id":"project","id":"log","summary":"One test failed","readers":["lead"],"text":"parser::empty failed"}}
{"op":"handoff","params":{"session_id":"project","id":"h1","task":"parser","revision":1,"to":"lead","objective":"Finish parser","completed":["lexer"],"pending":["empty input"],"decisions":["Keep API stable"],"refs":["tieline://project/log"]}}
{"op":"handoff.get","params":{"session_id":"project","id":"h1"}}
{"op":"resource.read","params":{"session_id":"project","ref":"tieline://project/log"},"cursor":0,"max_bytes":4096}
{"op":"handoff.accept","params":{"session_id":"project","id":"h1"}}
```

Only `id`, `task`, `revision`, `to` and `objective` are required for an offer
along with the session. Optional `params.cursor` records a source position for
the recipient. Task files and pending tests remain available via `task.get`.
Omitting `completed`, `decisions` or `pending` copies that list from the
current notes into the proposal. Pass `[]` to clear one. Always name the
references you intend to share. Review the effective proposal in `handoff.get`.
On acceptance the new owner's notes contain only the offered objective,
these three lists and the explicit references. Save any other notes you
need before handing off. Private history and blockers are discarded.

Only the two participants can inspect an offer. A `handoff.get` from a
different participant in the same session returns `denied` with
`data.reason` set to `not_participant`. The mailbox can then reconcile a
reassigned ID while still surfacing a loss of session access. The recipient can use
`handoff.pending` or `handoff.decline`. The owner can use `handoff.cancel`.
Acceptance rechecks the owner and revision and increments the revision once.
An intervening update makes the offer `stale` in reads and retries and
removes it from the pending list. Supply the returned `generation` when
getting, accepting, declining or cancelling an offer to guard against ID
reuse. Repeating the same decision returns the existing record.

Resources are UTF-8 strings. The first `resource.put` sets the summary and
reader list. Set `more:true` for a partial upload. Send the next chunk under
the same ID with top-level `cursor` equal to the returned byte count. The last
chunk seals the resource. Only its author can see an unsealed upload.
Both participants must be able to read each sealed reference when the handoff is offered and again when it is accepted. A failed access check leaves the offer pending.
`resource.info` returns metadata. `resource.read` returns a forward slice,
the next byte cursor and `data.more`. Use a budget large enough for the next
Unicode character. The default is 4096 bytes and the maximum is 32768 bytes.
The frame budget may further reduce a page to allow for JSON escaping.
The resource limit is 8 MiB per author and 16 MiB total per session.

## Capabilities, leases and waits

```json
{"op":"agent.register","params":{"session_id":"project","capabilities":["rust","review"],"status":"available","ttl_ms":60000}}
{"op":"agent.find","params":{"session_id":"project","capabilities":["rust"],"status":"available"}}
{"op":"lease.acquire","params":{"session_id":"project","resource":"src/parser.rs","ttl_ms":30000}}
{"op":"lease.renew","params":{"session_id":"project","resource":"src/parser.rs","ttl_ms":30000,"fence":1}}
{"op":"lease.release","params":{"session_id":"project","resource":"src/parser.rs","fence":1}}
{"op":"wait","params":{"session_id":"project","any":[{"event":"agent.answer"},{"event":"build.failed"},{"task":"parser","status":"done"},{"free":"src/parser.rs"}]},"timeout_ms":60000}
```

- Registration uses the authenticated name. Refresh it before expiry or call
  `agent.unregister`. `agent.find` matches all requested capabilities and returns
  up to 100 names in `agents` with optional `after` pagination. `agent.info`
  accepts `name`. Presence is self-reported.
- TTLs range from 1 to 3600000 milliseconds. Use the actual returned `fence`
  for renewal and release. A new acquisition gets a fresh number. Check
  `lease.get` before editing. Participants must agree on exact resource names.
  Leases are cooperative. The server emits `lease.changed` and `lease.free`
  on the session topic. To release a lease on task completion or accepted
  transfer, include `"task":"parser"` in `lease.acquire`. The caller must own
  the active manual task and the file must be listed when acquiring it.
  Only acquisitions linked to that task are released. Omitting `task`
  creates an independent lease. A successor acquires its own leases.
- `wait` accepts 1–32 alternatives. Event conditions start at the current head
  unless a top-level cursor is supplied. Include `params.epoch` on resume.
  Event matches use sequence order, followed by currently true state conditions
  in request order. The response includes the zero-based `index`, epoch and
  cursor. The default deadline is 30 seconds, capped at 10 minutes. Use a
  longer client timeout and a separate connection for cancellation.
- Send custom events with `agent.signal` and the usual message fields plus
  `event` such as `build.failed`. The private inbox topic ends in
  `signal.build.failed`. The prefixes `agent.`, `task.` and `lease.` are reserved.
  A build tool must emit this signal itself.
