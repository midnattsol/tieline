# Local identities and temporary access

One coordinator can serve independent tools, embedded agents and human-operated
clients. The server resolves a credential to a session and a participant. The
address `project/builder` is meaningful at that coordinator only. Copying it
does not transfer a credential. Keep names stable and avoid reassigning them
while persisted state references them. There is no cross-node trust or routing.

## Try it with two local clients

Start the [coordination service](agents.md#start-the-cli) and give each
client its own TIELINE_TOKEN and the same trusted TIELINE_SOCKET. The examples
use participants named reviewer and builder in session project.

The reviewer can request five minutes of access to the build index.

```sh
tieline whoami
tieline access request project/builder index inspect 300 r1 "Check the build"
```

The builder can inspect and approve the request, then revoke it. Replace the example revision with the value from the record you reviewed.

```sh
tieline access list
tieline access get r1
tieline access approve r1 42-1723000000-1
tieline access revoke r1 42-1723000000-1
```

The owner can also grant access directly or install a temporary rule to
approve future matching requests automatically.

```sh
tieline access create reviewer logs read 300 g1
tieline access policy reviewer index inspect 900 policy1
tieline ping reviewer build_42
```

The CLI accepts bare names and session-qualified addresses. It resolves
identity and performs the action over the same connection. It rejects a
different session. Use unique IDs per operation and reuse them only for
retries. Keep confidential information out of CLI reasons and arguments.

## Host contract

Use `hello` with `require:["grants"]` to check support. The following frames
omit the transport credential. The optional `session_id` on `agent.identity`
must match the credential when supplied. All grant calls require it.

```json
{"op":"agent.identity","params":{}}
{"op":"grant.request","params":{"session_id":"project","owner":"builder","id":"r1","resource":"index","action":"inspect","ttl_ms":300000,"reason":"Check the build"}}
{"op":"grant.get","params":{"session_id":"project","id":"r1"}}
{"op":"grant.approve","params":{"session_id":"project","id":"r1","revision":"42-1723000000-1"}}
{"op":"grant.check","params":{"session_id":"project","subject":"reviewer","resource":"index","action":"inspect"}}
```

The requester sends the first two frames. The owner sends the remaining
frames. The server derives the requester or owner from the authenticated
identity. A request returns a record containing `revision`, `spec`, `owner`, `subject`,
`origin`, `status`, `policy_id` and `expires_ms`.

- Approval, denial and revocation require both the ID and the opaque
  `revision` of the reviewed record. Keep the revision with the decision.
  Reusing a pruned ID creates a new revision. If a decision is stale,
  review the new record before submitting a fresh decision.
- `grant.request` starts pending unless an exact policy applies. A reason is
  optional, limited to 512 UTF-8 bytes and untrusted. Owners can use
  `grant.approve` or `grant.deny` on pending requests. Use `agent.question`
  or `agent.blocked` to exchange additional feedback.
- `grant.create` issues an active grant. `grant.policy` installs a rule.
  Both take the same fields as a request with `subject` replacing `owner`.
  The rule itself conveys no access. Matching requires the exact owner,
  subject, resource and action. The requested duration must fit within
  the configured duration and the result expires by the rule's deadline.
- `grant.revoke` ends an active grant or rule. Revoking a rule also revokes
  its active derived grants. Other independent grants remain effective.
  Expiry is checked at use. TTL starts on creation, including time spent
  waiting for approval, and ranges from 1 to 3600000 milliseconds.
- `grant.list` returns up to 100 visible IDs. Pass the last ID as `after`
  for another page. Only the owner and subject can inspect a record.
  `agent.wake` includes grant changes by default. A host should list its
  grants after reconnecting, after a wake or after losing event history.
  Expiration does not require an event. Schedule UI refresh at the deadline.
- Repeating the same creation ID and fields returns the current record
  without extending expiry. Conflicting reuse fails. The per-session record
  limit applies. Either participant can prune past-deadline records with
  `maintenance.prune`. Pruning also releases deduplication IDs.

### Where enforcement happens

For a sealed `tieline://project/log` resource, the server verifies ownership
and accepts only the `read` action. It checks access on every info request,
read page and handoff reference check. The original owner and static
`readers` retain independent access. Use an empty static reader list when
a participant needs revocable access.

For external tools, choose an opaque resource ID unique to the resource
lifetime. Local IDs and action names accept 1–128 ASCII letters, digits,
hyphens or underscores. The host must authenticate the caller using its own
trusted session mapping, select the resource and action from the actual
operation, and check as the owner immediately before acting.

```python
if not host.allows(authenticated_subject, "index", "inspect"):
    raise PermissionError("Index access required")
```

Deny on errors. Never trust a subject, cached approval or check result sent
by the requester. Apply the host's own restrictions too. Recheck before
subsequent stream deliveries. The coordinator cannot terminate independent
external operations or retract bytes already delivered. An application can
use a grant to authorize a specific action without exposing arbitrary input,
command execution or a terminal.

### Embedding

The CLI and the `*_authorized` bindings revalidate both `wait` and
`agent.wake` replies. For compatibility with existing single-use tickets,
`agents::bind` and `bind_persistent` retain host-side revalidation for
`wait`. They call the resolver twice for `agent.wake`. For single-use
request tickets implement
`agents::Authorizer` and call `bind_authorized` or `bind_persistent_authorized`.
Consume the ticket in `resolve`. In `revalidate` check the original session
generation against the host's live mapping before returning a wake response.
Keep that binding until the RPC finishes. Ordinary event subscriptions still
need repeatable authentication. Use [silent wakes](wake.md) for a one-shot
request adapter. A host can show the same request as an interactive approval
or handle it under an owner-issued policy without any visible prompt.
