# Resumable coordination design

## Invariants

A logical identity belongs to one session. The host resolves credentials on
each request. Reconnecting with another process keeps access to the same inbox.
Only a task owner can propose a transfer. Acceptance checks the task revision
again and moves ownership in the same commit. A stale offer cannot overwrite
newer work. Context belongs to the two participants. Shared resource references
are opaque keys, never filesystem paths.

Coordination runs above the existing NDJSON transport. Keep related
operations in one optional agents service so a transfer can atomically update
tasks, leases and inboxes. Disk storage is an additional feature. Keep the
default library free of a database and async runtime. Native transport
bindings use `libc` on Unix and `windows-sys` on Windows.

## Commit and recovery

At startup the coordinator validates the frame limit and catalog, then
recovers an existing store under its writer lock. It applies the proposed
history limit in memory. The transport reserves the socket or pipe and
starts a waiting listener before the coordinator publishes a checkpoint
or resets the journal. New stores are created only after binding succeeds.
Lease expiry, requests and subscriptions wait for initialization to finish.

Serialize mutations and assign a global notification sequence under the same
lock. In durable mode a single writer appends a synced NDJSON transaction
with a sequence, epoch, session patches, new events and replay window length.
Append-only text updates store the added suffix. After sync, the full batch
enters replay history before the state lock is released and waiters wake.
Queue delivery and subscriber authorization run outside this critical section.
This keeps a cursor returned by a wait eligible for replay under the same
retention rules as a snapshot.

At each multiple of 64 transactions, after another 4 MiB of journal writes,
or on the first write after 60 seconds, the writer requests a checkpoint.
One worker reads the previous snapshot plus an immutable synced prefix. It
serializes the new state outside the application lock, syncs a temporary
file and atomically replaces `state.json`. It then takes the journal lock
and copies the newer suffix to a synced replacement for `updates.wal`.
Directory changes also sync on Unix. A crash between replacements leaves a
valid snapshot plus the older journal. Subsequent requests coalesce. At
12 MiB of outstanding journal data or before exceeding 256 outstanding
transactions the writer waits for compaction. One large transaction can
cross the byte threshold.

Recovery skips only the contiguous prefix covered by the initial snapshot.
It ignores a final line missing its newline. Invalid complete entries,
duplicate or discontinuous transactions, and a missing required journal
stop recovery. The first open of a legacy store records the requirement.
Files contain plaintext. Keep the whole directory private.

The runtime tracks changes to keys in the affected session. It records scalar
counters separately and rebuilds per-sender quotas on recovery. Acknowledgements
only update receipt fields. Archiving stores two IDs in a separate index and
keeps the original bodies in place. Recovery checks both links and receipts
before excluding those messages from active quotas. Resource appends only write the new UTF-8 suffix
and metadata. Full snapshots still serialize all sessions and the retained
notification tail. Timer-driven commits can affect multiple sessions.
Journal entries retain the same patch format and sync before acknowledgement.
A storage failure requires recovery before further application requests.
The writer lock remains held until the checkpoint worker exits. See
[upgrade and backup guidance](upgrade.md).

The delivery queue holds up to 64 events per subscribed connection. A full queue disconnects
that subscriber. Queued frames are authorized again before sending.

Resume by subscribing from the snapshot watermark with its epoch. A concurrent
change either appears in the snapshot or is eligible for replay. If the window
expires, resnapshot. Consumers must tolerate duplicates after ambiguous failures.
Use the same message and offer IDs when retrying.

## Time and contention

Use a monotonic deadline for waits. A condition variable wakes waiters on state
changes. Bounded cancellation checks handle peer disconnects. Leases and
registrations use UTC expiry so a daemon restart cannot extend their original
deadline. A new acquisition gets a fresh fencing number. File editors must
cooperate and check the number. The protocol cannot lock arbitrary local files.
