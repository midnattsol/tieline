# Upgrading a Tieline host to 0.5.2

The wire protocol remains `tieline/1`. Version 0.5.2 uses the same store
format as 0.5.0. Hosts upgrading from 0.4.1 should also review the 0.5.0
behavior changes below.

## Changes in 0.5.2

The Hub now assigns distinct IDs to sockets that share a tool name and PID.
It preserves the PID in the endpoint metadata and uses path-derived IDs
when `tool@pid` would collide. Read the current IDs from `Hub::services()`
or MCP `hub.list` after refreshing. A bare name with multiple destinations
still returns an ambiguity error.

Socket recovery still requires the original store's ownership record.
When switching stores, choose a fresh socket path if an orphan remains.

## Changes in 0.5.1

- A rejected frame configuration or failed socket or pipe bind leaves
  the checkpoint, journal and retained replay window intact. A successful
  start with a smaller `history` still discards older notifications.
  Upgrading cannot recover discarded events. For `cursor_expired`, take
  a fresh `agent.snapshot`, reconcile `agent.pending` and resume from
  the snapshot's epoch and cursor. Process overlapping events idempotently.
- On Unix, a pinned socket alias and its discovered target now resolve as
  one route when their credentials are compatible. Call `refresh()` after
  switching an alias. Distinct servers still require an unambiguous ID.
- `metrics.data.capacity` now reports `sender_messages` and `sender_limit`.
  Message sends rejected with `busy` distinguish `sender_quota` from
  `session_capacity`. See [quota diagnostics](operations.md#message-quotas).

## Before starting the new coordinator

1. Stop the old writer. Back up the entire private data directory, including
   `state.json`, `updates.wal` even when empty, and `writer.lock`. Keep the
   backup separate from the live store. A rollback should use the old binary
   with its stopped backup.
2. Keep the existing frame limit or raise it. The coordinator requires at
   least 4096 bytes. The default is 256 KiB.
   Smaller frames can make previously stored records unreadable. The
   coordinator reserves 2048 bytes for response and event metadata.
3. Use a fresh private socket path if the old process left an orphan.
   Ordinary bind preserves every existing entry. A persistent Unix writer
   starting on its recorded path can remove its own refused socket after
   checking the writer lock, type, owner, device and inode. Pre-upgrade
   writers have no such record. Keep the data directory separate from the
   runtime socket directory.
4. On first open the coordinator replays the legacy journal, rebuilds counts
   and writes a checkpoint. Future opens require the journal. If any required
   file is missing, recover a matching backup. Creating a replacement empty
   journal can lose acknowledged writes. Never copy individual files from
   a running service.
5. Check `hello`, `agent.snapshot` and pending items for each identity.
   Save the epoch with each processed cursor. A restart of an in-memory
   coordinator creates a new epoch.

## Behavior to check when upgrading from 0.4.1

| Area | Host action |
| --- | --- |
| Routing | Resolve ambiguous service names or pin paths. Path-derived IDs can change between builds. Refresh when replacing a service. |
| MCP | Use `hub.list` for endpoint data and `describe` on demand. The bridge omits repeated instructions from `hub.list`. Handle `busy` and use distinct active JSON-RPC IDs. |
| Calls | Send LF-terminated UTF-8. Reconnect after ambiguous errors and check a write's outcome. Configure both client and server for larger frames. |
| Small frames | Use `describe` helpers or follow `truncated` with the returned cursor. Check `data.more` on ID lists and the corresponding flag per list in `agent.snapshot`. |
| Messages | Each new question reserves an answer slot. Check `metrics.data.capacity`. An old store already at capacity needs eligible records pruned or a larger configured limit before it can accept more messages. |
| Identity | Old messages and offers have an empty generation. Use fresh IDs and supply the returned generation when acknowledging, answering or deciding transfers. |
| Leases | Existing leases and acquisitions without `task` are independent. Release them explicitly or let them expire. Specify `task` to opt into release when that task finishes or moves. |
| Handoff | Inspect the proposal before accepting. Omitted `completed`, `decisions` and `pending` inherit the corresponding lists. Supply `[]` to exclude them. References are explicit. Only the proposed context transfers. |
| Queue | New jobs tie-break by enqueue order. Older records with no order sort ahead of new arrivals. Their original relative order cannot be reconstructed. |
| Cleanup | Ordinary pruning moves eligible resolved conversations into a bounded archive. `answered: true` explicitly deletes eligible pairs. The retention window for legacy completed manual tasks begins at upgrade. Review the [retention rules](operations.md#retention) before pruning. |
| Platforms | Unix bind preserves existing directory modes. Windows uses `windows-sys` for local pipes. Check the [transport matrix](tieline-1-reference.md#111-transport-level-same-user-enforcement) for peer identity and half-close behavior. |

For timing and restart checks see [operations](operations.md#reproduce-the-checks).
