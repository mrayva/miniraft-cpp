# KV watches

A kv client can watch one key or a range, and the server pushes each change as
it happens. The watches run over [server-pushed streams](streams.md). This is
item 3 of the etcd-style store ([KV revisions and transactions](kv-revisions.md),
"Plan").

## Where a watch is served

A watch is served by the node the client connects to, from what that node
applies. It is never forwarded to the leader:

- A follower's watch sees a change once the follower applies it.
- Through a leader change, a watch on a surviving node keeps delivering the
  new leader's changes, with no gap and no reconnect.
- A watch on a node that dies ends with its connection. The client reconnects
  elsewhere and resumes from the revision after the last event it saw.

## Requests

A watch request is an `EStream` request (`NKvOps::TWatchRequest`,
`MakeWatchRequest`). Its cookie names the watch:

| Action | Effect |
|---|---|
| create | watch `key`, or `[key, range_end)` with the range conventions of range reads, from `start_revision`; with a new cookie |
| cancel | end the watch; with its cookie |
| progress | ask for a frame carrying the node's current revision; with its cookie |

Create has these options:

- `start_revision` is the first revision to report. 0 means changes after the
  current revision. A revision in the future reports nothing until that
  revision.
- `prev_kv` adds the key's previous state to each event.
- `progress_notify` asks for progress frames while the watch is idle.
- `no_put` and `no_delete` filter out those event types.

## Frames

Each frame is a `TWatchResponse`:

- **`revision`:** the node's applied revision when the frame was sent.
- **The first frame** has `created`.
- **Events:** each is a put, carrying the key with its revisions, version,
  lease and value, or a delete, carrying the key and the deletion's revision.
  With `prev_kv`, the previous state comes too.
- **Order:** events arrive in revision order. The changes of one transaction
  share a revision and go out together, in key order.
- **Size:** a frame stops growing past about 1 MiB of events, so one large
  transaction can arrive as several frames.
- **The last frame** has `canceled`, with `cancel_reason` and, when history
  was the problem, `compact_revision`.

Changes from every write path produce events: transactions, the legacy `set`
and `del`, and lease revocation, including expiry, which deletes the lease's
keys.

## History

Each node keeps the recent changes it applied, so a watch can start at a past
revision:

- **Bounds:** at most 10,000 events or 16 MiB of keys and values
  (`TKv::SetWatchHistoryLimits`). Whole revisions leave the history, oldest
  first, so the history never holds half a transaction.
- **Compacted revisions:** a start revision at or before the oldest lost one
  (`WatchCompactRevision`) is refused. The watch's only frames are `created`
  and then `canceled`, with `etcdserver: mvcc: required revision has been
  compacted` and that compact revision, as in etcd. The client can read the
  current state and watch from the revision after it.
- **Restarts:** the history is not persisted. After a restart, it begins at
  the restored snapshot and fills as the node replays its log.
- **Snapshot installs:** an InstallSnapshot image skips changes. Installing
  one clears the history and ends every watch on that node the same way, so
  their clients start over.

## Flow control and lifetime

A watch whose connection cannot keep up ends with `Overloaded`
([streams](streams.md), "Slow clients"). The client resumes it from the
revision after its last event, while that revision is still in history. A
watch also ends when its connection closes, or when the client cancels it.

The kv server sends a progress frame every 10 seconds to each watch that
asked for them and has had no frame since the last round.

## Client

`kv --client` adds `watch <key> [revision]` and `watchprefix <prefix>
[revision]`. They print the events as they come until the watch ends;
interrupt the client to stop.

## Verification

- **`test/test_kv_watches.cpp`:**
  - a watch sees only its keys, and a transaction's events go out in one frame;
  - filters and previous values;
  - catching up from history, then following live changes; start 0 and a
    future start;
  - a start revision lost from history is refused, and whole revisions are
    evicted;
  - cancel, explicit progress, and progress notifications only for idle
    watches;
  - events from lease revocation and legacy writes;
  - watches end when their connection closes, when it falls behind, or on a
    snapshot install;
  - large transactions are split across frames;
  - encodings round-trip.
- **Mutation checks:** removing the catch-up fails two of these tests, and
  removing the reset on snapshot install fails one.
- **`test/smoke_kv_watches.py`** (three processes):
  - a watch on a follower sees a write;
  - the leader is killed, and the watch sees the new leader's write;
  - an expired lease shows up as a delete;
  - a new watch from revision 1 catches up on all of it.
