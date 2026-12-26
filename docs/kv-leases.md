# KV leases

The kv example has etcd v3 style leases. A lease has an id and a time to live
in seconds. Keys can be attached to it, and when the lease ends, by revoke or
by expiry, its keys are deleted with it. This is item 2 of the etcd-style store
([KV revisions and transactions](kv-revisions.md), "Plan").

## Operations

| Operation | Kind | Effect |
|---|---|---|
| grant | write | create a lease with a time to live (1 to 9,000,000,000 s) and an id, or 0 to have one picked |
| revoke | write | delete the lease and every key attached to it, at the revoke's revision |
| keep-alive | read, on the leader | restart the lease's time to live; 0 when there is no such lease |
| time to live | read, on the leader | the seconds left (rounded up), the granted time to live, and optionally the keys; -1 when there is no such lease |
| leases | read | every lease id |

- **Attaching keys:** a put in a transaction attaches its key to a lease
  (`lease`). It needs a lease that exists when the entry applies, or the whole
  transaction is rejected with `etcdserver: requested lease not found`.
- **Detaching keys:** a put without a lease detaches the key, and a put with
  `ignore_lease` keeps its current lease. Any delete detaches the key. The
  legacy `set` keeps the key's lease.
- **Picked ids:** a grant with id 0 takes the grant's log index, or the next
  free id above it, so every replica picks the same one.
- **Errors:** they use etcd's texts. A grant of an existing id gives
  `etcdserver: lease already exists`. A revoke of an unknown lease gives
  `etcdserver: requested lease not found`.

## Expiry

Expiry is decided by the leader alone, on its own monotonic clock. It is
carried out through the log, never by each replica by its own clock:

- Each node keeps a deadline for every lease. Nothing of it is replicated.
  A grant or keep-alive sets the deadline to now plus the time to live.
- Only a node that leads expires leases. The kv server checks every 100 ms.
  For each lease past its deadline it appends a revoke entry, the same entry
  a client's revoke makes. The lease and its keys go when that entry applies,
  on every replica at the same revision.
- A revoke offered but not applied within the extension (below) is offered
  again, for example after a refused append.
- While a revoke is under way, a keep-alive answers 0 and time to live
  reports 0 seconds left: the lease is as good as gone.

### Leader changes

`TKv` implements `ILeadershipObserver`
([leadership expiration](leadership-expiration.md), "Telling the
application"):

- **Taking over.** `OnLeadershipStarted` comes once the new leader has applied
  everything committed before its term. It then gives every lease its full
  time to live plus an **extension** from now. The kv server sets the
  extension to the election timeout (`--election-timeout-ms`, 1 s by
  default). A new leader cannot know of keep-alives sent to the old one, and
  clients need time to find it. So a lease never expires sooner than its time
  to live plus the extension after a leader change, whatever the clocks of the
  two nodes say.
- **Stepping down.** `OnLeadershipStopped` stops expiry on that node. That
  covers losing to a later term, stepping down, and losing leadership to
  [leadership expiration](leadership-expiration.md). Revokes it offered and
  that have not committed are forgotten.
- **Partitioned old leader.** It may still believe it leads for up to its
  leadership expiration, and may append a revoke. That entry commits only if a
  quorum accepts it. If the majority has elected another leader, the entry is
  replaced when the old leader rejoins, and the lease lives on as the new
  leader sees it.
- **Revoke racing a takeover.** A revoke a leader appended shortly before
  losing leadership can still commit under the next leader. It was decided
  while the old leader led, after the full time to live passed without a
  keep-alive reaching it. etcd behaves the same.

### Clocks

Deadlines use the steady clock, so a wall-clock change does nothing. The
leader's own clock jumping forward counts as time passing for it. Offsets
between nodes do not shorten a lease: each leader measures from when it took
over, on its own clock. A follower's clock is never consulted.

## Snapshots

A checkpoint or InstallSnapshot image holds the leases (id and granted time
to live) after the records, as `MRKV0003`. Each lease's keys are rebuilt from
the records' lease fields. While there are no leases, images are still
written as `MRKV0002`, so a node without lease support can read them. Lease
deadlines are not in the image. A node that restores one gives every lease
its time to live plus the extension from then.

## Client

`kv --client` (without `--idempotent`) adds:

| Command | Effect |
|---|---|
| `grant <ttl> [id]` | grant a lease |
| `revoke <id>` | revoke it and delete its keys |
| `keepalive <id>` | renew it (send it again within the time to live) |
| `ttl <id>` | seconds left, granted time to live, and keys |
| `leases` | list the leases |
| `lput <key> <id> <value>` | put a key attached to a lease |

## Compatibility

Lease operations need every replica to support them. An older replica
rejects a grant that a new one applies, so the replicas would diverge.
Upgrade every node before a client grants a lease. Leases are not available
under `--idempotent`.

## Verification

- **State machine** (`test/test_kv_leases.cpp`):
  - a revoke deletes exactly the lease's keys;
  - lease writes that should fail are rejected and change nothing, including a
    transaction with one bad put;
  - keys detach and move between leases;
  - expiry happens only on a leader, only after the time to live plus the
    extension, and is offered again;
  - keep-alive and time to live;
  - snapshots in all three capture paths, plus refused corrupt lease tables.
- **Simulated cluster** (virtual time, `TRequestProcessor`, real Raft):
  - a new leader extends a lease, then expires it through the log;
  - a partitioned old leader's revoke never commits, and the healed cluster
    keeps the lease;
  - followers with clocks an hour ahead or behind expire nothing;
  - a new leader with an offset clock does not shorten a lease;
  - a jump on the leader's own clock expires it.
- **Mutation checks:** removing the extension fails three of these tests, and
  letting followers expire leases fails four.
- **Live** (`test/smoke_kv_leases.py`, three processes):
  - an unrenewed lease expires with its key;
  - keep-alives hold a lease past its time to live;
  - after the leader is killed just after a grant, the new leader extends the
    lease past its 4 s time to live and then revokes it.
