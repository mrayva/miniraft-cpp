# KV revisions and transactions

The kv example keeps etcd v3 style metadata on every key and answers range
reads and compare-then-write transactions. This is the first step of an
etcd-style coordination store on miniraft ([leases](kv-leases.md) and
[watches](kv-watches.md) are done, an [etcd v3 JSON gateway](kv-gateway.md) is under way; see
[Plan](#plan)).

## Revisions

Each key carries:

| Field | Meaning |
|---|---|
| create revision | the log index of the entry that created the key |
| mod revision | the log index of the entry that last changed it |
| version | 1 at creation, plus one for every change since; deletion resets it |
| lease | the lease the key is attached to, 0 for none ([KV leases](kv-leases.md)) |

A revision is the Raft log index of the entry that made the change, so every
replica computes the same metadata, and all changes of one transaction share
one revision. Revisions grow but are not contiguous: entries that change no
key, such as a leader's first entry of its term or a configuration change,
also take indexes.

The **store's revision** (`TKv::CurrentRevision`, etcd's header revision) is
the index of the last entry that changed a key, 0 before any. It moves only
when keys change: a new leader's entry, a configuration change, a lease
grant, a delete of an absent key or a txn whose compares failed leave it
where it was, so a client can poll it to see whether anything changed. Like
the key revisions it is a log index, not a count of changes: it jumps by
the indexes in between. Extended results (range, txn, lease) carry it after
the result (`Revision` in `TRangeResult`, `TTxnResult`, `TLeaseResult`); a
range at a given revision is checked against it. A response's `Index` stays
the log index: the read index for a read, the entry's index for a write,
which the gateway waits for before it answers.

Legacy `set` and `del` keep working and update the metadata the same way.

## Compaction

etcd's `Compact(revision)` drops the history before `revision`. The kv store
keeps none: ranges are answered at the current revision only, and a watch
replays at most each node's window of recent changes. Every revision up to
the current one is therefore already compacted, so the gateway's
`POST /v3/kv/compaction` accepts any such revision, `physical` or not, and
changes nothing; nothing is written to the log. A revision past the current
one is refused with etcd's "required revision is a future revision" (code
11), checked against the current revision from a linearizable read.
A client that compacts on a timer keeps working. Accepting a revision at or before an earlier compaction differs
from etcd, which answers "required revision has been compacted"; the kv
store keeps no compaction point to compare against.

## Extended operations

`examples/kv_ops.h` defines the operations and their encoding. An extended
command is a kv command whose legacy header has zero sizes, followed by
`KVX1` and a kind byte, so legacy commands keep their meaning:

- A **range** (a read request) returns the keys in `[key, range_end)` with
  their metadata. `range_end` empty means `key` alone, and `"\0"` means every
  key from `key` on, as in etcd. It also takes a limit (`more` tells whether
  keys were left out), `count_only` and `keys_only`. No history is kept, so a
  range at any revision but the current one is refused with etcd's
  "compacted" or "future revision" error.
- A **transaction** (a write) holds compares, a success branch and a failure
  branch. A compare tests a key's (or every key in a range's) value, version,
  create revision, mod revision or lease with `=`, `>`, `<` or `!=`. As in
  etcd, a value compare on a missing key is false, and the other targets
  compare a missing key as 0. If every compare holds, the success branch runs,
  otherwise the failure branch. A branch is a list of range, put,
  delete-range and transaction operations, run in order; a range sees the
  branch's earlier writes. A put can return the previous key-value pair and
  can keep the current value (`ignore_value`) or lease (`ignore_lease`). A
  delete can return the pairs it deleted.
- A **nested transaction** (etcd's `request_txn`) is an operation of a
  branch: its compares see what the operations before it did, its writes
  share the outer transaction's revision, and its result (which branch ran,
  and that branch's results) is one entry of the outer results. Patroni's
  `update_leader` nests two deep: keep the leader key under the old lease,
  else move it to the new lease if it still names us, else create it.

Checks follow etcd. They run before a request is proposed, by the client
helpers and again in `IRsm::Validate`:

- at most 128 compares and 128 operations per branch;
- keys of 1 to 65535 bytes, values up to 1 MiB;
- at most 8 levels of transactions, the outer one included;
- in one branch, no key put twice and no put inside a range the branch deletes,
  counting the keys and ranges of nested transactions in it (both their
  branches) as etcd's `checkIntervals` does; a key may be put in both branches
  of one nested transaction, as only one runs.

A transaction that fails while it is applied changes nothing and is answered
with `ApplicationRejected` and the reason. The same thing happens on every
replica, and the entry's index is consumed. This covers an `ignore_value` or
`ignore_lease` put on a missing key, and a result too large for a frame.
Transactions apply all or nothing even when memory runs out: the new keys'
map nodes are built first and moved into the store without allocating.

Extended puts may store an empty value; a legacy `set` with an empty value
still deletes.

Not yet supported:

- Extended operations under `--idempotent`: the idempotent wrapper accepts
  only legacy writes. A compare-then-write transaction already tolerates
  retries, because its compare fails the second time.
- Ranges at past revisions.

## Compatibility

- **Snapshots:** checkpoints and InstallSnapshot images are written as
  `MRKV0002`, which adds the four metadata fields to each record and allows
  empty values. `MRKV0001` images still load. Their keys get the image's index
  as both revisions and version 1, the same on every replica.
- **The store's revision in snapshots:** an image implies the newest mod
  revision among its keys. When the last change deleted keys the revision is
  past that, and the image is written as `MRKV0004`: `MRKV0003` with the
  revision (uint64) after the records and a lease count that may be 0. An
  image of an older format restores the newest mod revision, the same on
  every replica; only the header revision depends on it, never a key's
  metadata or a compare, so replicas cannot diverge over it.
- **Results from older nodes** carry no revision: the gateway and the client
  then show the response's index. An older node refuses a newer node's
  extended results (trailing bytes) and `MRKV0004` images: upgrade every
  replica before relying on it.
- **Mixed versions:** an older node cannot load an `MRKV0002` image, and it
  reads an extended write as a delete of the empty key. Upgrade every replica
  before a client sends an extended operation, and before a new leader may
  send a snapshot to an old follower.

## Client

`kv --client` (without `--idempotent`) has:

| Command | Effect |
|---|---|
| `rev <key>` | the key with its create and mod revisions and version |
| `range <from> <to>` | the keys in `[from, to)` |
| `prefix <p>` | the keys starting with `p` |
| `cas <key> <mod revision> <value>` | set the key if its mod revision is still that, 0 for absent |
| `cad <key> <mod revision>` | delete it on the same condition |

## Verification

- **Unit tests:** `test/test_kv_revisions.cpp` covers metadata through writes,
  deletes and re-creation, etcd's compare semantics for missing keys and
  ranges, both branches, a branch reading its own writes, range end
  conventions, limit and count, refused revisions, all-or-nothing rejection,
  request validation, encoding round trips and truncation, and metadata
  through every snapshot capture and install path, including `MRKV0001`
  images.
- **Fault harness:** `kv_linearizability.py --cas` adds value-based
  compare-and-swap to the workload. A swap that succeeded is checked as an
  operation that found its expected value; one that failed is checked as the
  read its failure branch returned; one with an unknown outcome may or may
  not have applied. With partitions, kills and pauses, seeds 7100101–7100104
  (one with `--membership`) passed; the two runs that counted them made 516
  and 415 swaps and 3013 and 2264 refusals.
  The `--reads stale` control (seed 7100105) failed, as it must.
- **Maelstrom:** the node now runs `TKv`, so `lin-kv`'s compare-and-swap goes
  through the same transactions and its reads through extended ranges (log
  reads through a transaction). 60 s runs with partitions passed with
  consistent and log reads (2910 and 2954 operations).

## Plan

The rest of the etcd-style store, in order; each step is useful on its own:

1. **Leases.** Done: [KV leases](kv-leases.md).
2. **Watches.** Done: [server-pushed streams](streams.md) and
   [KV watches](kv-watches.md).
3. **etcd v3 JSON gateway.** Done: the KV calls, [KV etcd v3 JSON
   gateway](kv-gateway.md), with nested transactions, the lease calls, watches, the member list,
   status and login; Patroni's etcd3 client passes against it
   (`test/patroni_kv_gateway.py`). The gRPC gateway JSON form of etcd's KV, lease,
   watch, cluster, maintenance and auth calls, with base64 keys and values,
   etcd 3.5 error texts and codes, and linearizable reads by default. A
   Patroni compatibility test drives Patroni's own etcd3 client against it.
