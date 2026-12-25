# KV revisions and transactions

The kv example keeps etcd v3 style metadata on every key and answers range
reads and compare-then-write transactions. This is the first step of an
etcd-style coordination store on miniraft (leases, watches and an etcd v3
JSON gateway follow; see [Plan](#plan)).

## Revisions

Each key carries:

| Field | Meaning |
|---|---|
| create revision | the log index of the entry that created the key |
| mod revision | the log index of the entry that last changed it |
| version | 1 at creation, plus one for every change since; deletion resets it |
| lease | the lease the key is attached to, 0 for none (leases are not implemented yet) |

A revision is the Raft log index of the entry that made the change, so every
replica computes the same metadata, and all changes of one transaction share
one revision. Revisions grow but are not contiguous: entries that change no
key, such as a leader's first entry of its term or a configuration change,
also take indexes. A response's `Index` is the store's revision for the
answer: the read index for a read, the entry's index for a write.

Legacy `set` and `del` keep working and update the metadata the same way.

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
  otherwise the failure branch. A branch is a list of range, put and
  delete-range operations, run in order; a range sees the branch's earlier
  writes. A put can return the previous key-value pair and can keep the
  current value (`ignore_value`) or lease (`ignore_lease`). A delete can
  return the pairs it deleted.

Checks follow etcd. They run before a request is proposed, by the client
helpers and again in `IRsm::Validate`:

- at most 128 compares and 128 operations per branch;
- keys of 1 to 65535 bytes, values up to 1 MiB;
- in one branch, no key put twice and no put inside a range the branch deletes.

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
- Puts with a lease: they are refused until leases exist.
- Nested transactions, and ranges at past revisions.

## Compatibility

- **Snapshots:** checkpoints and InstallSnapshot images are written as
  `MRKV0002`, which adds the four metadata fields to each record and allows
  empty values. `MRKV0001` images still load. Their keys get the image's index
  as both revisions and version 1, the same on every replica.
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

1. **Leases.** A core hook that tells the state machine when this node becomes
   leader (with the term) and when it stops. Then lease grant, keepalive
   (answered by the leader, forwarded from followers), revoke, time-to-live
   and attaching keys. The leader decides expiry and proposes it as an entry,
   never each replica by its own clock, and only while its
   [leadership expiration](leadership-expiration.md) says it still leads. A
   new leader extends every lease by at least the election timeout. Tests
   cover expiry across leader changes, partitions and clock jumps.
2. **Watches.** Server-pushed streams in the network layer, then watches of
   one key or a range, with progress notifications. Each node keeps a bounded
   history of recent changes and serves its own watches from what it applied,
   so a watch can resume from a revision; a revision already compacted is
   refused with a clear error.
3. **etcd v3 JSON gateway.** The gRPC gateway JSON form of etcd's KV, lease,
   watch, cluster, maintenance and auth calls, with base64 keys and values,
   etcd 3.5 error texts and codes, and linearizable reads by default. A
   Patroni compatibility test drives Patroni's own etcd3 client against it.
