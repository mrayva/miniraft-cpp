# KV linearizability under process faults

`tools/faults/kv_linearizability.py` complements the [Maelstrom
checks](maelstrom.md) with real processes: five durable `kv` servers on
localhost (`--durable --snapshots 50 --election-timeout-ms 300`, publishing on an
I/O thread unless the harness's `--sync-storage` is given, and then writing
each checkpoint's snapshot files in the background unless `--sync-compaction`
is given), ten concurrent
clients, and a nemesis that

- kills one or two servers with SIGKILL and restarts them from disk,
- pauses a server with SIGSTOP and resumes it,
- pauses the current leader for 0.4-2 s (found from the servers' line-buffered
  `Leader, Term:` output), the classic stale-read schedule,
- partitions one or two servers from the rest.

Every server reaches every peer through its own TCP proxy (each server's
`--node` list names proxy ports for its peers), so a partition cuts both
proxies of each pair across the split and drops their connections. Clients
connect to server ports directly, as in Jepsen.

```sh
cmake --build build --target kv
tools/faults/kv_linearizability.py --seconds 60 --seed 1
tools/faults/kv_linearizability.py --binary path/to/asan/examples/kv --keep
```

Clients write unique values and read with consistent (quorum-confirmed) reads.
Keys rotate every 5 s, as Jepsen's independent keys do, which keeps each
history small. Each key's history is checked with a Wing-Gong/Lowe search with
memoization, the algorithm Porcupine uses. A write that times out, loses its
connection or returns an error that may still commit is treated as possibly
applied; a failed read is discarded. Before reporting, the script corrupts one
read in the busiest history and requires the checker to reject it. Exit status
0 means every key was linearizable, no server exited unexpectedly, and no
server log has a sanitizer report or a `Checkpoint failed` line (a failed
compaction or checkpoint export).

The `Linearizability` workflow (`.github/workflows/linearizability.yml`) also
runs this harness nightly and on demand: 60 s with default writes,
`--idempotent`, `--membership`, `--clock-skew`, `--clock-drift` and `--netem`,
70 s with `--membership-long`, and power loss with torn writes. The base seed
is the run number followed by the attempt; each mode adds its own offset
(500000 for idempotent, 700000 for membership, 900000 for clock-skew, 1100000
for clock-drift, 1300000 for netem, 1500000 for membership-long). The nightly
run repeats every one of these configurations three times, and repeat N adds
(N-1)*50000 to the seed; a manual run takes a `repeats` input (1-3, default 1).
A `seed` input replays a given base seed. One mode, `membership-replay`, ignores
the base seed and runs `--membership` with seed 700651 in every repeat: n4 then
leads from outside the configuration a lagging n5 has committed, and must catch
n5 up from a snapshot. n5 once dropped that snapshot's payload ranges without
answering, and never caught up. The failure depended on timing, so the repeats
replay it more than once. Each job writes its mode, repeat,
seed and result to the run's summary page, with a local command that
reproduces a failure. A final `report` job lists every job that did not
succeed, with the seed it printed, in one table on the same page
(`tools/faults/ci_failure_summary.sh OWNER/REPO RUN_ID [ATTEMPT]` prints that
table for any run). Cores stay in each server's directory
(`kernel.core_pattern=core`), the harness prints gdb backtraces from them, and
server logs, cores and the `kv` binary are uploaded when a run fails.
A third job, `kv-faults-tsan`, builds `kv` with `-fsanitize=thread` and runs
the idempotent harness for 30 s with `TSAN_OPTIONS=halt_on_error=0`; it fails
if any server log contains a ThreadSanitizer warning (the harness also fails
the run and prints sanitizer reports by server and kind, with each distinct
`SUMMARY:` line). Both crash fixes above were found this way. Its first run in
CI found one more path to the same race: request-processor state on the worker
(a rejected forwarded idempotent write's reply node) held the last reference
to a connection's `TNode`. The server now gives every connection node a
deleter that defers its destruction to the poller thread (`TNodeGraveyard`,
drained in `DrainNodes`).
Since 2026-12-27 the job also runs the TLS, gateway TLS, gateway membership
and lease smoke tests (`smoke_kv_tls.py`, `smoke_kv_gateway_tls.py`,
`smoke_kv_gateway_members.py`, `smoke_kv_leases.py`) against the same binary,
with TSan writing its reports to files (`log_path`), and fails on any of them.
They reach startup and admin paths the harness does not: a race between
kv's main thread and the Raft worker over the lease clock showed only there
(#178).

## Long soaks

`tools/faults/soak.py` runs the harness for hours on one machine. It runs
several at a time (`--jobs`, default 5), rotating through modes with
consecutive seeds from `--seed-base`:

```sh
tools/faults/soak.py --hours 3                       # the twelve modes below
tools/faults/soak.py --hours 1 --modes storage       # storage-faults, slow-disk, corruption (each also -sync), slow-disk-tight-expiration
tools/faults/soak.py --hours 2 --modes clock --seed-base 7000000
tools/faults/soak.py --hours 1 --modes lease         # lease-check, with and without clock drift
```

The `all` group is default, idempotent, membership, membership-long,
sync-storage (with idempotent), storage-faults, storage-faults-sync,
slow-disk, slow-disk-sync, corruption, corruption-sync and 60 KB values; `clock` (clock-skew, clock-drift) needs libfaketime; `netem`
(`--netem` alone, with eager pipelining as in CI's netem-pipeline job, and with
60 KB values) needs `sch_netem` and unprivileged user namespaces, and
`netem-large-image` (a 300 MiB snapshot install) can be named on its own. Results go
to `build/soak/results.txt`, one line per run. A failing run keeps its log
and work directory and prints the command that reproduces it; a passing run
keeps neither. The soak runs a copy of the binary, so rebuilding during a
soak is safe, but it reads the harness from the checkout.

Soaks on 2026-12-11 and 2026-12-12: 603 runs of `all` found a membership
admin request refused while a peer's capabilities were re-probed (#89) and a
fail-stop check that random storage faults could miss (#90); 403 more found
that the storage fault shim fired once per server process (#91); after
those, 195 storage runs and 395 clock runs all passed. On 2026-12-12, 390
netem runs passed, and an 8-hour soak of `all,clock,netem` (seeds from
9000000) passed all 1587 runs, about 122 per mode.

On 2026-12-13, after slow disks and at-rest corruption were added, a 1-hour
storage soak (seeds from 11000000) ran 196 runs, and 4 failed while the disk
sat at up to 53% I/O wait. Three were harness timing: a damaged server that
took more than 5 s to refuse startup, a storage fault that fired just before
its window closed, and a slow-disk self-check that met a slow real fsync
(#99). The fourth was a real bug: a node stopped after its store was created
and before Raft's voter binding was durable could never restart (#100). With
both fixed, the same soak (seeds from 12000000) passed all 195 runs.

On 2026-12-14 a 2-hour soak of `all` (seeds from 13000000) passed all 399
runs. coroio was then changed to wake a descriptor's waiters on errors and to
keep its other waiters when one registers (#104); after that a 3-hour soak
of `all,netem` (seeds from 13200000) passed all 594 runs, about 40 per mode.

On 2026-12-16 the default leadership expiration was halved to two election
timeouts (#110), which shortens the outage when a leader is heard but gets no
replies from 26 s to 16 s. To check that it does not depose healthy leaders,
the harness ran the same seeds (from 4100001) on builds before and after the
change, 90 s each and each run in its own network namespace: slow-disk and
slow-disk-sync 6 runs each, netem and netem-pipeline 4 each. All 40 runs
passed on both builds. The terms led per mode (47 and 42 for slow-disk, 66
and 66 for slow-disk-sync, 29 and 32 for netem, 34 and 28 for
netem-pipeline) and the ok operations per second during slow-disk episodes
stayed within seed-to-seed noise. The nightly workflow passed all 34 jobs on
the change, and a 3-hour soak of `all,netem` on it (seeds from 13500000)
passed all 594 runs, 39 or 40 per mode.

## Results (2026-11-30)

| Seed | Build | Seconds | Operations | ok | info | fail | Faults | Result |
|---|---|---|---|---|---|---|---|---|
| 1 | release | 60 | 16804 | 16743 | 29 | 32 | 3 kills, 5 partitions, 1 pause | linearizable |
| 2 | release | 60 | 17252 | 17174 | 34 | 44 | 3 kills, 2 double kills, 3 partitions, 1 pause | linearizable |
| 3 | release | 60 | 16483 | 16370 | 49 | 64 | 1 kill, 4 double kills, 4 partitions, 1 pause | linearizable |
| 4 | ASan | 30 | 8640 | 8612 | 16 | 12 | 4 kills, 1 pause | linearizable |

A direct check confirmed that partitions bite: with server 1 isolated, a
write through it timed out while one through the majority committed, and after
healing writes through server 1 committed again.

## Compare-and-swap

`--cas` makes about 30% of operations a compare-and-swap. Each one is a kv
transaction ([KV revisions](kv-revisions.md)): if the key holds the value this
client last saw (or is absent, if it saw none), put a new value; otherwise read
the key. The checker models a swap that succeeded as finding its expected value
and writing the new one. It models a refused swap as the read its failure
branch returned, and a swap with an unknown outcome as one that may or may not
have applied. On 2026-12-25, 45 s runs with seeds 7100101–7100104 (7100104 with
`--membership`) passed with partitions, kills and pauses; the two runs that
counted them made 516 and 415 swaps and 3013 and 2264 refusals. `--reads stale` with seed 7100105 failed, as stale
reads must.

## Read modes and stale reads

`--reads` picks the read flags: `consistent` (4, the default) confirms
leadership with a quorum, `leader` (0) reads on the leader without that check,
and `stale` (2) lets followers answer from their own state.

- `stale` reads are reported as not linearizable on every key (seeds 1 and 2,
  about 17 000 operations each): followers apply each write slightly after the
  leader. This shows the harness catches stale reads end to end, not only in
  the checker's self-check.
- `leader` reads passed with seeds 1-10, including 14 leader pauses, but they
  are not safe. `test_default_leader_read_is_stale_on_a_deposed_leader` (a
  3-node `TCluster`: the leader is cut off without ticking, the others elect a
  successor and commit an entry, then the old leader receives a flags-0 read
  before any other message) gets a successful answer from the deposed leader's
  older state. This is the documented semantics of default reads (see
  [strong reads](strong-reads.md)); they stay a fast path, and the same test
  checks that a consistent read in that position fails instead. With real
  servers the window is narrow: in twenty staged runs, a read queued on a
  paused leader while a successor committed a newer value was answered
  `Failed` (error 1) whenever the successor committed, because the resumed
  server handled the successor's traffic or a tick before the read. Use
  `consistent` reads where linearizability matters.
- `consistent` reads passed with seeds 1-4 and 9-10, including leader pauses.

## Idempotent writes

`--idempotent` starts the servers with `--idempotent` and sends writes through
the KV example's idempotent protocol (`TIdempotentCommandRequest`): each client
owns a session in epoch 1, writes one sequence at a time, and retries the same
session, sequence and payload on any server until the write succeeds, as
`TIdempotentTransport` does for any non-success answer. Reads stay consistent.
The run fails if a write is still unresolved 20 s after the end, if any
protocol error appears (sequence gap, stale epoch, conflict, closed session,
already completed), if a session's reply log indexes do not increase with its
sequence, or if a key is not linearizable. A write applied twice would also
show as an old value reappearing.

Four 60 s seeds (about 33 000 operations) passed: every write resolved, no
protocol errors, every key linearizable.

They also exposed an availability gap, since fixed. After a leader change, the
new leader refused idempotent writes with `Unsupported` (5) until every voter
had answered it in the new term, so a voter that stayed down blocked
idempotent writes although a majority was up: killing the leader of five nodes
and keeping it down gave `Unsupported` for the whole outage. The compaction
certificate now records each voter's idempotent support, and the leader
accepts a certified voter that has not answered yet (see
[compaction certificates](compaction-certificate-design.md)). With the old
leader down, writes now succeed about 0.4 s after the kill. Over the same four
seeds, throughput rose from 7 222-9 528 to 9 951-11 768 successful operations,
and `Unsupported` retries fell to 122-870 per run; the rest are `Failed` (no
leader yet, or a forward that failed) and refused connections to killed
servers. Followers also answered `Unsupported` while their connection to the leader
had no sessionized forwarding. Logging the link state showed most of these on
connections that had skipped their capability probe after a failed one (the
peer was killed, paused or partitioned during negotiation) and kept the legacy
format for their whole life, up to the end of a run. Such a connection is now
shut down and re-probed after the negotiation timeout
(`test_legacy_fallback_connection_is_reprobed_after_the_timeout`). On seed 41
this cut `Unsupported` retries from 1 072 to 340 and raised successful
operations from 11 263 to 13 171; the rest come from the window before the
re-probe and from negotiations in progress.

Idempotent runs also found a server crash, about one run in fifteen to twenty:
SIGSEGV in `TPollerBase::WakeupReadyHandles`, resuming a freed coroutine frame
registered for the Raft worker's completion eventfd. ThreadSanitizer found the
cause: a connection's `TNode` was destroyed on the Raft worker thread when a
finished job held the last reference (pipelined connection jobs capture their
node). Its destructor closed the socket and updated the poller from that
thread, racing the poller thread and corrupting its event lists. The worker
now hands finished jobs back, and the server destroys them on the poller
thread (`TSerializedRaftWorker::ReleaseFinishedJobs`, from `Submit` and
`DrainNodes`); `test_serialized_raft_worker_releases_finished_jobs_on_the_caller_thread`
covers it. Sixty idempotent runs then passed without a crash.

ThreadSanitizer then reported one more race: coroio closed a socket before
removing its epoll registration, so the worker could reopen that descriptor
number for a durable-state file while the poller removed the old
registration. The coroio fork now queues the close with the removal and closes
the descriptor once the backend has applied it (as upstream coroio `0e8e084`
does). With both fixes, ThreadSanitizer `kv` runs of the harness (seed 333
idempotent, seed 5 default, 30 s each) report no races.

The harness records the phase of an unexpected exit, enables core dumps for
the servers and prints a gdb backtrace from any core. Server ports now come
from a block below the ephemeral range chosen by seed, because ports taken from
the kernel could collide between runs in parallel: one such run had a server
fail to bind and its clients reach another run's server.

## Membership changes

`--membership` starts nodes 1-4 as voters and node 5 as a learner, each from its
own `--peer-config`, and gives every server the same `--membership-file` (see
[learner staging](online-learner-staging.md)). While the faults continue, the
harness promotes node 5 after 12 s and removes voter 1 after 32 s by rewriting
the file and sending `SIGUSR1` to every running server; restarted servers read
it at startup. The run fails unless a server reports the final voter set
`2,3,4,5` active within 30 s of the end, and it prints each server's membership
steps.

Five seeds (2026-11-30, 60 s each, one also with `--idempotent`) completed both
changes under kills, pauses (including the leader) and partitions, with every
key linearizable. Seed 4 removed the leader itself: node 1 proposed the change,
transferred leadership to node 2 and node 2 finalized it.

Membership runs leave more writes with an unknown outcome, which made one
history take 119 s to check. Such a write whose value no read returned is now
left out of the search (placing it after everything else is always possible,
so the verdict does not change); the same run then checked in under a second.

### Longer schedule

Servers run with `--membership-admin --membership-admin-from 127.0.0.1`, and the harness sends each membership
target as an admin request (`EMembership`) to a random running server, which
forwards it to the leader if needed, retrying until one accepts it; the
summary lists each request's outcome, and a target no server accepted within
30 s fails the run. In `--membership` the first change is made by two `kv --admin` clients racing
through two servers (`add 5` and `remove 4`); both must succeed and voters
1,2,3,5 must become active. The final target also retires node 1, and the run
requires every other server to log "retired peer 1". `--membership-file-target` instead writes the target to
the membership file and signals every server with `SIGUSR1`.

`--membership-long` (use `--seconds 70`) runs, under the same faults:
promote learner 5 (10 s), demote voter 1 to a learner (20 s), demote voter 4
(30 s), then remove learner 4 once voters 2,3,5 are active, re-promote learner
1 (40 s), demote whichever server leads at 46 s (waiting up to 4 s for a visible
leader), so it must transfer leadership while clients keep writing, and give
that up to 8 s to finish, and finally demote voter 3 and, 0.3 s
later, re-promote it, so the second target arrives while the first transition
is in progress.

Removing learner 4 means stopping it, rewriting every peer config without it
and sending `SIGHUP`. Server n1 is kept down from just before the 2,3,5 change
until then, so it restarts with a peer config that lacks 4 while its own log
still has 4 as a voter. A running server in the same position rejects the
reload ("cannot remove active voter 4"); the harness signals it again every
2 s until it accepts. The run fails unless voters 1,2,3,5 become active after
the back-to-back pair, learner 4 was removed, no server's latest reload
failed, at least one restart started with a placeholder for 4, and the voter
set without the 46 s leader became active. The summary lists the transfer
status lines the servers logged.

The first runs found that such a restart aborted: `TRaft` requires a
replication target for every voter in the local configuration, and the peer
config no longer had one, so the server could never start to learn the newer
configuration. `TRaft` now throws `TMissingReplicationTargets`, which lists
the voters, and `kv` gives each an unreachable placeholder (logging "Peer config
has no endpoint for voter N of the local configuration; it stays unreachable")
and constructs again; nothing is written to the state before that check.

Results (2026-11-30, 70 s each): with these changes, seeds 1-7 (one idempotent,
one with `--netem`) passed in at least one run. In most, the leader proposed
the first change of the back-to-back pair, finalized it and proposed the
second; in some it transferred leadership in between. One run of seed 1 found
a liveness bug and failed: two followers kept an uncommitted joint entry from
a deposed term-5 leader (index 4924, `[2,3,5] -> [1,2,3,5]`), the term-8 leader
had compacted past it, and the followers rejected its snapshot forever,
because `ProbeSnapshotMetadata` accepts a snapshot reaching a locally pending
configuration entry only if it describes exactly that entry.

That is now fixed: a snapshot whose term is newer than the pending entry's
and that covers the entry's index while naming an earlier configuration shows
that the leader's committed entry at that index is a different one, so the
follower validates it against its committed configuration and discards the
pending entry with the rest of its conflicting log. A snapshot in the pending
entry's own term cannot omit it (that term's only leader appended it) and is
still rejected. `test_newer_snapshot_discards_divergent_pending_configuration`
in `test/test_configuration.cpp` reproduces the stuck follower, and restarting
the preserved cluster from the failed run with the fixed binary let both
followers install the leader's snapshot and the leader finalize
`[1,2,3,5]`. After the fix, seeds 1-6 passed (2026-12-01), and the mode runs
in CI (`membership-long`, 70 s).

The same runs also showed compaction failing on every server while a joint
configuration was committed and the previous snapshot was stable
(`Checkpoint failed: Invalid snapshot configuration lineage`). `CaptureSnapshot`
copied the previous snapshot's stable identity on top of the joint one; it now
does that only when no configuration entry describes the boundary. While
voters have not all acknowledged the configuration, compaction waits; `kv`
logs `Checkpoint deferred until every voter acknowledges the configuration`
and `Checkpoint resumed` when that starts and ends. Compaction also waits
while snapshot transfers pin older generations (`TCompactionDeferred`, logged
as `Checkpoint deferred: ...`). Any other error is logged as
`Checkpoint failed` and fails the run, so a bug like this one now fails CI
instead of only appearing in server logs.

## Power loss

`--power-loss --lazyfs PATH` puts each server's working directory, which holds
its durable state, on its own [LazyFS](https://github.com/dsrhaslab/lazyfs)
mount. LazyFS keeps written data in its own cache until the application syncs
it. Kills become power losses: the harness kills the server, sends
`lazyfs::clear-cache` to drop everything it had not synced, and restarts it on
the same mount (one or two servers at a time). Server logs stay outside the
mounts. The harness unmounts everything when it ends, also after a failure.

LazyFS runs single-threaded (FUSE's `-s`); `--lazyfs-multithreaded` restores
FUSE's worker threads. Multi-threaded LazyFS races on its page cache's tables
([lazyfs#19](https://github.com/dsrhaslab/lazyfs/issues/19)) and then aborts
("Resource deadlock avoided"), segfaults or hangs, leaving its mount
disconnected: two of ten copies of seed 45751 failed that way on GitHub's
runners. A run that fails only because a server's LazyFS exited or its mount
stopped answering exits with status 3 and prints a line starting
`INFRASTRUCTURE:`. The history must still check linearizable and every crashed
server must have lost its mount; a non-linearizable history is status 1
whatever LazyFS did. CI marks such jobs "LazyFS, not miniraft" in the run
summary, and still fails them.

LazyFS builds from source with `libfuse3-dev`; it runs as the same user
without `allow_other`, so `/etc/fuse.conf` needs no change:

```sh
git clone https://github.com/dsrhaslab/lazyfs && cd lazyfs
(cd libs/libpcache && ./build.sh) && (cd lazyfs && ./build.sh)
tools/faults/kv_linearizability.py --power-loss --lazyfs .../lazyfs/lazyfs/build/lazyfs
```

Results (2026-11-30, 60 s each): five seeds, one with `--idempotent`, passed
with 2-6 power losses each. With the durable store's `fsync` and `fdatasync`
turned into no-ops, three of four seeds failed (restarted servers rejected their
truncated state, "Invalid durable state file size/type"), and one passed: a
server that loses all its state can also restart empty and catch up, so a run
does not always expose missing syncs.

`--torn-writes` (with `--power-loss`) makes the first fault of every run a
torn write and turns about half of the later single-server power losses into
torn writes; a run in which no tear was applied fails, so a pass always
includes at least one torn-append recovery. The harness arms LazyFS's `torn-op` fault on
the server's current durable log generation: the next write to it is split in
two, only the first part reaches the underlying file, and LazyFS crashes,
losing all other unsynced data. The harness then kills the server, remounts
the same root and restarts it. Servers compact every 2000 entries in this mode
instead of 50, so the armed log generation is still current when the next
append arrives. If no write arrives within 5 s, a plain power loss is applied
instead.

Recovery reads the log only up to the length its manifest published and
checks it against the manifest's checksum; anything after that (an append
whose manifest update never happened, torn or not) is truncated, and the
server logs `Durable log: discarded N unpublished tail bytes`. The harness
counts these lines.

Results (2026-11-30, 60 s each): seven seeds, one idempotent, passed; four
drew 8 torn writes between them, all of which crashed LazyFS mid-record, and
every torn server recovered and rejoined. Plain power losses also left
unpublished tails (synced log data, unsynced manifest) in two seeds. With tail
truncation disabled, the idempotent seed failed: servers restarted on the
torn log crashed on their next append ("Durable log length changed before
append").

`--reorder-writes` (with `--power-loss`, implying `--torn-writes`) tears the
same appends, but the later bytes of the write reach the disk without the
earlier ones, as a disk that reorders an unsynced write's pages would: LazyFS
splits the write into thirds and persists a random set that is not a prefix
(only the second, only the third, the first and third, or the second and
third). Each append is one `write` followed by `fdatasync`, and every
manifest is synced before its rename, so no file ever has two unsynced writes
for LazyFS's `torn-seq` fault to reorder; reordering within one write is what
this storage can see. Results (2026-12-21, 60 s each, local LazyFS at
`3edad01`): seeds 6100011-6100013 with asynchronous storage and
6100111-6100113 with `--sync-storage` passed, with 13 reordered tears between
them covering all four part sets. Every torn server recovered, discarding
unpublished tails of 19 to 52 bytes, and rejoined.

### Devices that lie about flushes

`--lying-fsync N` (with `--power-loss`, N of 1 or 2) makes N servers' `fsync`
and `fdatasync` calls in their data directories return success without
syncing, for 1-4 s, and then cuts their power. The storage shim
(`tools/faults/storage_fault.c`, `ERRNO=LIE`) answers the syncs, so LazyFS
drops everything they covered. Renames are metadata, which LazyFS passes
through, so they survive. This is a disk with a volatile cache that ignores
flush requests. A restarted server must refuse its storage ("Cannot open
Raft storage: ...") and stay down, or recover. Any other exit is a crash, and
lying faults stop once refusals would leave fewer than three servers.

Results (2026-12-22, 60 s each, local LazyFS at `3edad01`): seeds
6300101-6300103 (one server at a time) and 6300201-6300203 (two) with
asynchronous storage, and 6300111 with `--sync-storage`, passed. All 13
lied-to servers refused with "Invalid durable state file size/type": the
manifest is renamed into place after its lied-about sync, so the rename
survives the power loss and its contents do not. `--lying-fsync-target log`
fakes only the log sidecar's syncs (`state.durable.<i>.log.<n>`), so the
manifest, which names the log and its size, is synced and survives. Seeds
6300701-6300705 (2026-12-24, `--lying-fsync 1`, asynchronous storage) passed:
the shim lied to 10 `fdatasync` calls, all on log sidecars, and all 10
lied-to servers refused with "External durable log size does not match its
manifest". `--lying-fsync-target snapshot` fakes only the syncs of paths
containing `.snapshot.`: the Raft snapshot sidecars
(`state.durable.<i>.snapshot.<index>.<term>`) and the kv state snapshot
(`state.snapshot.<i>`), each written to a `.tmp` name, synced and renamed.
Seeds 6300801-6300805 (2026-12-24, `--lying-fsync 1 --value-bytes 60000`)
passed. Of 9 lied-to servers, 8 compacted while lied to and refused with
"Invalid durable state file size/type": the renames survived the power loss
and the contents did not, so the sidecar the synced manifest names and the kv
snapshot were both empty (0 bytes), and the open's size check stopped the
server. The ninth (n5 in seed 6300803) compacted nothing in its window and
recovered. A sidecar that keeps part of its contents would meet the digest
check instead; LazyFS's power loss empties an unsynced file, so this run does
not reach it. `Durable.durable_manifest_rejects_full_length_snapshot_with_zeroed_pages`
(`test/test_durable.cpp`) covers it: a sidecar at full length with all but its
first 4 KiB zeroed is refused with "External durable snapshot digest does not
match its manifest", and no file changes. With the digest check disabled, the
snapshot codec's own checksum still refuses it ("Snapshot checksum mismatch").
The kv checkpoint export (`state.snapshot.<i>`) was also empty in these runs,
though Raft storage refused first. `Snapshots.snapshot_store_rejects_empty_and_zeroed_page_exports`
(`test/test_snapshots.cpp`) checks that its loader refuses an empty export
("Invalid snapshot file type/size") and one with zeroed pages ("Snapshot
checksum mismatch") without changing it; `test/smoke_kv_checkpoints.py`
shows that kv then exits with "Cannot open checkpoint export" rather than
restoring partial state.
No server served from a disk that had lost synced data: recovery checks the
manifest's size and the log length it publishes, so such a loss stops the
server instead of rolling it back.

`--disk-rollback N` (N of 1-3) models the loss that recovery cannot see. It
saves N servers' disks (their LazyFS roots, which hold synced data only, with
each server stopped during the copy), then 1-4 s later cuts their power and
restores the copies. Every write, sync and rename since then is lost, so each
disk looks consistent but has forgotten votes and log entries it had
acknowledged. Raft is not specified to survive this, so a failure here is not
by itself a bug. Seeds 6300301-6300303 (one server) and 6300401-6300403
(three, a majority) passed with 2-4 rollbacks each. Unless the two servers
that kept their disks are down too, one of them wins the next election, since
the others' logs are behind, and repairs the rest.

`--forced-rollback` is the positive control. Every fault rolls back the leader
and two others while the remaining two stay down for 10 s, so the stale
majority elects a leader and takes writes. The run passes only if the checker
reports the lost writes (NOT linearizable). At first it did in 4 of 5 seeds
(6300501-6300505), with 2-3 keys each: in seed 6300504, stale leaders were
elected in terms 4-6 but no client read a lost write before a later write
replaced it, and keys of earlier epochs are never read again. So while the two
up-to-date servers are down, a verifier now reads every key of each epoch since
the disks were saved (6-9 keys), retrying until the stale majority answers.
With it, all 10 seeds 6300501-6300510 found the lost writes, in 9-15 keys
each, 6300504 included. A control run that fails is a harness bug, or a sign
that the rollback did not take.

Both run on GitHub's runners on demand, never nightly: dispatch the
linearizability workflow with `power_loss_only` set to `lying-fsync`
(`--lying-fsync 1`), `lying-fsync-log` (`--lying-fsync 1
--lying-fsync-target log`), `lying-fsync-snapshot` (`--lying-fsync 1
--lying-fsync-target snapshot --value-bytes 60000`) or `forced-rollback`, and `power_loss_copies` for parallel
copies of one seed. On 2026-12-23, three copies of `lying-fsync` seed 86021
passed (run 51481398250), each with n4 and n1 refusing their storage. On
2026-12-24, five copies of seed 86031 passed (run 51603186532): in each, n2
(lied to for 1.3 s) and n5 (3.7 s) refused with "Invalid durable state file
size/type", the lost manifest, and no lied-to server served from its storage.
Three copies of `lying-fsync-log` seed 106071 passed the same day (run
51614594258): in each, n5 and n2 refused with "External durable log size does
not match its manifest". Three copies of `lying-fsync-snapshot` seed 116091
passed (run 51646445363): in each, n3 refused with "Invalid durable state
file size/type". Of three
copies of `forced-rollback` seed 96031 (run 51481414997), two found the lost
writes (one key each) and one found none, the limit of seed 6300504 above,
before the verifier reads. With them, all three copies of seed 96031 found the
lost writes (run 51502504463, 10-11 keys each).

This still runs on one machine and one filesystem. It tears only the log
sidecar, not snapshot or manifest files, whose replacement is atomic by
rename.

The `Linearizability` workflow's `kv-faults-power-loss` job builds LazyFS from
a pinned commit (`3edad01`) with `fuse3` and `libfuse3-dev` and runs this mode
with `--torn-writes` for 60 s nightly and on demand, uploading server and
LazyFS logs on failure. Its `reorder` entry runs once a night with
`--reorder-writes`; its first four nights passed (2026-12-22 seed 76001, run
51033055955, 3 reordered tears; 2026-12-23 seed 76011, run 51307011292, 2;
2026-12-24 seed 76051, run 51566259993, 2, persisting parts 2-3 and 2;
2026-12-25 seed 76101, run 51772196122, 1, persisting 2 of 3 parts of a log
sidecar write). Its `large-snapshot` entry runs once a night without
torn writes and with `--value-bytes 60000` (see "Large snapshots and the
transfer window").

To chase one seed on GitHub's runners, dispatch the workflow with
`power_loss_only` set to a storage variant (such as `large-image`),
`power_loss_seed` set to the seed and `power_loss_copies` up to 10: the run
skips every other job and runs that many copies of the one variant in
parallel, all on the seed as given, without the variant's seed offset.
With `power_loss_kill_lazyfs` as well, each run SIGKILLs one server's LazyFS
20 s in (`--kill-lazyfs 20`), and a job passes only if the harness exits with
status 3: this checks that LazyFS failures are still told apart.

## Storage errors

`--storage-faults` makes one storage call fail in a running server: `write`,
`pwrite`, `fsync`, `fdatasync` or `rename` returns EIO or ENOSPC, as a disk
or a full filesystem would. Every server preloads `tools/faults/storage_fault.c`,
which the harness compiles into the work directory. The shim does nothing
until the harness writes the server's arm file, which names the call, the
error, a path filter and how many matching calls to let through first. The
targets are the Raft store's manifest and log (`.durable.`), snapshot images
(`.snapshot.`, which background compaction writes; `.payload.` too with
`--large-image`) and anything in the server's directory, including the
directory's own fsync and the checkpoint export. One call fails and later
calls succeed again: a server that retried after a failed fsync would look
healthy, though the kernel may have discarded the data.

Each fault ends one of these ways:

- **fail-stop**: the server logs `Fatal durable storage error` (or
  `Fatal Raft storage error` for the legacy store) and exits. The harness
  restarts it after 1-3 s; it must recover from what is on disk and catch up.
- **checkpoint export failed**: the error hit the checkpoint export
  (`state.snapshot.N`), which kv logs as `Checkpoint failed` and repeats a
  second later. The export is a startup shortcut; the Raft store holds the
  snapshot.
- **not triggered**: no matching call within 8 s; the shim is disarmed.
- **survived**: the call failed on the Raft store and the server kept running.
  The run fails and the report lists the call and the server's next log lines.

A run passes when the history is linearizable, no server crashed (an exit
without the fatal message, or a failed restart), nothing survived, and at
least one fault stopped a server.

The mode found that background compaction did not stop on a failed write,
sync or rename of its snapshot files: the writer thread's error reached kv's
checkpoint loop, which logged it, and the next publication switched the
manifest to the incomplete files and removed the previous snapshot. Until a
later compaction replaced it, a crash left a store that could not be opened
(see [durable-state.md](durable-state.md)). On the code before the fix, two
of eight 90 s runs (seeds 3 and 7) reported a server that kept running after
a failed rename of `state.durable.N.snapshot.I.T`.

Results with the fix (2026-12-09, 90 s each, 24 CPUs), all passing:

| Mode | Runs | Fail-stop, then recovery | Checkpoint export failed | Not triggered |
| --- | ---: | ---: | ---: | ---: |
| default (asynchronous storage and compaction) | 16 | 58 | 5 | 14 |
| `--sync-compaction` | 8 | 39 | 4 | 2 |
| `--sync-storage` | 8 | 23 | 3 | 7 |

The 120 fail-stops covered `write` (26), `pwrite` (14), `fsync` (42, 22 of
them the directory's), `fdatasync` (17) and `rename` (21), 12 of them on
snapshot images. Not covered: errors on reads, a device that reports success
and loses the write, and errors during startup recovery, which are already
exceptions that stop the server. The nightly `kv-faults` job runs
`storage-faults` and `storage-faults-sync` (with `--sync-storage`).

## Slow disks

`--slow-disk` slows a disk instead of failing it: a gray failure, in which
the server stays up and only gets slower. It uses the same shim, which has a
second arm file for delays. Every 2-6 s, alongside the other faults, the
harness picks a running server (the leader in half of the episodes) and for
3-8 s makes each matching storage call sleep 20, 50, 100, 200 or 500 ms of
real time before it runs: the Raft store's syncs (`fsync`, `fdatasync` on
`.durable.`), all its writes as well, or every write, sync and rename in the
server's directory (snapshot images and the checkpoint export too). The
delay bypasses libfaketime, so it stays real under `--clock-skew`. A restart
ends the episode.

The cluster must stay correct and keep serving. The run reports the ok
operations per second during episodes and otherwise, and fails if no episode
stalled a call. A server that exits during an episode is a crash.

Results (2026-12-13, 90 s each, 24 CPUs), all passing:

| Mode | Runs | Episodes | On the leader | Stalled calls | ok/s during episodes | ok/s otherwise |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `--slow-disk` | 10 | 93 | 49 | 92 | 235 | 281 |
| `--slow-disk --sync-storage` | 10 | 87 | 52 | 86 | 191 | 281 |

An episode that stalled nothing had its server killed or restarted first.
With synchronous storage the Raft worker itself waits for the slow sync, so a
slow leader costs more. The nightly `kv-faults` job runs `slow-disk`,
`slow-disk-sync` and `slow-disk-tight-expiration`, which adds
`--leadership-expiration-ms 360`: 1.2 election timeouts instead of the default
2, so a stalled leader yields sooner and more often. On 2026-12-17 seeds
2900101-2900103 passed at both settings; ok operations per second during
episodes were 185, 242 and 244 at the default and 257, 248 and 266 at 360 ms,
and the highest term reached was 10, 3 and 8 against 10, 4 and 6.

The first nightly runs of `slow-disk-tight-expiration` were on 2026-12-18
(run 50269036114, seeds 3700951, 3750951 and 3800951), 2026-12-19 (run
50470099974, seeds 3700961, 3750961 and 3800961) and 2026-12-20 (run
50607669305, seeds 3700971, 3750971 and 3800971). All nine jobs passed and
none failed.

## At-rest corruption

`--corruption` damages storage while a server is stopped. A nemesis fault
kills a running server, picks one of its storage files (the Raft store's
manifest, a log generation, a snapshot sidecar or payload, or kv's checkpoint
export `state.snapshot.N`), damages it (a flipped bit, a zeroed 512-byte
block, or a truncation at a random length) and restarts it. Every run damages
at least one file.

- **refused**: damaged storage must stop the server before it serves: kv
  exits with status 1 and `Cannot open Raft storage: ...` or `Cannot open
  checkpoint export: ...` (a checksum, digest, header or length check). The
  harness then puts the original bytes back and the server must start and
  catch up. Restoring the bytes only keeps the cluster at full strength; a
  real node with damaged storage is replaced under a new ID
  ([lost storage](durable-state.md#lost-storage)).
- **started**: the server started from a damaged log, sidecar or payload. That
  is allowed only where recovery reads none of the damaged bytes; the history
  check shows whether it served anything wrong. A damaged manifest or export
  that starts fails the run.

A crash (an exit without the message, or a signal) or a restored server that
does not start fails the run. Zeroing a block that was already zero changes
nothing and is not counted.

The mode found that kv aborted on damaged storage: recovery's exception was
not caught, so every damaged file ended in `std::terminate` and a core dump.
kv now names the damaged store and exits with status 1. A damaged export still
stops the node, as `test/smoke_kv_checkpoints.py` requires, though the Raft
store holds the same data: detected corruption points at the disk, and the
operator decides.

Results (2026-12-13, 90 s each, 24 CPUs), all passing:

| Mode | Runs | Episodes | Refused, then restored | Started | Crash |
| --- | ---: | ---: | ---: | ---: | ---: |
| `--corruption` | 10 | 44 | 44 | 0 | 0 |
| `--corruption --sync-storage` | 10 | 48 | 48 | 0 | 0 |

The 92 refusals covered the manifest (19), log generations (30), snapshot
sidecars (21) and the checkpoint export (22), by flipped bit (30), zeroed
block (31) and truncation (31); every one was caught. Payload files appear
only with `--large-image`; files above 64 MiB are not damaged, so the harness
can keep their original bytes. Two runs against kv before the fix ended all
eight of their episodes in a crash. The nightly `kv-faults` job runs
`corruption` and `corruption-sync`.

## Clock skew

Raft here reads time only from `steady_clock`, and nodes never compare clocks,
so an offset between machines does not matter; the rate at which each clock
runs does. Election timeouts, heartbeats and leadership expiration are all
measured on the local clock. `--clock-skew` runs each server under
[libfaketime](https://github.com/wolfcw/libfaketime) at its own fixed rate:
0.5, 0.75, 1, 1.5 and 2 shuffled over the five servers from the seed. A
restarted server keeps its rate. libfaketime scales the monotonic clock and the
process's sleeps together, so a server at rate 2 runs its whole timer
schedule twice as fast as real time. The path defaults to Ubuntu's
`libfaketimeMT.so.1`; `--faketime LIB` overrides it. The library is added to
`LD_PRELOAD` after `stdbuf`, because some `stdbuf` implementations replace
`LD_PRELOAD` instead of extending it.

Consistent reads confirm leadership with a quorum round instead of a time
lease, so skew should cost only availability. Results (2026-11-30, 60 s each):
four seeds passed, one idempotent and one with `--reads leader`. In three of
them the rate-1.5 and rate-2 servers held 70-77% of the leader time, since
their election timeouts expire first; in the fourth a rate-0.5 server led 83%
of the time, and pre-vote kept the fast followers from disrupting it (the
other followers still heard from the leader and rejected their pre-votes).
The run reports, per server, the terms it led and its share of leader time.
That share comes from the periodic state lines, which a server prints every
2 s of its own clock, so each line is weighted by 1/rate. The run also checks
`/proc/<pid>/maps` of every skewed server, after startup and at the end, and
fails if libfaketime is not mapped. A run with an invalid library failed this
way. There is no time-based read
path to break with a mutation, so this mode has not been shown to catch a
clock-dependent safety bug.

`--clock-drift` starts from the same rates and then, every 3-8 s, gives one
server a new rate while it runs (from its own random stream, so the fault
schedule is the same as without it). Each server reads its libfaketime spec
from `n<i>/faketime.spec`, rewritten atomically. libfaketime computes fake
time as `start + (real - start) * rate + offset`, so a new rate alone applies
retroactively from the process start: changing x2 to x0.5 after 1.2 s stepped
a probe's monotonic clock back by 1.7 s. The harness therefore also shifts the
offset by `(real - start) * (old - new)`, taking the start just before the
fork (never after libfaketime's), plus `0.05 * |old - new|`, so the remaining
error is a short forward step. With 7 changes, a probe reading
`std::chrono::steady_clock` in 4 threads saw no backward step, and its largest
step was 0.08 s. A restarted server starts at offset 0 with its current rate.
The run reports how many terms each server led.

Results (2026-11-30, 60 s each): four seeds with 9-12 rate changes each, one
idempotent and one with `--reads leader`, passed, with libfaketime mapped in
every server.

The `kv-faults` job's `clock-skew` and `clock-drift` matrix entries run these
modes nightly with libfaketime from Ubuntu's `libfaketime` package.

## Leader leases

`--lease-check` gives every server a gateway and polls each running server's
`/v3/maintenance/status` every 20 ms, recording the harness time just before
each request. A sample with `leaderLeaseRemainingMs` promises that no other
server leads until that time plus the lease ([leader lease](leader-lease.md)).
The server measured from a moment after the request was sent, so the recorded
end is no later than the promised one. A sample in which a server names
itself leader of a newer term shows it led no later than when the answer
arrived. The run fails if that arrival comes before an earlier-term lease of
another server ends, or if no sample carried a lease. The nemesis adds
leadership transfers through the leader's gateway (`transfer-leadership`),
which must wait for the lease the leader reported. The run reports how many
samples carried a lease, the transfers and their durations, and the closest
handover: the smallest time from the end of the latest earlier-term lease to
the first sighting of the next leader.

The lease counts on every node's clock measuring an election timeout alike.
With `--clock-skew` or `--clock-drift` (rates 0.5 to 2), overlaps are
expected, so they are reported with their length, not failed.

Results (2026-12-28, 60 s each, a 300 ms election timeout):
- Seed 11 without clock faults passed. 2,707 of 13,423 samples carried a
  lease, 7 leaderships were seen, and both transfers answered in 0.28-0.29 s.
  The closest handover came 16 ms after a lease ended.
- Seed 12 with `--clock-drift` passed with one reported overlap: n5 led term
  13 84 ms before n2's lease of term 12 ended. It came from a transfer that
  answered in 0.19 s, less than the election timeout, so n2's clock ran fast
  and it waited out its lease early.

Nightly results (`kv-faults`, 3 seeds a mode, 60 s each, a 300 ms election
timeout):

| Night | Mode | Closest handover | Overlaps (longest) | Transfers answered |
|---|---|---|---|---|
| 2026-12-29 | `lease-check` | +12 to +15 ms | none | 10 of 10 |
| 2026-12-29 | `lease-check-netem` | +6 to +84 ms | none | 4 of 6 |
| 2026-12-29 | `lease-check-clock-drift` | -83 to -128 ms | 6 (128 ms) | 8 of 8 |
| 2026-12-30 | `lease-check` | +7 to +15 ms | none | 5 of 5 |
| 2026-12-30 | `lease-check-netem` | +16 to +25 ms | none | 6 of 6 |
| 2026-12-30 | `lease-check-clock-drift` | -124 to -306 ms | 7 (146 ms) | 11 of 11 |
| 2026-12-31 | `lease-check` | +11 to +14 ms | none | 7 of 7 |
| 2026-12-31 | `lease-check-netem` | +8 to +24 ms | none | 11 of 14 |
| 2026-12-31 | `lease-check-clock-drift` | -89 to -126 ms | 5 (126 ms) | 6 of 7 |
| 2026-12-31, by hand | `lease-check` | +20 ms | none | 3 of 3 |
| 2026-12-31, by hand | `lease-check-netem` | +14 ms | none | 4 of 5 |
| 2026-12-31, by hand | `lease-check-clock-drift` | -134 ms | 5 (134 ms) | 5 of 5 |

Every run without clock faults saw each new leader only after the earlier
leases ended. Every transfer that got no answer ran under netem, which drops
and delays packets, or under clock drift. Under drift a transfer could finish in 0.06
s, well under the election timeout, because the old leader's clock ran
fast.

On 2026-12-30 one drift seed's closest handover, -306 ms, was longer than its
longest reported overlap, 146 ms. Overlaps were checked only when a sample
showed a new leader, against lease ends recorded by then. An old leader's
later sample can promise a lease past a newer leader's first sighting, and
that case went uncounted. Overlaps are now worked out from all samples when
the run ends, so a missed overlap can no longer let a run without clock
faults pass. The 2026-12-30 drift overlaps above are as the run reported
them, before the change. From 2026-12-31 on, each drift seed's longest
overlap equals its closest handover (124, 89 and 126 ms that night).

The rows marked "by hand" come from a run started by hand on 4ae7232 (run
52997536563), one seed a mode, after the silent-peer reconnects (#195,
#196). Every netem job in it saw packets on the leader's links: 1,202 to
17,220 a run.

A client needs a margin at least as large as the clocks' rate difference
times the lease. That is parts per million on real hardware, but these runs
use rates up to four times apart.

The `kv-faults` job's `lease-check`, `lease-check-netem` and
`lease-check-clock-drift` matrix entries run these modes nightly.

## Network delay, loss and reordering

`--netem` runs the cluster in a private network namespace and shapes its
loopback with `tc netem` while the other faults go on. The harness re-executes
itself under `unshare -rn`: the user namespace gives it `CAP_NET_ADMIN` over
the new network namespace, so no root is needed where unprivileged user
namespaces are allowed. Episodes of 3-8 s, with 1-4 s unshaped in between, are
of three kinds:

* the whole loopback gets a random profile (delay 1-80 ms with up to half of
  it as jitter, which also reorders packets; up to 5% loss, 2% duplication,
  20% reordering), so client traffic suffers too;
* chosen directed server-to-server links, sometimes only one direction of a
  pair, get up to three different random profiles;
* one direction of one link loses every packet: an asymmetric partition,
  where i hears j but j does not hear i.

Links are told apart by their proxies' ports. Data from server i to server j
crosses the loopback either to the port of i's proxy towards j or from the port
of j's proxy towards i (replies on j's own connection). A pair of `u32` filters
per directed link sends both into one band of a `prio` root qdisc, each band
with its own netem child; unmatched traffic takes a fourth band. A namespace
check confirmed that dropping 1->2 blocks connections to link (1,2)'s port and
SYN-ACKs from link (2,1)'s port, while 2->1 stays open. The run sums the
packets the per-link qdiscs sent or dropped. It fails if the episodes that
shaped a link of the leader, as it was at the episode's start or end, saw no
packets: the leader's links carry its heartbeats. Links between two followers
can stay idle, because followers send each other nothing. Until 2026-12-31 any
link episode counted, and the nightly `netem-pipeline` job of that day (run
52953660076, seed 2401191) failed on its only link episode, 4->2 between two
followers, with 0 packets. TCP sees real retransmissions, reordering and
duplicated segments. Episodes
come from their own random stream; the other faults keep their schedule. The
mode does not combine with `--power-loss`.

Results (2026-11-30, 60 s each): four seeds, one idempotent and one with
`--reads leader`, passed with 7-8 episodes each, including 2-4 one-way losses
and 1-3 per-link episodes; the per-link profiles handled 3,300-10,700 packets
per run.

The `kv-faults` job's `netem` matrix entry runs this mode nightly, and its
`netem-large-snapshot` entry adds `--value-bytes 60000`. GitHub's
Ubuntu runners restrict unprivileged user namespaces through AppArmor, so
that entry lifts the restriction and loads `sch_netem` first.

## Large snapshots and the transfer window

Two options make the runs exercise snapshot transfer:
- `--value-bytes N` pads every plain write's value to N bytes (at most 60000;
  not with `--idempotent`). About 36 keys then make images of about 2 MiB,
  some 32 ranges per transfer. The history keeps only the short value tag. A
  read is unpadded only when it has exactly N bytes; any other value matches
  no write and fails the check.
- `--snapshot-transfer-window N` passes the same option to every server
  (1 sends ranges one at a time; the servers' default is 128).
- `--large-image MIB` (257 to 900; not with `--idempotent`) runs the servers
  in large-image mode: `--large-snapshot-image-bytes` of 1 GiB, a staging
  directory each, compaction every 1000 entries rather than 50, and a 3 s
  election timeout, since a large compaction holds the Raft worker for
  seconds (`--election-timeout-ms` overrides it). Before the workload it writes MIB of 60 KB values to distinct
  `fill` keys, outside the checked history: the first 63 MiB with every
  server up, so the leader learns n3's large limit, and the rest with n3
  down, topping up until every running server's snapshot exceeds 256 MiB
  (at most 1.5 times MIB). Whichever server leads when n3 restarts is then
  ahead of it by an image above 256 MiB, and n3 must catch up from it; the
  leader can change at that moment, since a synchronous capture can stall it
  for seconds. The run fails unless the proxies forward, to n3, the checksum range
  of an image above 256 MiB within 300 s, and it reports how long that
  took.

Results (2026-12-03, `--large-image 300 --seconds 30`, no netem): seeds 8
and 9 pass, with 5375 and 5264 operations. The preload took 7-10 s. n3
caught up from a 300.1 MiB image 2.0 s (seed 9) and 5.5 s (seed 8) after
restarting. Later faults caused 8 and 9 complete transfers above 256 MiB
(815 and 633 MiB of ranges, one legacy chunk in all). The first attempt
found two problems, both fixed:
- the kv example capped its own snapshots at 128 MiB;
- a compaction refused for size was logged as a failed checkpoint. A voter
  renegotiating its connection briefly certifies only 128 MiB, so the refusal
  is now `TCompactionDeferred`. The two runs logged 24 such deferrals.

Under netem (2026-12-03, `--netem --large-image 300 --seconds 60`, the
scheduled `netem-large-image` entry's seeds 2100001, 2150001, 2200001): all
three pass after the receive budget was judged by route
(docs/large-snapshot-design.md). n3 caught up from 310.4, 304.3 and
302.3 MiB in 9.5, 3.5 and 5.0 s; 3983 to 4822 operations. Before that
change 2200001 failed: compaction stalled at 124 MiB with n3 down. Once kv exported checkpoints on a
thread of its own, the same seeds also passed with `--election-timeout-ms
300`. Seed 2100001 then reached term 16, against 9 without
`--large-image`: the capture still holds Raft.

Since 2026-12-04, kv publishes checkpoints in the background by default
with asynchronous storage: `TDurableState::TOptions::AsyncCompaction`
(docs/large-snapshot-design.md). `--sync-compaction` restores the
synchronous install. The nightly power-loss entry
`large-image-sync-compaction` keeps that path covered. With a 300 MiB
image, a checkpoint's install drops off the Raft worker: 0 ms against
0.5-1.8 s under LazyFS. Writes of 1 s or more within 2 s of a checkpoint
fall from 52 of 629 to 6 of 382 (`--latency`, which reports write latency
near checkpoints and elsewhere).

Every run that checkpoints ends with a summary of the checkpoints in its
server logs. It gives the count, the median and maximum Raft worker and
install times, and how many checkpoints were still unpublished when their
export finished. CI uploads server logs only when a job fails, so this line
carries the numbers for a passing run. Both nightly large-image entries also
pass `--latency`. In large-image mode a second line repeats the Raft worker and
capture times for checkpoints of images above 256 MiB alone: on CI the preload
is slow enough that most checkpoints are of smaller images.

With asynchronous compaction, large-image servers keep a checkpoint image in
memory, under a heap budget of one image, until its payload file is written.
`--snapshot-heap-mib N` lowers that budget (kv's `--snapshot-heap-bytes`). At
256, below the image size, every 300 MiB capture falls back to a staging file
on the Raft worker: about 0.2 s locally against 0 ms held, while smaller
early checkpoints are still held.

A `capability probes:` line follows from the same logs: how many capability
probes were answered, how long after sending the replies were read (median and
maximum), how many probes timed out on a live connection, and how many
connections skipped their probe for legacy fallback. A probe that fails with
its connection, as it does whenever the peer is down behind its proxy, makes
the next connection skip its probe, so legacy fallbacks are common in fault
runs. Timeouts point at a stalled reader or peer. Since commit 60e6eb5 replies
are read within about 10 ms.

On Linux a `memory:` line follows: the lowest available memory, the most swap
used, and each server's peak RSS across its restarts (`VmHWM`, sampled every
second while the process lives). A `cpu:` line gives the busy and I/O-wait
shares and the highest 1-minute load.

Every run reports the InstallSnapshot traffic its proxies forwarded: manifest
ranges, how many of them were windowed, legacy chunks and bytes. Legacy chunks
are transfers that started on a connection in legacy fallback. After a failed
capability probe the next connection skips its probe. For a peer that has
answered probes before, the leader sends no snapshot data over such a
connection, and it is reprobed after 0.5 s. Behind the harness's proxies a
probe fails whenever the peer is down: the proxy accepts the connection and
then closes it. The remaining legacy chunks come from probes that timed out
on live connections, that is, from paused servers (see "Transfer format
across reconnects" in `docs/large-snapshot-design.md`). When any were sent, a
`legacy snapshot chunks by link:` line names each sender and receiver, such as
`n4->n2 1, then 12 ranges`. Ranges after the first legacy chunk on a link
mean a later connection negotiated them; a link with none kept the legacy
format, or its receiver needed nothing more.

Results (2026-12-03, 60 s, `--value-bytes 60000`), each seed at window 32 and
at window 1. All passed with no crashes:

| Mode | Seeds | Snapshot MiB per run | Windowed ranges per run (window 32) |
| --- | --- | ---: | ---: |
| `--netem` | 1, 2, 3 | 25-37 | 249-401 |
| `--power-loss` (LazyFS, async storage) | 1, 2, 3 | 18-26 | 62-224 |
| `--power-loss --sync-storage`, window 32 only | 4, 5 | 26-37 | 197-375 |

Runs with the same seed must not run concurrently outside `--netem`: the seed
picks the server ports, and two clusters on one port block reach each other's
servers.

## Limits

One machine, so network faults only as netem on one loopback (per link and
direction, but ACKs and the proxies' second hop share the default band), and
clock skew only as
per-process rates between 0.5 and 2 (fixed or changing); partitions are
clean cuts of local proxies, and power loss is simulated only with `--power-loss`
(LazyFS). Default and idempotent writes, consistent reads, restarts from
disk with snapshots, leader pauses, ThreadSanitizer builds and voter changes
are covered: one promotion and one removal per run with `--membership`, and
with `--membership-long` several promotions and removals, a learner removal
and two changes back to back. Many more schedules run in the in-process
[randomized cluster simulation](simulation.md).
