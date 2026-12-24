# Correctness baseline: v0.1.0-alpha.1

This fork starts from upstream a2848b843b3910664216a00605a406b5516e0f8c.
This is an experimental correctness milestone, not a production-readiness claim.

## Fixes

* Select the strict-majority replication index for both odd and even cluster
  sizes. For four nodes, two replicas must never commit an entry.
* Process request queues from the front, matching std::queue::pop(). This
  preserves FIFO replies for reads, strong reads and writes, and allows an
  earlier committed write to complete while a later write remains pending.
* Resolve the pinned coroio submodule against its upstream URL so forks clone
  successfully. The pinned dependency commit is unchanged.
* Support MINIRAFT_BUILD_NETWORK=OFF and BUILD_TESTING=OFF independently.

## Deterministic failure harness

test/test_correctness.cpp uses virtual time and an explicit message queue.
It uses no sockets, wall clock, sleeps or nondeterministic scheduling.
The eight tests cover:

1. Every replica count for cluster sizes one through eight.
2. FIFO normal-read replies.
3. FIFO strong-read replies.
4. FIFO write replies.
5. Partial write completion without blocking earlier requests.
6. Dropped replication traffic followed by retry, reversal and duplication.
7. Leader isolation, majority election and commit, delayed old-term messages,
   conflicting minority-log replacement and partition healing.
8. A four-node partition where two replicas cannot commit, followed by healing.

Cluster scenarios check commit progress and equality of committed log prefixes.
These are selected deterministic schedules, not exhaustive state-space exploration.
The original baseline did not cover restarts or storage crash injection.
The [application recovery follow-up](application-recovery.md) adds deterministic
node restarts and committed application-history checks. Seeded schedules in the
correctness harness also combine partitions, reordering, duplicates and restarts
across three to five voters, checking leader uniqueness and applied histories.
Torn-write simulation and broader generated schedules remain open.

## Reproduce

Install a C++20 compiler, CMake, pkg-config and GoogleTest development files
(`libgtest-dev`).
For the full build, initialize submodules and install coroio dependencies
(on Ubuntu: liburing-dev, libssl-dev and libsqlite3-dev).

```sh
cmake -S . -B build/core -DMINIRAFT_BUILD_NETWORK=OFF -DCMAKE_BUILD_TYPE=Debug
cmake --build build/core --parallel 4
ctest --test-dir build/core --output-on-failure

git submodule update --init --recursive
cmake -S . -B build/full -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-sanitize-recover=all" \
  -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined"
cmake --build build/full --parallel 4
ctest --test-dir build/full --output-on-failure
```

## Review and validation

The implementing agent performed a source self-review of the final diff,
majority arithmetic, queue ownership and completion ordering, build options,
dependency pin and deterministic test schedules. No independent human or
second-agent review has been obtained. The release is explicitly an alpha.

Local validation: the 27 upstream core tests, eight new correctness tests and
three upstream transport tests pass. The full suite also passes with ASan and
UBSan. The new tests fail against the upstream implementation: majority and
read-order assertions fail, and queued write handling aborts. Local validation
is separate from hosted GitHub Actions results.

## Release gates before production

### Covered since this baseline (status 2026-12-01)

* Linearizability is checked, not only FIFO order. The
  [Maelstrom checks](maelstrom.md) run a five-node lin-kv workload (read,
  write, compare-and-swap) under network partitions and check every key with
  Knossos. The [KV fault harness](kv-linearizability.md) runs five durable
  `kv` servers with snapshots while it kills (SIGKILL) and restarts servers,
  pauses them (including the leader) and partitions them, and checks every
  key's history with a Wing-Gong/Lowe search; it also covers idempotent client
  retries (every write resolved, none applied twice). Both run nightly and on
  demand in the `Linearizability` workflow.
* Strong reads: consistent reads stayed linearizable in every run above. Default
  (flags 0) reads are documented as not linearizable, with a test that shows a
  deposed leader answering one from older state
  ([strong reads](strong-reads.md)).
* Concurrency: a ThreadSanitizer build of `kv` runs the idempotent harness in CI
  and fails on any report. It found two ways a connection node was destroyed on
  the Raft worker and a coroio close-before-deregistration race, all fixed.
* Restarts and generated schedules: seeded deterministic schedules restart
  voters from durable storage across elections
  ([compaction certificates](compaction-certificate-design.md)), and the
  harness restarts real processes from disk.
* Snapshots, compaction and joint membership changes are implemented with
  deterministic tests ([compaction](compaction.md),
  [configuration entries](configuration-entries.md)); the harness runs with
  snapshots every 50 entries.
* The election, replication and joint-consensus rules adopted after the
  simulation fixes are model-checked: a TLA+ model of them satisfies election
  safety, log matching, committed-entry durability and leader completeness
  over its whole state space for four servers, with and without snapshot
  installation ([formal model](../formal/README.md)).
* Parsers of peer-controlled bytes are fuzzed: snapshot images, configuration
  entries, network frames and InstallSnapshot requests into a follower in
  several membership states, with libFuzzer under ASan and UBSan in CI; no
  crash so far ([fuzzing](fuzzing.md)).
* Membership changes in real processes: the KV fault harness's `--membership`
  and `--membership-long` modes run in CI. The longer one promotes and demotes
  voters, removes a learner while servers lag or restart, and makes two
  changes back to back. It found that a follower holding an uncommitted
  configuration entry from a deposed leader rejected every snapshot covering
  it, so it could never catch up once the leader had compacted; fixed, with a
  deterministic test ([KV fault harness](kv-linearizability.md)).

### Still open

* Recovery bugs found by the [randomized cluster simulation](simulation.md),
  which runs real `TRaft` nodes under random message order, loss,
  duplication, partitions, crashes, membership changes and compaction, and has
  found no safety violation in 13,000 seeds; every one of seeds 1-53000 now
  recovers as well.

* Filesystem faults beyond unsynced data and torn log appends. The KV fault
  harness's `--power-loss` mode drops each server's unsynced data with LazyFS
  (and fails without `fsync`), `--torn-writes` tears durable log appends
  (and fails without tail truncation on recovery), and `--reorder-writes`
  persists a torn append's later parts without its earlier ones (each append
  is a single write before `fdatasync`, so there are no separate unsynced
  writes to reorder). `--lying-fsync` acknowledges syncs without performing
  them, on every file or (`--lying-fsync-target`) only the log or snapshot
  files: every lied-to server that lost data so far refused its storage at
  restart rather than serving from it. `--disk-rollback` loses a disk's recent writes,
  syncs and renames together, which recovery cannot detect and Raft does not
  claim to survive; its `--forced-rollback` control shows that the checker
  catches the lost writes (10 of 10 seeds). Other filesystems are untested,
  and LazyFS cannot test them: it holds unsynced data in its own cache and
  drops that cache at a power loss, so the filesystem under its root sees
  only synced writes and never crashes itself. The nightly power-loss jobs
  run on ext4 (`$RUNNER_TEMP` on GitHub's Ubuntu runners), and the local
  `--reorder-writes`, `--lying-fsync` and `--disk-rollback` runs recorded in
  `docs/kv-linearizability.md` (2026-12-21/22) on a tmpfs root; neither
  exercises that filesystem's own crash recovery. Testing ext4, XFS or Btrfs crash
  behaviour needs a crashed block device, such as `dm-log-writes` replayed
  to chosen crash points or `dm-flakey`, which need root or a VM.
* Clocks beyond rate changes, and time-based read paths. The KV fault
  harness's `--clock-skew` and `--clock-drift` modes run each server at a
  fixed or changing clock rate between 0.5 and 2 with libfaketime and pass;
  clocks that stall or step backwards are out of scope for `steady_clock`, and
  no read path depends on time, so there is no lease to break.
* Multi-machine networks: real NICs, routes and MTUs (the KV fault harness's
  `--netem` mode shapes one loopback, per link and direction, including
  one-way loss), load, backpressure and operational APIs.
