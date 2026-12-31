# CI

Four GitHub Actions workflows run here:
- `c-cpp.yml` (C/C++ CI) builds and tests on pushes and pull requests to
  `master`.
- `correctness.yml` (Consensus correctness) runs on every push and pull
  request: the tests in Debug and Release, a full build under ASan and UBSan,
  and libFuzzer.
- `coverage.yml` measures [coverage](coverage.md).
- `linearizability.yml` runs nightly: the [KV fault harness](kv-linearizability.md)
  (also under ThreadSanitizer), power losses on LazyFS, [Maelstrom](maelstrom.md),
  TLC checks of the [TLA+ model](../formal/README.md) and long fuzzing.

## Known intermittent failures

A failure that a rerun of the same commit passes is recorded here with what
was learned, so a repeat can be compared with it.

### SQL membership admin smoke test under ASan (2026-12-17, 2026-12-21)

#### 2026-12-17: `test_sql_membership_admin_mutual_tls`

The `sanitizers` job of Consensus correctness on `master` failed once (run
50129030166, after #115, which changed only a doc). After a fourth SQL node
was added over mutual TLS, `kv --admin status` did not show the four-voter
configuration settled within 60 seconds. The test took 93 seconds.

- The rerun of the job passed, and so did every Consensus correctness run
  since.
- The test passed 56 times locally under the same ASan and UBSan build, 16 and
  then 40 copies at once on 24 CPUs. It passed 20 more times on GitHub runners
  (4 jobs of 5 repeats, run 50827234327), in 35 to 66 seconds each.
- That is 1 failure in 77 runs. The failure left no evidence of its cause, so
  it is not known whether it relates to the shorter
  [leadership expiration](leadership-expiration.md) default (#110) or only to
  a slow runner.
- Since #116 a failure prints the last admin status and the last 200 lines of
  each node's log. A repeat should start from those.

#### 2026-12-21: `test_sql_membership_admin_hardened`

The `sanitizers` job of PR #119, which changed only a unit test and a doc,
failed at the same wait (run 50856726208), and the rerun passed. This time
the diagnostics show more than a slow runner:

- Node 2 led term 2 when node 4 joined as a learner. About 9.7 seconds after
  node 4 connected, node 3 won term 3; the logs do not show why node 2 lost
  leadership.
- Node 3 completed the change (`Membership: voters 1,2,3,4 active`), and nodes
  2, 3 and 4 reached index 108.
- Node 1 stayed at index 106 in node 3's view (`MatchIndex 1:106`, `NextIndex
  1:107`; entry 107 is the joint configuration). For the whole 60-second wait,
  node 1 reported `leader 0`, the initial configuration and the target from
  before node 4 was added, and logged no Raft activity. The test reads the
  status through node 1, so it timed out.
- Any AppendEntries that node 1 handles in the current term sets its leader
  ID, even a refused one. Node 1 therefore most likely never received node 3's
  requests after index 106. That points at node 3's connection to node 1, not
  at a refusal. Node 3 started term 3 with CommitIndex 103, its value as a
  follower, and node 1 committed exactly 103: node 1 received node 3's first
  requests and answered them, and nothing after.
- Pausing the leader for 8 to 14 seconds right after `add 4` (SIGSTOP, regular
  build, TLS and hardened variants) did not reproduce it in 38 runs, 16 of
  them with node 1 as a follower as here.
- The logs were cut short: TLS handshakes from the test's own admin calls
  filled node 1's last 200 lines, and a repeated compaction message filled
  node 2's. A failure now prints each node's `kv --admin status` and log
  tails without TLS chatter, with repeated lines counted once.
- With those diagnostics in place, 8 jobs on GitHub runners repeated all
  three variants under ASan and UBSan 80 times each (run 50891639453): all 240
  passed, in 33 to 68 seconds each.

Both failures came in full `ctest` runs, where these tests start after about
860 others on a busy runner; no isolated repeat has failed, on CI or locally.
Together that is 2 failures in about 340 runs on CI, so a repeat is more
likely to come from an ordinary sanitizer job than from a targeted hunt.

Since the diagnostics merged (#120, 2026-12-21 20:12 UTC), and through
2026-12-24, the three variants passed in 57 `sanitizers` jobs of the
correctness workflow and in 36 C/C++ CI runs, with no failure and no rerun
(one more correctness run, on a flake-hunt branch, was cancelled).
From 2026-12-25 through 2026-12-26 they passed in all 113 more `sanitizers`
jobs. Six of those jobs failed on other tests: a unit test that used
compaction as its unknown-path example (fixed in #168), the race in the next
section (fixed in #171), `test_kv_move` and `test_learner_cli` (below), and
one job on `kv-nested-txn` (run 51870162173) whose log shows every test and
the simulation passing although GitHub records its ctest step as failed.
The cause is still unknown; the next failure's output should show it.

### Null reference in a joint snapshot install (2026-12-26)

The `sanitizers` job of PR #170 failed in
`ReadWrite.server_transitions_membership_and_installs_joint_snapshot_over_socket_transport`
(run 52017032373, attempt 1), and the rerun passed. The forked child that runs
the test exited with code 1, which UBSan uses after a report; the test's own
stage 1 (creating its directory) also returns 1, but the child's log showed:

    /usr/include/c++/15/bits/stl_uninitialized.h:145:17: runtime error:
    reference binding to null pointer of type 'struct TSnapshotConfigurationTransition'

It came while node 4 installed the joint snapshot from leader 2.

- It was a race in the test, not in the library. Each `TRaftServer` runs Raft
  on its own worker thread, but the test called `TRaft`, `TDurableState` and
  the application from the poller thread without the server's serialization
  gate. A poll of node 4's configuration copied a configuration history that
  the worker was reassigning in `TRaft::RefreshConfiguration`.
- One run of the test under ThreadSanitizer reported 173 races. The test now
  makes every such call with all servers held through
  `TRaftServer::WithSerializedRaft`, and TSan reports none.
- The failure never reproduced locally: 100 regular runs and 300 under ASan
  and UBSan (the same GCC 15.2 as CI), before and after the fix, all passed.
- The `sanitizers` job now sets `UBSAN_OPTIONS=print_stacktrace=1`, so a
  UBSan report names its caller.

### Zeroed log bytes after a power loss in LazyFS (2026-12-26)

- The nightly `kv-faults-power-loss (1, 1, large-image-staged)` job failed
  in run 51932758748 (seed 66111, flags `--large-image 300
  --snapshot-heap-mib 256 --latency`). The history checked as linearizable.
  The failure was that n4 lost power at 62.0 s and would not restart:
  "Cannot open Raft storage: External durable log length/checksum mismatch".
- n4's uploaded manifest names log generation 3 with 12043032 bytes and
  1164 records (indexes 5849-7012). The log file has exactly that length,
  and all 1164 records parse. Comparing each record with the same index in
  n1's and n5's logs, only entry 6991 differs, and only in two bytes. At
  file offset 12042240 n4 has zeros, where n1 and n5 have `77` (key
  `e2k1c7-77`). The 21 records written after entry 6991 match.
- 12042240 is 2940 × 4096, so the zeros start a page. The first 6 bytes of
  that page came from the append that ended entry 6991, and the rest came
  from later appends.
- kv computes the manifest's log checksum from the same in-memory bytes it
  writes, and publishes the manifest only after syncing the log. It passed
  `77` to `write()`, and the bytes were synced. The loss happened in the
  filesystem below kv, which here was LazyFS.
- A likely cause is LazyFS's page cache, but this is not confirmed.
  - The harness gives each mount 1 GiB with eviction off. In this run n4
    wrote two snapshot payloads (351 and 363 MB), a 363 MB kv snapshot and
    the log, which is more than that. When the cache is full, LazyFS writes
    uncached blocks straight to the backing file.
  - LazyFS's sync writes each dirty cached block from the start of its page
    (`readable_to + 1` bytes) and ignores where the valid data starts. So if
    a block is ever cached without first reading the page back, its sync
    zeroes the start of the page on disk.
- Two local runs of the same seed against LazyFS 3edad01 passed.
- If this recurs, compare the failed node's log with another node's using
  the uploaded durable files, as above, before suspecting kv's log code.
  Giving large-image mounts a bigger cache, so it never fills, would test
  the cache explanation.

### Servers that exited 1 at the end of a large-image run (2026-12-27)

- The nightly `kv-faults-power-loss (1, 1, large-image)` job failed in run
  52094590253 (seed 46121). The history checked as linearizable, and no
  server lost data.
- When the harness sent SIGTERM at the end, n2, n3 and n4 each logged "The
  server did not stop within 10 s; exiting without a clean stop" and exited
  with status 1, which the harness counts as a crash.
- kv used to give a checkpoint in progress and the server's own stop a
  single 10 s deadline between them. Exports of 357 MiB images took 11 to
  17 s on that runner (n3's log), so the deadline passed while a checkpoint
  was still being written.
- kv now waits up to 60 s for a checkpoint and then gives the server's stop
  its own 10 s. The harness still sends SIGKILL after 10 s, which it
  accepts.
- After this fix (#181), three copies of seed 46121 passed on master
  (run 52120682083, 2026-12-27), and no server exited unexpectedly.

### Other failures a rerun passed

- 2026-12-26: `test_kv_move` (run 52008800741) checked node `via`'s log for
  "peer 3 moved to" as soon as the moved node had a later write. A node
  that does not lead logs the move only when its own reconciliation pass
  applies the committed address, which can come later. The test now waits
  up to 30 seconds for the line.
- 2026-12-26: `test_learner_cli` on `master` after #168 (run 52013051462)
  found more than the lock file in node 3's staging directory after the
  snapshot install. It did not reproduce in 60 local runs against the ASan
  build, 4 at a time. Most likely it was a second transfer in progress, not
  a leak: nodes 1 and 2 run with `--snapshots 1`, so each new term's no-op
  after the restart is compacted at once, and node 3 may need another
  snapshot, while the test's wait only required the first. A completed or
  retried install leaves no stage (`TRaft::OnInstallSnapshot` removes the
  payload before it replies, and a request at or below the commit index
  creates none). The test now waits up to 15 seconds for the staging
  directory to hold only the lock, and fails with each staged file's name
  and size if it does not.
- 2026-12-27: `test_kv_restart_missing_peer` in the sanitizers job of #182
  (run 52123712938) timed out at its last step. Voters 1, 2 and 4 remained
  and node 2 was stopped, so a write through node 4's gateway needed nodes 1
  and 4 to reach each other. No write succeeded within 30 s. The test had
  not failed in CI before, and 40 local runs passed: 20 against the ASan
  build and 20 against the regular one. The test kept no server logs, so it
  is not known whether node 1 ever connected to node 4. On failure it now
  prints each node's gateway status, its last Raft state lines and the tail
  of its log.
- 2026-12-29: the same test failed at the same step in the build job of
  #190 (run 52449130756), and a rerun passed. Nodes 1 and 4 both stayed
  candidates in term 4. The cause was the test. `remove 3` was accepted,
  then nodes 3 and 2 were stopped, but the test never waited for the change
  to finish: from voters 1-4 through the joint configuration to the stable
  1, 2, 4. Until that stable entry commits, an election also needs three of
  the old voters 1-4, which nodes 1 and 4 alone never have. Stopping node 2
  right after node 3 showed it: the status read "configuration 9 1,2,3,4,
  target 11 1,2,4", and no write got through. Usually the change finished
  while the test wrote m/after, which is why it rarely failed. The test now
  waits until the status reports the settled voters 1,2,4 before it stops
  node 2. On failure it prints every peer and membership line of each
  node's log, and the server logs "registered ... in place of its
  unreachable stand-in" when a membership target replaces a stand-in. The
  first entry's guess, that node 1 never reached node 4, was wrong: node 1
  connects to node 4 right after its restart.
- 2026-12-30: `test_kv_transfer` failed in the sanitizers job of #193 (run
  52897249278): "writes stopped for 0.50 s while the leader was removed",
  against a limit of 0.5 s. A rerun passed. Master behaved the same: 15
  local runs each of master and the PR branch had gaps of about 400 ms in
  most runs and under 15 ms in the rest. The test found the leader through
  `/v3/maintenance/status`, asking node 1 first. When node 1 led, that status
  issued a leader lease of about one election timeout, and the membership
  reconciler's handover before the removal waits for a reported lease to end
  ([leader lease](leader-lease.md)). The test removed the leader 0.5 s
  later, so writes waited out the rest of the lease. Waiting 1.2 s instead
  left gaps of 2-6 ms in 10 runs. The test now reads the lease the leader
  reports and waits it out before the removal. 15 runs then passed with gaps
  of 2-3 ms.
- 2026-12-31: the new `test_kv_silent_peer` failed in the sanitizers job of
  #195 (run 52978593005): node 1 caught up, but node 3 never logged the
  silent-peer reset. Node 3's first connection to node 1 went through the
  test's proxy before node 1 listened. The proxy closed it, the probe
  failed, and the next connection ran in legacy fallback, which is redialled
  after 5 s ("Legacy fallback to 1 on connection 2 ended"). That redial
  came just after the black hole and repaired the link by itself. The proxy
  now retries its upstream dial, and the test black-holes the link only once
  node 3's newest connection to node 1 has answered its probe. Four
  concurrent local runs then passed, each catching up in 5.2 s.
- 2026-12-31: the nightly `kv-faults (netem-pipeline, 3)` job failed (run
  52953660076, seed 2401191) with "per-link netem profiles saw no packets:
  the link filters match nothing". Linearizability passed, with no anomaly
  and no crash. The run's only per-link episode shaped 4->2. Neither node led
  at any point in the run (a local rerun of the seed gave the same schedule),
  and followers send each other nothing, so that link carried no packets.
  The check now counts only episodes that shaped a link of the leader, as
  it was at the episode's start or end
  ([netem](kv-linearizability.md)). It draws no extra random numbers, so
  every seed keeps its schedule.

- 2026-12-21: the nightly `kv-faults-power-loss (1, 1, large-image-staged)`
  job failed in `apt-get update` (run 50783185222). The Microsoft package
  repository on the runner image answered 403 Forbidden. The other jobs of
  that run installed their packages, and the rerun passed.
