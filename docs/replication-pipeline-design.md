# Group commit and pipelined replication

Status: accepted. Stages 1 and 2 are implemented, with the differences noted
under stage 2; stage 3 is not.

## Summary

Do three changes, in this order, measuring after each:

1. **Wake the network thread when Raft work finishes**, instead of polling every
   millisecond. Small, and the other two depend on it.
2. **Group commit on the leader**, with replication running in parallel with the
   leader's own sync. This is the large gain for durable stores.
3. **Pipelined AppendEntries.** Worth doing for high-latency links. Little gain
   is expected on a local network once group commit is in.

## Measurements

Three replicas on one machine (WSL2, ext4), optimized build, 100-byte values,
1 s election timeout. "In flight" is per client connection.

| Backend | Clients | In flight | Writes/s |
| --- | ---: | ---: | ---: |
| In memory | 1 | 1 | 288 |
| In memory | 1 | 100 | 806–824 |
| In memory | 32 | 1 | 7,350–7,770 |
| `--durable` | 1 | 1 | 24–33 |
| `--durable` | 1 | 100 | 49 |
| `--durable` | 32 | 1 | 71–90 |
| `--persist` | 1 | 1 | 19–22 |
| `--persist` | 32 | 1 | 41–73 |

Durable figures varied between runs, and the lower ones include `strace`
overhead. Syncs per write, counted with `strace`, each taking 2–5 ms:

| Backend | Clients | Leader | Each follower |
| --- | ---: | ---: | ---: |
| `--durable` | 1 | 5.00 | 3.02 |
| `--durable` | 32 | 3.12 | 0.19 |
| `--persist` | 1 | 8.00 | 4.04 |
| `--persist` | 32 | 4.26 | 0.38 |

What this shows:

- **The leader syncs once per entry.** With 32 clients, followers already share
  one publication among about 16 entries, because they persist a whole
  AppendEntries batch at once. The leader still publishes each entry separately:
  three syncs per write with `--durable`, which limits it to about 100 writes/s
  on this disk.
- **The critical path is serial.** For one durable write the leader syncs the
  entry, then sends it, then the followers sync, then the leader syncs the new
  commit index, then replies.
- **One connection is limited by polling.** `RunOnRaftWorker` sleeps in 1 ms
  steps waiting for the worker, and each connection handles one message at a
  time. Shortening the sleep to 20 µs in a scratch build raised the in-memory
  single-connection results from 288 to 1,950 and from 806 to 1,956 writes/s.
  The 32-client result did not change, so something else limits it.

## Stage 1: completion notification

The Raft worker signals an `eventfd` when a job finishes. One poller coroutine
reads it and resumes the coroutines whose jobs are done. Other platforms, and
sockets driven by their poller such as `io_uring`, keep polling.

Stage 2 builds on this to drain outbound queues for messages that the worker
produces outside any connection's job. Without that, replies queued after a
deferred flush would wait for the next tick, up to 100 ms.

The shortened sleep above is evidence of the bottleneck, not a proposed fix: it
busy-waits.

Target: single-connection in-memory throughput at least that of the experiment,
with no extra idle CPU.

Result, same setup as above:

| In-memory case | Before | After |
| --- | ---: | ---: |
| 1 client, 1 in flight | 289 writes/s | 2,844 writes/s |
| 1 client, 100 in flight | 829 writes/s | 2,109 writes/s |
| 32 clients, 1 in flight | 7,722 writes/s | 7,840 writes/s |

Durable results did not change (34 to 36 and 87 to 84 writes/s), as expected
while syncs dominate. Idle CPU over 30 s was 0.03–0.04 s per node before and
0.04–0.06 s after, close to the 10 ms resolution of the measurement.

## Stage 2: group commit

### Shape

The leader appends client entries without syncing them. The server then queues a
flush as an ordinary worker job. Because the worker is FIFO, one flush covers
every entry appended by the jobs ahead of it. Entries go to followers while the
leader is still syncing. There is no added timer delay.

### Interface

`IState` gains these, with defaults which leave other backends unchanged:

```cpp
virtual bool SupportsDeferredSync() const { return false; }
virtual void AppendDeferred(TMessageHolder<TLogEntry> e) { Append(std::move(e)); }
virtual uint64_t DurableIndex() const { return LastLogIndex; }
virtual void Flush() {}
```

A backend with deferred sync must make staged entries durable in `Flush()`,
`Commit()` and every other mutation. `TDurableState` and `TDiskState` support it;
`TState` does not, so in-memory behaviour is unchanged.

`TLogLimits::GroupCommit` is unset by default: off when driving `TRaft`
directly, on under `TRaftServer`. Set it to `false` to opt out of either. A
caller which enables it without the server must call `TRaft::FlushLog()`.

Only client appends are deferred. Under the server, an append made outside a
connection's job, such as through `RunSerializedRaftTask`, is flushed by the
next tick, so it can wait up to 100 ms.

### Safety rules

1. The leader counts its own copy toward a quorum only up to `DurableIndex()`,
   including in the joint-election fence check. Followers alone may still form a
   majority, which Raft permits.
2. A follower flushes before acknowledging any entry it holds only staged.
3. Nothing is applied before its commit index is published. `AdvanceCommitIndex`
   still publishes synchronously, which also makes staged entries durable, so no
   separate guard was needed.
4. A failed flush terminates the process, as a failed `Commit()` does.

The leader may send an entry before syncing it. If it crashes first, it restarts
with a shorter log. It cannot reuse that index in the same term, because leading
again requires a new term.

### Results

Same setup as the measurements above:

| Clients, each with 1 write in flight | `--durable` before | after | `--persist` before | after |
| --- | ---: | ---: | ---: | ---: |
| 1 | 34 | 34 | 28 | 33 |
| 32 | 90 | 455 | 76 | 463 |
| 128 | 98 | 1,521 | 79 | 1,425 |

With 32 clients the leader went from 3.12 to 0.32 syncs per write.

Two expectations were not met:

- **A lone write is no faster.** Leader and follower syncs now overlap, but all
  three replicas shared one disk, where concurrent syncs each take longer. Faster
  results on separate disks are plausible and unmeasured.
- **32 clients reached 455 writes/s, not 1,500.** Batches are smaller than
  assumed; 128 clients were needed to reach that rate.

### Requests from one connection

At first a connection waited for each message's job before reading the next, with
the flush queued in between, so one connection barely batched. That covered a
pipelining client and the single connection on which a follower forwards its
clients' writes.

A connection now reads further command requests while earlier jobs are queued.
Other messages are still handled one at a time.

- At most 64 jobs or 4 MiB per connection, and 512 jobs across connections, plus
  one per connection which is always allowed. This keeps pipelining clients from
  filling the worker queue that Raft traffic shares.
- Jobs are submitted in message order, and the reader waits if the queue is full.
- Once a job fails, later jobs from that connection do nothing and the
  connection is retired.
- Sockets which cannot be retired keep the old behaviour.

| Writes/s | Before | After |
| --- | ---: | ---: |
| `--durable`, 1 client, 100 in flight | 57 | 1,511–1,563 |
| `--persist`, 1 client, 100 in flight | 61 | 1,385–1,542 |
| In memory, 1 client, 100 in flight | 2,109 | 21,978 |
| `--durable`, 32 clients via a follower | 88 | 373–411 |
| `--durable`, 128 clients via a follower | 86 | 1,107–1,226 |

"Before" is with stage 1 for the in-memory row and with group commit for the
others.

Clients of a follower still get less than clients of the leader (about 600 and
1,850 writes/s for 32 and 128 clients). A follower also handles the leader's
replies one job at a time, but pipelining them in a scratch build made no
measurable difference, so that path is unchanged. The cause of the remaining gap
has not been established.

## Stage 3: pipelining

### Today

The leader has at most one entry-bearing batch outstanding per peer.
`NextIndex` moves only on acknowledgement, and `CreateAppendEntries` sends an
empty probe whenever `NextIndex` is ahead of `MatchIndex + 1`. An entry that
arrives just after a batch leaves waits for a full round trip.

### Change

Give each peer an explicit state:

- **Probe:** one request at a time, until the matching point is known. This is
  current behaviour.
- **Replicate:** send new entries as they arrive and advance `NextIndex`
  optimistically, up to a window of requests and bytes (start with 16 and
  8 MiB).

Return to Probe on a rejection, an `RpcTimeout` without progress, a
disconnect, or a snapshot transfer. On a rejection, forget the whole pending
window so that later rejections of the same gap do not back off again; reads
waiting on those requests get a fresh probe.

### Work this forces

- **Outbound queue coalescing must change.** `TNode` replaces a queued
  replication message with a newer one. With pipelining that drops a middle
  batch and guarantees a rejection. Only empty heartbeats may be coalesced, and
  the four-message Raft queue bound must cover the window.
- **Advance `NextIndex` only when `TrySend` accepts.**
- **`TRaft` must learn of peer disconnects.** Only the request processor does
  today.
- The pending window is shared with read probes (`MaxReadProbeWindow`), so its
  sizes must be chosen together.

The wire format does not change, and followers need no change: requests on one
connection are already processed in order. Mixed-version clusters keep working.

### Expected result

It saves up to one round trip of queueing per entry. On loopback the follower's
sync dominates and each batch already carries many entries, so I expect little
change there. Measure it with injected latency (for example `tc netem`, 10 ms
and 50 ms) and keep it only if it pays for its complexity.

### Tests

Reordering is impossible over one connection but loss is not: drop, duplicate
and delay batches within the window; reconnect mid-window; leadership change
with a full window; rejections arriving for several in-flight requests; queue
rejection.

### Status (2026-12-07)

Implemented in `67c9539`, `8664378`, `db24157`, `0194873` and this change.
Against the lists above:

- **Outbound queue coalescing:** done. Entry-bearing AppendEntries have their
  own queue class, never coalesced, sharing `MaxQueuedWindowMessages` (256);
  heartbeats still coalesce.
- **`NextIndex` only on accepted sends:** done (`SendAppendEntries`).
- **`TRaft` learning of disconnects:** not done, and not needed. Batches lost
  with a connection make the next heartbeat fail (its `PrevIndex` is past the
  follower's log), which returns the peer to Probe within a heartbeat
  interval; batches unanswered for `RpcTimeout` do the same.
- **Window sizes with read probes:** done. `MaxInflightAppends` is at most 128
  (half of `MaxPendingAppendRpcs`), and reads stop adding probes at
  `MaxReadProbeWindow` (128).
- **Deviation from "Change":** a rejection does not forget the pending
  window; a success for any request still proves the follower's log. Instead
  a rejection of a request sent before the last backoff is stale
  (`TVolatileState::BackOffSeqno`, by send order). The first version judged
  staleness by position (`PrevIndex + 1 > NextIndex`), which wrongly treated
  every snapshot-boundary probe's rejection as stale;
  `test_rejection_sent_after_a_backoff_is_not_stale` covers the difference.
  Disconnects are not a trigger (above). The partial-batch hold
  (`PipelineHold`) is an addition.

Tests, against the list:

| Case | Covered by |
| --- | --- |
| Drop a batch in the window | `test_rejection_in_a_window_backs_off_once`; simulation drops |
| Duplicate, delay | Simulation duplicates; kv-faults `netem` and `netem-pipeline` (loss, duplication, reordering, delay) |
| Reconnect mid-window | Simulation crashes and partitions, kv-faults; no targeted unit test |
| Leadership change with a full window | Simulation (a new leader starts every peer in Probe); no targeted unit test |
| Rejections for several in-flight requests | `test_rejection_in_a_window_backs_off_once`, `test_rejection_sent_after_a_backoff_is_not_stale` |
| Queue rejection | `test_refused_append_entries_is_not_recorded_as_sent`, `test_queued_append_batches_all_reach_the_socket` |

Coverage: `SIM_PIPELINE=N` sets the simulation's window to N with no hold, and
every run now reports "steps with pipelined batches" (steps where a leader has
more than one entry-bearing request in flight to a peer): about 200,000 to
300,000 per 400 seeds at the defaults. The nightly kv-faults matrix has a
`netem-pipeline` mode (window 4, no hold); a 60 s local run passed.

**Fixed: a removed member with a divergent uncommitted configuration never
caught up.** Two simulation seeds failed liveness this way:
`SIM_FIRST_SEED=37778 SIM_SEEDS=1 SIM_PIPELINE=4` (also 5) and
`SIM_FIRST_SEED=2158 SIM_SEEDS=1 SIM_TRANSFERS=1 SIM_CLOCK_SKEW=1`. A node
outside the configuration held an uncommitted configuration entry from an old
leader; the leader had compacted past what the node held, and the node refused
every snapshot. Two gaps in the snapshot membership checks
(`ProbeSnapshotMetadata` and `OnInstallSnapshot`), not in pipelining, which
only made the state likelier (the pre-pipeline build passed 2,567 seeds of the
same mixes):

- **37778:** the image ended *before* the pending entry (index 7 against 11)
  with a newer term (3 against 2). A snapshot holds only committed entries and
  terms never decrease along the one committed log, so an entry after
  (index, term) with an older term was never committed. The existing discard
  paths needed the image to reach past the entry. Both checks now discard such
  an entry and validate against the committed configuration
  (`test_image_before_older_term_pending_entry_discards_it`; a pending entry
  with a newer term than the image is still kept).
- **2158:** the receiver's committed configuration was a joint one, and the
  image's history finalized it without naming the pending entry, which
  already proved the entry uncommitted (`pendingDiscardedByHistory`). But the
  check that an image completes the committed joint ran only when nothing was
  pending. It now also runs when the pending entry is discarded
  (`test_history_completing_committed_joint_discards_pending_successor`).

Both tests fail on the code before the fix and under removal of their part of
it. 2158 joined the simulation's regression seeds, and CI now runs
`SIM_PIPELINE=4` with clients, group commit, transfers and clock skew.

**Open: a nightly power-loss job hung (2026-12-08).** The first nightly run
with pipelining on (run 47955125157 at `de90443`) passed 25 of 26 jobs,
`netem-pipeline` among them. `kv-faults-power-loss (1, large-image)`, seed
45751, stopped making progress during its preload at 3000 of 5243 values and
sat until the 6-hour job limit; it normally takes 4 to 6 minutes, and no logs
were kept. Locally, with LazyFS at the pinned commit and two CPUs, the seed
did not hang in the preload. In ten runs alternating the default window and
`--max-inflight-appends 1`, all five pipelined runs passed, and two of the
five unpipelined runs failed: a server lost its LazyFS mount after a power
loss ("Transport endpoint is not connected"), and in one the harness then
hung. Earlier local runs also aborted in recovery after power losses
("Unknown external durable log format", "External durable snapshot digest
does not match its manifest"). Nothing ties the hang to pipelining, but the
cause is not known. The harness now fails a preload that acknowledges
nothing for 120 seconds, naming the leader and why writes failed; the CI
step has a 30-minute timeout; and server and LazyFS logs upload on
cancellation too, so a recurrence leaves evidence.

The local harness hang was the fault FIFO: n1's LazyFS mount disconnected on
its own about 72 s in (its server failed with "Transport endpoint is not
connected"; the kernel logged no LazyFS crash then), and at n1's next power
loss the harness opened the FIFO for writing, which blocks until a reader
opens it, freezing the event loop. Fault commands now go through
`Cluster.send_fault`, which fails the run at once, naming the node, when its
LazyFS has exited or nothing reads the FIFO.

The mounts disconnect because LazyFS itself crashes on this machine (WSL2,
libfuse 3.18.2, workdirs on tmpfs). Rerunning seed 45751 with
`--max-inflight-appends 1` and keeping `lazyfs.out`, the fifth run lost n5's
mount with no fault aimed at n5: its LazyFS ended with "terminate called after
throwing an instance of 'std::system_error' what(): Resource deadlock
avoided", and the server then failed with "Transport endpoint is not
connected". The fourth run's n3 LazyFS ended with "terminate called without an
active exception" after FTRUNCATE calls, and n3 then refused its own log after
a power loss ("Invalid durable log entry: record 1195 of 1291 ... length
100664320"). LazyFS also aborts when unmounted at the end of every run here.
So local LazyFS runs cannot tell a miniraft durability bug from a LazyFS
failure. The invalid log entry is worth reproducing on a runner-like Ubuntu
host before it is ruled out.

**Seed 45751 on GitHub's runners (2026-12-08).** Run 48089789856 dispatched
ten parallel copies of `large-image` on seed 45751 at `e161e1f`
(`power_loss_only`, `power_loss_seed`, `power_loss_copies`). None hung: every
preload finished in about 29 s, and every copy ended in 4 to 6 minutes. Eight
passed. Two failed, both on LazyFS and neither on the history: in copy 2 n1's
LazyFS aborted with "Resource deadlock avoided", the crash seen locally, and
the harness stopped at the next power loss; in copy 8 n2's mount disconnected
and its server stopped on "open durable log for append: Transport endpoint is
not connected" (36 keys and 7,747 operations still checked linearizable). So
LazyFS at `3edad01` crashes on the runners too, in about one run in five
here. The 6-hour hang most likely had the same cause: a LazyFS that died, and
a harness that then blocked opening its fault FIFO, which `Cluster.send_fault`
now refuses to do. That is likely, not shown: the hung run kept no logs.
The crash is a race in LazyFS's page cache
([lazyfs#19](https://github.com/dsrhaslab/lazyfs/issues/19)), so the harness
now runs LazyFS single-threaded (`e340f3e`). Rerun the same way (run
48092082218), all ten copies passed, in 4.5 to 5.5 minutes each, as before.

### Code audit (2026-12-07)

Stage 3 read against `HEAD` (`4c4bfa1`) before writing any code. Line numbers
are `miniraft/raft.cpp` unless named.

**Confirmed.** One entry-bearing batch per peer is in flight, but two gates
hold it there, not one. `CreateAppendEntries` (2609) sends an empty probe while
`MatchIndex + 1 < NextIndex` (2616), as the section above says, and
`LeaderTimeout` (3525) sends only when `HeartbeatDue` has passed or
`NextIndex <= LastLogIndex && RpcDue <= now` (3528). `RpcDue` is set to
`now + RpcTimeout` on every send (3533) and cleared only by a response (2541,
2551, 2567). Every inbound message runs `ProcessTimeout` (`net/server.cpp` 113),
so the next batch leaves as soon as a response arrives, not on the 100 ms tick.
Both gates must open in the Replicate state.

**Must change, not in the section above:**

1. **A success moves `NextIndex` back.** The success branch sets
   `NextIndex = MatchIndex + 1` (2540). With an optimistic `NextIndex`, the
   response to the first batch of a window would rewind it and resend the rest.
   In Replicate it must be `max(NextIndex, MatchIndex + 1)`.
2. **Rejections double the backoff once per in-flight request.** A response
   erases its own and all older pending requests (2529), but newer ones stay,
   so each later rejection in the same window backs off again (2561-2570). The
   fix the section above describes is cheap here: on the first rejection clear
   the peer's whole `PendingAppendRpcs` deque. Later responses then match no
   pending sequence number and are ignored by the existing check (2491). Reads
   waiting on cleared requests get a fresh probe through the existing
   `ReadBarrierSeqno` path (2574).
3. **Every send site discards `TrySend`'s result** (3537, 3775, 3809, 4604),
   and `CreateAppendEntries` records the pending request and `LastSentSeqno`
   before the send is attempted (2659-2662). Advancing `NextIndex` only when the
   transport accepts needs one helper that creates, sends, and then either
   advances or drops the pending record.

**Transport.** `TNode::TrySend` replaces any queued message of the same class
(`net/node_impl.h`), and AppendEntries and snapshot chunks share the
Replication class, bounded at four control messages
(`MaxQueuedRaftMessages`, `net/server.h` 746). The windowed snapshot transfer
already solved the same problem: its ranges have their own class that is never
coalesced, bounded at 256 messages and sharing the 64 MiB Raft byte bound
(`SnapshotWindow`, `MaxQueuedWindowMessages`). Entry-bearing AppendEntries
(`Nentries > 0`) can take a class of that kind while empty heartbeats and
probes keep coalescing. A single batch may be up to 64 MiB (`MaxBatchBytes`),
the whole Raft byte bound, so the window must be bounded in bytes (8 MiB, at
least one batch) as well as in requests.

**Not forced, contrary to the section above.** `TRaft` does not need to learn
of peer disconnects for correctness. `TNode` drops its queue on disconnect, and
the next heartbeat (2.5 s by default) carries an optimistic `PrevLogIndex`
that the follower rejects, which resets the peer to Probe. `RpcTimeout`
(10 s by default) bounds it if that is lost too. A disconnect hook only shortens
that recovery; add it after measuring.

**Still to verify before relying on it:**

- Followers keep requests in order: a connection runs up to 64 jobs at once
  (`MaxConnectionJobs`), queued in read order on the FIFO Raft worker, and a
  failed job stops the rest. Replies held for durability (`DurableOutbox`,
  asynchronous publication) must also leave in order. A test should prove both.
- The simulator delivers in-flight messages in any order (`docs/simulation.md`),
  unlike TCP. Reordered windows are safe with the rules above (the follower
  rejects a gap, the leader resets, the late success matches nothing), but they
  will churn between Replicate and Probe. The simulation should run with
  pipelining on, and its delivery model may need a per-link order option to say
  anything about throughput.

**Order of work.** (1) A baseline under latency: `tools/bench/kv_write_bench.py`
on a cluster behind `tc netem` at 10 and 50 ms (the fault harness's `--netem`
already builds a private network namespace). Without a measured gap there is
nothing to win. (2) The send helper and the `TrySend` result, with no behaviour
change. (3) The queue class. (4) The Probe and Replicate state with the window,
the success and rejection rules above, and unit tests from the Tests section.
(5) Measure again, and keep it only if it pays, as the section above says.

### Baseline under latency (2026-12-07)

`tools/bench/kv_write_bench.py` at `c9d945c`, RelWithDebInfo build, three
`--durable` replicas on one machine (WSL2, ext4, 24 cores), 100-byte values,
10 s measured after a 2 s warm-up, one run each. The cluster ran in a private
network namespace (`unshare -rn`, no root needed) with
`tc qdisc add dev lo root netem delay D`. The delay applies to every packet on
loopback, so the round trip is 2D, and it also delays the clients.

| One-way delay | Storage | Clients x in flight | Writes/s | p50 ms | p99 ms |
| --- | --- | --- | ---: | ---: | ---: |
| 0 | sync | 1x1 | 42 | 23.7 | 34.5 |
| 0 | async | 1x1 | 52 | 18.8 | 23.7 |
| 0 | sync | 32x1 | 580 | 54.5 | 82.1 |
| 0 | async | 32x1 | 1,011 | 31.3 | 38.6 |
| 0 | async | 1x100 | 2,880 | 34.5 | 46.7 |
| 0 | async | 128x1 | 3,693 | 35.3 | 41.3 |
| 10 ms | sync | 1x1 | 15 | 60.0 | 93.3 |
| 10 ms | async | 1x1 | 19 | 53.1 | 71.8 |
| 10 ms | sync | 32x1 | 387 | 82.0 | 95.0 |
| 10 ms | async | 32x1 | 461 | 68.2 | 78.3 |
| 10 ms | async | 1x100 | 1,391 | 70.9 | 87.0 |
| 10 ms | async | 128x1 | 1,728 | 75.0 | 79.8 |
| 50 ms | sync | 1x1 | 4 | 217.6 | 221.2 |
| 50 ms | async | 1x1 | 5 | 211.2 | 215.4 |
| 50 ms | sync | 32x1 | 128 | 243.5 | 250.4 |
| 50 ms | async | 32x1 | 141 | 221.5 | 237.9 |
| 50 ms | async | 1x100 | 420 | 233.6 | 235.6 |
| 50 ms | async | 128x1 | 525 | 233.4 | 241.5 |

**What it shows: no gap for pipelining to close under this benchmark.** A
write needs at least the client's round trip and one replication round trip,
4D: 40 ms at 10 ms, 200 ms at 50 ms. Under load, latency is that floor plus the
same local cost as without delay (128x1: 75 ms = 40 + 35, 233 ms = 200 + 33),
and throughput is in-flight writes over latency (128 / 0.233 s = 549, measured
525). If entries waited behind a batch in flight, p50 at 50 ms would be near
300 ms. They do not, because the benchmark's clients are closed-loop: each
sends its next write when the last is answered, so a cycle's writes arrive
together, leave in one batch as soon as the previous response is in, and come
back together. Throughput is not capped by one batch per round trip either:
a batch carries up to 4,096 entries (64 MiB), far above the measured rates.

**Where pipelining would help:** writes that arrive independently (open-loop)
while a batch is in flight wait for it to be answered, up to one replication
round trip (2D), about half that on average. That is a latency gain for such
writes, not a throughput gain. This benchmark cannot show it; an open-loop
mode (a fixed arrival rate, latency measured from the arrival) would.

### Open-loop baseline (2026-12-07)

`kv_write_bench.py --open-loop` offers writes as a seeded Poisson process at a
fixed total rate over 32 connections, without waiting for replies, and
measures each write from its scheduled arrival. Same setup and namespace as
above, asynchronous storage, 10 s after a 2 s warm-up, one run each; no errors
and nothing skipped.

| One-way delay | Offered/s | p50 ms | p99 ms |
| --- | ---: | ---: | ---: |
| 0 | 10 | 13.6 | 66.1 |
| 0 | 50 | 29.8 | 65.1 |
| 0 | 198 | 28.9 | 39.1 |
| 0 | 398 | 33.4 | 74.2 |
| 10 ms | 10 | 54.6 | 106.5 |
| 10 ms | 50 | 78.2 | 122.2 |
| 10 ms | 198 | 80.3 | 140.6 |
| 10 ms | 398 | 76.9 | 109.0 |
| 50 ms | 10 | 249.2 | 369.4 |
| 50 ms | 50 | 287.7 | 386.2 |
| 50 ms | 198 | 285.7 | 359.9 |
| 50 ms | 398 | 268.4 | 337.2 |

**What it shows: independent writes wait, by up to about one replication
round trip.** Against a lone closed-loop write at the same delay (1x1 p50: 19,
53 and 211 ms), open-loop p50 is up to 14 ms higher at 0, up to 27 ms at
10 ms (a 20 ms round trip) and 38-77 ms at 50 ms (a 100 ms round trip); p99 is
125-175 ms above the lone write at 50 ms. The excess grows with the round trip
and stays within one replication round trip beyond what it is at 0 delay,
which fits writes waiting for the batch in flight to be answered. That is
consistent with the stage 3 premise, not a proof of it: the leader's flush job
and the follower's sync also add waits, as the 0 ms rows show.

**Estimate:** pipelining could take most of that excess off independent
writes, at 50 ms one way roughly 40-75 ms off p50 (15-25 %) and more off p99,
with no throughput change (see the closed-loop baseline). On a local network
the gain is a few milliseconds.

**Recommendation:** implement stage 3 only if clusters over high-latency links
(tens of milliseconds between replicas) are a target. The audit above lists
the work; a prototype should be judged by this open-loop benchmark at 50 ms.
One run per point, one shared disk under WSL2, and uniform netem delay without
jitter or loss limit these figures.

### Step 4: the Replicate window (2026-12-07)

Each peer is in one of two states (`TVolatileState::Replicating`):

- **Probe** (initially, and after a rejection, a compacted-prefix hint, a
  snapshot install or an RPC timeout): as before pipelining, one batch per
  round trip, resent from `NextIndex` after `RpcTimeout`.
- **Replicate** (after any success, when `TLogLimits::MaxInflightAppends` is
  above 1): `LeaderTimeout` sends batches back to back while fewer than
  `MaxInflightAppends` (16) batches and `MaxInflightAppendBytes` (8 MiB) of
  entries are unanswered; `SendAppendEntries` moves `NextIndex` past each
  accepted batch. A success sets `NextIndex` to
  `max(NextIndex, MatchIndex + 1)`, so an early reply does not rewind it.
  Heartbeats and read probes follow the batches without entries. If batches
  stay unanswered for `RpcTimeout`, the peer returns to Probe from
  `MatchIndex + 1`.

A rejection backs off from its own request's position
(`min(NextIndex, PrevIndex + 1)`), not from the end of the window. A later
rejection whose request starts beyond the current `NextIndex` is stale and
changes nothing, so a window backs off once; this also stops two Probe-state
heartbeats with the same position from doubling the backoff twice. Pending
requests are not cleared on a rejection: a success for any of them is still
proof of the follower's log.

Tests: `test_replicate_window_sends_batches_without_waiting` (the window
bound, no rewind on an early success) and
`test_rejection_in_a_window_backs_off_once` (a lost batch in the middle, then
a stale rejection, then recovery); each fails under its mutation. One existing
test changed: `test_quorum_retires_offline_voter_before_compaction_and_snapshot_rejoin`
now asserts the offline voter's `MatchIndex`, not its `NextIndex`, is behind
the snapshot (pipelining moves `NextIndex` over batches lost in the outage
until the RPC timeout). The randomized simulation ran 1,757 seeds over four
fault mixes (plain; clients and group commit; transfers and clock skew; admin
and priority) with `SIM_STRICT_LIVENESS=1`: no safety failures, every cluster
recovered.

**Result.** The open-loop benchmark, same setup as above, with the window
build (16) and a build with `MaxInflightAppends = 1` run alternately, two runs
each (the disk was slower than for the baseline above, so only the
side-by-side numbers compare):

| One-way delay | Offered/s | p50 ms, window 1 | p50 ms, window 16 | p99 ms, window 1 | p99 ms, window 16 |
| --- | ---: | --- | --- | --- | --- |
| 50 ms | 10 | 291, 312 | 244, 246 | 405, 414 | 303, 315 |
| 50 ms | 50 | 318, 310 | 264, 271 | 630, 381 | 330, 331 |
| 50 ms | 198 | 322, 301 | 277, 280 | 1554, 382 | 364, 378 |
| 50 ms | 398 | 289, 346 | 295, 266 | 399, 1879 | 426, 375 |
| 0 | 50 | 78, 62 | 67, 63 | 256, 150 | 340, 225 |
| 0 | 398 | 73, 72 | 85, 85 | 387, 268 | 303, 328 |

At 50 ms one way, pipelining takes 38-65 ms off p50 at 10-50 writes/s and
21-45 ms at 200/s, close to the estimate, and 50-100 ms off p99; both
window-1 runs at a 100 ms round trip also had a p99 above 1.5 s, which
window 16 did not. At 400/s batches are already full every tick and the
difference is within noise. With no delay the two builds match at 50/s; at
398/s window 16 was about 12 ms higher at p50 in both runs. The next section
explains that and adds the hold that removes it.

### The pipeline hold (2026-12-07)

**Cause of the 0 ms slowdown.** Measured with a throwaway instrumented build
(counters for fsyncs, publications and their duration, batches and entries
sent, follower request-to-reply time, leader batch round trip), 400 writes/s,
no delay, window 1 and 16 alternately:

- The server runs `ProcessTimeout` after every inbound message
  (`miniraft/net/server.cpp:113`), so in the Replicate state each client write
  went out as its own batch: 1.2-3.5 entries per batch against 8-28 with
  window 1, and 8-9 times as many requests to each follower. CPU per run rose
  about 50 %, mostly system time.
- Fsyncs and publications per second did not change: a follower's I/O thread
  folds the queued requests into one publication (7-8 requests each).
- The disk was saturated: a publication took 40-70 ms (three fsyncs, three
  replicas sharing one WSL2 disk) and the publisher was busy nearly all the
  time. With window 1 a batch reaches an idle publisher and the follower
  replies after one publication (request to reply 40 ms, equal to its
  publication time). With window 16 requests arrive while a publication runs
  and wait for it and then their own: 74 ms request to reply at the same
  40 ms publications, 131 ms in a slower run. The wait moved from the leader
  to the follower's publication queue, where it costs more. So the slowdown
  is not more disk writes; it is queueing behind a busy disk, and it grew
  with disk latency (7 ms of p50 with the disk at 13 ms per fsync, 37-74 ms
  when it was slower).

**Change.** `TLogLimits::PipelineHold` (10 ms, capped at the heartbeat
interval, 0 turns it off): while batches are in flight to a peer, a batch with
fewer entries than the peer's batch size is sent at most once per hold; later
writes wait for it or for the next tick after it. An empty window and a full
batch never wait, so sparse writes still go at once.
`test_partial_pipelined_batch_waits_out_the_hold` covers it and fails without
the hold. The same 1,757 simulation seeds pass with strict liveness.

**Result.** Prototype runs (two each, alternating) and then the real build
against the window-1 build:

| One-way delay | Offered/s | p50 ms, window 1 | p50 ms, window 16 + 10 ms hold |
| --- | ---: | --- | --- |
| 0 | 50 | 101, 100 | 107, 106 |
| 0 | 398 | 99, 106 | 95, 115 |
| 50 ms | 10 | 305, 254 | 234, 219 |
| 50 ms | 50 | 324, 260 | 275, 241 |
| 50 ms | 198 | 341, 290 | 275, 245 |
| 50 ms | 398 | 322, 289 | 247, 288 |

With no delay p50 is back to parity (within the run-to-run spread, which on
this disk is larger than the difference); p99 was higher with the hold in
three of four 0 ms runs and is not settled. At 50 ms one way the hold keeps
the pipelining gain: p50 is 2-74 ms below window 1 in the table (20 ms or more
in seven of eight cells), and in the prototype runs window 16 with and without
the hold were within noise of each other.
Replicas on separate disks were not measured; there the follower's queueing
should be smaller and the hold matters less.

**Hold sweep (2026-12-07).** `kv --pipeline-hold-ms` and
`--max-inflight-appends` now set these limits, and `kv_write_bench.py
--variant NAME=ARGS` runs server variants alternately in one invocation. One
build, two repeats, 400 writes/s unless noted; the disk was fast this time
(0 ms p50 around 25-30 ms, as in the morning baseline). Medians of the two
repeats, in ms:

| Delay, measure | Window 1 | Hold 0 | Hold 5 | Hold 10 | Hold 20 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0, p50 | 29.1 | 31.0 | 31.7 | 34.9 | 29.2 |
| 0, p99 | 39.3 | 56.5 | 46.2 | 49.9 | 45.9 |
| 0, 50/s p50 | 24.4 | 24.7 | 25.3 | 25.9 | 23.9 |
| 50 ms, 10/s p50 | 252.7 | 211.7 | 211.4 | 211.7 | 211.8 |
| 50 ms, 10/s p99 | 326.3 | 232.1 | 252.1 | 274.2 | 282.6 |
| 50 ms, 200/s p50 | 272.1 | 234.9 | 232.6 | 234.5 | 229.7 |
| 50 ms, 400/s p50 | 258.5 | 235.0 | 232.6 | 235.2 | 229.3 |
| 50 ms, 400/s p99 | 327.2 | 254.0 | 248.1 | 259.1 | 244.9 |

At 50 ms one way every hold keeps the whole gain: p50 at 10/s is the
lone-write floor (211 ms, against 253 for window 1), and only p99 at low
rates grows with the hold. At 0 ms the result is not monotonic, the same in
both repeats: 10 ms was the worst and 20 ms matched window 1. A batch's round
trip there is about one follower publication (roughly 20 ms on this disk), and
a hold at least that long behaves like window 1, since the reply empties the
window first; a shorter hold still queues partial batches behind a running
publication, only fewer. So the best fixed hold depends on the disk's
publication time (20 ms now, 40-70 ms earlier today, when 10 ms matched
window 1), and it must stay well under the network round trip to keep the
pipelining gain.

At 10 ms one way (a 20 ms round trip), same sweep, no errors or skips:

| Offered/s, measure | Window 1 | Hold 0 | Hold 5 | Hold 10 | Hold 20 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10, p50 | 51.8 | 51.7 | 52.0 | 51.6 | 51.9 |
| 50, p50 | 71.3 | 63.7 | 65.8 | 65.8 | 68.9 |
| 50, p99 | 95.1 | 79.6 | 93.2 | 91.3 | 95.2 |
| 200, p50 | 73.9 | 70.0 | 69.8 | 75.0 | 70.6 |
| 400, p50 | 70.6 | 72.8 | 71.8 | 73.7 | 69.9 |

Pipelining gains little at this delay: up to 8 ms of p50 at 50/s, and
nothing outside the run-to-run spread at 200 and 400/s. At 50/s a 20 ms hold
gives up most of the gain, as expected (2 ms against 6 ms for 10 ms and 8 ms
for none).

**Decision: the default stays 10 ms.** No fixed hold wins everywhere: 20 ms
matched window 1 at 0 ms on the fast disk but loses the gain on a 20 ms round
trip; 10 ms keeps part of that gain but was the worst hold at 0 ms on the fast
disk, while matching window 1 on the slow one; at 50 ms one way all holds are
equal. The differences are a few milliseconds either way. Deployments that
know their link can tune it: `PipelineHold = 0` over long links with fast
disks, about one follower publication time on a LAN, or `MaxInflightAppends =
1` to turn pipelining off. A hold that adapted to the follower's publication
time, which the follower could report, would remove the guess; not planned
until a deployment needs it.

### Commit news to idle followers (2026-12-26)

A follower learns the leader's commit index only from an AppendEntries. A
batch carries the commit index the leader had when it sent the batch, so
the commit that the batch's own replies cause reached an idle follower only
with the next heartbeat: 2.5 s at the library's default timing (kv's
default was the same until it moved to etcd's 1000/100 ms). A write through a
follower's kv gateway waits until that follower applies it, so it took a
full heartbeat interval (2503 ms against 1 ms at the leader), and so did
read-your-writes there.

The leader now keeps `CommitSent`, the highest commit index each follower
has been sent. In the Replicate state, when nothing else went to a
follower and `min(CommitIndex, NextIndex - 1)`, the most a heartbeat can
tell it, is past `CommitSent`, the leader sends one at once. The heartbeat
schedule is unchanged. Under load the next batch carries the commit index
anyway. When idle, this adds one message per commit per follower. A
follower write through the gateway now takes 1–2 ms at the default timing
(`test/smoke_kv_gateway_latency.py`;
`Raft.follower_learns_commit_without_waiting_for_heartbeat`).

## Decisions

1. **Group commit is on by default in `TRaftServer`.** It adds no delay and keeps
   the same durability at the point of reply.
2. **Stage 3 waits** until stage 2 has been measured and it is known whether
   high-latency replication is a target. Stage 2 is measured. Under netem (2026-12-07) closed-loop load showed no
   gap, and open-loop load showed independent writes waiting up to about one
   replication round trip (38-77 ms of p50 at 50 ms one way). Stage 3 stays
   unimplemented unless clusters over high-latency links become a target.
   **Update 2026-12-07: they are** (replicas tens of milliseconds apart), so
   stage 3 goes ahead in the order the audit gives; steps 2 to 4 are done
   (step 4: "Step 4: the Replicate window" above). Step 2:
   `TRaft::SendAppendEntries` is the one send path for AppendEntries; it
   records the request before `TrySend` (an in-process transport may answer
   at once) and undoes the pending record and `LastSentSeqno` if the
   transport refuses. The only behaviour change: a refused request no longer
   leaves a pending record that no reply can match, so a read waiting on that
   peer gets a fresh probe on its next reply instead of being skipped
   (`test_refused_append_entries_is_not_recorded_as_sent`). Step 3 is done:
   AppendEntries carrying entries have their own queue class
   (`EQueueClass::AppendWindow`), delivered in order and never coalesced,
   sharing `MaxQueuedWindowMessages` (256) and the 64 MiB Raft byte bound with
   windowed snapshot ranges; empty heartbeats and probes still coalesce
   (`test_queued_append_batches_all_reach_the_socket`). A heartbeat to a peer
   in the Probe state, sent while its one batch is still queued on a stalled
   or connecting link, repeats that batch and now adds a second copy instead
   of replacing it; the bounds above cap that, the queue is dropped on
   disconnect, and followers ignore entries they already hold. In the
   Replicate state heartbeats carry no entries. Step 4 is done; see "Step 4:
   the Replicate window" below.
3. **Stage 1 is Linux only.** Other platforms keep polling.
