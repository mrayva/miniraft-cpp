# Group commit and pipelined replication

Status: accepted. Stage 1 is implemented; stages 2 and 3 are not.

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

Client entries are appended to the leader's log without syncing. The worker
flushes once when its queue empties, or after a bounded batch (start with 256
jobs or 4 MiB), then advances the commit index, applies and replies.

```
job: append (staged) ─ job: append (staged) ─ ... queue empty
  ├─ AppendEntries leave for followers   (network thread)
  └─ flush: one log sync + one publication   (worker)
then: advance commit → publish commit index → apply → reply
```

There is no added timer delay. A lone write flushes immediately, and batches
form only while a flush is in progress.

### Interface

Additions to `IState`, with defaults that keep existing backends unchanged:

```cpp
// Default: Append() is already durable, so these do nothing.
virtual void AppendDeferred(TMessageHolder<TLogEntry> e) { Append(std::move(e)); }
virtual uint64_t DurableIndex() const { return LastLogIndex; }
virtual void Flush() {}
```

`TRaft` gets `TLogLimits::GroupCommit`, off by default, and `FlushLog()`.
Code that drives `TRaft` directly is unaffected unless it opts in. `TRaftServer`
opts in.

- `TDurableState`: `Publish()` already writes every record after
  `PublishedLogCount` with one `fdatasync`, so deferring is mostly a matter of
  not calling it.
- `TDiskState`: skip `Commit()` in the deferred path; `Commit()` already flushes
  and syncs everything written so far.

Only client commands are deferred. Term and vote changes, configuration entries,
the new leader's no-op, suffix replacement and snapshot installation stay
synchronous, and each of them also flushes whatever is staged.

### Safety rules

1. **The leader counts itself toward a quorum only up to `DurableIndex()`.**
   `CommitAdvance`, and the joint-election fence check in
   `AdvanceLeaderCommit`, use `LastLogIndex` for the local replica today; both
   must change. Followers alone may still form a majority, which Raft permits.
2. **A follower never acknowledges an entry it has not synced.** Followers keep
   syncing inside `OnAppendEntries`. One case is new: a deposed leader can hold
   staged entries that match the new leader's `AppendEntries`. It must flush
   before replying success.
3. **Nothing is applied before its commit index is published.**
   `ProcessCommitted` must stop at the persisted boundary itself, rather than
   rely on callers to order the calls.
4. **A failed flush terminates the process**, as a failed `Commit()` does now.

The leader may send an entry before syncing it. If it crashes first, it restarts
as a follower with a shorter log. It cannot reuse that index in the same term,
because leading again requires a new term.

### Expected result

These are estimates from the sync times above, not measurements. With 32
clients, one leader flush and one follower publication could cover about 32
entries every 15–20 ms, or roughly 1,500 writes/s or more, against 71–90 today.
A lone write should roughly halve its latency, because the leader and follower
syncs overlap.

### Not included

- **Persisting the commit index less often.** It costs the second publication
  for a lone write. Raft does not need it, but this code relies on it for
  membership recovery and to protect committed entries from truncation. Under
  load it shares the next flush anyway.
- **Deferred follower acknowledgements.** Followers already batch.

### Tests

- A state double that discards staged entries on "restart", run through the
  existing partition and restart schedules.
- Commit does not advance on the leader's staged copy alone, including the
  single-voter case.
- A deposed leader flushes before acknowledging.
- Crash hooks between staging and each publication stage, for both backends.
- The benchmark above, plus syncs per write.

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

## Decisions

1. **Group commit is on by default in `TRaftServer`.** It adds no delay and keeps
   the same durability at the point of reply.
2. **Stage 3 waits** until stage 2 has been measured and it is known whether
   high-latency replication is a target.
3. **Stage 1 is Linux only.** Other platforms keep polling.
