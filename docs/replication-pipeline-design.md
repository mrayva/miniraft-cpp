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

## Decisions

1. **Group commit is on by default in `TRaftServer`.** It adds no delay and keeps
   the same durability at the point of reply.
2. **Stage 3 waits** until stage 2 has been measured and it is known whether
   high-latency replication is a target.
3. **Stage 1 is Linux only.** Other platforms keep polling.
