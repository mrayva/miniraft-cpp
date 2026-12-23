# Upstream sync

This fork and `resetius/miniraft-cpp` diverged at `a2848b8` ("Index starts from
1", 2026-08-29). The submodule fork `mrayva/coroio` diverged from
`resetius/coroio` at `a1679fa` ("Split CMakeLists.txt (#69)", 2024-12-27).
Its work is on branch `miniraft`, the fork's default branch (named
`codex/fix-thostport-endpoint-parser` until 2026-12-14); the submodule
points at that branch's commits, and its `master` only mirrors an older
upstream `master`.
This page records the last review of both, so the next one starts where it
stopped.

Last reviewed 2026-12-23; neither upstream's default branch had changed since
2026-12-13 (earlier reviews 2026-12-17, and 2026-11-30 at `7505d75` and
`b1daec1`):

| Repository | Upstream head | Upstream commits since the fork point | Fork commits |
|---|---|---|---|
| miniraft-cpp | `6d3e69c` | 47 | 826 |
| coroio | `ced347e` | 300 | 19 |

Neither fork should be rebased. Upstream miniraft carries this fork's early
work squashed into single commits, then its own snapshot design and a move to
GoogleTest; upstream coroio moved its sources and grew an actor framework that
miniraft does not use. Fixes are ported one at a time instead.

## miniraft-cpp

### Ported

| Upstream | Local | What |
|---|---|---|
| `46874e2` | `38ec997` | A follower that lost its log catches up while the leader lives. Here a follower also refuses requests whose log matches, so those refusals now name the matching prefix and only a log mismatch resets the follower's progress. |
| `4d29ae3` | `8977c99` | A reply that cannot be sent becomes a `Failed` reply with the same index and cookie, so the client is answered. Done in `TRequestProcessor::ProcessWaiting` rather than in `TNode::Send`. |
| `6d3e69c` | `2be26c9` | Seqno restarts with a node, so a rejection of an older term now carries only the term: answering a late request of a leader's previous run with its Seqno could match an RPC of its new run, take that RPC's place and back the follower off (upstream issue #75). Here the same holds for InstallSnapshot and the configuration barrier, which also no longer accepts a request of an older term. A failed log check at or below a follower's MatchIndex is a reply reordered behind that acknowledgement and is ignored (issue #76); it used to reset the follower's progress. This reverts `38ec997`: a follower that lost its storage no longer catches up while the leader lives, and must not rejoin under its ID anyway ([lost storage](durable-state.md#lost-storage)). |

### Already covered here

| Upstream | Where |
|---|---|
| `7505d75` KV entries without tail padding | `ReadEntryHeader` in `examples/kv_rsm.cpp` |
| `68f02e0` Timer loop survives a failed step | the guarded loop in `TRaftServer::Idle` |
| `a51d280` Deterministic SQL errors such as `SQLITE_TOOBIG` | the error switch in `TSql::Write`; `SQLITE_RANGE` cannot occur because writes bind no parameters |
| `1355afc` Retire connections without destroying suspended coroutines | `TNode::Disconnect` destroys the socket, and coroio `RemoveEvent` (`f326e02`) clears the descriptor's queued wakeups, so a destroyed drain frame is never resumed |
| `96da392` Drop the queue to a peer that fails | `TNode::DoDrain` drops the rest of its batch on a write error, and `Disconnect` discards forwarded commands |
| `53b337f` Stop the node after a failed write of Raft state | a live storage failure ends the process here (see below) |
| `bfbd546` Fsync Raft state and publish the metadata atomically | `TDiskState` already syncs its files and renames its metadata into place |

### This fork's work, merged upstream

Upstream merged pull requests #1, #2, #4 to #14, #18, #19 and #20 from this fork
as `563fcc1`, `419fe24`, `01c1ffd`, `e9cfb89`, `e9e2fd5`, `d2258b2`, `ec5f849`,
`64ec134`, `910dc48`, `db153de`, `60770dd`, `2b21dea`, `fe5acde`, `3a3dea4`,
`fdac8dd` and `1d55a1e`, and dropped their per-milestone docs (`9cb6498`,
`6d928d7`, `b717969`, `2fd82d7`, `51a4d7e`, `5c0011f`, `5caff0b`, `78e6e9f`,
`b1d2f56`, `cb4cff9`). `76c3c10` left out the outbound teardown part of #7.

### Not applicable

- `b67d97a`, `6e0ae0f`, `405f9d3`, `0bacbf2`, `8519779`: upstream's own snapshot
  interfaces, transfer and example support. This fork has its own design
  ([snapshots](snapshots.md), [compaction](compaction.md),
  [snapshot streaming](snapshot-streaming-design.md)).
- `fe677e6`: tests moved to GoogleTest. The fork moved too (2026-12-08), by
  its own conversion of its 816 cmocka tests, not by taking this commit.
- Open pull requests #67 to #70 (`upstream/membership-votes`,
  `membership-learners`, `membership-log`, `membership-snapshot`, unchanged
  since 2026-11-23): one-server-at-a-time membership with learners and the
  configuration in snapshots. This fork has joint consensus with learners and
  keeps the configuration in its snapshots ([configuration entries](configuration-entries.md),
  [learners](learners.md), [configuration snapshots](durable-configuration-snapshots.md)). #67
  ignores vote requests while a leader is heard from and steps down a leader
  that hears no majority; pre-vote and [leadership
  expiration](leadership-expiration.md) do both here, and dropping such vote
  requests would also drop those of a leadership transfer.
- `619d810`: a CI job that checks text and commit messages. Worth adding only
  before sending more pull requests upstream.

### Found here, not in upstream

Problems fixed here that upstream has not addressed in the same form, most
found by the [KV fault harness](kv-linearizability.md); upstream should take
them if it has the same code:

| Local | What |
|---|---|
| `4d13b18` | `TSerializedRaftWorker` destroyed finished jobs on the worker thread. A job that held the last reference to a closed connection's `TNode` ran its destructor there, which closed the socket and changed the poller's event lists from the wrong thread; servers crashed about once in 15-20 idempotent runs (SIGSEGV in `WakeupReadyHandles`). Finished jobs are now released on the poller thread (`ReleaseFinishedJobs`). |
| `fdd5ea9` | A failed capability negotiation made the next peer connection skip its probe and keep the legacy forwarding format for its whole life, so followers refused forwarded idempotent writes with `Unsupported` for as long as it lasted. Such a connection is now shut down and re-probed after the negotiation timeout. |
| `5177e8b` | A committed SQL write had no work budget: an endless statement, such as an unbounded recursive CTE inside an `INSERT`, ran in `ProcessCommitted` on every replica and stalled their event loops, again after each restart (upstream issue #57, still open). Each write now runs under a fixed budget of 50 million VM steps (`TSql::MaxWriteVmSteps`), the same on every replica, and one that exceeds it is rejected and rolled back everywhere. |
| `048cddc` | After a leader change, idempotent writes were refused until every voter had answered the new leader. The compaction certificate now records idempotent support, so a certified voter that is down no longer blocks them. Upstream has neither certificates nor this check in the same form. |

### Reporting application failures

`0a458cc` reports an `IRsm::Write` failure to the embedder instead of
terminating; this fork adopted it (2026-11-30). `ProcessCommitted` throws
`TApplicationWriteError` and applies the entry again on its next call, and
`TRaftServer` logs it once and retries on each tick without closing the
connection that triggered it. Unlike upstream, an application that throws after
advancing `LastAppliedIndex` still terminates, since the entry may be half
applied. Storage failures (`e537bc9`, `cb80b17`) still terminate here.

## coroio

### Ported

| Upstream | Local | What |
|---|---|---|
| `4b2302e` | `98e759c` | Sockets are closed on exec (`SOCK_CLOEXEC` at creation, `FD_CLOEXEC` in `TSocketOps::Setup` for every socket). |
| `0e8e084` | `ac358ba` | A closed socket's descriptor is closed by the poller after its registration is removed (`TPollerBase::Close`, applied in `Reset()`), not before. Reimplemented on the fork's poller, which lacks upstream's cancellation changes. ThreadSanitizer found the race in miniraft: the Raft worker reopened the number for a durable-state file while the poller still removed the old registration. |
| `c0a0459` | `6befaea` | TLS handshake waiters are resumed from a suspended frame, so a waiter that destroys the socket no longer destroys the running handshake frame (ASan: heap-use-after-free when a handshake resumed by `ReadSome` and `WriteSome` fails), and a destroyed waiter unregisters itself. The fork already rethrew a failed handshake (`6693b73`). |
| `b952164`, `ba87c4b` | `add80e7` | epoll and poll wake every waiter of a descriptor once (`TPollerBase::ReadyAll`) on an error as well as on a hang-up. An error with no readiness, such as a connected datagram socket after a port-unreachable reply, used to wake nobody: the reader waited for its deadline and epoll reported the error again on every poll. A hang-up reported with both `EPOLLHUP` and `EPOLLRDHUP` no longer queues the same waiter twice. |
| `b952164`, `daa9cfc` | `454f66a` | epoll registers a waiter with the mask of all of the descriptor's waiters. `EPOLL_CTL_MOD` with only the new waiter's event dropped the others: a reader stopped getting `EPOLLIN` while a writer of the same socket waited, so two peers that both filled their send buffers could wait on each other for good. Also a removed hang-up waiter is cleared, and poll no longer stores a hang-up waiter in the writer's slot. |

### Already covered here

| Upstream | Where |
|---|---|
| `e1ca530` Stale handles in poller | `f326e02`: `RemoveEvent` drops queued changes and ready handles for the descriptor |
| `45c931a` Report connect errors | `41767ad` and the `SO_ERROR` check in `TSocket::Connect` |
| `5ad2ad3` Keep accepting after transient errors | the accept loop in `TRaftServer` logs and continues |
| `814f15c`, `775d927` Close-on-exec in one place | `98e759c` |

Not taken yet: `b952164` also makes `Socket.Monitor()` wait for the remote
hang-up (here it returns at once, because its `await_ready` succeeds) and
throw on backends that do not report one; miniraft does not use `Monitor`.
`86c1384` (a timer added while timers run waits for the next poll) matters to
loops that yield repeatedly; miniraft's servers do not.

### Not applicable

The actor framework, HTTP server, threaded transport, pipes, IOCP and DNS
changes, documentation and benchmark updates, and the moves of sources and
tests (including GoogleTest, `b41f82d`). miniraft uses only the pollers,
sockets and TLS. Since `b1daec1` also: `ced347e` (io_uring, unused here),
`3800a5d` (`TPollerDrivenSocket::Reassign`, absent here), and the refactors
`f736ee2`, `bb34f35` and `706a5c5`. Open pull request #332 (2026-12-17)
makes `TLoopPool::Submit` thread-safe; the fork has no `TLoopPool`.

[kv-throughput-limits.md](kv-throughput-limits.md) measures whether the
threaded execution or io_uring would help (2026-12-14). Neither would now:
on a disk, fsync limits throughput unless about 1,000 writes are
outstanding, and the fork's io_uring poller was slower than epoll and cannot
carry TLS.
