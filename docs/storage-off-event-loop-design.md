# Durable storage off the Raft worker: design

Status: accepted design (2026-12-03); phases 1 and 2 implemented. NuRaft parity item from the
[repository review](repository-review-2026-11-17.md): storage off the event
loop and parallel log appending.

## Where things stand

`TRaftServer` already keeps Raft off the network poller: every Raft call runs
on a dedicated serialized worker (`TSerializedRaftWorker`), and the poller only
moves bytes. What blocks is that worker. `TDurableState` publishes every
change synchronously (`Publish()`: write, `fsync` or `fdatasync`, rename,
directory sync) inside the Raft call that made it, so while one `fsync` runs,
the worker processes nothing else: no heartbeats, votes, replies, reads or
timers. Leader group commit (`TLogLimits::GroupCommit`, on by default under
`TRaftServer`) stages client entries in memory, but `FlushLog()` still
publishes them on the same worker.

That costs throughput (one node does one durable write at a time, and the
worker sleeps during it) and latency (a slow disk delays unrelated work, up
to missed heartbeats and spurious elections under I/O stalls).

## Goal

The Raft worker never waits for a disk. A dedicated I/O thread publishes
changes in order, and Raft holds back only the messages whose correctness
depends on durability until the I/O thread reports them durable. The on-disk
formats, recovery and crash semantics stay as they are.

## What Raft must not do before a change is durable

These are the points where today's synchronous publication is load-bearing.
Each becomes a wait on a durability ticket instead of a blocking call:

1. **Term and vote.** A node must persist `CurrentTerm` and `VotedFor` before
   granting a vote (`OnRequestVote`) and before asking for votes as a
   candidate. Otherwise a crash could let it vote twice in one term.
2. **Follower log changes.** A follower must persist appended entries,
   including a suffix replacement, before acknowledging them with a
   successful `AppendEntries` response, since the leader counts that
   acknowledgement toward a commit quorum.
3. **Snapshot installation.** A follower acknowledges an installed snapshot
   (`Installed`) only after the snapshot, its boundary and the retained suffix
   are published atomically.
4. **The leader's own copy.** The leader may replicate an entry before
   writing it, but counts itself toward a quorum only for entries that are
   durable. `TVolatileState::CommitAdvance` already does this through
   `DurableIndex()`, which is what makes parallel appending safe.
5. **Commit index and membership metadata.** miniraft persists the commit
   index and the voter binding for membership safety across restarts.
   Persisting a commit index that lags is safe: a restarted node only ever
   believes less is committed. Persisting one ahead of the durable log never
   happens, because both go into the same publication.

Everything else can go out at once: `AppendEntries` requests from the leader,
heartbeats, read-barrier probes, pre-votes, and rejections, which promise
nothing.

## Mechanism

- **Staging and tickets.** Every `IState` mutation applies to the in-memory
  state at once, as now, and returns a monotonically increasing durability
  ticket. `TDurableState` hands the I/O thread a description of the pending
  publication; consecutive mutations coalesce into one publication, which
  gives group commit across all requests, not only client entries.
- **An outbox gated by tickets.** Raft sends a message that depends on
  durability (points 1 to 3) through an outbox entry tagged with the ticket
  of the newest mutation it depends on. The outbox releases entries in order
  once the durable ticket reaches theirs. Messages that depend on nothing
  bypass it.
- **Completion events.** The I/O thread posts "durable through ticket T" back
  to the Raft worker as a job, like an incoming message. The worker advances
  `DurableIndex()`, releases outbox entries, and lets the leader advance its
  commit index.
- **Ordering.** The I/O thread publishes in ticket order. A suffix replacement
  and the entries that follow it are one publication, as now, so recovery
  never sees a truncated log with later entries missing.
- **Failure.** A failed publication stays fatal (`TDurableState::Commit` calls
  `std::terminate` today), because the in-memory state can no longer be
  trusted to match the disk.
- **Backpressure.** The staged bytes not yet durable are bounded, like the
  uncommitted-log budget; above the bound the leader refuses new client
  writes as overloaded and a follower delays its acknowledgements.
- **Parallel leader appending** falls out of this: the leader appends a client
  entry to memory, sends `AppendEntries` immediately, and the I/O thread writes
  it in parallel. The commit needs a majority including the leader's own
  durable copy, or a majority of followers without it.

`TDiskState` (the legacy store) and `TState` (in memory) keep synchronous
semantics: their tickets are durable on return.

## Verification plan

The danger is a missed gating point: an acknowledgement for data a crash then
loses. The existing tools can find exactly that:

- **Simulator mode `SIM_ASYNC_STORAGE=1`.** Wrap `TDurableState` so each
  publication completes only when the simulator delivers its completion event,
  in random order with other events. A crash discards publications not yet
  completed, so the node restarts without them. The existing checks then
  catch any acknowledged-but-lost write ("committed entries never change",
  client acknowledgements) or double vote (election safety).
- **Mutation checks.** Remove each gating point in turn and confirm the
  simulator catches it, as for the read and transfer mutations.
- **TLA+.** Extend `formal/JointConsensus.tla` with a per-server durable log
  distinct from the in-memory log, a crash action that reverts to it, and
  messages sent only from durable state at the gated points.
- **KV harness.** Run `--power-loss` and `--torn-writes` with the asynchronous
  store, and measure throughput and tail latency against the synchronous one.

## Phases

1. Tickets and the outbox, with publication still synchronous (every ticket
   durable on return). This changes no behaviour and makes every gating point
   explicit and testable.
2. The simulator's asynchronous-storage mode, run against phase 1 with
   completions deferred, to find missing gating points before any real
   concurrency exists.
3. The I/O thread for `TDurableState`, completion events, and backpressure.
4. Measurement with the KV harness and the TLA+ extension (measured
   2026-12-03; see Measurement).

## Implementation status

Phase 1 (2026-12-03): `IState::MutationTicket()` and `DurableTicket()` (both 0 for
the existing stores, which publish synchronously), and `TRaft::SendWhenDurable`
with an ordered outbox released by `ReleaseDurableMessages()`, which `Process`
and `ProcessTimeout` call. Gated: a vote grant, a candidate's vote requests, a
successful `AppendEntries` response and an installed-snapshot acknowledgement;
rejections and pre-votes go out at once. With the synchronous stores nothing
changes. `test_durable_messages_wait_for_their_tickets` uses a store whose
durability the test advances, and checks that a vote grant, a successful
`AppendEntries` response and a candidate's vote requests are held until their
ticket is durable (it fails when every message is sent at once). The snapshot
acknowledgement is gated but not yet covered; phase 2's simulator mode will
exercise all four points.

Phase 2 (2026-12-03): the simulation's `SIM_ASYNC_STORAGE=1` mode.
`TAsyncDurableState` gives every mutation of `TDurableState` a ticket; each node
gets a completion event for its newest ticket, with a copy of its files at
that point, and the simulation delivers completions on a random 5% of steps
(`SIM_ASYNC_COMPLETION_PERCENT`), every tick while converging. A crash with
publications outstanding restores the copy taken at the last completion, so
the restarted node loses what was not durable. Its `DurableIndex()` follows the
durable ticket. It found three gaps, now fixed:
- a sole voter committed its client entry before it was durable (`Append`
  raised the stored commit index with the entry): with asynchronous
  publication it now appends without raising it, records the entry as
  uncommitted, and commits once completions report it durable
  (`ReleaseDurableMessages` advances a leader's commit); seed 75;
- that path first left a gap in the uncommitted-log accounting (seeds 4338
  and 4409);
- a leader that sent a configuration entry before writing it, then crashed
  and lost it, left followers holding it: their longer logs refused the
  restarted leader, and the stable successor they held stopped them
  campaigning. A configuration entry now leaves the leader only once durable
  there; other entries may still go first (seed 1443).

Seeds 1-5000 then pass with asynchronous storage, alone and with group commit,
clients and skewed clocks. Mutation checks at 5% completions: removing the
gate on a successful `AppendEntries` response fails 155 of about 1,040 seeds,
removing the vote-grant gate one of about 2,040; removing the gates on a
candidate's vote requests or on snapshot acknowledgements is not caught in
about 2,040 seeds each, since a loss needs a rare combination of crashes, and
needs targeted scenarios. At 30% completions no gate removal was caught, so
the default is 5%. CI runs 500 seeds of the mode with group commit and
clients.

Targeted scenario for the vote-request gate
(`test_candidate_crash_before_durable_vote`): with voters 1,2,3, the leader
hands leadership to voter A while A's storage is frozen and the third voter C
is cut off; A starts an election; after its vote requests have had time to be
answered, A crashes and loses its unsynced term and self-vote; then, with the
old leader cut off, only C's timer runs. With the gate, A cannot win before
its vote is durable. Without it, A wins the term, forgets voting in it, and
votes for C in the same term: "two leaders in term 4", from the second seed
on. The real code passes 200 of 200 seeds, every one reaching the crash.

The snapshot-acknowledgement gate turns out not to protect safety: a snapshot
holds only committed entries, so its index is at or below the leader's commit
index and an acknowledgement never helps commit anything new; a follower that
loses an acknowledged snapshot is found behind and sent it again. It stays as
cheap defense in depth, which is why removing it is not caught.

## Phase 3 design: the I/O thread

**Splitting a publication.** `TDurableState::Publish()` today validates the
state, chooses file and generation names, encodes log records, computes
checksums and the manifest image, then writes, syncs and renames, all inline.
Phase 3 splits it:
- *Prepare*, on the Raft worker as part of the mutation: everything that reads
  or decides from the state (validation, generation choice, encoded records,
  manifest bytes, the ticket), into an immutable `TPublication` holding the
  bytes to append, the manifest image and the files to remove afterwards. The
  in-memory state and `Impl`'s published counters advance as if the write had
  happened, so the next mutation prepares on top of it.
- *Execute*, on one I/O thread per store: the file operations, in ticket
  order, then setting the durable ticket and the durable log index.

**Coalescing.** The I/O thread takes every queued publication at once: it
appends all their log records and writes only the newest manifest, with one
`fdatasync` for the log and one sync and rename for the manifest. That is group
commit across votes, follower appends and client writes. A publication that
starts a new log generation (a suffix replacement) or a snapshot sidecar ends a
batch: its files must be complete and synced before any later manifest refers
to them.

**Snapshots stay synchronous.** Compaction and snapshot installation move large
images and already run outside the Raft hot path. In phase 3 they first wait
for the queue to drain, then publish synchronously, as today. Reading a
snapshot sidecar therefore never races its write.

**Completion.** The store gets a completion callback, called on the I/O thread
after each batch with the new durable ticket. `TRaftServer` installs one that
submits a job to the Raft worker: `ReleaseDurableMessages()` (which also lets a
leader advance its commit), then the usual `ApplyCommitted` and
`ProcessWaiting`, then draining outbound queues. `TRaft` itself never waits.

**Backpressure.** The queue is bounded by prepared-but-not-durable bytes
(default 64 MiB) and publications (default 4096). A mutation that would exceed
either blocks the Raft worker until the I/O thread catches up: under overload
the store degrades to today's synchronous behaviour instead of growing without
limit. The leader's existing uncommitted-log budget already turns sustained
overload into `Overloaded` replies before that point in most cases.

**Failure and shutdown.** A failed write stays fatal, now on the I/O thread
(`std::terminate`), since the in-memory state no longer matches the disk.
Destroying the store drains the queue, then joins the thread; recovery and the
on-disk formats are unchanged, so a crash at any point recovers some prefix of
the tickets, which phase 2's simulation already models.

**Opt-in.** A constructor option (`TDurableState::TOptions::AsyncPublication`)
enables the thread, and `PublishesAsynchronously()` reports it. The default
stays synchronous, so direct `TRaft` users and existing tests see no change.
`TRaftServer` and the KV example enable it once it has passed the tests below.

**Tests.**
- Unit tests in `test/test_durable.cpp`:
  - ordering and coalescing (durable tickets increase, a batch publishes one
    manifest);
  - backpressure (a full queue blocks, then resumes);
  - shutdown drains the queue;
  - a child process killed with publications queued recovers a prefix of its
    tickets, using the existing stage hooks.
- The simulation's asynchronous mode runs against a real asynchronous
  `TDurableState` in place of the wrapper's lag model.
- The KV harness runs `--power-loss` and `--torn-writes` with the option
  enabled. Throughput and tail latency are measured against the synchronous
  store.

Phase 3, first step (2026-12-03): `TDurableState::Publish()` is now
`PreparePublication()` (validation, file and generation names, encoded log
records with their checksum and length, and the manifest's fields, into a
`TPublication`), `ExecutePublication()` (only the file operations, with the stage
hooks in their previous order) and `ApplyPublication()` (the published counters
and removing replaced files), still run back to back on the calling thread.
The snapshot image's digest is computed while it is written, so the manifest
is serialized in Execute, from the prepared fields only. All durable tests
pass unchanged.

Phase 3, second step (2026-12-03): `TDurableState::TOptions::AsyncPublication`
(off by default). A delegating constructor runs recovery synchronously, then
starts one I/O thread. `Publish()` prepares the publication and advances the
published counters at once (`ApplyCounters`), so the next mutation prepares on
top of it, then queues it; the thread runs `ExecutePublication` and
`RemoveReplacedFiles` in ticket order, then publishes the durable ticket and log
index and calls the completion callback (`SetCompletionCallback`). Snapshot
images and new log generations (suffix replacements) first drain the queue;
the former are then written synchronously, the latter lower the durable index
to the snapshot until written, since the entries it replaces may have been
reported durable. The queue blocks mutations beyond `MaxQueuedBytes` (64 MiB)
or `MaxQueuedPublications` (4096). The destructor drains the queue, then joins.
`Flush()` now publishes only entries not yet prepared, so a caller waiting for
durability does not queue empty publications. `MutationTicket()`,
`DurableTicket()`, `PublishesAsynchronously()` and `DurableIndex()` report it.
Not yet: coalescing (one publication at a time for now), `TRaftServer`
integration, and the simulation's asynchronous mode on the real store.
Tests: ticket order and reopening, durability reported only once written,
draining at shutdown, and backpressure, also under ThreadSanitizer.

Phase 3, third step (2026-12-03): `TRaftServer` integration. When the store
publishes asynchronously, `Serve()` installs a completion callback
(`IState::SetCompletionCallback`) that counts completions and signals an
eventfd of its own (the worker completion resumes waiters in order, so a
long-lived waiter there would hold up worker jobs). A poller task,
`FollowDurability`, then runs a worker job that releases durability-gated
messages, applies committed entries and answers waiting requests, and drains
the outbound queues. `IState::PreparedIndex()` (the last index handed to the
store) replaces `DurableIndex()` in `TRaft::HasStagedEntries`, so entries in
flight do not make the flush loop spin. The KV example's `--async-storage`
enables it, as does the KV harness's option of the same name; runs with it pass
the basic schedule (16.7k operations against 17.1k synchronously),
`--membership-long` and `--power-loss` under LazyFS.

Phase 3, fourth step (2026-12-03): coalescing. When the I/O thread takes a
publication, it folds in the queued ones that follow it and only append to the
same log generation: their records join its bytes and the newest manifest
fields replace its own, giving the same append, sync and manifest one later
publication would. A crash at any stage therefore leaves the manifest before
or after the whole batch, and every folded ticket completes together; the
completion callback reports the newest. A new log generation can start a batch
but is never folded into one; snapshot images are never queued.
`PublicationWrites()` counts writes for tests. Tests: nine appends queued behind
a held write become one write, and a process crash at each of the nine stages
of a coalesced write recovers either the state before the batch or all of it;
removing the folded records or log count, or turning coalescing off, fails
them. The nightly Linearizability workflow runs an `async-storage` mode
(`--async-storage --idempotent`). Asynchronous publication stays off by
default.

## Measurement (phase 4, 2026-12-03)

`tools/bench/kv_write_bench.py` starts three `kv --server --durable` replicas
on one machine, waits for a leader, and runs clients against it, each keeping
a number of 100-byte writes in flight; each configuration starts from empty
state. Same machine as [the replication measurements](replication-pipeline-design.md)
(WSL2, ext4, all three replicas on one disk), RelWithDebInfo build at
`2efaa8a`, 10 s after a 2 s warm-up, two runs each:

| Clients x in flight | Sync writes/s | Async writes/s | Sync p50 / p99 ms | Async p50 / p99 ms |
| --- | ---: | ---: | --- | --- |
| 1 x 1 | 36–42 | 43–51 | 23.5–25.6 / 31.8–52.1 | 19.0–19.3 / 26.3–46.6 |
| 32 x 1 | 560–563 | 816–989 | 55.9–56.2 / 71.8–76.0 | 34.4–38.5 / 42.0–52.7 |
| 128 x 1 | 2,047–2,202 | 3,635–3,825 | 56.6–61.0 / 72.3–96.6 | 33.4–37.1 / 47.8–47.9 |
| 1 x 100 | 1,701–1,717 | 2,780–3,060 | 56.8 / 78.0–90.9 | 31.9–37.5 / 46.8–49.4 |

No run had errors. The synchronous figures match the earlier group-commit
results (34 and 455 writes/s for 1 and 32 clients then), so the setup is
comparable.

What this shows:

- **Concurrent load gains 1.5–1.8x** and median latency falls by about 40%:
  the worker keeps accepting and replicating writes while the I/O thread
  syncs, and each sync covers whatever queued meanwhile.
- **A lone write gains about 20%.** Its critical path still contains a
  leader sync and a follower sync; what it saves is the worker's wait on the
  leader's own sync before replicating.
- **Tail latency improves too**, not just the mean: p99 is 25–50% lower in
  every concurrent shape.

### Plan: asynchronous publication by default

The numbers justify it. Before switching `--durable` (and
`TDurableState`'s default) over:

1. **Simulation on the real store.** Done (2026-12-03), see below.
2. **Nightly evidence.** The `async-storage` kv-faults mode has to pass on
   several consecutive nightly runs. The power-loss job runs once a night with
   `--async-storage` too (since 2026-12-03, seed offset 25000).
3. **TLA+.** Done (2026-12-03): `formal/JointConsensus.tla`'s `Durability`
   mode, see [formal/README.md](../formal/README.md#durability).
4. **Switch the default in the KV example first**, keeping a `--sync-storage`
   opt-out (done 2026-12-03, see below). Decided 2026-12-03: the library stays
   opt-in, see "Step 4, second half".

### Step 1 done: the simulation on the real store (2026-12-03)

`TDurableState::TOptions::ManualExecution` runs the asynchronous store without
its I/O thread: publications queue until `ExecuteQueuedPublication()` writes
the oldest (with those coalesced into it) on the caller's thread, the queue
never blocks, a drain runs what is queued inline, and destroying the store
discards the queue, as a crash would. The simulation's `SIM_ASYNC_STORAGE=1`
mode now uses it in place of the phase 2 wrapper (`TAsyncDurableState`, which
copied each node's files per ticket and restored the copy on a crash): a random
step writes one node's oldest queued publication, then releases its
durability-gated messages, and a crash simply loses what was not written. The
sweep therefore covers the real queue, coalescing, the drains before snapshot
images and new log generations, and recovery from the files actually written.

Its first 5000-seed sweep found a gap the wrapper had missed (seeds 1071 and
3312): **a sole voter led before its term was durable.** With several voters a
candidate wins only through votes answering its requests, which wait for its
new term and self-vote to be durable. A sole voter needs no votes, so it became
leader at once and replicated entries to learners in a term that existed only
in memory; after a crash it recovered the previous term, elected itself into
the same term again, and wrote different entries at the same indexes, which a
learner that already held the first ones then applied. A candidate now wins
only once the store reports its election ticket durable
(`TVolatileState::ElectionTicket`), and
`test_sole_voter_leads_only_once_its_term_is_durable` checks it directly.

### A sole voter's first write (2026-12-03)

Since a candidate waits for its election term to be durable, an
asynchronous sole voter became leader only at the timer tick after the
completion. `FollowDurability` now gives a candidate a tick
(`ProcessTimeout`) as soon as a completion arrives; other roles only release
messages, because a tick on every completion cost a busy leader about 15% at
128 clients (3,038–3,239 against 3,635–3,825 writes/s, p99 66 against 48 ms).
`tools/bench/kv_write_bench.py --first-write 40` starts a single-node cluster
(300 ms election timeout, so a 75 ms tick) 40 times per mode and times its first
acknowledged write:

| Storage | Before: mean / median ms | After: mean / median ms |
| --- | ---: | ---: |
| sync | 57 / 56 | 57 / 56 |
| async | 113 / 113 | 52 / 51 |

Throughput after the change matches the earlier measurement (128 x 1:
3,818–3,891 writes/s; 1 x 100: 2,740–3,010).

### Step 3 done: the TLA+ durable state (2026-12-03)

`formal/JointConsensus.tla` gains a `Durability` mode: per-server durable term,
vote and log, `Persist` (everything in memory reaches disk at once, as one
coalesced publication) and `Crash` (revert to the durable state as a follower),
and four named gates (`vote`, `grant`, `append`, `win`) that a configuration
can drop. With every gate, a sole voter with a learner and three voters with
a membership change both pass over their complete state spaces (15,673 and
9,255,711 distinct states). Dropping `win` from the sole-voter configuration
reproduces the bug the simulation found (seed 1071) in 13 steps; dropping
`grant` or `append`, or `vote` and `win` together, breaks the three-voter
configuration; with several voters either of `vote` and `win` alone suffices. The existing configurations' state spaces are unchanged. The
nightly Linearizability workflow checks both configurations and the `win`
mutant (`tlc-durability`).

### Step 4, first half: the KV example's default (2026-12-03)

`kv --durable` publishes asynchronously by default; `--sync-storage` keeps the
synchronous store (`--async-storage` is still accepted). The KV fault harness
follows it, with `--sync-storage` as its opt-out, and the nightly workflow's
dedicated modes now cover the synchronous store instead: the `sync-storage`
kv-faults mode (`--sync-storage --idempotent`) and one synchronous power-loss
run, while every other mode and power-loss repeat runs asynchronously. The
smoke tests that start `kv --durable` now exercise the asynchronous store.
Before switching, a manually dispatched Linearizability run on `2810a7f`
(47027274063) passed every job, including the `async-storage` mode, the
asynchronous power-loss run and `tlc-durability` (15,673 and 9,255,711 states,
and the `win` mutant's `LogMatching` violation). With the new default the
suite, the KV harness's basic, `--membership-long`, `--power-loss
--torn-writes` and `--sync-storage --idempotent` runs pass, and
`tools/bench/kv_write_bench.py` measures sync against the default at 43 / 51
(1 x 1), 566 / 979 (32 x 1), 2,072 / 3,443 (128 x 1) and 1,739 / 3,130 (1 x 100)
writes/s, with a first single-node write of 58 / 53 ms. The library's `TOptions` default stays synchronous until
several nightly runs pass with this one.

### Step 4, second half: the library stays opt-in (2026-12-03)

Flipping `TOptions::AsyncPublication`'s default would have changed nothing:
every caller that passes `TOptions` (the KV example, the simulation and the
durable tests) sets it, and the constructor without options, used by the SQL
example, `tools/migrate_disk_state.cpp`, the install-snapshot fuzzer and about
350 test sites, is always synchronous. Making that constructor asynchronous
would silently change its contract (a mutation returns once it is on disk) for
tools, tests and embedders that drive `TRaft` without `TRaftServer`, which
would then have to release durability-gated messages after completions
themselves. So the library stays opt-in, and applications choose: the SQL
example now matches the KV example (asynchronous by default, `--sync-storage`
to opt out; its smoke tests pass), the migration tool and the fuzzer stay
synchronous, and `README.md` notes what an embedder that opts in without
`TRaftServer` must do.

## Open questions

- Whether a later phase should move snapshot publication to the I/O thread as
  well (phase 3 keeps it synchronous after draining the queue).
- Whether to delay a sync briefly under light load to coalesce more (phase 3
  syncs as soon as the thread is free, coalescing whatever queued meanwhile).
- Whether `TRaftServer`'s explicit `FlushStagedEntries` job remains once every
  mutation is asynchronous.
