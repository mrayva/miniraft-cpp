# Formal model

`JointConsensus.tla` models Raft elections, replication and joint-consensus
membership changes with the rules miniraft uses after the randomized-simulation
fixes (see [docs/simulation.md](../docs/simulation.md)): the latest
configuration entry in a log governs elections and commits, every server votes
for an up-to-date candidate and follows a leader of a term at least its own
whatever its own role, servers outside their own configuration never campaign,
and a joint entry needs majorities of both voter sets. RPCs are atomic steps.

With `Snapshots = TRUE`, servers compact their committed prefix and a leader
sends it as a snapshot. A receiver accepts it under the rules for a pending
configuration entry the snapshot covers: the entry counts as committed when the
snapshot holds that exact entry, and is discarded when the snapshot holds a
different entry there and ends in a newer term; otherwise the snapshot is
rejected. The receiver keeps its own suffix only when its entry at the
snapshot's boundary matches. The model abstracts a snapshot as the log prefix
itself rather than miniraft's encoded configuration history.

Invariants: at most one leader per term, logs that share an entry's index and
term agree up to it, committed entries never change, every leader holds every
entry committed in an earlier term, and every snapshot is a prefix of
committed entries.

`LeaderCompleteness` compares a leader's term with the term in which an entry
was first committed (the history variable `commitTerm`), not with the entry's
own term. A leader of a stale term can outlive a newer leader that commits an
entry of a term older than the stale one; the stale leader need not hold it.
`RaftMessages.tla` (below) reaches that state (the stale leader has not yet
heard of the newer term); within the bounds below this model did not, as the
first version's stricter test passed here too. The results below therefore
hold under both tests. Recording `commitTerm` enlarges the state, so the
distinct-state counts grew (2026-12-08).

Check it with TLC (tla2tools.jar from https://github.com/tlaplus/tlaplus/releases):

```sh
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 8 \
  -metadir ~/.cache/miniraft-tlc/base \
  -config formal/JointConsensus.cfg formal/JointConsensus.tla
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 8 \
  -metadir ~/.cache/miniraft-tlc/snap \
  -config formal/JointConsensusSnapshots.cfg formal/JointConsensus.tla
```

Results (TLC 1.8.0), both over the complete state space:

| Configuration | Servers, changes | Bounds | Distinct states | Depth | Time (8 workers) |
| --- | --- | --- | --- | --- | --- |
| `JointConsensus.cfg` | 4; {1,2,3} to {1,2} or {2,3,4} | 3 terms, 4 entries | 102,089,128 | 32 | 58 min |
| `JointConsensusSnapshots.cfg` | 4; {1,2,3} to {1,2} or {2,3,4} | 3 terms, 3 entries | 482,717,299 | 31 | 2 h 19 min |

No invariant is violated. The invariants are not vacuous: with the joint
quorum weakened to the old voters only, TLC finds a `LeaderCompleteness`
violation in 16 steps, and with an installed snapshot keeping a conflicting
suffix, a `LogMatching` violation. Three servers are too few for the latter:
that configuration passed with the broken install.

## Durability

With `Durability = TRUE` each server also has durable state (term, vote and
log) that lags its in-memory state, as with `TDurableState`'s asynchronous
publication ([design](../docs/storage-off-event-loop-design.md)). `Persist`
writes all of a server's in-memory state at once, like one coalesced
publication, and `Crash` reverts the server to its durable state as a
follower that knows of no commits. `Gates` lists the rules that hold back what
reports durable state:

- `vote`: a candidate asks for votes only once its term and self-vote are
  durable;
- `grant`: a vote counts only once the voter has made it durable;
- `append`: a commit counts each server's durable log, the leader's own
  included (a follower's AppendEntries success waits for durability);
- `win`: a candidate becomes leader only once its term and self-vote are
  durable.

```sh
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 8 \
  -metadir ~/.cache/miniraft-tlc/sole \
  -config formal/JointConsensusSoleVoter.cfg formal/JointConsensus.tla
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 12 \
  -metadir ~/.cache/miniraft-tlc/durable \
  -config formal/JointConsensusDurable.cfg formal/JointConsensus.tla
```

| Configuration | Servers, changes | Bounds | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `JointConsensusSoleVoter.cfg` | 2; sole voter {1}, learner 2, to {1,2} | 3 terms, 3 entries | 16,811 | 26 | 1 s (4 workers) |
| `JointConsensusDurable.cfg` | 3; {1,2,3} to {1,2} | 3 terms, 3 entries | 9,604,212 | 37 | 4 min 39 s (4 workers) |

Both pass with every gate. Each gate is needed, by TLC's counterexamples:

| Gates removed | Configuration | Violation |
| --- | --- | --- |
| `win` | sole voter | `LogMatching`, 13 steps: the sole voter leads term 2 before it is durable and sends two entries to the learner, crashes back to term 1, leads term 2 again and writes a different entry at index 2 (the simulation's seed 1071) |
| `grant` | three voters | `ElectionSafety`, 10 steps: a vote for s1 is lost in a crash and the voter votes for s2 in the same term |
| `append` | three voters | `LeaderCompleteness`, 13 steps: the leader commits counting a copy that is not durable, and the server crashes and loses it |
| `vote` and `win` | three voters | `LogMatching`, 16 steps: s1 leads term 2 before its self-vote is durable, crashes, then votes for s2 in term 2: two leaders of term 2 write different entries |
| `vote` only | three voters | none (19,669,331 states): `win` still keeps a candidate from leading before its term is durable |
| `win` only | three voters | none (the same 9,604,212 states): with other voters, `vote` already makes the term durable before any vote arrives |

So with several voters either of `vote` and `win` suffices, and a sole voter,
which asks for no votes, needs `win`; miniraft enforces both.
With `Durability = FALSE` the durable variables stay constant, so the
configurations above keep their state spaces: on reduced bounds (3 terms, 2
entries) the model before and after this extension both had 1,615,454
distinct states at depth 22 (before `commitTerm`). The nightly Linearizability workflow's
`tlc-durability` job runs both durability configurations and requires the
`win` mutant's violation.

## Durable snapshots

With both `Snapshots` and `Durability`, the snapshot index is durable state
too (`dSnap`). This models the asynchronous compaction design
([docs/large-snapshot-design.md](../docs/large-snapshot-design.md)):
- `Compact` changes only memory.
- `Persist` writes the snapshot index with everything else, like the
  publication that switches the manifest.
- `Crash` restores the durable snapshot index and the durable log, with the
  commit index at the durable snapshot, which recovery knows is committed.

Gate `install` makes an installed snapshot durable at once, with the
receiver's whole state, as miniraft's synchronous installation does. The
two flags were previously exclusive (`ASSUME Durability => ~Snapshots`).

```sh
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 12 \
  -metadir ~/.cache/miniraft-tlc/dursnap \
  -config formal/JointConsensusDurableSnapshots.cfg formal/JointConsensus.tla
```

| Configuration | Servers, changes | Bounds | Distinct states | Depth | Time (12 workers) |
| --- | --- | --- | --- | --- | --- |
| `JointConsensusDurableSnapshots.cfg` | 3; {1,2,3} to {1,2} | 3 terms, 3 entries | 358,665,999 | 44 | 1 h 31 min (8 workers) |

No invariant is violated, `SnapshotsCommitted` included. Before `commitTerm`
the configuration had 316,786,451 distinct states (50 min, 12 workers); a
rerun on 2026-12-05 (TLC 1.8.0, 2 workers, 4 GB heap, 5 h 35 min) found the
same count and depth 44, and 3,734,846,916 states generated. Checks of
the extension (2026-12-04):
- **Unchanged without snapshots.** `JointConsensusDurable.cfg` still had
  9,255,711 distinct states (before `commitTerm`) at depth 37, since `dSnap` stays 0.
- **Without the `install` gate** (3 terms, 2 entries), the check passes
  over 13,777,195 states. A follower whose installed snapshot lags on disk
  is safe for Raft itself, because commits count only durable copies. The
  design keeps follower installs synchronous for the application's sake:
  an application that persists its own progress must not get ahead of the
  store. That is outside this model.
- **A crash that keeps the in-memory snapshot index** (3 terms, 2 entries)
  violates `TypeOK` in 14 steps. s3 compacts entry 1 before that entry is
  durable, crashes, and comes back with a snapshot and commit index of 1
  over an empty log. Recovery must take the snapshot from disk.
  This is a well-formedness violation rather than a Raft safety one: the
  model's crash keeps nothing else that could make it unsafe.

The full configuration is too large for the nightly `tlc-durability` job
(four cores), which still runs only the configurations without snapshots.

Large runs keep their state queue on disk; point `-metadir` at a disk with tens
of gigabytes free (the snapshot run used about 15 GB), not a memory-backed
`/tmp`.

## Messages and reads

`JointConsensus.tla` makes each RPC one atomic step and lets a leader count
copies by looking into followers' logs. `RaftMessages.tla` checks a fixed
voter set over an unreliable network instead, together with miniraft's
fresh-quorum reads ([docs/strong-reads.md](../docs/strong-reads.md)):

- requests and replies sit in a network that delivers them in any order,
  drops them, and delivers one more than once;
- a leader knows only what replies tell it: `matchIndex`, `nextIndex` and each
  peer's read acknowledgement come from AppendEntries replies, which carry
  the request's sequence number, and only replies of the leader's term count;
- a follower truncates its log only on a conflicting entry, so a delayed
  request cannot remove newer entries;
- a server restarts, keeping term, vote and log but losing its role, commit
  index, leader bookkeeping, pending reads and sequence counter.

A read is admitted with a barrier (the next sequence number) and a target
(the leader's last index), and is served once the leader, still leading in
the read's term, has committed an entry of its term and the target, and holds
acknowledgements at or above the barrier from a majority counting itself.
`ReadsLinearizable` requires every served read to return a prefix of the
committed entries that includes every entry committed (so acknowledged to a
client) before the read was admitted. The other invariants are those above,
`LeaderCompleteness` using the term of commit.

```sh
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers 8 \
  -metadir ~/.cache/miniraft-tlc/messages \
  -config formal/RaftMessages.cfg formal/RaftMessages.tla
```

Three servers, one read, sequence numbers up to 2, at most one message in
flight (TLC 1.8.0, 8 workers, 2026-12-08); all pass:

| Configuration | Bounds | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `RaftMessages.cfg` | 3 terms, 2 entries, 1 restart | 1,692,126 | 34 | 20 s |
| `RaftMessagesFourTerms.cfg` | 4 terms, 3 entries, no restart | 126,631,375 | 48 | 21 min |

Other bounds that pass (3 terms, 2 entries): two messages in flight without
restarts (15,917,128 states, 3 min); sequence numbers up to 3 with a restart
(33,980,025 states, 5 min 26 s). Three entries with a restart did not finish
in 30 minutes (over 160 million states).

`Bugs` switches on deliberate mistakes; TLC catches each:

| Bug | Configuration | Violation |
| --- | --- | --- |
| `no_read_barrier`: serve a read without fresh acknowledgements | `RaftMessages.cfg` | `ReadsLinearizable`, 24 states: a leader cut off by a newer term serves a read that misses the newer leader's commit |
| `stale_read_acks`: count an acknowledgement of a request sent before the read's barrier | `RaftMessages.cfg` | `ReadsLinearizable`, 25 states: s1 commits its no-op with s2's acknowledgement, s2 then leads term 3 and commits with s3, and s1 serves a read on the old acknowledgement |
| `match_whole_log`: a follower reports its whole log as matching rather than the prefix the request covered | `RaftMessagesFourTerms.cfg` | `LeaderCompleteness`, 20 states: s1 holds an uncommitted term-2 entry, s2 (term 3) counts it as a copy of its own entry 1 and commits, and s1 wins term 4 without that entry |

Not covered: a leader that took replies of its earlier terms as its own
(dropping the term check). A violation needs the stale reply to stay in flight
while that leader restarts and wins a later term and another leader commits:
at least two messages in flight, three entries and four terms, beyond the
bounds TLC finishes. Breadth-first search for 15 minutes and 30 minutes of
simulation (7 million behaviors) found none. Pre-vote, learners, leadership
transfer and membership changes are also outside this model. The nightly
`tlc-durability` job runs `RaftMessages.cfg` and requires each violation above.
