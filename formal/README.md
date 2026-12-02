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
committed entry from an earlier term, and every snapshot is a prefix of
committed entries.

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
| `JointConsensus.cfg` | 4; {1,2,3} to {1,2} or {2,3,4} | 3 terms, 4 entries | 92,481,710 | 32 | 37 min |
| `JointConsensusSnapshots.cfg` | 4; {1,2,3} to {1,2} or {2,3,4} | 3 terms, 3 entries | 437,264,347 | 31 | 1 h 57 min |

No invariant is violated. The invariants are not vacuous: with the joint
quorum weakened to the old voters only, TLC finds a `LeaderCompleteness`
violation in 16 steps, and with an installed snapshot keeping a conflicting
suffix, a `LogMatching` violation. Three servers are too few for the latter:
that configuration passed with the broken install.

Large runs keep their state queue on disk; point `-metadir` at a disk with tens
of gigabytes free (the snapshot run used about 15 GB), not a memory-backed
`/tmp`.
