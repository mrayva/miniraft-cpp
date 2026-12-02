# Formal model

`JointConsensus.tla` models Raft elections, replication and joint-consensus
membership changes with the rules miniraft uses after the randomized-simulation
fixes (see [docs/simulation.md](../docs/simulation.md)): the latest
configuration entry in a log governs elections and commits, every server votes
for an up-to-date candidate and follows a leader of a term at least its own
whatever its own role, servers outside their own configuration never campaign,
and a joint entry needs majorities of both voter sets. RPCs are atomic steps;
snapshots are not modelled yet.

Invariants: at most one leader per term, committed entries never change, and
every leader holds every committed entry from an earlier term.

Check it with TLC (tla2tools.jar from https://github.com/tlaplus/tlaplus/releases):

```sh
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto \
  -config formal/JointConsensus.cfg formal/JointConsensus.tla
```

Results (2026-12-02, TLC 1.8.0, `JointConsensus.cfg`: four servers, bootstrap
voters {1, 2, 3}, changes to {1, 2} or {2, 3, 4}, at most 3 terms and 4 log
entries): the complete state space, 92,481,710 distinct states to depth 32,
satisfies all invariants (about 17 minutes with 24 worker threads).

The invariants are not vacuous: with the joint quorum weakened to the old voter
set only, TLC finds a `LeaderCompleteness` violation in 16 steps.
