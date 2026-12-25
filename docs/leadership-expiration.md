# Quorum-contact leadership expiration

A leader that stops hearing from a voting quorum yields leadership after
`TRaft::TLogLimits::LeadershipExpiration` (10 seconds, twice the election timeout, by default). Configure
it on each `TRaft` instance before processing network traffic. The timer uses
the same monotonic timestamps supplied to `TRaft::Process` and
`TRaft::ProcessTimeout`. The initial deadline starts when the node becomes
leader. Each fresh quorum response can move the deadline forward.

Only correlated responses from active voters count. AppendEntries responses
count whether replication succeeds or reports a log conflict; correlated
InstallSnapshot and configuration-barrier responses also count. The expiry
point is the latest timestamp at which the active configuration's quorum could
have responded. During joint consensus, that requires a strict majority from
both voter sets. Learner responses do not count.
`leadership_expiration_counts_voters_of_both_joint_sets` (in
`test/test_configuration.cpp`) checks both on a live leader: one that hears
only from learners, or in joint consensus only from the old set, yields at the
expiration, and one that hears from majorities of both sets keeps leading.

On expiry, the node becomes a follower, clears its claimed leader ID, releases
volatile replication-transfer state, and starts an ordinary randomized
election timeout. Expiration does not increment or persist the term. A
single-voter cluster remains leader because its local voter is available.

The timeout is configured per Raft instance and must exceed
`TRaft::TLogLimits::HeartbeatInterval` (2.5 seconds by default; see
[timing](timing.md)), so a healthy leader can receive a response before
expiration. It is a liveness measure, not a
leadership lease: it does not guarantee that an old leader and a newly elected
leader never overlap during a partition. Pre-vote reduces term disruption from
isolated candidates, but does not provide that lease guarantee. Strong reads
continue to require a fresh quorum acknowledgement; default leader reads do not
provide that guarantee.

Deterministic regressions keep a healthy leader active beyond the default
expiry window, then isolate it and check that it yields at the last known quorum
response deadline. Tests also verify the configured timeout after quorum contact
and immediately after election with no replication replies. Values at or below
the heartbeat interval are rejected, and so are values longer than the clock's
range. At the longest accepted value, the clock's whole range in milliseconds,
a deadline would overflow the time point, so it saturates at the clock's
maximum instead: `Correctness.leadership_expiration_deadline_saturates_at_the_clock_maximum`
checks that the leader is elected and keeps that deadline after replies and a
year without them.

`Correctness.leader_that_hears_no_majority_yields_under_asymmetric_partition`
covers a leader that is still heard but gets no replies: in a 3-node cluster
the links 2->1 and 1->3 lose every packet. Node 2 keeps hearing heartbeats, so
it refuses node 3's pre-votes, and only expiration ends the old leadership.
The cluster has no working leader until node 2's own leader-contact deadline
passes after that, so the outage is about the expiration plus 6-7 s:

| `LeadershipExpiration` | Old leader yields | New leader elected |
| --- | --- | --- |
| 1.5 x election (7.5 s) | 6.5 s | 14.0 s |
| 2 x election (10 s, default) | 9.0 s | 16.0 s |
| 4 x election (20 s, the default before) | 19.0 s | 26.25 s |

The yield comes up to one heartbeat before the full expiration, which counts
from the last quorum response. A shorter expiration also makes a healthy leader
step down whenever a quorum's replies stall for that long (slow fsyncs, pauses,
delayed links), and each such step-down costs an election. The default keeps
four heartbeat rounds of 2.5 s, as many as `RpcTimeout`.

## Telling the application

An application state machine that also derives from `ILeadershipObserver`
(`miniraft/raft.h`) is told when its node starts and stops leading.
`TRequestProcessor` finds the interface when it is constructed and calls it
from `CheckStateChange` and `ProcessCommitted`, on the thread that applies
entries, never during a `Write`.

- `OnLeadershipStarted(term)` comes once the node leads `term` and has applied
  that term's first entry. By then the application has applied every entry
  committed before the term began.
- `OnLeadershipStopped(term)` comes once the node no longer leads that term:
  it expired as described above, stepped down, or saw a later term.

Each start is followed by its stop before the next start. The notifications
report the node's belief, so an application acting on them, such as a lease
store deciding expiry, must still go through the log.
`test/test_correctness.cpp` checks three things: the start waits for the
term's first entry to commit, a later leader's term stops the old one, and
expiration without a quorum stops it.
