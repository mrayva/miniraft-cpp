# Leader lease

With `TLogLimits::LeaderLease` set, `TRaft::IssueLeaderLease(now)` tells a
leader how long, from `now` on its steady clock, no other node can become
leader. A caller can then act as leader without a quorum round until then,
for example to fence writes outside Raft. kv servers enable the option, and
the gateway reports the value as `leaderLeaseRemainingMs` in
`/v3/maintenance/status` ([kv gateway](kv-gateway.md)); like etcd's other
zero values, it is left out on followers.

## Why no other leader can appear

A follower that accepts AppendEntries from its leader refuses pre-votes for
one election timeout after it received the request
([pre-vote](pre-vote.md)), and a leader refuses them while it leads. A
candidate needs pre-votes from a quorum before it starts an election, and
any quorum overlaps the quorum that last answered the leader.

The leader records, for each voter, when it sent the newest AppendEntries
that voter answered in this term. Any answer counts, success or not: the
follower takes the request as leader contact before it answers. The send
time is the Raft time at which the request was built, no later than when it
left. The lease ends one election timeout after the latest time that a
quorum (both quorums of a joint configuration) had been sent requests they
answered. The leader counts itself as of `now`. `IssueLeaderLease` returns 0
on a follower, during a leadership transfer, and without the option.

The time a request spent in flight is not credited, so the lease is shorter
than the followers' refusal by at least the one-way delay.

Votes do not count. A voter that grants a vote only postpones its own
election; it promises nothing about pre-votes. A new leader therefore reports
no lease until a quorum has answered its first AppendEntries, the no-op it
sends to every peer on winning: about one round trip after it first names
itself leader. Answers from an earlier term never count.

## What the option changes

Without it, three paths would let a new leader appear while a lease is still
running:

- **Leadership transfer.** The target receives TimeoutNow and campaigns at
  once, without pre-votes, and votes carry no lease check. With the option,
  `TransferLeadership` and the drain it may start hand over only once every
  lease `IssueLeaderLease` reported has expired. Until then the leader
  refuses writes, as it does while draining, and reports a lease of 0. A
  transfer therefore takes up to one election timeout longer while leases
  are being read. Without a reported lease, a transfer to a caught-up target
  is still immediate. The drain gives up one election timeout after the
  lease ends, not after the request. This covers every transfer: kv
  `--admin transfer`, the gateway's `transfer-leadership`, the membership
  reconciler handing over before the leader is removed, and election
  priority.
- **A follower restart.** A node that starts no longer knows when it last
  heard from a leader. With the option, it refuses pre-votes for one election
  timeout from when it first runs, as if it had just heard from one. This
  can delay the first election after start by up to one election timeout.
- **Leadership expiry.** A leader that steps down because it lost its quorum
  (`ExpireLeadership`) refuses pre-votes until the last lease it reported
  ends.

## Limits

- Every replica must enable the option and use the same election timeout.
  A follower refuses for its own timeout; the leader assumes its own.
- The lease holds only as well as the nodes' steady clocks agree on how long
  an election timeout is. A caller should subtract a margin for clock-rate
  differences.
- Only leases `IssueLeaderLease` reported are honoured by a transfer. A
  consistent read approved by a quorum proves leadership when it was
  answered, but it is not a lease and does not delay a transfer.
- A node that learns of a higher term steps down at once. That term can
  only come from a candidate that collected pre-votes, which the lease rules
  out, or from a transfer, which waits for it.

## Checked from outside

The fault harness's `--lease-check` polls every server's lease through the
gateway under kills, pauses, partitions and transfers. It fails if a server
leads a newer term before an earlier lease ends
([kv linearizability](kv-linearizability.md#leader-leases)). It runs nightly
with and without netem, and under clock drift, where overlaps are reported,
not failed.

On 2026-12-28 pg_miniraft (main 5004e42) used the gateway field against kv
from this repository's b114e47: three embedded nodes, a 1000 ms election
timeout, a 100 ms heartbeat. It sampled both nodes' status about every 5 ms
through four `transfer-leadership` calls. In every run:

- the field disappeared 1 to 4 ms after the call, while status still named
  the old leader;
- the target first named itself leader 17 to 18 ms after the end of the last
  lease the old leader reported, never earlier;
- the call was answered in 932 to 970 ms, about one election timeout, almost
  all of it the wait for that lease;
- the new leader reported a lease in its first sample as leader, since on
  loopback its first AppendEntries round was answered before the status call
  was served.

Tests: `test_leader_lease_refuses_pre_votes_for_one_election_timeout_after_start`,
`test_leader_lease_counts_from_the_quorum_send_time`,
`test_leader_lease_delays_transfer_until_reported_lease_expires` and
`test_leader_lease_transfer_without_reported_lease_is_immediate`.
