# Leadership transfer for leader removal: v0.1.0-alpha.70

`TRaft::TransferLeadership(target, now)` also moves leadership between any
voters of a committed stable configuration, as NuRaft's leadership yield
does, for example before restarting the leader's machine. The target is
another voter of that configuration, not a learner; the same drain,
TimeoutNow and election steps below apply, and the receiver checks that the
sender is the leader it follows and that both are voters of its committed
stable configuration, with nothing uncommitted
(`test_transfer_between_voters_of_stable_configuration`). The simulation's
`SIM_TRANSFERS=1` mode has leaders hand leadership to random voters.

Election priority, as in NuRaft, uses this transfer.
`TLogLimits::ElectionPriority` maps node ids to priorities from 1 to 1000 (a
node absent from it has priority 1); every node must be given the same map. A
follower adds up to one election timeout to its election deadline, in
proportion to how far its priority is below the highest among the voters, so
the highest-priority reachable voter usually campaigns first. A leader waits
one election timeout after winning, then, at most once per election timeout,
yields to the highest-priority voter of its committed stable configuration
that has a strictly higher priority than its own and answered AppendEntries
within the last election timeout; it never yields to a learner, and since
yields only go up, leadership cannot bounce between nodes
(`test_leader_yields_to_higher_priority_voter`). The simulation's
`SIM_PRIORITY=1` mode gives each node a priority from 1 to 3 and requires a
healed cluster to reach a leader of the highest voter priority within 10
simulated seconds.

`TRaft::ProposeJointConfiguration(newVoters)` may now exclude the current
leader. The leader remains active under the joint quorum until that entry
commits. To finish a transition that removes it, call
`TRaft::TransferLeadership(target, now)` with a voter from the new set, then let
the elected leader call `FinalizeConfiguration()`.

Transfer is intentionally limited to this membership-change case. It requires
a durable store with persisted commit and original-voter metadata, a committed
joint configuration, and a target whose correlated replication ACK covers the
complete leader log and commit index. Normally, the leader must also have a
current-term committed entry. There is one exception: an old-set-only leader
may transfer while the stable successor to that committed joint entry is
pending. Committing a current-term entry after that successor would also commit
the successor and remove the old leader, so the transfer uses the already
committed joint boundary instead. No other uncommitted configuration is
allowed. The target must be a different configured voter in the joint
configuration's new set. These checks prevent a voter with a stale log or
commit watermark from starting the handoff election.

If the target has not yet acknowledged the complete log and commit index, the
leader does not refuse: as in the Raft dissertation (section 3.10), it stops
accepting client writes (`TRaft::Append` throws
`TLeadershipTransferInProgress`, which request processors answer as
`Overloaded`, so clients retry) and keeps replicating, sending the target the
commit index as soon as it holds the whole log. Once the target has
acknowledged both, the leader hands over as below. If that takes longer than
one election timeout, the leader gives up and accepts writes again; calling
`TransferLeadership` for the same target while it waits changes nothing, and
`IsDrainingForTransfer()` reports the wait. Before this, a leader under steady
writes never transferred: each write moved the log past what the target had
acknowledged (`test_transfer_drains_writes_until_target_catches_up`).
With `TLogLimits::LeaderLease`, the leader also waits until every lease it
reported has expired before it hands over ([leader lease](leader-lease.md)).

The old leader steps down before sending a `TIMEOUT_NOW_REQUEST`. The target
accepts it only from its recognized current leader, in the same term, while its
committed joint configuration excludes that leader and matches the request's
configuration, log, and commit boundaries. For the pending-successor case, it
must also have that stable successor in its log. It then starts the ordinary
election path. The normal vote rules and both joint majorities still apply. The
new leader commits a current-term entry under the joint quorum; that advances
commit through the pending stable successor and completes the change.

The request has no acknowledgment. The old leader retries it every second while
it remains a follower and has not reached its election deadline. A higher-term
message or accepted leader contact cancels retries. If all requests are lost,
the old leader's ordinary election timeout remains the fallback. Deterministic
durable-store coverage drops the first request and confirms the retry starts the
new-set voter before timeout, then drops every request and confirms the old
leader can still win again with a vote from that voter. Another test rejects a
malformed higher-term request without changing the receiver's durable state.
The transfer path also works after both peers restart from the same committed
joint snapshot, with only an uncommitted stable successor retained in the log;
the target campaigns under the recovered joint quorum and can complete that
successor after election. This recovery test uses disjoint old and new voter
sets, so neither the outgoing leader nor the target can supply both majorities
alone.

`TIMEOUT_NOW_REQUEST` is a new Raft wire message. Upgrade all voters to a
compatible build before using a transition that removes its leader; older
builds reject the message. Joint snapshots require the receiver to have already
committed the exact same joint voter sets and configuration identity; see
[configuration entries](configuration-entries.md). Snapshots still cannot
introduce an unknown transition or cross an unknown configuration boundary. A
snapshot matching a receiver's exact validated pending transition can now
confirm that transition at the snapshot boundary.
