# Online learner replication staging

`TRaft::AddLearnerTarget(id, endpoint)` lets the current leader add a non-voting
replication target without restarting that Raft object. `RemoveLearnerTarget(id)`
removes a local target and returns its endpoint. The voter set and persisted
binding do not change. Staged learners receive the ordinary log or a snapshot
when needed, but never count toward election, commit, or strong-read quorums.
`IsLearnerCaughtUp` remains a point-in-time log watermark, not an authorization
to promote or a guarantee of application health.
`IsLearnerCommitAcknowledged` separately reports whether the learner has
acknowledged to this leader, and learned as committed, the log through
`LearnerPromotionBoundary()`: the later of the committed configuration entry and
the leader's first entry of its term. Client writes do not move that boundary,
so it can be met under steady load (requiring the leader's current commit index
could not: a new commit index travels with the next entry). The learner must
also have answered AppendEntries successfully within the leadership
expiration, so an unreachable learner is not promoted. It does not report
application-applied progress and does not authorize promotion by itself.
Before promotion, the leader also requires an InstallSnapshot capability
advertisement from each added voter. A caught-up learner that cannot install
snapshots is not ready for promotion because it could later block safe log
compaction.

`TRaft::RegisterPeerTarget` and `TRaft::UnregisterPeerTarget` provide local
endpoint provisioning on any role. They add or remove this instance's transport
target and derived learner role, but do not change or persist the voter set.
Provision new voter endpoints on every existing replica before proposing the
joint entry. Registration on the leader also starts learner replication; use
`IsLearnerCommitAcknowledged` to check the current leader's catch-up proof.
Unregistration rejects active voters, including voters in a pending joint
configuration.

These are serialized embedding APIs, not a replicated cluster configuration or a
promotion API. The caller must ensure the destination is configured as a learner
with the same voter set, arrange and authenticate its transport, and keep its
endpoint alive while asynchronous operations may still use it. After removal,
use the returned endpoint to coordinate safe transport shutdown; queued traffic
can still exist. The caller must serialize registration/removal with Raft
processing and must not re-enter them from transport callbacks. Duplicate IDs,
voters, the local ID and null endpoints are rejected. The leader-only
`AddLearnerTarget` staging API also rejects nonleaders and requires storage with
an already-bound matching voter set; unbound and legacy stores cannot stage.

Registration is local to this Raft object and is not persisted or propagated to
other voters. The embedding application must re-register endpoints after
restart and make sure each new leader has the endpoint. Replication progress is
leader-local and catch-up must be checked again after leadership changes.
Removing a target drops replication progress and pending RPCs, and a subsequent
registration starts a fresh probe. Delayed responses cannot satisfy new RPCs.
The KV CLI loads transport endpoints at startup. `TRaftServer` runtime integration
is described in [network learner staging](online-learner-network.md). Older
binaries must not be mixed with learner configurations because they treat
unmarked peers as voters.

## Share startup endpoints across KV replicas

Create a peer config file with one role and endpoint per line. For example:

```text
# Original voters
voter 127.0.0.1:8001:1
voter 127.0.0.1:8002:2
learner 127.0.0.1:8003:3
```

Start each durable KV replica with its own `--id` and the same file contents.
Use a separate storage directory for each replica.

```sh
./kv --server --durable --id 1 --peer-config /path/to/peers.conf
```

Add `--initialize` on a replica's first start only
([lost storage](durable-state.md#lost-storage)).

`--peer-config` replaces `--node` and `--learner`. Blank lines and comments
starting with `#` are accepted. Use brackets around IPv6 addresses. The parser
rejects duplicate IDs, duplicate address and port pairs, a missing local ID,
and files without a voter. Startup provisions all listed endpoints again on
restart, so any elected voter with this file can replicate to the learner.

File roles supply the configured bootstrap baseline. Use the replicated joint
configuration API for voter changes. Raft validates the durable voter binding
and derives live roles from committed history.

On Linux, you can add learner endpoints, replace a remote address for the same
node ID, or remove a remote non-voter while KV is serving. Publish a complete
file using an atomic rename, then send `SIGHUP` to each replica you want to
update. Look for `Reloaded peer config` in each process log before checking
learner catch-up or proposing a voter change. Reload rejects bootstrap role
edits, removal of an active voter (including either side of a pending joint
configuration), address reassignment across node IDs, and local listener
changes. Commit the stable voter configuration without a removed node before
retiring its endpoint. A server that was down during the removal may restart
with the new peer config while its own log still has the removed node as a
voter; it then starts with an unreachable placeholder for that voter, logs
`Peer config has no endpoint for voter N of the local configuration`, and
learns the newer configuration by replication. If it is running instead, it
rejects the reload until it has caught up; send `SIGHUP` again. Restart a node
to change its own listener. Endpoint
reload is local to each process; it does not distribute or persist addresses.

Each process validates the file and creates replacement endpoints before
applying changes. The server applies endpoint changes individually. If an
operation fails during application, earlier successful changes can remain in
effect. Fix the cause and send another `SIGHUP` to reconcile the rest.
Distribution and signaling are handled by your deployment system; the KV
example does not provide a cluster-wide administrator or rollout coordinator.

To change the voter set, start every durable KV server with
`--membership-file PATH`, a file listing the target voter IDs (separated by
spaces, commas or newlines; `#` starts a comment). Each server reads it at
startup and on `SIGUSR1`. The leader then reconciles towards it: it waits for
`CheckJointConfigurationReadiness` (an added voter must already be a caught-up
learner from the peer config), proposes the joint configuration, and once the
joint entry commits finalizes it, first transferring leadership to the most
caught-up new-set voter if the leader is being removed. Progress appears in
each log as `Membership: ...` lines, ending with `Membership: voters ... active`.
Other servers keep the target and act on it if they become leader.

Deterministic tests cover live add, snapshot catch-up, voter partitions and strong
reads, removal and re-addition with delayed append replies, removal during a
multi-chunk snapshot with delayed acknowledgements, invalid calls, and refusal
on unbound or legacy stores. Durable-store tests verify that staging does not
rewrite the binding and is absent on restart. A leader-change test verifies
that an embedding application must register the target on a new leader that
does not already have it.
A bounded durable-store promotion/finalization path now uses these catch-up
acknowledgements; see [live joint membership](configuration-entries.md).
Leader removal is supported after joint commit through
[leadership transfer](leadership-transfer.md). The leader-change test verifies
that a node without a local endpoint registration must register it before it
can replicate to that peer. Persistent endpoint discovery is still the embedding
application's responsibility. Snapshot transfer may
advance through the committed prefix before a pending configuration entry, but
may cover the entry only when its configuration identity exactly matches the
receiver's pending transition and its sender belongs to the governing quorum.
The exception is a snapshot from a newer term than the pending entry that
names an earlier configuration: the entry then cannot be committed, so the
receiver validates the snapshot against its committed configuration and
discards the entry with its conflicting log. A stable snapshot whose lineage names a
pending joint entry by index and term shows that the entry committed; the
receiver validates it as that joint's stable successor.

A newly staged learner can bootstrap from a configuration-bearing snapshot even
when its committed log has already been compacted past the membership entry.
An empty bootstrap learner, configured with the original voters, also accepts a
snapshot whose membership history continues from its persisted voter binding. For
a stable snapshot, configure the empty learner with the exact active voter set.
For a joint snapshot, configure it with the union of the old and new voter sets.
The learner must have no log, commit, snapshot, vote, or applied application
progress, and the snapshot sender must be named in the snapshot's active voter
set. Installation advances the learner's configuration baseline from the
validated snapshot; it does not make the learner a voter. A voter or a node with
prior state still needs matching committed configuration history. Deterministic
coverage checks stable and joint bootstrap, rejects mismatched voter metadata
and nonempty learner state before accepting a higher term, and verifies the
learner role and voter binding after installation.
