# Membership admin API: design

Status: accepted design (2026-12-02), being implemented in slices. Closes the NuRaft parity gap
"cluster-wide administrator workflow" listed in the
[capability matrix](capability-matrix.md).

## Problem

NuRaft offers `add_srv(id, endpoint)` and `remove_srv(id)`: any node accepts
them, forwards them to the leader, and the cluster does the rest. miniraft has
every safety mechanism a change needs (learner staging, readiness, joint
consensus, draining leadership transfer, finalization, endpoint retirement),
but an operator must still drive them from outside:

- every replica needs the new peer's endpoint, registered locally
  (`RegisterPeerTarget`, or the KV example's `--peer-config` file and
  `SIGHUP`); nothing distributes it;
- someone must run the change steps on whichever node leads. The KV example
  does this with `ReconcileMembership` (`examples/kv.cpp`) and a target file
  each server rereads on `SIGUSR1`. That target lives on each server's disk,
  so a newly elected leader only continues the change if its own file was
  updated too;
- there is no result to wait for, only status lines in each server's log.

## Proposal in one paragraph

A membership request becomes a replicated control entry. It carries the
target voter set and an endpoint catalog for any node the target adds. Any node
accepts the request and forwards it to the leader over the existing
forwarding path. The leader appends it, and every replica that applies the
committed entry registers the catalog's endpoints. The leader, and every later
leader, then reconciles towards the newest committed target with a library
version of `ReconcileMembership`, called from the server's timer. Clients get
two results: the request is accepted (committed), and the target is reached,
which they observe through a status request. Quorum changes still go only
through `ProposeJointConfiguration`, `TransferLeadership` and
`FinalizeConfiguration`, so this adds no new safety argument.

## Requests

New client message types, routed like `TCommandRequest`:

- `MEMBERSHIP_REQUEST`, with:
  - `Voters`: the target voter set, sorted, with no duplicates;
  - `Endpoints`: `(id, address)` pairs for nodes this replica set does not
    know yet. An address is opaque bytes, at most 256, interpreted by the
    embedding server's endpoint factory;
  - `Retire`: ids whose endpoints every replica drops once a stable
    configuration without them commits. The default is "removed voters stay
    learners", matching today's behaviour;
  - `ExpectedConfigurationIndex`: optional compare-and-set. The request is
    refused if the committed configuration has moved on, so two operators
    cannot overwrite each other's change unnoticed.
- `MEMBERSHIP_STATUS`: returns the committed target, the active
  configuration (stable or joint, with its index), the reconciler's current
  step, and the readiness blockers from `CheckJointConfigurationReadiness`
  that apply.

`AddServer(id, address)` and `RemoveServer(id)` are client-library wrappers.
They read the status, build the target (the current voters plus or minus one
id), and send the request with `ExpectedConfigurationIndex` set, retrying on
a conflict. A declarative target is the core rather than add and remove
calls: it is idempotent, a later request simply supersedes an earlier one (as
the KV harness's back-to-back changes already exercise), and it says what a
new leader should converge to.

## Forwarding

A follower forwards `MEMBERSHIP_REQUEST` to the leader it knows, using the
sessionized forwarding of [forwarded requests](forwarding.md), with one hop
and the same rejection on term or leader change. A request in flight during a
leader change fails with `Failed` and an unknown outcome; with
`ExpectedConfigurationIndex` set, a retry is safe. `MEMBERSHIP_STATUS` is
answered locally from committed state, and its reply names the leader the
node knows.

## Leader handling

1. Validate the target:
   - at least one voter, and every voter is either a known node or in the
     request's catalog;
   - retired ids are not in the target;
   - the compare-and-set index matches.
2. Append an `EMembershipTarget` control entry, a new `TLogEntry` flag. It is
   gated like idempotency control entries (`CanAppendIdempotentLogEntries`):
   every member must advertise support in a new AppendEntries capability bit,
   so a mixed-version cluster refuses the request instead of replicating an
   entry that old binaries cannot apply.
3. Reply `Accepted` with the entry's index once it commits.

## Applying a committed target (every replica)

- Register each catalog endpoint through a factory callback that the
  embedding server provides (`TRaftServer` already builds endpoints for
  `--peer-config`). A node not in the current configuration starts as a
  learner target, which also begins learner replication on the leader. If the
  factory fails, nothing breaks: readiness keeps reporting
  `MissingPeerTargets` on that replica, and the status shows it.
- Record the target as the newest committed one. This must be deterministic:
  it depends only on the log, never on local endpoint state.
- Keep the target and catalog available to a node that catches up from a
  snapshot or restarts (implemented by re-anchoring a copy in the leader's
  log and a saved file; see Implementation status).

## Reconciler (leader only)

`TRaftServer` calls a library `TMembershipReconciler::Step(raft, now)` from
its timer, replacing the KV example's loop. Each step does one of these:

- wait while a configuration entry is uncommitted;
- in a committed joint configuration, finalize if the leader is in the new
  set; otherwise `TransferLeadership` to the most caught-up new voter, which
  drains writes until that voter catches up;
- in a stable configuration different from the target, propose the joint
  configuration once `CheckJointConfigurationReadiness` allows it. The relaxed
  learner rule (`LearnerPromotionBoundary`) keeps this reachable under steady
  writes;
- once the stable target commits, retire the `Retire` ids' endpoints on every
  replica. This is driven by the committed configuration, so each replica
  does it locally.

The reconciler's step string and blockers feed `MEMBERSHIP_STATUS`. A new
leader picks up the committed target from its log, so a change survives
leader loss without an operator.

## Safety and liveness

- **Quorums:** changes happen only through the existing joint consensus path.
  The new entry is data and never changes quorums itself, so the TLA+ model
  and the simulator's safety checks still cover the protocol.
- **Endpoint registration** is a local side effect of applying a committed
  entry, which is idempotent. A replica that restarts re-registers from its
  log or snapshot.
- **Unreachable added nodes:** a target that adds one never becomes ready;
  readiness reports it. The operator supersedes the target, and nothing is
  committed half-way.
- **Authorization:** an admin request can change the cluster's membership,
  so it must only be accepted from authorized callers: a server option judges
  the inbound connection, and without it admin requests are refused (slice 5).

## Testing plan

- **Unit tests:** validation, compare-and-set conflicts, forwarding from a
  follower, applying a catalog (endpoint registered, learner replication
  started), a snapshot that carries the target, and the reconciler steps.
- **Simulator:** replace the direct `Reconcile` with membership requests sent
  to random nodes, including during leader changes, and check that each
  committed target is eventually reached once the cluster heals.
- **KV harness:** drive `--membership` and `--membership-long` through an admin
  client instead of the membership file and `SIGUSR1`, and drop `--peer-config`
  rewriting for added nodes.

## Implementation status

Slice 1 (2026-12-02):
- the `EMembershipTarget` entry (`miniraft/membership_target.h`), accepted by
  every log validation and recovery path, with capability bit 29
  (`SupportsMembershipTargets`);
- `TRaft::ProposeMembershipTarget`, gated on every member's current-term
  answer, and `GetCommittedMembershipTarget`;
- `ReconcileMembershipStep` (`miniraft/membership_reconciler.h`), which the KV
  example now uses;
- `TRaftServer::SetMembershipEndpointFactory`, which makes the server register
  a committed target's endpoints and step the reconciler on its timer.

Slice 2 (2026-12-02):
- the client protocol, as `TCommandRequest` flags rather than new message
  types, so admission, forwarding and reply routing are unchanged:
  `EMembership` carries an encoded target (`EncodeMembershipTarget`); the
  leader proposes it and answers with its index once it commits, a follower
  forwards it like a write, and an invalid target, an unknown voter or a
  member without support is refused with `Unsupported` and a reason.
  `EMembershipStatus` is answered by any node with a text report (leader, active
  configuration, committed target);
- the support gate refuses only when a member answered this term without
  support: a crashed member must not block the request that removes it, and
  an older binary rejects the unknown entry flag rather than applying it;
- `CompactShared` reads the committed range for targets before discarding it;
- the KV example's `--membership-admin` follows replicated targets, and the KV
  harness sends its membership targets as admin requests to any running
  server (`--membership-file-target` keeps the file and `SIGUSR1`).

Slice 3 (2026-12-02), decided against a snapshot format section, which
would add variants to the 22-format magic table and the snapshot acceptance
code:
- a leader keeps a copy of the committed target in its retained log: when
  the newest committed target entry is at or below its snapshot (after it
  compacts, or after winning an election without one), it appends the same
  target again. It never does while any target entry is uncommitted, so a
  copy cannot supersede a newer request. A follower that catches up from the
  leader's snapshot receives the copy after it;
- `TRaftServer::SetMembershipTargetFile` saves the newest committed target
  (`EncodeCommittedMembershipTarget`: index and target, synced and renamed into
  place) and seeds `TRaft::SeedCommittedMembershipTarget` from it on restart, so
  a restarted node keeps the target and its endpoints even when its own
  snapshot covers every copy. The KV example uses
  `state.membership-target.<id>`.
- A node restarted with a peer list that lacks a voter of its recovered
  configuration (one added by a request after the list was written) starts
  with a stand-in for that voter: kv's `TUnreachableNode`, which is not a
  network node. Registering the target's endpoint for that voter replaces the
  stand-in in Raft and request routing (`ReplaceStandInPeerTarget`, 2026-12-26).
  Before that it failed as a duplicate peer ID on every pass, so the node
  never reached the voter: `test_kv_restart_missing_peer` adds node 4,
  restarts node 1 with `--node` entries for 1-3, removes 3, and writes through
  node 4 with only 1 and 4 left. A registration that fails is logged once per
  address.

Slice 4 (2026-12-02):
- a target's `Retire` ids: every replica's `TRaftServer` drops their endpoints
  (`UnregisterPeerTarget`, which refuses active voters) once a stable
  configuration equal to the target commits, and never registers them from
  the catalog. The KV harness's `--membership` run retires node 1 with its
  final target and requires every other server to log it;
- compare-and-set: `TMembershipTarget::ExpectedConfigurationIndex` (payload
  version 2, written only when set). The leader refuses the target with
  `Unsupported` unless its committed configuration entry has that index (0 for
  the bootstrap configuration), and logs the target without it;
- the simulation's `SIM_ADMIN=1` mode sends each membership target to a random
  leader as an admin request, and leaders reconcile towards their committed
  target; CI's combined simulation step enables it.

Slice 5 (2026-12-02): authorization. `TRaftServer::SetMembershipAdminAuthorizer`
judges the inbound connection's socket (for example its remote address or a
TLS certificate) before a membership request reaches the request processor;
without an authorizer, membership requests are refused with `Unsupported` and
"membership requests are not authorized". A request forwarded by a follower
(`EForwarded`) skips the authorizer only when its connection authenticated as a
configured peer (the peer identity resolver with TLS); `EForwarded` is a field
of the message, so without a resolver the authorizer judges forwarded requests
like any other, and must allow the peers' addresses. A deployment that cannot
trust every inbound connection must also authenticate peers, as it must for
forwarded writes and Raft messages. Status requests stay open. The KV example's
`--membership-admin-from <ip>` allows clients from those addresses; the KV
harness allows 127.0.0.1, and `test_membership_admin_cli` checks refusal
without an authorizer, refusal from another address and acceptance.

Slice 6 (2026-12-02): the KV example's admin client,
`kv --admin ip:port status | add <id> <ip:port> | remove <id>`. `add` and `remove`
read the status, build the voter set from the committed configuration (waiting
while a change is in progress), and send the target with that configuration's
index as the compare-and-set, reading the status again after a conflict;
`test_membership_admin_cli` covers status, add, remove and usage errors.

Slice 7 (2026-12-02): concurrent admins. The compare-and-set alone did not
serialize them: an accepted target changes the configuration only once its
joint entry commits, so two requests built from the same configuration both
passed the index check and the second silently replaced the first. A
compare-and-set request is now also refused while a change is in flight (an
uncommitted configuration entry, or a target in the leader's log that the
committed configuration has not reached), and the admin client retries until
the change completes, then rebuilds. `--force` sends a target without the
compare-and-set, replacing a change in flight such as one adding an
unreachable node. The KV harness's `--membership` run races `kv --admin add 5`
and `kv --admin remove 4` through two servers and requires both to succeed and
voters 1,2,3,5 to become active; without the in-flight check both are accepted
and the second drops the first's change.

Not yet: forwarding in the simulation (requests go to leaders there; the KV
harness covers forwarding).

## Decisions (2026-12-02)

- Removed voters stay learners, as today; only the request's explicit
  `Retire` list drops endpoints.
- The endpoint factory is a `TRaftServer` option that turns an address into
  an endpoint, as `--peer-config` already does for host and port.

## Moving a voter to a new address

Added 2026-12-06. A target already carries endpoints (id and `ip:port`), so a move
needs no new format: `kv --admin ip:port move <id> <ip:port>` commits a target with
the current voters and one endpoint for a current voter, using the same
compare-and-set as `add` and `remove`.

Only the newest target is kept (a restarted node and a log compaction see nothing older),
so `ProposeMembershipTarget` carries forward the previous target's endpoints for members
the new target still lists as voters and for peers the node still knows (a learner), unless
the new target names that member itself or retires it. A pending `Retire` is carried the same
way for ids the node still has as peers (never for a voter of the new target, and not for an id the new target names an endpoint for,
which is a re-add), so a later
target does not cancel a retirement the follower has not applied yet. `kv --admin` does not
set `Retire`; it matters to targets built through the library API.
Two moves in a row therefore leave both addresses in the newest target. A move is also
a change in progress until its entry commits, so a second request built from the same
configuration index is refused instead of replacing it unseen.

On every replica `FollowMembershipTarget` handles an endpoint for a peer it already
has: when the committed text differs from the one it last applied, it builds an
endpoint through the factory and, if its address differs from the live peer's,
calls `ReplacePeerTarget`. That call checks the new endpoint's identity under TLS,
keeps the old endpoint until its reader unwinds, and resets the peer's replication
progress so the leader resends from its match point. A failure is logged once per
address and retried on later ticks. An unchanged endpoint costs a string comparison.

Limits:

- The node that moves restarts at its new address with its own configuration; the
  target skips a replica's own ID. Move order: start it at the new address, then
  commit the move (it is unreachable by the others until then, which a majority
  tolerates). A replica restarted with the old address in its configuration applies
  the saved committed target and moves too.
- `sql --server` has the same options and shares the authorizer (`examples/membership_admin.h`);
  `sql` also takes `--peer-config` (reread on `SIGHUP` with the shared `ReloadPeerConfig`), and `test_sql_membership_admin` and `test_sql_membership_admin_mutual_tls` (certificate-named administrator) run `add` of a real node that installs a snapshot, `move` and `remove` against it and `test_sql_mutual_tls`
  the certificate-based authorization.
- The admin client moves voters only (the status report lists voters), though the
  replicas handle any known peer, learners included.
- Moving the leader works: it restarts, another node wins a later term, and the old leader rejoins at its new address (`test_kv_move_leader`, `test_kv_move_leader_mutual_tls`).

Tests: `test_kv_move` and `test_kv_move_mutual_tls` start three nodes, restart node 3
on another port, check the others cannot reach it, run `move`, and check node 3
catches up and follows later writes, including through a restarted node 2.

`test_sql_membership_admin_hardened` runs the same flow with a client-only listener on its own CA,
`--peers-only-main-port` and `--tls-crl`, the administrator and clients using the client port. At the
end it revokes the removed node's certificate, sends `SIGHUP` to the remaining nodes, and checks that
a peer connection with that certificate is accepted before and refused after, while the cluster keeps
serving clients.

`kv --admin add|move|remove` exit codes: 0 accepted, 1 refused, failed or could not ask, 2 usage,
3 timed out after sending but a newer committed target with the requested voters is visible, 4 timed
out after sending and none is committed yet (it may still commit). A script that sees 3 should treat
the change as made; one that sees 4 should read `status` again before retrying, because retrying
a change that later commits would be refused by the compare-and-set or repeated by `--force`.

## Handing leadership to a voter

Added 2026-12-26. `kv --admin ip:port transfer <id>` asks the cluster to make voter
`<id>` its leader, for instance to drain a node before maintenance. The gateway's
`POST /v3/maintenance/transfer-leadership` (etcd's MoveLeader, `targetID`) sends the
same request. The gateway's call is not limited to administrators, as its writes are not:
a client that can reach the gateway can already change every key, and at worst a
transfer pauses writes for an election timeout.

It is a `TCommandRequest` with `ELeadershipTransfer` and the target id as its 4-byte
data, authorized on a client connection as a membership request
(`SetMembershipAdminAuthorizer`). A node that
does not lead forwards it. The leader calls `TRaft::TransferLeadership`: if the target
holds the whole log it gets `TimeoutNow` at once; otherwise the leader stops taking
writes until the target catches up, for at most an election timeout. A refusal (not a
voter, a configuration change in flight, no entry of the leader's term committed yet)
is answered at once, and `kv --admin` prints it after `refused:` with exit code 1.

The reply comes once the asked node sees the target lead, as `leader <id>`, or after
two election timeouts as a failure, which `kv --admin` retries until `--admin-timeout`.
A transfer to the current leader answers at once. A forwarding node answers from its
own view rather than the leader's reply, because a transfer that works changes the
leader, and a leader change cancels every forwarded request (`CancelForwarded`).

Over plain TCP, `--membership-admin-from` must also list the other nodes' addresses
for forwarded admin requests to be accepted, as for membership changes; over TLS a
peer's certificate authorizes them.

Removing the leader needs no transfer first: once the joint configuration commits,
the leader hands leadership to the most caught-up voter of the new set
(`ReconcileMembershipStep`) before finalizing. Writes through a staying node paused
for at most 3 ms in `test_kv_transfer`, which fails if they pause for 0.5 s or the
removed node still leads.

Older nodes do not know the request: upgrade every replica before using it.

Tests: `test_kv_transfer` moves leadership with `kv --admin` through a node that is
neither leader nor target, transfers to the current leader, is refused a non-voter
through the leader and a follower, and moves it back through the gateway of a third
node, writing after each move. `test_kv_mutual_tls` checks that clients without an
administrator certificate are refused.

`sql --server` takes the same request, and `kv --admin transfer` works against it as
the other admin calls do: `test_sql_membership_admin`, `_mutual_tls` and `_hardened`
transfer leadership after the move and check the status names the new leader.
