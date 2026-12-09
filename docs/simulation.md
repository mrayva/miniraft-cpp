# Randomized cluster simulation

`test/test_simulation.cpp` runs a five-node cluster of real `TRaft` objects on
durable storage inside one process and drives it with a seeded random
schedule. Each seed is deterministic, so any failure can be replayed exactly.

## What it does

Nodes 1-3 start as voters and 4-5 as learners. Each step picks one action:

- deliver a random in-flight message (so messages arrive in any order);
- advance the clock by 50 ms and run every node's timers (election timeout
  300 ms, heartbeat 150 ms);
- append an entry with a unique operation id on every leader;
- drop or duplicate a random in-flight message;
- crash a node (at most two down at once) or restart one from its storage;
- cut the network: two sides, a bridge (two groups that each see only the
  middle node), or a single one-way link; or heal it;
- pick a new target voter set and let leaders reconcile towards it the way
  the KV example's `ReconcileMembership` does (joint proposal, finalization,
  leadership transfer when the leader leaves);
- compact a random node's log when it reports that compaction is allowed.

With `SIM_GROUP_COMMIT=1`, nodes run with leader group commit, as
`TRaftServer` does by default: a leader stages client entries in memory and
publishes them in a later flush, which the simulation runs on every timer tick
(as the server does) and at random steps in between. A crash before the flush
loses the staged entries, so the leader must count its own copy toward a
commit only once it is durable. CI runs 500 seeds of this mode on every push.
Seeds 1-10000 pass in this mode; 5,003 crashes in them lost 6,439 staged
entries between them.

After 2000 steps the network heals and every node restarts. Within 120
simulated seconds a leader with the target voters must append an entry, and
every node must apply it.

With `SIM_WIPE_PERCENT=N`, N% of restarts first delete the node's storage, as
a replaced disk would. Nodes restart with `TDurableState::EOpen::OpenExisting`,
as servers do, so a wiped node must refuse to start; it then stays down, and a
seed with such a node checks safety only, since rejoining takes a new ID
([lost storage](durable-state.md#lost-storage)). CI runs 500 seeds at 10%.

With `SIM_CLOCK_SKEW=1`, each node's clock runs at a fixed rate between 0.5
and 2 of simulated time. Raft must not depend on clocks for safety. Message
delivery here is slow next to the leadership expiration, so a deposed leader
usually steps down before a newer one is elected; over 2,500 seeds, two nodes
believed they led at once in about 1,200 steps with equal clocks and about
3,600 with skewed ones.

With `SIM_TRANSFERS=1`, on about 1% of steps every leader hands leadership
to a random other voter (`TRaft::TransferLeadership`), draining writes first
when the target is behind.

With `SIM_PRIORITY=1`, every node gets an election priority from 1 to 3
(`TLogLimits::ElectionPriority`), and after converging a cluster must move
leadership to a voter of the highest priority within 10 simulated seconds.

With `SIM_ADMIN=1`, each new membership target goes to a random leader as an
admin request (`TCommandRequest::EMembership`), leaders reconcile towards their
committed membership target instead of the simulation's, and convergence
resends the final target until a leader has committed it.

With `SIM_CLIENTS=1`, leaders receive client writes and consistent reads
through `TRequestProcessor`, as a server passes them on, instead of entries
appended directly. Writes go to the leader of the newest term; a node that
still believes it leads in an older term receives reads, and every newly
elected leader gets a read at once.

## What it checks

After every step:

- **Election safety:** at most one leader per term.
- **Committed entries never change:** each committed log entry (term, kind and
  payload) agrees with what any node committed at that index before,
  including after restarts and compaction.
- **State machine safety:** every node applies the same operation at each
  index, from its log or from an installed snapshot, and an installed
  snapshot contains every operation applied before its index. The application
  keeps its full operation list, so snapshots are checked entry by entry.
- **Ready means ready:** compaction and joint proposals must not fail after
  `CheckCompactionMembershipReadiness()` or `CheckJointConfigurationReadiness()`
  reported them ready, and Raft's own entry points must not throw.

Safety violations always fail the test. A cluster that does not recover in
time, or a node that cannot restart, is reported as `SIMULATION LIVENESS`. It
fails the test with `SIM_STRICT_LIVENESS=1`, which CI sets, and for the seeds
of fixed bugs, which always run; a plain local run only reports it.

- **What clients see** (with `SIM_CLIENTS=1`): an acknowledged write was
  applied at the index it was acknowledged with, and a consistent read
  reflects every write acknowledged and every read answered before it was
  sent. Every node applies the same operation at each index (checked above),
  so the state a read observes is described by the index its node had
  applied, and reads answer with that index; these real-time checks then
  amount to linearizability without a search over orderings.

To check the checker, a mutation that grants every vote request was caught in
nearly every seed as two leaders in one term. For the client checks, letting a
node acknowledge a waiting write after losing leadership is caught in 11 of
327 seeds as an acknowledged write the index does not hold. Two read mutations
were not caught by the random schedules: answering consistent reads without
the leadership quorum round needs a deposed leader asked to read after its
successor acknowledged a write, which they rarely reach (reads reached a
deposed leader about 50 times in 2,500 seeds, even with skewed clocks). A
targeted test, `test_deposed_leader_consistent_read`, builds that scenario
from the state each seed's random schedule leaves: it isolates a leader with
nothing uncommitted, waits for its successor to acknowledge a write, then
asks the old leader, which still believes it leads, for a consistent read. It
reaches the scenario in 149 of 200 seeds (117 with skewed clocks, 156 with
group commit) and the real code passes; with that mutation the old leader
answers from its older state, caught from the first seed on. The other read
mutation, taking the read index from the commit index instead of the last log
index, cannot go wrong here, because the read is answered only after the quorum round, which
also commits the new leader's first entry and applies everything before it.

`test_isolated_leadership_transfer` sets a membership target without the
current leader, so `Reconcile` commits a joint configuration and transfers
leadership while clients write to the leader, then isolates the old leader as
the transfer starts, before or after its TimeoutNow reaches the target. Every
write sent to the old leader must be answered, and every acknowledged write
must still hold its index after the cluster converges. It reaches the
scenario in 200 of 200 seeds (199 with skewed clocks) and the real code
passes. Two mutations of the transfer are not caught, because neither can
lose an acknowledged write: an old leader that keeps leading and accepting
writes during the transfer cannot commit them without a quorum, and a target
that takes leadership on TimeoutNow without real votes (not caught in 2,065
transfers over 4,000 random seeds either) holds the old leader's exact log,
which TimeoutNow validation requires. Requiring real votes is defense in
depth here.

The scenario also found two liveness limits under a client write on every
tick, since a leader sends a new commit index only with the next entry, so
acknowledgements always trail it by one entry. The leader was never ready to
add a voter, because `IsLearnerCommitAcknowledged` required the learner to
have acknowledged the current commit index; it now asks for a boundary that
writes do not move (`test_learner_promotion_ready_under_steady_writes`). And
`TransferLeadership` never started, because the target must first have
acknowledged the leader's complete log and current commit index; a leader now
stops accepting writes until the target catches up
(`test_transfer_drains_writes_until_target_catches_up`), and the scenario
writes on every tick.

Seeds 1-5000 pass with clients, skewed clocks and group commit together
(about 111,000 consistent reads answered and 98,000 writes acknowledged), as
do seeds 1-2500 with each of clients and skewed clocks alone.

## Running it

```sh
build/test/test_simulation                      # 20 seeds, part of ctest
SIM_SEEDS=3000 build/test/test_simulation       # about 45 s
SIM_FIRST_SEED=81 SIM_SEEDS=1 SIM_VERBOSE=1 build/test/test_simulation
SIM_GROUP_COMMIT=1 SIM_SEEDS=2000 build/test/test_simulation
SIM_CLIENTS=1 SIM_CLOCK_SKEW=1 SIM_GROUP_COMMIT=1 SIM_SEEDS=2000 build/test/test_simulation
```

`SIM_STEPS` sets the steps per seed. A failure prints the seed, every node's
role, term, commit, log, snapshot and configuration (with the snapshot's
configuration history), the last 60 actions, and the command to replay it;
the failing seed's storage is kept. `SIM_VERBOSE=1` also prints every
delivered message.

CI runs 20 seeds and the seeds of fixed bugs in every build, 1000 more in the
Release core job, and 200 under ASan and UBSan, with the seed range moving with
the run number. The two extra steps set `SIM_STRICT_LIVENESS=1`, so a cluster
that does not recover fails CI and its report names the seed to replay.

## Findings (2026-12-01)

3000 seeds of 2000 steps: no safety violations. The first runs found:

- **Fixed: compaction with a pending joint entry.** After capturing a
  snapshot without configuration metadata, `CompactShared` rebuilt the
  configuration baseline from the active voters, which include a pending
  joint entry's new set, and failed with "Fixed snapshot baseline mismatch"
  after the snapshot was already installed. It now uses the snapshot's voters,
  as snapshot installation does (seed 35).

- **Fixed: a pending joint entry blocked a snapshot of its stable
  successor.** A follower held a joint entry that the leader committed and
  then finalized; the leader had compacted past both, and its snapshot's
  lineage named the follower's joint entry by index and term, but
  `ProbeSnapshotMetadata` accepted a snapshot covering a pending entry only if
  it described exactly that entry (seeds 5, 18). That lineage proves the entry
  is in the sender's committed log, so the probe and the install path now
  validate such an image with the pending joint entry treated as committed,
  as the stable successor of a committed joint entry
  (`test_snapshot_of_stable_successor_completes_pending_joint_entry`).
  Clusters that did not recover fell from 195 to 132 of 3000 seeds.

- **Fixed: a committed joint entry with an older snapshot blocked its
  successor.** A follower with the joint entry committed and its own
  snapshot from before that entry rejected the leader's snapshot of the
  stable successor, because `SnapshotMetadataCompletesKnownJoint` required the
  local snapshot to be the joint snapshot itself (seed 6). A local snapshot
  older than the joint entry cannot describe it, so the committed log is now
  the proof, as without a local snapshot
  (`test_snapshot_before_committed_joint_entry_accepts_its_stable_successor`).
  Clusters that did not recover fell from 132 to 106 of 3000 seeds.

- **Fixed: an election could need a voter that had left.** After the stable
  entry of a removal committed on the removed node but not on the remaining
  voters, those voters elected with the committed joint quorum, which needs a
  majority of the old voters, and the removed node refused every pre-vote and
  vote (seed 81). A node that the committed stable configuration removed now
  answers elections from that configuration's voters (`MayGrantVote`). Safety
  does not depend on its vote: under the joint configuration and its stable
  successor alike a candidate needs a majority of the new voters, so two
  candidates cannot both win a term and the winner holds every committed
  entry; the vote only completes the old-side majority, once per term and for
  an up-to-date log, and the node never campaigns. The node also had to stop
  keeping its leader-state "no leader contact expected" deadline when it
  stepped down because of its removal, or it refused every pre-vote as if a
  leader were still in touch
  (`test_removed_voter_votes_for_new_voters_until_they_learn_the_removal`).
  Clusters that did not recover fell from 106 to 101 of 3000 seeds.

- **Fixed in the simulation: a leader never became ready to add voters.**
  `CheckJointConfigurationReadiness` requires every added voter to have
  answered the leader's latest request. The final phase delivered messages
  only on the next tick, after the leader had reconciled, so with heartbeats
  to different peers in different ticks some peer always had one in flight,
  and seeds such as 153 never proposed their target. The final phase now
  delivers everything sent in a tick before reconciling, like a healthy
  network. A deployment whose round trip is a large part of the heartbeat
  interval could see the same starvation; the KV harness has not. A failure
  report now shows the readiness checks the leader last failed and its
  per-peer acknowledgement state. Clusters that did not recover fell from 101
  to 76 of 3000 seeds.

- **Fixed: a voter in joint consensus ignored candidates that had left it.**
  Candidates marked their vote and pre-vote requests as joint-consensus
  capable only while they saw a joint configuration active themselves. A
  voter with the joint configuration still committed drops unmarked requests,
  as coming from a binary that ignores configuration entries, so a candidate
  that had already committed the stable successor got no answer from it, and
  the cluster stayed leaderless (seed 546). Candidates now always mark their
  requests; older binaries ignore the field and still never set it, so the
  fence against them holds. A candidate that never received the joint entry
  stays safe the ordinary Raft way: if the entry committed, a majority of the
  old voters hold it and refuse that candidate's shorter log
  (`test_candidates_always_mark_vote_requests_joint_capable`). Clusters that
  did not recover fell from 76 to 58 of 3000 seeds.

- **Fixed: an empty bootstrap learner could not install a snapshot after the
  voters changed.** A learner that started with the bootstrap voters and
  received nothing before the cluster changed its voters and compacted
  rejected every snapshot: fresh-learner bootstrap needs the snapshot's
  voters to equal the learner's configured voters, and the path that accepts
  a snapshot whose history continues from the node's persisted voter binding
  was open only to empty voters (seed 475). An empty learner's binding is the
  same trusted bootstrap set, so that path now accepts it too, and the
  fresh-learner check falls through to it instead of rejecting first; a
  history that does not start from the bound voters is still rejected
  (`test_empty_bootstrap_learner_installs_snapshot_after_voter_changes`).
  Clusters that did not recover fell from 58 to 51 of 3000 seeds.

- **Fixed: nodes filtering on a stale configuration (the Raft dissertation
  rule, section 4.1).** Three stalls came from a node consulting its own,
  possibly stale, configuration before processing a request:
  - a node that voted for a voter only a pending joint entry added could not
    restart: startup accepted a stored vote only for a voter in the committed
    history (seed 1757);
  - a node whose configuration predated the leader's promotion dropped the
    leader's AppendEntries, and would have rejected its snapshot from before
    that promotion, so it never caught up (seed 271);
  - a voter added by a joint entry it had not received refused to vote as a
    learner, while every candidate holding the entry needed its vote (seed 443).

  Nodes now process requests without consulting their own role: any node
  grants its vote to an up-to-date candidate, follows AppendEntries from a
  sender whose term is at least its own, and accepts a snapshot from the
  leader of the request's term even if that leader is not among the
  snapshot's voters (unless another node is already known to lead the term);
  startup accepts a stored vote that names this node, a configured peer, or a
  voter the retained log names. Learners still never campaign, and
  candidates and leaders count only their own configuration's voters. Five
  existing tests asserted the old role checks and now assert the new rule;
  `test_leader_outside_snapshot_voters_can_send_snapshot` is new.
  Legacy-store migration keeps its stricter vote check. Clusters that did not
  recover fell from 51 to 39 of 3000 seeds; a further 10,000 seeds found no
  safety violation.

- **Fixed: follow-ups to that rule.** A node may vote for a candidate its own
  log does not name, so startup could still reject such a vote (seed 439); the
  vote must now name this node, a configured peer, or a voter in the retained
  log, and `TDiskState` leaves that check to `TRaft`, which knows the peers
  (`test_disk_vote_outside_original_binding_requires_a_known_peer`). A
  lagging node that the leader reached only with snapshots never followed it,
  so it dropped a snapshot whose voters omit the leader (seed 525); a
  snapshot request now counts as coming from the leader of its term, like
  AppendEntries. The same node's own snapshot predated its committed
  configuration, and the check that an incoming image continues the local
  snapshot then failed although the image matched the committed
  configuration exactly; that check now uses the local snapshot only when it
  is not older than the committed configuration
  (`test_snapshot_older_than_committed_configuration_is_not_the_continuity_reference`).
  Clusters that did not recover fell from 39 to 28 of 3000 seeds; 10,000
  more seeds found no safety violation.
- **Fixed: snapshots to a node with a joint entry pending lacked the fence
  mark.** A node holding a joint entry as pending accepts snapshots only from
  leaders that mark them as joint-election fenced. A leader that had
  finalized the change and compacted to an image from before it saw no joint
  configuration active and sent the image unmarked, so a removed voter still
  holding the joint entry dropped every one (seed 880). Leaders now mark every
  snapshot request once their committed configuration came from a
  configuration entry: joint proposals require joint-consensus-capable
  voters, so such a cluster is past mixed-version operation, while a cluster
  that never changed membership keeps sending unmarked images to older
  binaries (`test_leader_fence_marks_snapshots_after_membership_changed`).
  Clusters that did not recover fell from 28 to 14 of 3000 seeds, and from 95
  to 51 of 10,000 further seeds, with no safety violation.
- **Fixed: a snapshot without configuration metadata could not discard a
  pending entry.** The rule that lets a newer-term snapshot discard a
  follower's divergent pending configuration entry needed the snapshot to
  name an earlier configuration. A snapshot with no configuration metadata
  proves as much, because Raft writes that format only when no configuration
  entry has committed up to its index, but the probe rejected it before
  reading its term (seed 233). It now applies the same rule
  (`test_snapshot_without_configuration_discards_newer_term_pending_entry`).
  Clusters that did not recover fell from 14 to 8 of 3000 seeds, and from 51
  to 32 of 10,000 further seeds, with no safety violation.
- **Fixed: a pending stable entry blocked a snapshot of the next change.** A
  follower with a joint entry committed and its stable successor pending
  rejected the leader's image of the following change, whose history starts
  from that stable entry (seed 2631). The earlier rule that treats a pending
  joint entry as committed when the image's lineage names it now covers a
  pending stable entry too: the probe and the install path validate the
  image's history as continuing from the pending entry, and the history
  checks require its transitions to start at that entry's identity
  (`test_snapshot_history_from_pending_stable_entry_installs`). Clusters that
  did not recover fell from 8 to 6 of 3000 seeds, and from 32 to 20 of 10,000
  further seeds, with no safety violation.
- **Fixed: a candidate stuck in an older term.** `Process` never applied the
  term of a pre-vote message. A candidate whose prospective term was not
  newer than its peers' terms was refused by them forever, and was the only
  node that could win (seed 1870). A candidate now adopts the newer term that
  a refused pre-vote carries, as etcd does; a granted pre-vote still changes
  nothing (`test_candidate_adopts_term_of_refused_pre_vote`). Clusters that
  did not recover fell from 6 to 3 of 3000 seeds; 10,000 further seeds found
  no safety violation.

The seeds behind fixed bugs (5, 6, 18, 35, 81, 153, 187, 233, 271, 439, 443,
475, 525, 546, 880, 1164, 1757, 1870, 2631, 2967, 3354, 3817, 5188, 6517,
7933, 10323, 18736, 21036, 21220, 23007, 30694, 32421, 32685, 35455, 37778, 41793) run
in every test run and must recover.

- **Fixed: elections used the committed joint configuration while its
  stable successor was pending.** In seed 1164 the only remaining voter,
  node 2, had the joint entry {1,2} -> {2} committed and the stable entry
  pending, so it needed node 1's vote; node 1, removed and unable to
  campaign, had a longer log and refused. Elections and commits now use the
  latest configuration in the log, committed or not, as in the original Raft
  paper (section 6), so node 2 wins alone. A node that its latest entry leaves
  out no longer campaigns, so an old-side leader no longer leads with a
  pending successor and then transfers; a new-set node leads instead. Five
  tests asserted the old rule and now assert the new one
  (`test_raft_uses_stable_successor_once_appended`,
  `test_old_side_node_with_pending_stable_successor_does_not_campaign`).
- **Fixed: a leader that joined in a reported change could not send its
  history.** A snapshot whose history continues a follower's configuration
  was accepted only if its sender was a voter on both sides of every reported
  transition. The leader of the request's term may have been added by one of
  them (seed 2967), so it now needs to be among each transition's new voters
  only; a sender missing from an intermediate new voter set is still rejected
  (`test_leader_that_joined_in_reported_transition_can_send_history`).

After these two changes, 2 of 3000 seeds did not recover (was 3) and 24 of
10,000 further seeds (was 20 before the election-rule change, 28 just after
it), with no safety violation. Comparing the 10,000 seeds before and after
the election-rule change, it fixed 7 and introduced 11.

- **Fixed: a leader that joined after an image, or forwards older entries.**
  Of the introduced stalls, seed 5188 had two causes. The leader had joined
  after the image it sent, so it appeared in none of its voter sets, and the
  history checks required it to; a leader of the request's term absent from
  the whole image is now accepted (a sender that appears must still have
  stayed a voter through every reported transition). The follower then
  rejected that leader's AppendEntries because they forwarded an earlier
  term's configuration entry whose voter sets omit the leader; only the
  leader's own-term entries must now be ones it could originate
  (`test_leader_absent_from_image_can_send_history`). Two tests that asserted
  the old checks at a newer term now send at the receiver's term. 22 of the
  10,000 seeds do not recover.
- **Fixed: a committed joint configuration behind a snapshot two changes
  later.** Eight of the ten remaining introduced stalls (for example seed
  6517) had a node with a joint configuration committed behind a leader
  whose image's history shows that joint finalized and a further change. The
  probe compared the image with the committed configuration before it parsed
  the history, so it rejected the image first. For a committed joint
  configuration it now defers that comparison: once the history is parsed,
  if it reports the joint finalized, the probe and the install path check the
  rest of the history as continuing from the committed joint advanced through
  that stable entry (`CompleteJointFromHistory`); otherwise the usual checks
  apply (`test_committed_joint_follows_history_past_its_stable_successor`).
  12 of the 10,000 further seeds do not recover (was 22, and 20 before the
  election-rule change), and 1 of 3000; no safety violation.
- **Fixed: the same with the joint entry still pending.** The last two
  introduced stalls (seeds 7933, 10323) had the joint entry pending rather
  than committed. When an image's history names a pending joint entry, the
  probe already treats it as committed; it now also lets the history checks
  run from it, so the history may report it finalized and later changes
  (`test_pending_joint_follows_history_past_its_stable_successor`). No stall
  introduced by the election-rule change remains; 9 of the 10,000 further
  seeds do not recover, all of which also failed before it.
- **Fixed: snapshots to a fence-capable peer lacked the fence mark.** Most of
  those 9 had a node holding a deposed leader's joint entry as pending in a
  cluster that never committed a membership change, so the leader sent its
  images unmarked and the node dropped them (seed 3354). Leaders now also
  mark requests to a peer that advertised joint-election-fence support in an
  AppendEntries response; older binaries never advertise it, so they still
  get unmarked images (`test_leader_fence_marks_snapshots_to_fence_capable_peers`).
- **Fixed: a divergent suffix past the pending entry's successor.** A follower
  with a pending joint entry followed by its own entries past the index where
  the leader finalized that joint rejected the leader's image: the checks
  required the successor to come after the whole local scan (seed 3817).
  When an image names a pending entry, it is now compared with the
  configuration as of that entry (`AtConfigurationEntry`); the image replaces
  the suffix (`test_pending_joint_successor_replaces_longer_divergent_suffix`).

After these, every one of the 3000 default seeds and of the 10,000 further
seeds (3001-13000) recovers. A fresh range (13001-23000) had 3 that did not
(0.03%). No safety violation in any of them.
- **Fixed: a newer history that omits a pending entry proves it discarded.**
  A follower held a deposed leader's joint entry as pending, and the leader's
  newer image named a later configuration whose history continues from the
  follower's committed configuration (seed 18736). Such a history lists every
  configuration entry committed since, so an entry it does not name was never
  committed. When nothing else accepts the image, the probe now retries
  without the pending entry, accepting only a history that continues from the
  committed configuration, reaches past the entry and does not name it, from
  a term newer than the entry's; installation then discards the entry with
  the log it replaces (`test_history_without_pending_entry_discards_it`).
  Two negative test cases that sent such an image now send one in the
  pending entry's own term, or one naming the entry with other voters.
  Seed 21220 recovered with it.
- **Fixed: a leader that joined after its image (seeds 23007, 32421).** The
  check for an image that is a joint entry's direct stable successor still
  required the sender among its voters; the leader of the request's term may
  appear in neither voter set (`test_absent_term_leader_can_send_joint_stable_successor`).
- **Fixed (decision): the term's leader is trusted for its history.** In
  seeds 21036, 30694 and 32685 the leader appears as an old voter but not a
  new one in a transition of its own image's history: it was removed and
  later re-added. By decision, the leader of the request's term is now
  trusted for its committed history (Raft dissertation, section 4.1): the
  history must continue from the receiver's committed configuration, but the
  leader need not have stayed a voter through it. Any other sender still
  must, which rejects an invented history in which the sender drops out and
  returns (`test_gapped_history_is_trusted_only_from_the_term_leader`). Four
  existing tests sent such a history from the node the receiver treats as the
  term's leader; those cases were removed in favour of the new test.

After these, every seed in 1-33000 recovers, with no safety violation.
- **Fixed: the same trust on the direct-successor path, and a history
  ending before a pending entry.** In seeds 35455 and 41793 a follower with a
  committed joint entry received its direct stable successor from a leader
  that left in that joint and rejoined later; the successor check still
  required the sender among the new voters, and now trusts the leader of the
  request's term as the history checks do. Three more tests asserted that an
  old-only member at a newer term cannot certify the successor; those cases
  are removed in favour of the gap test. In seed 37778 the history that
  proves a pending entry discarded ended before the entry; the discard retry
  no longer requires the image's configuration to be past it, only that the
  history does not name it
  (`test_history_ending_before_pending_entry_discards_it`).

Latest sweep (2026-12-01): every one of seeds 1-53000 recovers, including
the fresh range 43001-53000 that no fix was tuned against, with no safety
violation. Further fresh ranges may still find rare stalls, each needing the
same kind of diagnosis as the bugs above.

## Findings (2026-12-02)

Relaxing learner promotion readiness (see above) changed which membership
changes happen when, and 20,000 seeds then found five clusters that did not
recover, from three older bugs in snapshot acceptance:

- **Fixed: an image ending before a pending entry was checked against the
  pending history.** A follower that committed a joint entry and held its
  stable successor pending compared an image's configuration history with
  the pending entry's, which ends with the joint finalized, even when the
  image ends before that entry and so still shows the joint open. It rejected
  the image silently, and the leader resent it forever. Such an image now
  continues the committed history (seeds 544 and 4094,
  `test_snapshot_before_pending_stable_successor_continues_committed_history`).
- **Fixed: a covered snapshot from an outside leader went unanswered.** A
  same-term image that the receiver's committed log already covers, from a
  leader outside the voters it knows, failed the metadata probe that
  authenticates such senders and was dropped without a reply, so the leader
  never learned where the node was. It now reaches the install path, which
  answers it without installing anything (seeds 5021 and 5904,
  `test_covered_snapshot_from_outside_leader_is_answered`).
- **Fixed: an image that reaches a pending entry still required the leader
  among the known voters.** As on the other acceptance paths, the leader of
  the request's term is now trusted outside them, in both the probe and the
  install path (seed 5465 with clients, skewed clocks and group commit, and
  CI seed 824420 through the path for an image past the pending entry,
  `test_outside_leader_snapshot_past_pending_stable_successor_is_installed`;
  `test_snapshot_transfer_before_uncommitted_configuration_preserves_suffix`
  now expects a newer term's leader to be accepted).
- **Fixed: an image ending exactly at a pending entry was dropped.** A
  follower held a stable entry pending (54/4), and the term's leader,
  outside the voters the follower knew, sent an image ending at that very
  entry. The probe treated a pending entry as committed only for an image
  *past* it, so the image failed authentication. `ValidateRpc` dropped it
  without a reply, and the leader resent it forever (CI seed 957892, plain
  mode, on master at `6e2d466`; it also fails before that day's changes).
  An image ending at the pending entry, with the entry's term, holds it, so
  the entry is committed in the sender's log; the probe now accepts that
  case as it does an image past the entry. The seed is now a regression
  seed (it fails without the fix). A unit test modelled on
  `test_outside_leader_snapshot_past_pending_stable_successor_is_installed`
  but ending at the entry passed even without the fix, because it lacks the
  seed's earlier snapshot and second transition. So the seed is the only
  test of this path. Sweeps with strict liveness from seed 957000 are all
  clean: 3,000 plain, 2,000 group-commit, 1,000 with clients, transfers and
  admin, and 1,000 with asynchronous storage.

## Limits

One process: messages are delivered whole and in-memory, storage does not
lose unsynced writes or tear, the clock is shared by all nodes, and the
application is a list of operation ids. The real-process
[KV fault harness](kv-linearizability.md) covers those.
