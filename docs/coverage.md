# Coverage

`tools/coverage.sh` measures which code in `miniraft/` the tests reach. It
builds with clang source-based coverage (`-DMINIRAFT_COVERAGE=ON`), runs:

- every ctest test,
- `test_simulation` in each of its modes (`SIM_GROUP_COMMIT`, `SIM_CLIENTS`,
  `SIM_TRANSFERS`, `SIM_PRIORITY`, `SIM_ADMIN`, `SIM_PIPELINE=1` and `4`,
  `SIM_WIPE_PERCENT`, `SIM_ASYNC_STORAGE`, `SIM_CLOCK_SKEW`, all of them
  together, and 8000-step runs), 200 seeds each by default,
- with `--kv SECONDS`, the kv fault harness (`tools/faults/kv_linearizability.py`)
  in seven modes: default, `--idempotent`, `--membership`, `--membership-long`,
  `--storage-faults`, `--sync-storage` and 60 KB values,

and merges what they ran into `build-cov/coverage/`: `summary.txt` (lines,
functions and branches per file), `sources.txt` (the same split by source),
`uncovered.txt` (library functions no run executed) and `html/index.html`
(annotated sources). The `Coverage` workflow runs it nightly with `--kv 60`
and puts the summary on the job page and the rest in an artifact. Locally:

```sh
tools/coverage.sh --kv 60        # about 4 minutes on 24 CPUs
```

Fuzzing and Maelstrom are not included.

## Notes on the measurement

- kv servers are stopped by SIGTERM and SIGKILL, so they never reach the exit
  hook that writes a profile. The build uses counter relocation, and every
  `LLVM_PROFILE_FILE` pattern contains `%c` (continuous mode): the counters
  live in the mapped `.profraw` file, and a killed process keeps them. Without
  `%c` the files of killed servers are empty, which first made
  `net/server.cpp` look 64% covered and `membership_reconciler.cpp` 39%
  (90% and 98% measured correctly).
- llvm-cov warns that about a thousand functions "have mismatched data". These
  are test helpers that share a name across test binaries with different
  bodies. Library code is compiled once into `libminiraft.a`, so its counts
  are not affected; a single binary reported alone shows no mismatch.
- A `^0` marker under a line in the annotated sources is a region that never
  ran, which is often the other arm of a conditional (such as the `nullptr`
  arm of `Configuration ? &*Configuration : nullptr`). Lines with a count of 0
  are the reliable signal.

## Results (2026-12-10)

All tests, 200 simulation seeds in each mode and seven 60 s kv harness runs
(all passing):

| File | Lines | Functions | Branches |
| --- | ---: | ---: | ---: |
| `raft.cpp` | 94.4% | 98.6% | 77.2% |
| `durable.cpp` | 91.6% | 95.5% | 72.3% |
| `snapshot.cpp` | 90.1% | 94.1% | 72.5% |
| `configuration.cpp` | 92.1% | 100% | 70.0% |
| `persist.cpp` | 89.3% | 94.7% | 68.0% |
| `net/server.cpp` | 90.9% | 96.2% | 75.1% |
| all of `miniraft/` | 92.5% | 95.4% | 74.8% |

On 2026-12-09, before PRs #77-#82, `raft.cpp` was at 93.6% of lines and
76.3% of branches, and all of `miniraft/` at 92.2% and 74.4%.

Each source alone, for lines:

| File | ctest | Simulation | kv harness |
| --- | ---: | ---: | ---: |
| `raft.cpp` | 93.8% | 61.6% | 67.2% |
| `durable.cpp` | 91.5% | 55.7% | 57.7% |
| `snapshot.cpp` | 90.1% | 50.8% | 60.5% |
| `configuration.cpp` | 92.1% | 59.7% | 51.5% |

The kv harness numbers vary from run to run with the faults each 60 s run
happens to inject.

The randomized simulation reaches 62% of `raft.cpp`, and more seeds do not
change that: on 2026-12-09, 150 and 200 seeds in each mode both reached 61.4%
of its lines. It explores schedules over a fixed set of code paths; the rest
is reached only by unit tests that build a particular state by hand. A
simulator whose choices are steered by coverage (libFuzzer driving message
order, drops, crashes and timers) would aim at what it misses.

## What is not covered

`raft.cpp` has 377 uncovered lines in 209 places (426 on 2026-12-09),
`durable.cpp` 175 and `snapshot.cpp` 141. Most are short rejection paths: a malformed or
inconsistent snapshot header, message or stored file that a correct peer
never sends and a healthy disk never returns (`return {true, false, 0}` in
`ProbeSnapshotMetadata`, `throw` and `errno` checks in storage). The
exceptions worth knowing:

- **Snapshot history continuity.** `CheckSnapshotConfigurationContinuity`
  refuses a snapshot whose membership history differs from the known one,
  unless its last change completes the joint configuration the known history
  ends in. Neither side of that check ran. The test
  `Snapshots.diverging_configuration_history_is_refused_unless_it_completes_the_known_joint`
  now covers the accepted case and two refused ones.
- **Fixes whose regression seeds no longer reach them.** The randomized
  simulation found bugs whose fixes it no longer exercises: the simulator has
  changed since, so a regression seed no longer produces the schedule that
  found its bug. Deterministic tests now cover what they can:
  - `SnapshotMetadataExtendsKnownStable` (`raft.cpp:634`, seed 2967) applies
    only to images that carry a lineage and no history, which older servers
    send; the simulation sends histories only. The test
    `Configuration.leader_that_joined_in_reported_transition_can_send_lineage`
    installs such an image from a newer term's leader and refuses it from a
    sender in neither voter set once another node leads the term.
  - `SnapshotMetadataCompletesKnownJoint` (seeds 23007, 32421, 35455 and
    41793) trusts the leader of a newer term; the refusal of any other sender
    outside the new voters (`raft.cpp:543`) had not run. The test
    `Configuration.stable_successor_image_from_a_removed_voter_needs_its_term`
    covers both.
  - The acceptance of an image at a locally pending configuration entry in
    `ProbeSnapshotMetadata` (`raft.cpp:1230-1246`, seed 5465; the seed is not
    in the regression list) never ran. Images at or past the pending entry are
    first probed as if the entry had committed (see the comments citing seeds
    957892 and 7933), and this block ran only after that probe refused the
    image. It could accept one case the probe refuses: a sender that does not
    lead the term and that the pending change removes. PR #81 removes the
    block, so only the as-committed probe accepts such images
    (`Configuration.image_at_pending_entry_is_accepted_only_as_committed`).
  - Seed 37778's check of a discarded pending entry (`raft.cpp:1147`) runs;
    only the comparison of the entry's term, after an index match, does not.
- **The strict history check applies only to empty stores.** An image's
  history must share the committed history's tail (`raft.cpp:1177`), but
  only when stale-store recovery is off, and `MayRecoverMembershipFromSnapshot`
  allows it for every node with persisted state. Such a node validates the
  history only from where it meets the committed configuration on, so an
  image whose earlier transitions contradict the node's committed log (for
  example a different term for the first joint entry) is installed. No
  correct leader can send that, since its committed log matches, so this is
  outside Raft's crash-fault model; it is a gap in the defence against
  corrupted or buggy snapshot metadata, which this code otherwise checks.
  PR #78 makes both stale-store history checks refuse such an image.
- **Pre-vote during a staged snapshot.** `TRaft::StartPreVote` keeps the
  synced cursor of a snapshot being received into durable staging
  (`raft.cpp:3577`), so that a later leader can resume the transfer. No run
  starts an election while such a transfer is in progress;
  `Compaction.manifest_snapshot_transfer_resumes_after_pre_vote` now does,
  and fails if the pre-vote skips its sync or discards the staged transfer.
- **Snapshot-membership recovery paths.** What still never runs there was
  reviewed in PR #83. `OnInstallSnapshot` installs an image only after
  `ProbeSnapshotMetadata` accepted it (`if (!probe.Supported)`), so the
  install side's unrun checks can only refuse more, and the probe decides
  what is accepted:
  - In the probe, `SnapshotMetadataContinuesKnown` had branches accepting a
    joint image after a stable local snapshot and the reverse. Its one caller
    passes a local snapshot only if it covers the committed configuration's
    entry, and then the snapshot and the image hold that same configuration,
    so these branches could not run. They now refuse.
  - The install side fills in the lineage of a stable successor that an
    older server sends without one (MRFTS003) from the receiver's joint
    snapshot. `Configuration.stable_successor_without_lineage_inherits_the_joint_lineage`
    covers it.
  - `SnapshotMatchesPendingConfiguration` checks the sender's membership only
    when it does not lead the term (with `SnapshotLeaderConfiguration`, which
    runs nowhere else); the probe has already refused such a sender unless it
    is one of the pending entry's voters.
  - The rest are refusals of inconsistent metadata and per-transition sender
    checks for a sender that does not lead the term.
- **The rest of `raft.cpp`.** A first pass (PR #85) went through the unrun
  lines of the consensus core and of request processing:
  - `FollowerTimeout` became a candidate when the election deadline had
    passed, skipping the pre-vote. `ProcessTimeoutImpl` starts a pre-vote
    before it calls `FollowerTimeout`, so this never ran; it is removed.
  - The consensus core's other unrun lines check preconditions (`throw` in
    `ProposeJointConfiguration`, `FinalizeConfiguration`,
    `CheckTransferTarget`, `AdvanceCommitIndex`, `StartElection`), refuse
    what a correct peer does not send (AppendEntries that conflict with
    committed entries, malformed InstallSnapshot ranges, configuration
    entries in `ValidateAppendConfiguration`) or are `default:` arms of
    switches over message types and roles.
  - Request processing's unrun lines are limits and failures: overload,
    expiry after admission, a full uncommitted log, a reply too large for
    a frame, malformed forwarded messages and exceptions while forwarding.
    Each releases its admission and reply-byte reservation, directly or in
    the caller's `catch`. An idempotent write that is appended and then
    expires is answered `TimedOut` and may still apply, as
    [pending requests](pending-requests.md) documents.
  - `TVolatileState::SetHearbeatDue` (sic) is never called, but it is part
    of the public `raft.h`, so it stays.
  - Snapshot transfer and staging: a windowed leader whose follower resumes
    from its staged cursor continues from the follower's offset. No run had
    reached that; `Compaction.windowed_leader_continues_from_a_resumed_follower_cursor`
    covers it (the leader's reset of `SentEnd` there is redundant with
    sending from `max(SentEnd, Offset)`, so the test checks the bytes sent
    instead). The rest are refusals of malformed ranges, staging I/O errors,
    the rollback of a send the transport refused, and replacing the peer
    target of a node leadership is being transferred to.
  - Read leases, waiting reads and compaction (PR #86):
    - The lease code runs everywhere except a clamp for a response time
      near the clock's maximum. Compaction's unrun lines are precondition
      `throw`s.
    - A leader had never received a snapshot chunk or configuration
      barrier. A chunk delayed from an earlier term is the reachable case:
      the leader refuses it with its own term and keeps leading.
      `Compaction.leader_refuses_snapshot_and_barrier_from_an_earlier_term`
      covers it; without the refusal the leader steps down to the stale
      sender. `ValidateRpc` drops barriers from any other term, so the
      leader's barrier branch would need two leaders in one term.
    - `ProcessWaiting` called `PruneRequests` again when it met a waiter
      from another term or role, then looked at the same waiter. That
      never happens, since it prunes first and nothing in its loops changes
      the role, but if it did, `PruneRequests` would return early (nothing
      changed since its last call) and the loop would spin. It now forgets
      that call first, so the waiter is removed.
    - A strong read whose deadline passes between the prune and its reply
      is answered `TimedOut`; only a real clock reaches that window. The
      forwarded-reply wrapper's `TrySend` is never called but completes the
      `INode` interface.
- **Storage files.** A pass over `durable.cpp`, `persist.cpp` and
  `snapshot.cpp` (PR #87):
  - Most unrun lines refuse a corrupt, truncated or inconsistent stored
    file or argument, or handle an I/O error (`Require`, `Fail`, `errno`
    checks). The kv harness's `--storage-faults` mode injects those
    errors into running servers (`tools/faults/storage_fault.c`), each
    arm a new fault since PR #91 (before, a server that survived or missed
    its first fault ignored every later one).
  - Rerunning an interrupted legacy migration had never run. A migration
    links its snapshot and log files first and its manifest last; a rerun
    after a crash between the two finds the files published. It keeps
    identical ones and refuses different ones without committing.
    `Durable.compacted_legacy_disk_state_migration_preserves_snapshot_and_suffix`
    now covers both.
  - Migration decodes idempotent, compaction-certificate and
    membership-target entries only to validate them; a mistake there
    rejects a valid log rather than corrupting one, and the decoders are
    tested directly. Not every path saw every type.
  - `PreserveStableSnapshotIdentity` keeps the local transition chain when
    an older peer resends the same stable configuration with its
    predecessor but without the chain. That had not run;
    `Snapshots.transition_lineage_snapshot_codecs_and_stable_identity_guard`
    covers it.
  - Images above the complete-image limit use a streamed format. Only
    images without membership metadata had been that large;
    `Snapshots.streamed_formats_carry_membership_metadata` round-trips the
    joint, stable, lineage and history variants.
  - `CaptureSnapshot` copies the previous snapshot's stable identity when
    the committed configuration has none. A previous stable snapshot gives
    the committed history its identity, so that never happens.
- **Network layer.** A pass over `net/server.cpp`, `net/server.h`,
  `net/node_impl.h` and the smaller `net/` headers, 194 unrun lines:
  - Most refuse invalid input or arguments, check queue and budget
    accounting invariants, or log an exception and carry on.
  - Command responses arriving on an inbound connection (plain, extended
    and sessionized forwarded) had never run. The request processor answers
    a forwarded request only from the connection it was forwarded on, so
    they are dropped, even from a connection that authenticates as the
    leader. `ReadWrite.server_ignores_forwarded_responses_on_inbound_connections`
    sends all three with a pending forward's cookie and checks that only the
    leader's own answer reaches the client.
  - A capability probe from an unauthenticated connection, or with no
    connection ID or an empty version range, closes the connection;
    `ReadWrite.server_refuses_unauthenticated_or_malformed_capability_probes`
    covers each. An invalid capability response ends the outbound
    connection, and the reconnect skips the probe (legacy fallback):
    `ReadWrite.invalid_capability_response_reconnects_in_legacy_fallback`.
  - `DropUnsupportedForwardingMessages` never removes anything. It runs when
    a probe is answered, but a disconnect already discards queued forwarded
    requests, and `Forward` uses the plain format until the probe is
    answered, so no unsupported request is queued by then.
  - `TOutboundQueueBudget::DefaultProcessBudget`,
    `TInboundMessageBudget::DefaultProcessBudget`, the address parser's
    `DebugPrint` and `TRaftServer::GetMembershipStatus` have no callers;
    they are public API and are kept.
- **Idempotency and configuration.** A pass over `idempotency.cpp` and
  `configuration.cpp`, 74 unrun lines:
  - Most refuse a corrupt, truncated or oversized idempotency snapshot,
    log entry or configuration record, or check a size calculation.
  - The streaming snapshot writer (`WriteIdempotencySnapshot`, used by
    disk-staged capture) had never written a session: the kv harness's
    idempotent mode has no staging directory. It writes the same bytes as
    `EncodeIdempotencySnapshot`;
    `Idempotency.idempotency_snapshot_roundtrip_preserves_dedup_state` now
    compares them for an active session with a cached response and a
    closed one.
  - A legacy migration given a trusted configuration history had only
    accepted snapshots. Each refusal (boundary, anchor, legacy voters,
    membership, lineage, transitions) now has a case in
    `Snapshots.trusted_configuration_history_refuses_each_mismatched_snapshot_field`,
    built from valid alternative histories so that `ValidateSnapshot`'s own
    consistency checks pass first.
  - A configuration history scan validates the flagged entries it passes
    over; no scan had met one.
    `Snapshots.configuration_history_scan_rejects_corrupt_flagged_entries`
    covers all four flags.
- **Unused overloads.** `TDurableState` and `TDiskState` implement the two-
  and three-argument `InstallRaftSnapshot` overloads, but Raft calls only the
  four-argument one; nothing calls the others.

`uncovered.txt` lists the 57 library functions that never run, most of them
default implementations in `state.h` that every store overrides.

Mutation testing (Mull), which would show changes to the covered code that no
test notices, is not set up: Mull is not packaged for Ubuntu and needs its own
release build.
