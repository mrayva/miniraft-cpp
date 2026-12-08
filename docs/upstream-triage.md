# Triage of upstream's 44 commits, 2026-12-07

`upstream/master` (`resetius/miniraft-cpp`, `7505d75`) has 44 commits this fork lacks. The
merge base is `a2848b8` (2026-08-29). Since then the fork has 733 commits (+85,304 lines,
202 files) and upstream 44 (+6,447 lines, 39 files). A trial merge (`git merge-tree`)
conflicts in 35 files, including the core of Raft, the server and persistence, and every
test file (upstream moved its tests to GoogleTest; this fork used cmocka then, and moved to GoogleTest
on 2026-12-08). The two lines are
not mergeable as they stand, so this table asks, commit by commit, what upstream has that the
fork does not.

Verdicts:

- **In HEAD**: the commit says "cherry picked from" a commit that is an ancestor of this
  fork's `HEAD` (checked with `git merge-base --is-ancestor`). Nothing to port.
- **Covered**: this fork has the same behavior in its own code (the evidence is named).
- **N/A**: documentation or CI removal on upstream's side.
- **Differs**: a deliberate design difference; porting would change this fork's design.
- **Investigate**: upstream fixed something this fork may still have. Not reproduced here.

Method and limits: lineage by `git cat-file` and `git merge-base --is-ancestor`; behavior by
reading upstream's diff and the matching code in this tree. I did not build or run upstream,
and I did not run its tests against this fork. "Covered" means the code is present, not that
a test of the same scenario exists.

| # | Upstream commit | Verdict | Evidence |
|---|---|---|---|
| 1 | `619d810` Add text-check CI job (#32) | Differs (convention) | `tools/check_text.py` and `check_commits.py` enforce upstream's comment and commit-message style. Not a fix. |
| 2 | `563fcc1` Fix quorum and request ordering (#1) | In HEAD | cherry-pick of `76aae7a3a` |
| 3 | `9cb6498` Drop fork-specific docs, CI workflow and submodule URL | N/A | Upstream removed fork material this fork keeps. |
| 4 | `419fe24` Reject corrupt storage on recovery (#2) | In HEAD | `781ce32fe` |
| 5 | `e537bc9` Report storage failures to the embedder | Differs | Upstream's `TDiskState::Fail` always throws. Here a live storage failure still ends the process (`miniraft/persist.cpp:706`), because continuing could acknowledge unpersisted votes or log entries. Only `TDiskState` was compared, not `TDurableState`. |
| 6 | `01c1ffd` Fresh majority for strong reads (#4) | In HEAD | `d114d5d95` |
| 7 | `6d928d7` Drop strong-read doc | N/A | |
| 8 | `e9cfb89` Bind pending writes to terms (#5) | In HEAD | `e117c18c6` |
| 9 | `b717969` Drop pending-request doc | N/A | |
| 10 | `e9e2fd5` Preserve forwarded cookies (#6) | In HEAD | `eee8ddc03` |
| 11 | `2fd82d7` Drop forwarding doc | N/A | |
| 12 | `d2258b2` Bound network frames (#7) | In HEAD | `b36e5b195` |
| 13 | `76c3c10` Leave outbound teardown out of the frame bounds change | Covered (see 36) | Upstream took the connection-lifecycle part out of #7 "until reworked separately"; row 36 is that rework. |
| 14 | `4d29ae3` Reject an unsendable message on its own | Covered | `SendableCommandReply` (`miniraft/raft.cpp:154`) turns a reply that fails `ValidateMessageTree` into a small failure with the same index and cookie. Other messages are bounded when created. |
| 15 | `ec5f849` Validate consensus RPCs (#8) | In HEAD | `cbbbfa1d6` |
| 16 | `51a4d7e` Drop consensus-validation doc | N/A | |
| 17 | `46874e2` Let a follower that lost its log catch up | Covered | `miniraft/raft.cpp:2553` resets a follower's `MatchIndex` when a failed RPC's `PrevIndex` is at or below it. |
| 18 | `64ec134` Validate application payloads (#9) | In HEAD | `ca86106b6` |
| 19 | `0a458cc` Propagate application errors instead of terminating | Covered | No `std::terminate` on an application write in this tree; a failed write is logged and retried in `ApplyCommitted`. |
| 20 | `910dc48` Read-only SQL (#10) | In HEAD | `b5140880f` |
| 21 | `5c0011f` Drop SQL read-only doc | N/A | |
| 22 | `db153de` Impossible log terms (#14) | In HEAD | `93f833238` |
| 23 | `cb80b17` Expect a reported error for invalid live log terms | Differs | Test change that follows row 5's policy. |
| 24 | `60770dd` SQL managed transactions (#11) | In HEAD | `5849d8540` |
| 25 | `5caff0b` Drop SQL application doc | N/A | |
| 26 | `68f02e0` Keep the timer loop alive when a step throws | Covered | `TRaftServer::Idle` wraps each tick in `try/catch` and logs "Raft tick". |
| 27 | `a51d280` Consume deterministic SQL errors such as SQLITE_TOOBIG | Covered | `examples/sql_rsm.cpp` already rejects `SQLITE_TOOBIG` and `SQLITE_INTERRUPT`. It lacks `SQLITE_RANGE`, which only a failed parameter bind produces, and this code never binds parameters. |
| 28 | `2b21dea` SQL read budget (#12) | In HEAD | `f958c430b` |
| 29 | `78e6e9f` Drop SQL read-budget doc | N/A | |
| 30 | `fe5acde` Recovered application progress (#13) | In HEAD | `a0c593de7` |
| 31 | `b1d2f56` Drop application-recovery doc | N/A | |
| 32 | `1d55a1e` Reject nonleader proposals (#20) | In HEAD | `e0a4cb995` |
| 33 | `cb4cff9` Drop proposal-admission doc | N/A | |
| 34 | `3a3dea4` Snapshot catch-up starvation, reconnect use-after-free (#18) | In HEAD | partial cherry-pick of `049907d1f` ("network parts only") |
| 35 | `fdac8dd` Snapshot compaction starvation, connect deadlines (#19) | In HEAD | partial cherry-pick of `eb16ab657` |
| 36 | `1355afc` Retire connections without destroying suspended coroutines | Covered (tested) | Upstream's message: `TNode::Disconnect` destroyed the drain coroutine and the socket after a failed outbound read, and the drain coroutine can be suspended in a write on that socket, so a write-ready event in the same poller batch resumes a destroyed frame. In this tree `TNode::Disconnect(generation)` (`miniraft/net/node_impl.h:298`) does destroy `Drainer`, and then replaces the socket; `~TSocket` calls `RemoveEvent(fd)`, which clears the ready handles already queued for that descriptor (`coroio/coroio/poller.hpp:75`). `test_disconnect_while_the_drain_write_is_ready_in_the_same_batch` builds the case with a real `socketpair` and `NNet::TPoll` (a large write suspends the drainer, the peer closes, the read and the write are ready in one batch, the read first) and passes, also under ASan. With the socket replacement removed from `Disconnect` it fails with a heap-use-after-free in `TPollerBase::Wakeup`, so `Disconnect` is safe only because it replaces the socket right after destroying the coroutine. Tested for `NNet::TSocket` only; nodes over `TSslSocket` or a custom socket were not tested. |
| 37 | `96da392` Drop the queue to a peer that fails instead of resending it | Covered | Outbound queues have byte budgets and are cleared on disconnect (`node_impl.h:235,266`); `docs/repository-review-2026-11-17.md` records unbounded queue growth as fixed. No test of the same scenario was run. |
| 38 | `b67d97a` Snapshot interfaces, compaction, restart (#59) | Differs | Upstream's own snapshot API (`TInstallSnapshotRequest`, `GetSnapshot`, `InstallSnapshot` on the state). This fork's is `CompactShared`, range-readable capture, manifest transfer and durable resume. |
| 39 | `6e0ae0f` Chunked InstallSnapshot (#60) | Differs | Different wire protocol from the fork's windowed manifest transfer. |
| 40 | `405f9d3` Snapshots in kv (#62) | Differs | Tied to row 38's API. |
| 41 | `0bacbf2` Snapshots in sql (#63) | Differs | Tied to row 38's API. |
| 42 | `8519779` Every InstallSnapshot storage failure is retryable (#64) | Differs | Removes `Success` from `TInstallSnapshotResponse` and the leader's rule not to resend a refused image, a wire-format change. |
| 43 | `fe677e6` Move the tests from cmocka to GoogleTest (#65) | Differs | Rewrites every test file; this fork has about 50 cmocka tests and smoke tests registered in CTest. The fork made its own conversion on 2026-12-08. |
| 44 | `7505d75` Read KV log entries without tail padding (#66) | Covered | `ReadEntryHeader` (`examples/payload_validation.h:18`) copies the header with `memcpy` after a length check. |

## Result

- Of the 44 commits: 16 are this fork's own commits, cherry-picked into upstream, and are in
  `HEAD`; 10 are documentation or CI removals (N/A); 9 are covered by equivalent code here
  (rows 13, 14, 17, 19, 26, 27, 36, 37 and 44); and 9 differ by design (rows 1, 5, 23 and the
  snapshot and test-framework rows 38 to 43).
- There is nothing to merge and no fix to port. The one candidate, row 36, turned out to be
  handled here, and a test now holds it in place.
- Open limits: row 36 is tested for `NNet::TSocket` only; row 5 compared `TDiskState`, not
  `TDurableState`; "covered" elsewhere means the code is present, not that a test of the same
  scenario exists.

## Next

Keep `upstream` as a reference remote only. If the snapshot designs are ever to be reconciled
(rows 38 to 42), that is a design decision, not a port.
