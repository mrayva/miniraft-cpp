---------------------------- MODULE JointConsensus ----------------------------
(***************************************************************************)
(* Raft with joint-consensus membership changes, as miniraft implements    *)
(* them after the randomized-simulation fixes (docs/simulation.md):        *)
(*  - elections and commits use the latest configuration entry in a        *)
(*    server's log, committed or not (Raft paper, section 6);              *)
(*  - every server votes for an up-to-date candidate and follows a leader  *)
(*    of a term at least its own, whatever its own role (dissertation,     *)
(*    section 4.1); servers outside their own configuration never          *)
(*    campaign;                                                            *)
(*  - a joint entry needs majorities of both voter sets.                   *)
(* RPCs are atomic steps between two servers, which keeps the state space  *)
(* small while still interleaving elections, replication and changes.      *)
(* With Snapshots, servers compact their committed prefix and a leader      *)
(* sends it as a snapshot, accepted by the rules miniraft uses for a        *)
(* covered pending configuration entry (docs/simulation.md).               *)
(* With Durability, each server also has durable state (term, vote, log)   *)
(* that lags its in-memory state: Persist writes all of it at once (one     *)
(* coalesced publication), Crash reverts to it, and the gates in Gates      *)
(* hold back what reports durable state (docs/storage-off-event-loop-       *)
(* design.md): "vote" (a candidate asks for votes only with its term and    *)
(* self-vote durable), "grant" (a vote counts only once durable), "append"  *)
(* (commits count durable copies only, the leader's own included) and "win" *)
(* (a candidate wins only with its term and self-vote durable).            *)
(* With both, the snapshot index is durable state too: Compact changes      *)
(* only memory, as asynchronous compaction does (docs/large-snapshot-       *)
(* design.md), Persist writes it with the rest and Crash restores it, with  *)
(* the commit index at the durable snapshot. Gate "install" makes an        *)
(* installed snapshot durable at once, with the receiver's whole state, as  *)
(* miniraft's synchronous snapshot installation does.                      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Server,       \* All servers, voters and learners.
    InitVoters,   \* The bootstrap voter set.
    Targets,      \* Voter sets a leader may propose.
    MaxTerm,      \* Bounds for model checking.
    MaxLogLen,
    Snapshots,    \* TRUE to model compaction and InstallSnapshot.
    Durability,   \* TRUE to model durable state lagging memory, and crashes.
    Gates,        \* With Durability: the durability gates that are enforced.
    Nil

ASSUME Gates \subseteq {"vote", "grant", "append", "win", "install"}

VARIABLES currentTerm, votedFor, role, log, commitIndex, votesGranted,
          committed,  \* History: every entry ever committed, by index.
          commitTerm, \* History: the term of the leader that first committed each index.
          snapIndex,  \* Entries 1..snapIndex[i] form server i's snapshot.
          dTerm, dVote, dLog, \* With Durability: what survives a crash.
          dSnap               \* With Durability and Snapshots: the durable snapIndex.

durable == <<dTerm, dVote, dLog, dSnap>>
vars == <<currentTerm, votedFor, role, log, commitIndex, votesGranted, committed, commitTerm, snapIndex, durable>>

\* Entries: [term, kind \in {"data", "joint", "stable"}, old, new].
DataEntry(t) == [term |-> t, kind |-> "data", old |-> {}, new |-> {}]

\* The configuration a log prefix implies: its latest configuration entry.
RECURSIVE LatestConfig(_, _)
LatestConfig(l, n) ==
    IF n = 0 THEN [joint |-> FALSE, old |-> InitVoters, new |-> {}]
    ELSE IF l[n].kind = "joint" THEN [joint |-> TRUE, old |-> l[n].old, new |-> l[n].new]
    ELSE IF l[n].kind = "stable" THEN [joint |-> FALSE, old |-> l[n].new, new |-> {}]
    ELSE LatestConfig(l, n - 1)

Config(i) == LatestConfig(log[i], Len(log[i]))
Members(c) == IF c.joint THEN c.old \cup c.new ELSE c.old
Majority(set, voters) == 2 * Cardinality(set \cap voters) > Cardinality(voters)
Quorum(c, set) == Majority(set, c.old) /\ (~c.joint \/ Majority(set, c.new))

LastTerm(l) == IF Len(l) = 0 THEN 0 ELSE l[Len(l)].term
UpToDate(cand, voter) ==
    \/ LastTerm(log[cand]) > LastTerm(log[voter])
    \/ /\ LastTerm(log[cand]) = LastTerm(log[voter])
       /\ Len(log[cand]) >= Len(log[voter])

Init ==
    /\ currentTerm = [i \in Server |-> 1]
    /\ votedFor = [i \in Server |-> Nil]
    /\ role = [i \in Server |-> "follower"]
    /\ log = [i \in Server |-> <<>>]
    /\ commitIndex = [i \in Server |-> 0]
    /\ votesGranted = [i \in Server |-> {}]
    /\ committed = [n \in 1..MaxLogLen |-> Nil]
    /\ commitTerm = [n \in 1..MaxLogLen |-> 0]
    /\ snapIndex = [i \in Server |-> 0]
    /\ dTerm = [i \in Server |-> 1]
    /\ dVote = [i \in Server |-> Nil]
    /\ dLog = [i \in Server |-> <<>>]
    /\ dSnap = [i \in Server |-> 0]

Gated(g) == Durability /\ g \in Gates
\* The server's term and vote are on disk.
ElectionDurable(i) == dTerm[i] = currentTerm[i] /\ dVote[i] = votedFor[i]
\* Everything of server i's is on disk.
AllDurable(i) == ElectionDurable(i) /\ dLog[i] = log[i] /\ dSnap[i] = snapIndex[i]
\* The log a commit may count for server j: its durable one when gated.
CountedLog(j) == IF Gated("append") THEN dLog[j] ELSE log[j]

\* Only servers in their own latest configuration campaign.
Timeout(i) ==
    /\ role[i] # "leader"
    /\ i \in Members(Config(i))
    /\ currentTerm[i] < MaxTerm
    /\ currentTerm' = [currentTerm EXCEPT ![i] = @ + 1]
    /\ votedFor' = [votedFor EXCEPT ![i] = i]
    /\ role' = [role EXCEPT ![i] = "candidate"]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {i}]
    /\ UNCHANGED <<log, commitIndex, committed, commitTerm, snapIndex, durable>>

\* Any server answers, adopting a newer term; it grants one vote per term to
\* an up-to-date log, whatever its own role.
RequestVote(i, j) ==
    /\ role[i] = "candidate"
    /\ i # j
    /\ Gated("vote") => ElectionDurable(i)
    /\ currentTerm[j] <= currentTerm[i]
    /\ LET newer == currentTerm[j] < currentTerm[i]
           voted == IF newer THEN Nil ELSE votedFor[j]
           grant == voted \in {Nil, i} /\ UpToDate(i, j)
       IN /\ currentTerm' = [currentTerm EXCEPT ![j] = currentTerm[i]]
          /\ votedFor' = [votedFor EXCEPT ![j] = IF grant THEN i ELSE voted]
          /\ role' = [role EXCEPT ![j] = IF newer THEN "follower" ELSE role[j]]
          /\ votesGranted' = [votesGranted EXCEPT ![i] = IF grant THEN @ \cup {j} ELSE @]
          \* A gated grant reaches the candidate only once durable: the
          \* voter publishes, then replies. A crash before that loses both.
          /\ IF grant /\ Gated("grant")
             THEN /\ dTerm' = [dTerm EXCEPT ![j] = currentTerm[i]]
                  /\ dVote' = [dVote EXCEPT ![j] = i]
                  /\ dLog' = [dLog EXCEPT ![j] = log[j]]
                  /\ dSnap' = [dSnap EXCEPT ![j] = snapIndex[j]]
             ELSE UNCHANGED durable
    /\ UNCHANGED <<log, commitIndex, committed, commitTerm, snapIndex>>

\* A candidate counts votes against its own latest configuration.
BecomeLeader(i) ==
    /\ role[i] = "candidate"
    /\ Quorum(Config(i), votesGranted[i])
    /\ Gated("win") => ElectionDurable(i)
    /\ role' = [role EXCEPT ![i] = "leader"]
    /\ UNCHANGED <<currentTerm, votedFor, log, commitIndex, votesGranted, committed, commitTerm, snapIndex, durable>>

LeaderAppend(i, e) ==
    /\ role[i] = "leader"
    /\ Len(log[i]) < MaxLogLen
    /\ log' = [log EXCEPT ![i] = Append(@, e)]
    /\ UNCHANGED <<currentTerm, votedFor, role, commitIndex, votesGranted, committed, commitTerm, snapIndex, durable>>

ClientRequest(i) == LeaderAppend(i, DataEntry(currentTerm[i]))

\* A new joint change starts only from a committed stable configuration, after
\* the leader has committed an entry of its own term.
ProposeJoint(i, target) ==
    LET c == Config(i) IN
    /\ ~c.joint
    /\ target # c.old
    /\ commitIndex[i] = Len(log[i])
    /\ Len(log[i]) > 0 /\ log[i][commitIndex[i]].term = currentTerm[i]
    /\ LeaderAppend(i, [term |-> currentTerm[i], kind |-> "joint", old |-> c.old, new |-> target])

Finalize(i) ==
    LET c == Config(i) IN
    /\ c.joint
    /\ commitIndex[i] = Len(log[i])
    /\ LeaderAppend(i, [term |-> currentTerm[i], kind |-> "stable", old |-> c.old, new |-> c.new])

\* Leader i replicates to j: j adopts the term, keeps its log up to a matching
\* prefix, takes the leader's entries up to some index and learns the commit.
AppendEntries(i, j) ==
    /\ role[i] = "leader"
    /\ i # j
    /\ currentTerm[j] <= currentTerm[i]
    /\ \E prev \in snapIndex[i]..Len(log[i]) :
        /\ prev <= Len(log[j])
        /\ IF prev = 0 THEN TRUE ELSE log[j][prev].term = log[i][prev].term
        /\ \E last \in prev..Len(log[i]) :
            LET entries == SubSeq(log[i], prev + 1, last)
                kept == SubSeq(log[j], 1, prev)
                \* Keep j's suffix past last if it matches the leader's.
                conflict == \E n \in (prev + 1)..last :
                    n <= Len(log[j]) /\ log[j][n].term # log[i][n].term
                newLog == IF conflict \/ Len(log[j]) <= last THEN kept \o entries ELSE log[j]
            IN /\ log' = [log EXCEPT ![j] = newLog]
               /\ commitIndex' = [commitIndex EXCEPT ![j] =
                    IF commitIndex[i] <= last /\ commitIndex[i] > @ THEN commitIndex[i] ELSE @]
    /\ currentTerm' = [currentTerm EXCEPT ![j] = currentTerm[i]]
    /\ role' = [role EXCEPT ![j] = "follower"]
    /\ votedFor' = [votedFor EXCEPT ![j] = IF currentTerm[j] < currentTerm[i] THEN Nil ELSE @]
    /\ UNCHANGED <<votesGranted, committed, commitTerm, snapIndex, durable>>

\* The leader commits its own-term entries acknowledged by a quorum of its own
\* latest configuration.
AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ \E n \in (commitIndex[i] + 1)..Len(log[i]) :
        /\ log[i][n].term = currentTerm[i]
        /\ Quorum(Config(i), {j \in Server : Len(CountedLog(j)) >= n /\ CountedLog(j)[n] = log[i][n]})
        /\ commitIndex' = [commitIndex EXCEPT ![i] = n]
        /\ committed' = [k \in 1..MaxLogLen |->
             IF k <= n /\ committed[k] = Nil THEN log[i][k] ELSE committed[k]]
        /\ commitTerm' = [k \in 1..MaxLogLen |->
             IF k <= n /\ committed[k] = Nil THEN currentTerm[i] ELSE commitTerm[k]]
    /\ UNCHANGED <<currentTerm, votedFor, role, log, votesGranted, snapIndex, durable>>

\* A server compacts part of its committed prefix into its snapshot.
Compact(i) ==
    /\ Snapshots
    /\ \E k \in (snapIndex[i] + 1)..commitIndex[i] :
        snapIndex' = [snapIndex EXCEPT ![i] = k]
    /\ UNCHANGED <<currentTerm, votedFor, role, log, commitIndex, votesGranted, committed, commitTerm, durable>>

\* The receiver's latest configuration entry past its commit index, if any.
PendingIndex(j) ==
    LET idx == {n \in (commitIndex[j] + 1)..Len(log[j]) : log[j][n].kind # "data"}
    IN IF idx = {} THEN 0 ELSE CHOOSE n \in idx : \A m \in idx : m <= n

\* Leader i sends its snapshot (its compacted committed prefix) to j. A
\* covered pending configuration entry counts as committed when the snapshot
\* holds that exact entry, and is discarded when the snapshot holds another
\* entry there and is from a newer term than it; otherwise j rejects it.
InstallSnapshot(i, j) ==
    /\ Snapshots
    /\ role[i] = "leader"
    /\ i # j
    /\ currentTerm[j] <= currentTerm[i]
    /\ snapIndex[i] > commitIndex[j]
    /\ LET k == snapIndex[i]
           image == SubSeq(log[i], 1, k)
           p == PendingIndex(j)
           \* An IF chain, because TLC splits an action's disjunctions.
           acceptable == IF p = 0 \/ p > k THEN TRUE
                         ELSE IF image[p] = log[j][p] THEN TRUE
                         ELSE image[k].term > log[j][p].term
           keepSuffix == IF Len(log[j]) >= k THEN log[j][k].term = image[k].term ELSE FALSE
       IN /\ acceptable
          /\ log' = [log EXCEPT ![j] =
               IF keepSuffix THEN image \o SubSeq(log[j], k + 1, Len(log[j])) ELSE image]
          /\ commitIndex' = [commitIndex EXCEPT ![j] = k]
          /\ snapIndex' = [snapIndex EXCEPT ![j] = k]
    /\ currentTerm' = [currentTerm EXCEPT ![j] = currentTerm[i]]
    /\ role' = [role EXCEPT ![j] = "follower"]
    /\ votedFor' = [votedFor EXCEPT ![j] = IF currentTerm[j] < currentTerm[i] THEN Nil ELSE @]
    \* A gated install publishes the receiver's whole state before it returns.
    /\ IF Gated("install")
       THEN /\ dTerm' = [dTerm EXCEPT ![j] = currentTerm'[j]]
            /\ dVote' = [dVote EXCEPT ![j] = votedFor'[j]]
            /\ dLog' = [dLog EXCEPT ![j] = log'[j]]
            /\ dSnap' = [dSnap EXCEPT ![j] = snapIndex'[j]]
       ELSE UNCHANGED durable
    /\ UNCHANGED <<votesGranted, committed, commitTerm>>

\* Everything server i has changed in memory reaches disk at once, as one
\* coalesced publication does.
Persist(i) ==
    /\ Durability
    /\ ~AllDurable(i)
    /\ dTerm' = [dTerm EXCEPT ![i] = currentTerm[i]]
    /\ dVote' = [dVote EXCEPT ![i] = votedFor[i]]
    /\ dLog' = [dLog EXCEPT ![i] = log[i]]
    /\ dSnap' = [dSnap EXCEPT ![i] = snapIndex[i]]
    /\ UNCHANGED <<currentTerm, votedFor, role, log, commitIndex, votesGranted, committed, commitTerm, snapIndex>>

\* Server i crashes with publications outstanding and restarts from disk as
\* a follower that knows only its durable snapshot is committed.
Crash(i) ==
    /\ Durability
    /\ ~AllDurable(i)
    /\ currentTerm' = [currentTerm EXCEPT ![i] = dTerm[i]]
    /\ votedFor' = [votedFor EXCEPT ![i] = dVote[i]]
    /\ log' = [log EXCEPT ![i] = dLog[i]]
    /\ role' = [role EXCEPT ![i] = "follower"]
    /\ commitIndex' = [commitIndex EXCEPT ![i] = dSnap[i]]
    /\ snapIndex' = [snapIndex EXCEPT ![i] = dSnap[i]]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {}]
    /\ UNCHANGED <<committed, commitTerm, durable>>

Next ==
    \/ \E i \in Server : Timeout(i) \/ BecomeLeader(i) \/ ClientRequest(i) \/ Finalize(i)
                         \/ AdvanceCommit(i) \/ Compact(i) \/ Persist(i) \/ Crash(i)
    \/ \E i \in Server, t \in Targets : ProposeJoint(i, t)
    \/ \E i, j \in Server : RequestVote(i, j) \/ AppendEntries(i, j) \/ InstallSnapshot(i, j)

Spec == Init /\ [][Next]_vars

\* ---------------------------------------------------------------------------
\* Safety
ElectionSafety ==
    \A i, j \in Server :
        (role[i] = "leader" /\ role[j] = "leader" /\ currentTerm[i] = currentTerm[j]) => i = j

\* Once committed, an entry never changes: every server's committed prefix
\* agrees with the history.
CommittedNeverChange ==
    \A i \in Server : \A n \in 1..commitIndex[i] : log[i][n] = committed[n]

\* Every leader holds every entry committed in a term before its own. The
\* test is the term in which the entry was committed, not the entry's own
\* term: a leader of a stale term can outlive a newer leader that commits an
\* entry of a term older than the stale one (RaftMessages.tla
\* reaches this).
LeaderCompleteness ==
    \A i \in Server : role[i] = "leader" =>
        \A n \in 1..MaxLogLen :
            (committed[n] # Nil /\ commitTerm[n] < currentTerm[i]) =>
                n <= Len(log[i]) /\ log[i][n] = committed[n]

\* If two logs hold an entry with the same index and term, they agree on
\* every entry up to it.
LogMatching ==
    \A i, j \in Server : \A n \in 1..MaxLogLen :
        (n <= Len(log[i]) /\ n <= Len(log[j]) /\ log[i][n].term = log[j][n].term) =>
            SubSeq(log[i], 1, n) = SubSeq(log[j], 1, n)

\* A snapshot is a prefix of committed entries.
SnapshotsCommitted ==
    \A i \in Server : \A n \in 1..snapIndex[i] : n <= commitIndex[i] /\ log[i][n] = committed[n]

TypeOK ==
    /\ \A i \in Server : role[i] \in {"follower", "candidate", "leader"}
    /\ \A i \in Server : commitIndex[i] <= Len(log[i])
=============================================================================
