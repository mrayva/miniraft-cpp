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
(* Snapshots are not modelled.                                             *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Server,       \* All servers, voters and learners.
    InitVoters,   \* The bootstrap voter set.
    Targets,      \* Voter sets a leader may propose.
    MaxTerm,      \* Bounds for model checking.
    MaxLogLen,
    Nil

VARIABLES currentTerm, votedFor, role, log, commitIndex, votesGranted,
          committed   \* History: every entry ever committed, by index.

vars == <<currentTerm, votedFor, role, log, commitIndex, votesGranted, committed>>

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

\* Only servers in their own latest configuration campaign.
Timeout(i) ==
    /\ role[i] # "leader"
    /\ i \in Members(Config(i))
    /\ currentTerm[i] < MaxTerm
    /\ currentTerm' = [currentTerm EXCEPT ![i] = @ + 1]
    /\ votedFor' = [votedFor EXCEPT ![i] = i]
    /\ role' = [role EXCEPT ![i] = "candidate"]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {i}]
    /\ UNCHANGED <<log, commitIndex, committed>>

\* Any server answers, adopting a newer term; it grants one vote per term to
\* an up-to-date log, whatever its own role.
RequestVote(i, j) ==
    /\ role[i] = "candidate"
    /\ i # j
    /\ currentTerm[j] <= currentTerm[i]
    /\ LET newer == currentTerm[j] < currentTerm[i]
           voted == IF newer THEN Nil ELSE votedFor[j]
           grant == voted \in {Nil, i} /\ UpToDate(i, j)
       IN /\ currentTerm' = [currentTerm EXCEPT ![j] = currentTerm[i]]
          /\ votedFor' = [votedFor EXCEPT ![j] = IF grant THEN i ELSE voted]
          /\ role' = [role EXCEPT ![j] = IF newer THEN "follower" ELSE role[j]]
          /\ votesGranted' = [votesGranted EXCEPT ![i] = IF grant THEN @ \cup {j} ELSE @]
    /\ UNCHANGED <<log, commitIndex, committed>>

\* A candidate counts votes against its own latest configuration.
BecomeLeader(i) ==
    /\ role[i] = "candidate"
    /\ Quorum(Config(i), votesGranted[i])
    /\ role' = [role EXCEPT ![i] = "leader"]
    /\ UNCHANGED <<currentTerm, votedFor, log, commitIndex, votesGranted, committed>>

LeaderAppend(i, e) ==
    /\ role[i] = "leader"
    /\ Len(log[i]) < MaxLogLen
    /\ log' = [log EXCEPT ![i] = Append(@, e)]
    /\ UNCHANGED <<currentTerm, votedFor, role, commitIndex, votesGranted, committed>>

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
    /\ \E prev \in 0..Len(log[i]) :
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
    /\ UNCHANGED <<votesGranted, committed>>

\* The leader commits its own-term entries acknowledged by a quorum of its own
\* latest configuration.
AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ \E n \in (commitIndex[i] + 1)..Len(log[i]) :
        /\ log[i][n].term = currentTerm[i]
        /\ Quorum(Config(i), {j \in Server : Len(log[j]) >= n /\ log[j][n] = log[i][n]})
        /\ commitIndex' = [commitIndex EXCEPT ![i] = n]
        /\ committed' = [k \in 1..MaxLogLen |->
             IF k <= n /\ committed[k] = Nil THEN log[i][k] ELSE committed[k]]
    /\ UNCHANGED <<currentTerm, votedFor, role, log, votesGranted>>

Next ==
    \/ \E i \in Server : Timeout(i) \/ BecomeLeader(i) \/ ClientRequest(i) \/ Finalize(i)
                         \/ AdvanceCommit(i)
    \/ \E i \in Server, t \in Targets : ProposeJoint(i, t)
    \/ \E i, j \in Server : RequestVote(i, j) \/ AppendEntries(i, j)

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

\* Every leader holds every committed entry from a term before its own.
LeaderCompleteness ==
    \A i \in Server : role[i] = "leader" =>
        \A n \in 1..MaxLogLen :
            (committed[n] # Nil /\ committed[n].term < currentTerm[i]) =>
                n <= Len(log[i]) /\ log[i][n] = committed[n]

TypeOK ==
    /\ \A i \in Server : role[i] \in {"follower", "candidate", "leader"}
    /\ \A i \in Server : commitIndex[i] <= Len(log[i])
=============================================================================
