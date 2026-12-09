----------------------------- MODULE RaftMessages -----------------------------
(***************************************************************************)
(* Raft over an unreliable network, with miniraft's fresh-quorum reads     *)
(* (docs/strong-reads.md). JointConsensus.tla makes every RPC one atomic   *)
(* step and lets a leader count copies by looking into followers' logs;    *)
(* this module instead passes messages:                                    *)
(*  - requests and replies sit in a network that delivers them in any      *)
(*    order, drops them, and delivers one more than once;                  *)
(*  - a leader knows only what replies tell it: matchIndex, nextIndex and  *)
(*    each peer's read acknowledgement come from AppendEntries replies,    *)
(*    which carry the request's sequence number;                           *)
(*  - a server restarts, losing its volatile state (role, commit index,    *)
(*    leader bookkeeping, pending reads, sequence counter) while messages  *)
(*    to and from it are in flight. Term, vote and log are durable; their  *)
(*    lag behind memory is JointConsensus.tla's Durability extension.      *)
(* A new leader appends a no-op of its term, as miniraft does.             *)
(*                                                                         *)
(* A read is admitted by a leader with a barrier: a fresh sequence number, *)
(* below that of every request the leader sends afterwards. Its target is  *)
(* the leader's last log index. It is served once the leader, still        *)
(* leading in the read's term, has committed an entry of its term, has     *)
(* applied the target, and holds acknowledgements at or above the barrier *)
(* from a majority counting itself (TRaft::ApproveRead, CommitSeqno).      *)
(*                                                                         *)
(* The voter set is fixed: membership changes are JointConsensus.tla's.    *)
(* Pre-vote, which changes no term or vote, is left out.                   *)
(*                                                                         *)
(* Bugs lists deliberate mistakes, to show that the invariants catch them: *)
(*  "no_read_barrier": serve a read without fresh acknowledgements;       *)
(*  "stale_read_acks": count any acknowledgement of the term for a read,   *)
(*    including one for a request sent before the read's barrier;          *)
(*  "match_whole_log": a follower reports its whole log as matching,       *)
(*    rather than the prefix the request covered.                          *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Server,
    MaxTerm,      \* Bounds for model checking.
    MaxLogLen,
    MaxSeq,       \* Highest sequence number a leader uses.
    MaxMsgs,      \* Most messages in flight (a state constraint).
    MaxReads,     \* Reads admitted in a behavior.
    MaxRestarts,  \* Restarts in a behavior.
    Bugs,
    Nil

ASSUME Bugs \subseteq {"no_read_barrier", "stale_read_acks", "match_whole_log"}

VARIABLES
    currentTerm, votedFor, log,                  \* Durable.
    role, commitIndex, votesGranted,             \* Volatile.
    nextIndex, matchIndex, readAck, seq, reads,  \* Volatile, leader bookkeeping.
    msgs,                                        \* The network.
    committed,  \* History: every entry ever committed, by index.
    commitTerm, \* History: the term of the leader that first committed each index.
    served,     \* History: every read served.
    readCount, restarts

vars == <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
          nextIndex, matchIndex, readAck, seq, reads, msgs, committed, commitTerm,
          served, readCount, restarts>>
leaderVars == <<nextIndex, matchIndex, readAck, seq, reads>>

Bug(b) == b \in Bugs
Max(a, b) == IF a >= b THEN a ELSE b
Min(a, b) == IF a <= b THEN a ELSE b
Majority(set) == 2 * Cardinality(set) > Cardinality(Server)
LastTerm(l) == IF Len(l) = 0 THEN 0 ELSE l[Len(l)].term
\* How many entries have ever been committed: every write acknowledged so far.
CommittedLen == Cardinality({n \in 1..MaxLogLen : committed[n] # Nil})

\* Every message has the same fields, so that sets of them compare cleanly.
Msg(type, term, src, dst) ==
    [type |-> type, term |-> term, src |-> src, dst |-> dst,
     lastTerm |-> 0, lastIndex |-> 0, granted |-> FALSE,
     prev |-> 0, prevTerm |-> 0, entries |-> <<>>, commit |-> 0,
     seq |-> 0, success |-> FALSE, match |-> 0]

Init ==
    /\ currentTerm = [i \in Server |-> 1]
    /\ votedFor = [i \in Server |-> Nil]
    /\ log = [i \in Server |-> <<>>]
    /\ role = [i \in Server |-> "follower"]
    /\ commitIndex = [i \in Server |-> 0]
    /\ votesGranted = [i \in Server |-> {}]
    /\ nextIndex = [i \in Server |-> [j \in Server |-> 1]]
    /\ matchIndex = [i \in Server |-> [j \in Server |-> 0]]
    /\ readAck = [i \in Server |-> [j \in Server |-> 0]]
    /\ seq = [i \in Server |-> 1]
    /\ reads = [i \in Server |-> {}]
    /\ msgs = {}
    /\ committed = [n \in 1..MaxLogLen |-> Nil]
    /\ commitTerm = [n \in 1..MaxLogLen |-> 0]
    /\ served = {}
    /\ readCount = 0
    /\ restarts = 0

\* A newer term in a message turns any server into a follower of that term.
NewTerm(i, t) ==
    IF t > currentTerm[i]
    THEN /\ currentTerm' = [currentTerm EXCEPT ![i] = t]
         /\ votedFor' = [votedFor EXCEPT ![i] = Nil]
         /\ role' = [role EXCEPT ![i] = "follower"]
    ELSE UNCHANGED <<currentTerm, votedFor, role>>

\* Delivery consumes the message, or leaves it to be delivered again.
Consume(m) == msgs' \in {msgs \ {m}, msgs}
ConsumeAndSend(m, reply) == msgs' \in {(msgs \ {m}) \cup {reply}, msgs \cup {reply}}

-----------------------------------------------------------------------------
\* Elections.

Timeout(i) ==
    /\ role[i] # "leader"
    /\ currentTerm[i] < MaxTerm
    /\ currentTerm' = [currentTerm EXCEPT ![i] = @ + 1]
    /\ votedFor' = [votedFor EXCEPT ![i] = i]
    /\ role' = [role EXCEPT ![i] = "candidate"]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {i}]
    /\ UNCHANGED <<log, commitIndex, leaderVars, msgs, committed, commitTerm, served, readCount, restarts>>

SendRequestVote(i, j) ==
    /\ role[i] = "candidate"
    /\ i # j
    /\ msgs' = msgs \cup {[Msg("rvq", currentTerm[i], i, j) EXCEPT
                            !.lastTerm = LastTerm(log[i]), !.lastIndex = Len(log[i])]}
    /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                   leaderVars, committed, commitTerm, served, readCount, restarts>>

HandleRequestVote(m) ==
    LET j == m.dst
        term == Max(currentTerm[j], m.term)
        voted == IF m.term > currentTerm[j] THEN Nil ELSE votedFor[j]
        upToDate == \/ m.lastTerm > LastTerm(log[j])
                    \/ m.lastTerm = LastTerm(log[j]) /\ m.lastIndex >= Len(log[j])
        grant == m.term = term /\ voted \in {Nil, m.src} /\ upToDate
    IN /\ m.type = "rvq"
       /\ currentTerm' = [currentTerm EXCEPT ![j] = term]
       /\ votedFor' = [votedFor EXCEPT ![j] = IF grant THEN m.src ELSE voted]
       /\ role' = [role EXCEPT ![j] = IF m.term > currentTerm[j] THEN "follower" ELSE @]
       /\ ConsumeAndSend(m, [Msg("rvp", term, j, m.src) EXCEPT !.granted = grant])
       /\ UNCHANGED <<log, commitIndex, votesGranted, leaderVars, committed, commitTerm, served, readCount, restarts>>

HandleVoteReply(m) ==
    LET i == m.dst IN
    /\ m.type = "rvp"
    /\ NewTerm(i, m.term)
    /\ votesGranted' = [votesGranted EXCEPT ![i] =
         IF role[i] = "candidate" /\ m.term = currentTerm[i] /\ m.granted THEN @ \cup {m.src} ELSE @]
    /\ Consume(m)
    /\ UNCHANGED <<log, commitIndex, leaderVars, committed, commitTerm, served, readCount, restarts>>

\* A new leader appends a no-op of its term, and starts with no knowledge
\* of its peers: nextIndex past its log, matchIndex and acknowledgements 0.
BecomeLeader(i) ==
    /\ role[i] = "candidate"
    /\ Majority(votesGranted[i])
    /\ Len(log[i]) < MaxLogLen
    /\ role' = [role EXCEPT ![i] = "leader"]
    /\ log' = [log EXCEPT ![i] = Append(@, [term |-> currentTerm[i], kind |-> "noop"])]
    /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> Len(log[i]) + 1]]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
    /\ readAck' = [readAck EXCEPT ![i] = [j \in Server |-> 0]]
    /\ reads' = [reads EXCEPT ![i] = {}]
    /\ UNCHANGED <<currentTerm, votedFor, commitIndex, votesGranted, seq, msgs, committed, commitTerm, served,
                   readCount, restarts>>

-----------------------------------------------------------------------------
\* Replication.

ClientWrite(i) ==
    /\ role[i] = "leader"
    /\ Len(log[i]) < MaxLogLen
    /\ log' = [log EXCEPT ![i] = Append(@, [term |-> currentTerm[i], kind |-> "data"])]
    /\ UNCHANGED <<currentTerm, votedFor, role, commitIndex, votesGranted, leaderVars, msgs,
                   committed, commitTerm, served, readCount, restarts>>

\* The leader sends entries from nextIndex on (possibly none: a heartbeat or
\* a read probe), with a new sequence number.
SendAppendEntries(i, j) ==
    LET prev == nextIndex[i][j] - 1 IN
    /\ role[i] = "leader"
    /\ i # j
    /\ seq[i] <= MaxSeq
    /\ prev <= Len(log[i])
    /\ \E last \in prev..Len(log[i]) :
        msgs' = msgs \cup {[Msg("aeq", currentTerm[i], i, j) EXCEPT
                    !.prev = prev,
                    !.prevTerm = IF prev = 0 THEN 0 ELSE log[i][prev].term,
                    !.entries = SubSeq(log[i], prev + 1, last),
                    !.commit = commitIndex[i],
                    !.seq = seq[i]]}
    /\ seq' = [seq EXCEPT ![i] = @ + 1]
    /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                   nextIndex, matchIndex, readAck, reads, committed, commitTerm, served, readCount, restarts>>

\* The follower keeps its log up to a matching prefix and its suffix unless
\* an entry conflicts (an old request must not truncate newer entries).
HandleAppendEntries(m) ==
    LET j == m.dst
        term == Max(currentTerm[j], m.term)
        last == m.prev + Len(m.entries)
        ok == /\ m.term = term
              /\ m.prev <= Len(log[j])
              /\ m.prev = 0 \/ log[j][m.prev].term = m.prevTerm
        conflict == \E k \in 1..Len(m.entries) :
                        m.prev + k <= Len(log[j]) /\ log[j][m.prev + k].term # m.entries[k].term
        newLog == IF conflict \/ Len(log[j]) <= last
                  THEN SubSeq(log[j], 1, m.prev) \o m.entries
                  ELSE log[j]
        match == IF Bug("match_whole_log") THEN Len(newLog) ELSE last
    IN /\ m.type = "aeq"
       /\ currentTerm' = [currentTerm EXCEPT ![j] = term]
       /\ votedFor' = [votedFor EXCEPT ![j] = IF m.term > currentTerm[j] THEN Nil ELSE @]
       \* A request of the current term makes a candidate (or a leader of an
       \* earlier term) follow.
       /\ role' = [role EXCEPT ![j] = IF m.term = term THEN "follower" ELSE @]
       /\ IF ok
          THEN /\ log' = [log EXCEPT ![j] = newLog]
               /\ commitIndex' = [commitIndex EXCEPT ![j] = Max(@, Min(m.commit, last))]
               /\ ConsumeAndSend(m, [Msg("aep", term, j, m.src) EXCEPT
                                       !.success = TRUE, !.match = match, !.seq = m.seq])
          ELSE /\ UNCHANGED <<log, commitIndex>>
               /\ ConsumeAndSend(m, [Msg("aep", term, j, m.src) EXCEPT !.seq = m.seq])
       /\ UNCHANGED <<votesGranted, leaderVars, committed, commitTerm, served, readCount, restarts>>

\* Only a reply of the leader's term updates what the leader knows. A success moves matchIndex and the read acknowledgement
\* only forward; a failure backs nextIndex off, never below matchIndex + 1.
HandleAppendReply(m) ==
    LET i == m.dst
        j == m.src
        mine == role[i] = "leader" /\ m.term = currentTerm[i]
    IN /\ m.type = "aep"
       /\ NewTerm(i, m.term)
       /\ IF mine
          THEN IF m.success
               THEN /\ matchIndex' = [matchIndex EXCEPT ![i][j] = Max(@, m.match)]
                    /\ nextIndex' = [nextIndex EXCEPT ![i][j] = Max(@, m.match + 1)]
                    /\ readAck' = [readAck EXCEPT ![i][j] = Max(@, m.seq)]
               ELSE /\ nextIndex' = [nextIndex EXCEPT ![i][j] = Max(matchIndex[i][j] + 1, @ - 1)]
                    /\ UNCHANGED <<matchIndex, readAck>>
          ELSE UNCHANGED <<nextIndex, matchIndex, readAck>>
       /\ Consume(m)
       /\ UNCHANGED <<log, commitIndex, votesGranted, seq, reads, committed, commitTerm, served, readCount, restarts>>

\* The leader commits an entry of its term that a majority holds, by what
\* replies told it; it counts its own log.
AdvanceCommit(i) ==
    /\ role[i] = "leader"
    /\ \E n \in (commitIndex[i] + 1)..Len(log[i]) :
        /\ log[i][n].term = currentTerm[i]
        /\ Majority({i} \cup {j \in Server : matchIndex[i][j] >= n})
        /\ commitIndex' = [commitIndex EXCEPT ![i] = n]
        /\ committed' = [k \in 1..MaxLogLen |->
             IF k <= n /\ committed[k] = Nil THEN log[i][k] ELSE committed[k]]
        /\ commitTerm' = [k \in 1..MaxLogLen |->
             IF k <= n /\ committed[k] = Nil THEN currentTerm[i] ELSE commitTerm[k]]
    /\ UNCHANGED <<currentTerm, votedFor, log, role, votesGranted, leaderVars, msgs, served,
                   readCount, restarts>>

-----------------------------------------------------------------------------
\* Reads. mustSee is how many entries were committed (so acknowledged) when
\* the read arrived: a linearizable read must reflect all of them.

StartRead(i) ==
    /\ role[i] = "leader"
    /\ readCount < MaxReads
    /\ seq[i] <= MaxSeq
    /\ reads' = [reads EXCEPT ![i] = @ \cup
         {[term |-> currentTerm[i], barrier |-> seq[i], target |-> Len(log[i]), mustSee |-> CommittedLen]}]
    /\ seq' = [seq EXCEPT ![i] = @ + 1]
    /\ readCount' = readCount + 1
    /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                   nextIndex, matchIndex, readAck, msgs, committed, commitTerm, served, restarts>>

ServeRead(i) ==
    \E r \in reads[i] :
        /\ role[i] = "leader"
        /\ r.term = currentTerm[i]
        /\ commitIndex[i] > 0 /\ log[i][commitIndex[i]].term = currentTerm[i]
        /\ commitIndex[i] >= r.target
        /\ \/ Bug("no_read_barrier")
           \/ Majority({i} \cup {j \in Server :
                 IF Bug("stale_read_acks") THEN readAck[i][j] > 0 ELSE readAck[i][j] >= r.barrier})
        /\ reads' = [reads EXCEPT ![i] = @ \ {r}]
        /\ served' = served \cup {[mustSee |-> r.mustSee, state |-> SubSeq(log[i], 1, r.target)]}
        /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted,
                       nextIndex, matchIndex, readAck, seq, msgs, committed, commitTerm, readCount, restarts>>

-----------------------------------------------------------------------------
\* Faults.

\* Term, vote and log survive; everything else is lost. The sequence counter
\* starts again: miniraft keeps it in memory.
Restart(i) ==
    /\ restarts < MaxRestarts
    /\ role' = [role EXCEPT ![i] = "follower"]
    /\ commitIndex' = [commitIndex EXCEPT ![i] = 0]
    /\ votesGranted' = [votesGranted EXCEPT ![i] = {}]
    /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> 1]]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
    /\ readAck' = [readAck EXCEPT ![i] = [j \in Server |-> 0]]
    /\ seq' = [seq EXCEPT ![i] = 1]
    /\ reads' = [reads EXCEPT ![i] = {}]
    /\ restarts' = restarts + 1
    /\ UNCHANGED <<currentTerm, votedFor, log, msgs, committed, commitTerm, served, readCount>>

Drop(m) ==
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<currentTerm, votedFor, log, role, commitIndex, votesGranted, leaderVars,
                   committed, commitTerm, served, readCount, restarts>>

Next ==
    \/ \E i \in Server : \/ Timeout(i) \/ BecomeLeader(i) \/ ClientWrite(i)
                         \/ AdvanceCommit(i) \/ StartRead(i) \/ ServeRead(i) \/ Restart(i)
    \/ \E i, j \in Server : SendRequestVote(i, j) \/ SendAppendEntries(i, j)
    \/ \E m \in msgs : \/ HandleRequestVote(m) \/ HandleVoteReply(m)
                       \/ HandleAppendEntries(m) \/ HandleAppendReply(m) \/ Drop(m)

Spec == Init /\ [][Next]_vars

MsgConstraint == Cardinality(msgs) <= MaxMsgs
Symmetry == Permutations(Server)

-----------------------------------------------------------------------------
\* Safety.

ElectionSafety ==
    \A i, j \in Server :
        (role[i] = "leader" /\ role[j] = "leader" /\ currentTerm[i] = currentTerm[j]) => i = j

\* Every server's committed prefix agrees with the history.
CommittedNeverChange ==
    \A i \in Server : \A n \in 1..commitIndex[i] : n <= Len(log[i]) /\ log[i][n] = committed[n]

\* A leader holds every entry committed in a term before its own. The test is
\* the term in which the entry was committed, not the entry's own term: a
\* leader of a stale term can outlive a newer leader that commits an entry
\* of a term older than the stale one.
LeaderCompleteness ==
    \A i \in Server : role[i] = "leader" =>
        \A n \in 1..MaxLogLen :
            (committed[n] # Nil /\ commitTerm[n] < currentTerm[i]) =>
                n <= Len(log[i]) /\ log[i][n] = committed[n]

LogMatching ==
    \A i, j \in Server : \A n \in 1..MaxLogLen :
        (n <= Len(log[i]) /\ n <= Len(log[j]) /\ log[i][n].term = log[j][n].term) =>
            SubSeq(log[i], 1, n) = SubSeq(log[j], 1, n)

\* A served read saw a committed state, and every write acknowledged before
\* the read arrived.
ReadsLinearizable ==
    \A r \in served :
        /\ Len(r.state) >= r.mustSee
        /\ \A n \in 1..Len(r.state) : r.state[n] = committed[n]

TypeOK ==
    /\ \A i \in Server : role[i] \in {"follower", "candidate", "leader"}
    /\ \A i \in Server : \A j \in Server : matchIndex[i][j] <= MaxLogLen
=============================================================================
