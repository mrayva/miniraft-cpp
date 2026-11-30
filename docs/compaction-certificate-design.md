# Committed compaction certificate

Implemented in `miniraft/compaction_certificate.{h,cpp}` and `TRaft`. Where the
implementation differs from the first draft, this document describes what was
built and says why.

## Problem

A leader compacts only after every other active voter has told it, in the
current term, that it can install a snapshot. That knowledge lives in the
leader's volatile peer state, which every election rebuilds empty. A voter that
is down across an election therefore blocks compaction, on the leader and on
every follower, until it returns or is removed through joint consensus. The log
grows without bound meanwhile. A three-node SQL test cluster reproduced this:
after an election with one voter stopped, the leader logged "Compaction requires
every active voter to advertise InstallSnapshot support" on every attempt.

## What compaction required before

`TRaft::CheckCompactionMembershipReadiness()` (`miniraft/raft.cpp`) and
`CompactShared()` require, for each remote active voter:

1. an AppendEntries response in the current term advertising
   `SupportsInstallSnapshot`;
2. the same for `SupportsApplicationSnapshotInstall`;
3. at a membership-bearing boundary (committed configuration index above zero),
   `CommitAckIndex` at or above that configuration index;
4. a snapshot no larger than the smallest advertised `MaxSnapshotBytes`; a voter
   with no capability record counts as the 64 MiB legacy limit.

A follower instead needs a current-term configuration barrier from the leader,
which the leader sends only when it has the same per-voter facts
(`MaybeDistributeConfigurationBarrier`).

These rules protect a returning voter, not committed data. If the prefix it
needs is compacted and it cannot install the snapshot (an older binary without
snapshot or application restore support, a smaller size limit, or no knowledge
of the committed configuration), it stays a voter that can never catch up, and
the cluster has silently lost a replica's worth of fault tolerance. Binding the
facts to the current term makes a new leader re-learn them instead of trusting
another leader's memory. The main scenario guarded against is a rolling upgrade
or downgrade.

## Goal

Let a leader, and through its barrier the followers, compact while a voter that
was previously known to be capable is unreachable, without weakening the
protection for anything the leader can currently observe.

Non-goals: compacting during a joint configuration; compacting after a
membership change that the down voter never acknowledged (removing it first
remains the remedy, as `docs/compaction.md` describes); protecting against a
voter that is downgraded while offline (see "Remaining risk").

## Design

### The certificate

A certificate records, for one committed stable configuration, facts the leader
observed directly in one term:

| Field | Meaning |
|---|---|
| Version | 1, so later versions can extend the record |
| ConfigurationIndex, ConfigurationTerm | The committed stable configuration it applies to (0, 0 for the initial voter set) |
| ObservedTerm | The leader term in which the facts were observed |
| Voter count, then per voter | ID, flag bits `InstallSnapshot`, `ApplicationSnapshotInstall`, `IdempotentLogEntries`, `IdempotencyControlEntries`, then `MaxSnapshotBytes` |
| Checksum | CRC32 over the above, as other control records use |

Integers are little-endian. Decoding rejects an unknown version or flag bit, a
voter list that is empty, too long or not strictly increasing, an ObservedTerm
later than the entry's term, trailing bytes and a checksum mismatch.

It lists every voter of that configuration, including the leader itself, and is
issued only when all of the current rules (1 to 4) hold for every voter. A
voter whose facts are unknown is never written into a certificate.

The two idempotent bits record whether each voter advertised idempotent log
and idempotency control entries when the facts were observed (control implies
log entries). `TRaft::CanAppendIdempotentLogEntries` and
`CanAppendIdempotencyControlEntries` accept a voter that has not answered in
the current term if the usable certificate sets its bit, so a voter that is
down across an election no longer blocks idempotent writes; a current answer
still takes precedence, and learners always need one. Certificates written
before the bits existed decode with both clear and vouch for nothing.
`test_certificate_lets_new_leader_append_idempotent_entries_while_a_voter_is_down`
and `test_compaction_certificate_idempotent_bits` cover both.

### Carrier

The certificate is its own log entry kind, `TLogEntry::ECompactionCertificate`
(the next free flag bit), with the fields above as its payload. Compatibility
with earlier releases is not required, so every node in a cluster understands
it and no capability negotiation is needed. The flag must be accepted
everywhere entry flags are checked, and treated as Raft metadata that never
reaches the application:

- `TRaft::Append` and followers' append validation
  (`TRaft::ValidateAppendConfiguration`) decode and check it, so a malformed one
  is never proposed and never accepted;
- `TRequestProcessor::ProcessCommitted` advances `LastAppliedIndex` past it, as
  it does for stubs;
- the trusted-history checks in `durable.cpp` and `persist.cpp`, and
  configuration scans (`configuration.cpp`), accept it;
- the idempotency encoders keep rejecting it as a reserved flag.

Ordinary recovery does not decode entry contents for any entry kind; the durable
store's log checksum detects on-disk corruption.

### Issuing

A leader writes a certificate on a tick in two cases:

- its storage can compact and no usable certificate covers the committed
  configuration: none has been written yet, the configuration changed, or the
  last one expired; or
- it has compacted, and its snapshot index has reached or passed its newest
  committed certificate, which the compaction therefore removed.

In both cases it also requires that:

- there are at least two voters (a sole voter has no one to vouch for);
- the committed configuration is stable and has no uncommitted successor;
- an entry from the current term has committed; and
- no certificate it appended earlier in the term is still uncommitted.

If rules 1 to 4 hold for every voter from this term's responses, it writes a
certificate of those facts with ObservedTerm set to the current term. Otherwise,
after a compaction, it carries the usable certificate forward (below); in the
first case it writes nothing and tries again on a later tick.

A cluster that can compact therefore writes one certificate soon after it
starts, one after each membership change, and one every
`CompactionCertificateMaxTermAge` terms at most, plus one after each compaction.
A voter that goes down before the cluster's first compaction is covered too.

An earlier draft issued a certificate every term, which added an entry per
election to every cluster. A later version issued one only after compaction,
which left a voter that went down before the first compaction blocking it.

### Using it

When computing readiness, the leader uses fresh current-term facts for every
voter that has them. For a voter without fresh facts, it may use the newest
committed certificate whose configuration index and term equal the current
committed configuration. Size uses the certified limit for such voters.

Fresh facts always win, even when they report less: a voter that returns
advertising no snapshot support, no application restore, or a smaller limit
replaces the certificate's entry for that voter. A snapshot the voter rejects
counts as a fresh answer of "no support" until the capability probe replaces
it; before this change the rejection cleared the record, which would have let
the certificate vouch for the peer that had just refused.

Rule 3 is satisfied for a certified voter, since the certificate is issued only
when every voter has acknowledged that configuration. After any membership
change, the certificate no longer matches the committed configuration and is
ignored until a new one can be issued from fresh facts.

The leader's configuration barrier uses the same combined facts, so followers
can compact under the existing barrier rules; the barrier message is unchanged.

### Expiry

A certificate counts only while `CurrentTerm - ObservedTerm` is at most
`TLogLimits::CompactionCertificateMaxTermAge`. Once it has expired, every voter
it covers needs fresh facts again, so a voter that stays down for that many
elections blocks compaction as it does today, and an operator decides whether
to wait or remove it through joint consensus.

The age is counted in terms because terms are the only clock all replicas
agree on; wall time differs between nodes and would make the decision depend on
which node is leader. ObservedTerm is copied unchanged when a certificate is
carried forward, so carrying it forward does not extend its life. A new
certificate, issued from fresh facts, starts a new age.

The default is 8 terms. A cluster with frequent elections uses them up faster,
which errs towards blocking. Zero disables certificates and keeps today's
behaviour. The limit is local configuration, so nodes may differ; each applies
its own limit when it is leader. A leader applies the same limit when building
its barrier, so followers inherit the leader's decision.

### Keeping it across compaction and restarts

A certificate is only useful while a node can find it, and compaction removes
log entries. Three things keep it:

- **Memory.** Each node keeps the newest committed certificate in memory
  (`TRaft::GetNewestCompactionCertificate()`), scanning newly committed entries.
  It finishes that scan before any snapshot (its own or one from the leader)
  hides the prefix.
- **Storage.** When a node installs a snapshot, it passes the newest
  certificate at or below the snapshot index to
  `IState::InstallRaftSnapshot`, and storage persists it atomically with the
  snapshot boundary (`TSnapshotCompactionCertificate`). On start, `TRaft` seeds
  its memory from `IState::GetSnapshotCompactionCertificate()`. `TState` keeps
  it in memory, `TDurableState` in its MRFTD009 manifest and `TDiskState` in
  MRFTL007 metadata. A backend without support drops it.
- **The log.** After each compaction that removed the newest certificate, the
  leader writes a new one: fresh if every voter answered in this term, otherwise
  a copy of the usable one with its ObservedTerm unchanged. Followers that
  install the leader's snapshot get the newest certificate from that copy, since
  they store only the certificate they had already seen.

The first draft instead clamped compaction to stay below the newest certificate.
That cannot work: a node snapshots at its application's last applied index, and
a certificate is applied as soon as it commits.

A narrow window remains. A follower installs the leader's snapshot, which covers
a certificate the follower never saw, and restarts before the leader's next copy
commits. It then holds an older certificate or none, and if it becomes leader
while a voter is down, it falls back to the rules before this change until it
hears from every voter. Once every voter answers it writes a fresh certificate;
if the old leader carries on instead, the follower holds the copy once it
arrives. `test_snapshot_install_then_restart_before_copy_falls_back_to_old_rules`
covers both outcomes. Losing the window costs liveness of compaction only, never
safety.

### Failure behaviour

Everything new fails towards today's behaviour:

- no certificate, an expired one, or one for another configuration or voter
  set: ignored;
- a malformed certificate: refused by `TRaft::Append` and by followers; a
  malformed stored one fails storage recovery, as other corrupt metadata does;
- a leader change before a new certificate commits: the previous one is still
  usable from the log, memory or storage.

### Where it is stored

Storing the certificate inside the snapshot image was the alternative. It would
cover the narrow window above too, but it changes the snapshot format: the 22
`MRFTS001` to `MRFTS022` magics combine configuration kind, history size and
streaming, so an optional certificate needs 22 more, or one new versioned
container. Every magic list in `miniraft/raft.cpp` and about 50 test references
would change. Storing it beside the boundary needed two storage versions and an
`IState` change, and no wire or snapshot format change. Both storage formats add
the certificate at the end, so every earlier field keeps its offset.

## Remaining risk

A voter downgraded while offline to a binary that cannot install snapshots, or
restarted with a smaller limit, is stranded when it returns: the leader compacted
on the strength of its certificate. Since `ad98a16` this is visible rather than
silent: the leader logs the oversized or unsupported peer once per snapshot and
keeps probing it, so it stays a follower and the leader learns its real limits.
Recovery is to upgrade it, raise its limit, or wipe it and re-add it as a learner.
`test_voter_shrunk_offline_is_probed_not_sent_a_snapshot` covers the smaller
limit: one report, heartbeats and no snapshot chunks, then a transfer once the
limit is raised.
This matches the existing contract that downgrading a peer during a barrier is not
supported, and must be documented in `docs/compaction.md`.

## Alternatives considered

- **Per-node durable certificate** (each node persists the last barrier it
  received). Needs a storage format change, and a node that was down when the
  barrier went out cannot use it if it later becomes leader.
- **Operator override** (assume a voter capable, or compact without it). Small,
  but unsafe when misused; removing the voter through joint consensus already
  covers the deliberate case.
- **Assume capability after a timeout.** Unsafe.

## Tests

Deterministic `TCluster` cases in `test/test_compaction.cpp` (tests 3 and 7 use
`TDurableState`, which live membership changes need):

1. A voter stops after a certificate commits; an election follows; the new
   leader compacts and sends followers a barrier. With certificates disabled the
   same schedule stays blocked. A second case stops the voter before the
   cluster has ever compacted.
2. The voter returns advertising no snapshot support or a smaller limit; the
   leader stops using its certified entry and blocks or lowers the limit.
3. A membership change commits; the old certificate is ignored until every
   voter acknowledges the new configuration.
4. Repeated compactions carry the certificate forward; after each, the newest
   committed certificate is still retained, on the leader and on followers.
5. A leader crash between appending a carried-forward copy and its commit; the
   next leader still finds a certificate.
6. Encoding round trips and every corruption is detected; a certificate for
   another configuration is ignored; a malformed one is refused by
   `TRaft::Append` and by followers.
7. Durable restart of every node keeps the certificate usable, also after
   every node compacted past it before a copy was written, for both
   `TDurableState` and `TDiskState`; a corrupt stored certificate fails
   recovery.
8. The application never sees a certificate entry, and idempotency decoders
   still reject the flag.
9. Expiry: at exactly its age limit the certificate still counts, and one term
   past it it does not; carrying it forward does not reset its age, and a fresh
   certificate does. Once every voter answers again after expiry, the leader
   renews it without waiting for a compaction. (A limit of 0 is covered by
   test 1.)
10. The restart window: a voter that never saw the certificate installs the
    leader's snapshot covering it and restarts before the copy reaches it. It
    holds none; as leader with a voter down it falls back to the per-term rules
    and certifies afresh once every voter answers, and if the old leader carries
    on it holds the copy once that commits
    (`test_snapshot_install_then_restart_before_copy_falls_back_to_old_rules`).
11. Seeded schedules (`test_generated_voter_outages_across_elections_with_certificates`):
    eight seeds over three to five voters stop and restart voters across
    elections while every node compacts whenever it may, on both `TDurableState`
    and `TDiskState`. A restarted voter is reopened from disk and must recover
    the same stored certificate; every voter converges and reads every write.
12. Upgrades: `MRFTD008` and `MRFTL006` stores recover without a certificate and
    are rewritten byte for byte as `MRFTD009` and `MRFTL007` on the next commit
    (`test/test_durable.cpp`, `test/test_persist_recovery.cpp`).

Existing tests that assert exact log indices run with certificates disabled
(`CompactionCertificateMaxTermAge = 0`), since a certificate after compaction
shifts later indices.

Both examples accept `--compaction-certificate-max-term-age TERMS` (0 disables
certificates); `test/smoke_kv_checkpoints.py` checks its validation.
`test/smoke_sql_certificate_outage.py` (CTest `test_sql_certificate_outage_cli`,
Linux with SQLite) runs five durable SQL servers:

- the leader and one follower stop; the new leader compacts past 60 new writes
  with no "requires every active voter" refusal;
- the three survivors restart from disk with the other two still down; the next
  leader compacts again;
- the same outage with certificates disabled leaves the new leader refusing.

With real processes the leader appends the carried-forward copy as soon as it
compacts, so a copy is always in the log when a node stops: the restart phase
passed with the storage seed disabled too. The storage-only path and the
restart window are reachable only from the deterministic tests (7, 10, 11).

## Decisions

- Earlier releases do not need to interoperate, so the certificate is a
  dedicated entry kind rather than a payload in a stub entry.
- Certificates expire after a number of terms (see "Expiry").
- Followers stay on the leader's barrier rather than using committed
  certificates directly.
- The newest certificate is stored beside each node's snapshot boundary
  (MRFTD009, MRFTL007), not inside the snapshot image.
