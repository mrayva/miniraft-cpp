# Committed compaction certificate (design, not implemented)

## Problem

A leader compacts only after every other active voter has told it, in the
current term, that it can install a snapshot. That knowledge lives in the
leader's volatile peer state, which every election rebuilds empty. A voter that
is down across an election therefore blocks compaction, on the leader and on
every follower, until it returns or is removed through joint consensus. The log
grows without bound meanwhile. A three-node SQL test cluster reproduced this:
after an election with one voter stopped, the leader logged "Compaction requires
every active voter to advertise InstallSnapshot support" on every attempt.

## What compaction requires today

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
| Voter count, then per voter | ID, `InstallSnapshot`, `ApplicationSnapshotInstall`, `MaxSnapshotBytes` (64 KiB units) |
| Checksum | CRC32 over the above, as other control records use |

It lists every voter of that configuration, including the leader itself, and is
issued only when all of the current rules (1 to 4) hold for every voter. A
voter whose facts are unknown is never written into a certificate.

### Carrier

The certificate is its own log entry kind, `TLogEntry::ECompactionCertificate`
(the next free flag bit), with the fields above as its payload. Compatibility
with earlier releases is not required, so every node in a cluster understands
it and no capability negotiation is needed. The flag must be accepted
everywhere entry flags are checked, and treated as Raft metadata that never
reaches the application:

- append validation (`TRaft::ValidateAppendConfiguration`) decodes and checks it;
- `TRequestProcessor::ProcessCommitted` advances `LastAppliedIndex` past it, as
  it does for stubs and configuration entries;
- durable and legacy recovery (`durable.cpp`, `persist.cpp`) and configuration
  scans (`configuration.cpp`) accept it;
- the idempotency entry decoders keep rejecting it as a reserved flag.

### Issuing

A leader appends a certificate when, in its current term:

- the committed configuration is stable and has no uncommitted successor;
- rules 1 to 4 hold for every voter from fresh responses; and
- either no certificate for this configuration is committed, or the facts
  differ from the newest committed one.

It does not need to repeat an unchanged certificate except to carry it forward
(below).

### Using it

When computing readiness, the leader uses fresh current-term facts for every
voter that has them. For a voter without fresh facts, it may use the newest
committed certificate whose configuration index and term equal the current
committed configuration. Size uses the certified limit for such voters.

Fresh facts always win, and they can only make the result more conservative: a
voter that returns advertising no snapshot support, no application restore, or
a smaller limit replaces the certificate's entry for that voter. A leader never
issues or carries forward a certificate that contradicts fresh facts.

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

### Keeping it across compaction

A certificate is only useful while it is in the log, and compaction removes
entries. Two options:

- **A. Carry forward in the log (recommended).** Before a leader compacts past
  the newest certificate, it appends a copy (same facts, its own term as the
  entry term, ObservedTerm unchanged) and waits for it to commit. Every node's
  compaction boundary is clamped to stay below its newest committed
  certificate, so the retained suffix always holds one. No snapshot or storage
  format changes. Cost: one small entry per compaction, a clamp in
  `CompactShared`, and the leader must commit the copy before compacting.
- **B. Store it in snapshot metadata.** Cleaner conceptually, and compatibility
  no longer constrains it, but it still needs a new version of each stable
  snapshot format that can carry it (there are 21 `MRFTS` magic values across
  stable, joint and streamed variants), plus durable sidecar and transfer
  handling. Much larger.

With A, a node that installs a snapshot whose retained suffix has no
certificate simply falls back to today's rules.

### Failure behaviour

Everything new fails towards today's behaviour:

- no certificate, or one for another configuration: ignored;
- a malformed certificate: rejected by append validation like any malformed
  entry, and by recovery as corruption;
- a leader change before a carried-forward copy commits: the previous copy is
  still in the suffix because of the clamp.

## Remaining risk

A voter downgraded while offline to a binary that cannot install snapshots, or
restarted with a smaller limit, is stranded when it returns: the leader compacted
on the strength of its certificate. Since `ad98a16` this is visible rather than
silent: the leader logs the oversized or unsupported peer once per snapshot and
keeps probing it, so it stays a follower and the leader learns its real limits.
Recovery is to upgrade it, raise its limit, or wipe it and re-add it as a learner.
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

Deterministic `TCluster` cases in `test/test_compaction.cpp`:

1. A voter stops after a certificate commits; an election follows; the new
   leader compacts and sends followers a barrier. Today this test fails.
2. The voter returns advertising no snapshot support or a smaller limit; the
   leader stops using its certified entry and blocks or lowers the limit.
3. A membership change commits; the old certificate is ignored until every
   voter acknowledges the new configuration.
4. Repeated compactions carry the certificate forward; after each, the newest
   committed certificate is still retained, on the leader and on followers.
5. A leader crash between appending a carried-forward copy and its commit; the
   next leader still finds a certificate.
6. A certificate for another configuration is ignored; a malformed one is
   rejected by append validation and by durable recovery.
7. Durable restart of every node keeps the certificate usable.
8. The application never sees a certificate entry, and idempotency decoders
   still reject the flag.
9. Expiry: with a limit of 2, the certificate still counts two terms after it
   was observed and not three; carrying it forward does not reset its age, and
   a fresh certificate does. A limit of 0 keeps today's behaviour.

Plus a live check with the SQL example: stop a voter across an election and
confirm the leader compacts.

## Open questions

Settled: earlier releases do not need to interoperate, so the certificate is a
dedicated entry kind rather than a payload in a stub entry; and certificates
expire after a number of terms (see "Expiry").

1. Should followers use committed certificates directly, without a barrier?
   This design keeps them on the barrier to limit the change.
