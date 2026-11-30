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
| Voter count, then per voter | ID, `InstallSnapshot`, `ApplicationSnapshotInstall` (flag bits), `MaxSnapshotBytes` |
| Checksum | CRC32 over the above, as other control records use |

Integers are little-endian. Decoding rejects an unknown version or flag bit, a
voter list that is empty, too long or not strictly increasing, an ObservedTerm
later than the entry's term, trailing bytes and a checksum mismatch.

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

### Keeping it across compaction

A certificate is only useful while it is in the log, and compaction removes
entries. Each node keeps the newest committed certificate in memory
(`TRaft::GetNewestCompactionCertificate()`), scanning newly committed entries,
and finishes that scan before any snapshot (its own or one from the leader)
hides the prefix, so compaction does not make it forget one. To survive restarts, the leader
writes a new certificate after each compaction that removed the previous one:
fresh if every voter answered in this term, otherwise a copy of the usable one
with its ObservedTerm unchanged. The log therefore normally holds a certificate
just after the leader's snapshot. No snapshot or storage format changes.

The first draft instead clamped compaction to stay below the newest certificate.
That cannot work: a node snapshots at its application's last applied index, and
a certificate is applied as soon as it commits. Storing the certificate in
snapshot metadata was the other option; it needs a new version of each stable
snapshot format that can carry it (there are 21 `MRFTS` magic values), plus
durable sidecar and transfer handling.

The window this leaves: memory does not survive a restart, and a restarted node
finds only certificates after its snapshot. A follower compacts at its own
applied index, which normally passes the leader's latest copy, so a follower
that restarts after compacting usually holds no certificate until the leader
compacts again and writes the next copy. The same applies to every node if the
leader stops after compacting and before its copy commits. Such a node, once
leader, falls back to the rules before this change until it hears from every
voter in its term and writes a fresh certificate
(`test_restart_after_compacting_past_the_certificate_falls_back`). Closing the
window needs the certificate to be stored with the snapshot; see "Closing the
restart window".

### Failure behaviour

Everything new fails towards today's behaviour:

- no certificate, an expired one, or one for another configuration or voter
  set: ignored;
- a malformed certificate: refused by `TRaft::Append` and by followers;
- a leader change before a new certificate commits: the previous one is still
  usable from the log or from memory, unless the nodes restarted after
  compacting past it.

## Closing the restart window (proposal, not implemented)

The fix is to store the newest committed certificate at or below the snapshot
index together with the snapshot, and to seed `TRaft`'s in-memory certificate
from it when a node starts. Earlier releases need not interoperate, so neither
option below needs capability negotiation. There are two ways to do it.

### Option A: in the snapshot image

Add the certificate to `TSnapshot` and its encoding, so that every path that
moves a snapshot carries it: local compaction, InstallSnapshot transfer,
manifest transfer, and both durable stores' sidecars.

What changes:

- `miniraft/snapshot.h` and `.cpp`: a `TSnapshot` field, kept by
  `operator==`, `SnapshotMetadataOnly`, `PreserveStableSnapshotIdentity` and
  `Validate`; `EncodeSnapshotMetadata` and `DecodeSnapshotImpl` write and read
  it. `CaptureSnapshot` fills it from
  `TRaft::GetNewestCompactionCertificate()`.
- Format identifiers. A format is named by its 8-byte magic, and the 22
  `MRFTS001` to `MRFTS022` values are combinations of configuration kind
  (legacy, stable or joint), lineage or history size (none, lineage, 32, 256 or
  1024 transitions) and streamed or not. An optional certificate doubles that
  to 44 magics. Alternatively, one new versioned container (for example
  `MRFTS100`) could carry those choices as flag bits plus optional sections.
  The second is cleaner but rewrites the encoder and decoder.
- `miniraft/raft.cpp`: `IsSupportedSnapshotMagicPrefix` and
  `SnapshotNeedsJointElectionFence` list every magic and need the new ones.
  `CreateInstallSnapshot` keeps one cached encoding per history limit, so no
  new cache is needed. The constructor and the snapshot install path seed the
  in-memory certificate.
- `miniraft/durable.cpp` and `miniraft/persist.cpp`: no format change. The
  sidecars store the encoded snapshot, or only its metadata when an application
  generation is used, and both go through the same encoder. The size-checked
  minimum image (44 bytes) is unaffected.
- Tests that assert magics or exact encoded sizes: `test_configuration.cpp`
  (28 references), `test_compaction.cpp` (9), `test_snapshots.cpp` (7) and
  `test_learners.cpp` (6).

A snapshot from the leader also brings its certificate with it, so a follower
does not depend on the leader's next copy. With this option, carrying copies
forward after compaction could be dropped.

### Option B: in each node's storage, beside the snapshot boundary

Leave snapshot images alone. When a node installs a snapshot, it hands its
newest certificate to storage, and storage persists the encoded entry
atomically with the snapshot boundary.

What changes:

- `IState` (`miniraft/state.h`): the three `InstallRaftSnapshot` overloads
  take an optional certificate entry, and a new getter returns it.
  `TState` keeps it in memory.
- `miniraft/durable.cpp`: a new snapshot record version after
  `MRFTD008` (`ApplicationGenerationMagic`), written and recovered with the
  boundary, and the corresponding updates to `test_durable.cpp` (16 references
  to `MRFTD` and `MRFTL` magics).
- `miniraft/persist.cpp`: `MRFTL007` metadata after `MRFTL006`, plus
  `test_persist_recovery.cpp` (13 references).
- `miniraft/raft.cpp`: pass the certificate at both `InstallRaftSnapshot`
  calls and seed from storage in the constructor.

A follower that installs the leader's snapshot persists only the certificate
it had already seen. The leader's next copy, written after its compaction,
still brings the newest one. Leaders keep carrying copies forward.

### Recommendation

Option B. It closes the restart window with two storage version bumps and an
`IState` change, and touches no wire or snapshot format. Option A is
structurally nicer, since a snapshot would describe all Raft state through its
index, but its cost is the snapshot format: 22 more magics or a new container.
The only additional gap it closes is a follower that installs a snapshot and
restarts before the leader's next copy commits. Choose A if the snapshot format
is going to be reworked anyway.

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
7. Durable restart of every node keeps the certificate usable; a restart
   after every node compacted past it, before a copy committed, falls back and
   recovers once every voter answers.
8. The application never sees a certificate entry, and idempotency decoders
   still reject the flag.
9. Expiry: at exactly its age limit the certificate still counts, and one term
   past it it does not; carrying it forward does not reset its age, and a fresh
   certificate does. Once every voter answers again after expiry, the leader
   renews it without waiting for a compaction. (A limit of 0 is covered by
   test 1.)

Existing tests that assert exact log indices run with certificates disabled
(`CompactionCertificateMaxTermAge = 0`), since a certificate after compaction
shifts later indices.

Live check with the SQL example: five durable nodes compacting every 20
entries; one follower and then the leader are stopped; the new leader moved its
snapshot from index 61 to 124 and the remaining followers compacted through its
barrier, with no "requires every active voter" refusals. Stopping the same two
nodes before the cluster had ever compacted, the new leader compacted from 0 to
69 and the followers to 68.

## Decisions

- Earlier releases do not need to interoperate, so the certificate is a
  dedicated entry kind rather than a payload in a stub entry.
- Certificates expire after a number of terms (see "Expiry").
- Followers stay on the leader's barrier rather than using committed
  certificates directly.
