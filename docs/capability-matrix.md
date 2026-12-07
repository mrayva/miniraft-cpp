# Current membership, snapshot and peer authentication capabilities

This page summarizes the current implementation and its operational limits.
It supersedes the milestone-by-milestone status notes where those describe an
earlier stage. Detailed behavior and format compatibility remain in the linked
design notes. This is a capability summary, not a production-readiness claim.

## Membership

| Capability | Available | Requirements and limits |
| --- | --- | --- |
| Stable and joint quorums | Elections, commit advancement and strong-read confirmation use strict majorities of both voter sets while the latest configuration entry in the log is joint, and of the new set once its stable successor is appended. | Every voter in the proposed stable set, including retained and added voters, must advertise joint-consensus support in a current-term AppendEntries response. Removed old voters still count toward the old-set majority, but need not be online or advertise features to start removal. Endpoints for both sets remain required until the stable successor commits. See [joint quorum](joint-quorum.md) and [live membership](configuration-entries.md). |
| Add or remove voters | `ProposeJointConfiguration()` starts a transition; after it commits, `FinalizeConfiguration()` commits the stable successor. Overlapping and disjoint voter sets are supported. | Live transitions require `TDurableState` or versioned `TDiskState` metadata with a persisted original voter binding and commit index, a current-term committed entry, and endpoints on every replica for the active and proposed voters. New voters must first be staged as learners and acknowledge the leader's promotion boundary (`LearnerPromotionBoundary()`). Existing split-format stores need trusted voter and commit baselines before startup. The full-history binding path accepts retained configuration entries and compacted snapshots only when their history proves continuity from the supplied original voter set. See [online learner staging](online-learner-staging.md) and [trusted legacy voter binding](trusted-legacy-voter-binding.md). |
| Remove the current leader | A bounded leadership transfer can move leadership to a caught-up voter in the new set after the joint entry commits. The same transfer also moves leadership between voters of a committed stable configuration, and election priorities (`TLogLimits::ElectionPriority`) make a leader yield to a reachable higher-priority voter. | The target must be in the new voter set and must still win the active joint quorum. A leader whose target has not caught up stops accepting client writes for up to one election timeout until it does. See [leadership transfer](leadership-transfer.md). |
| Endpoint rollout and readiness | Readiness reports local missing targets, leader-observed learner acknowledgements, capability gaps for joint consensus, storage snapshot installation and application snapshot restore, and transition log capacity. Learner catch-up requires an acknowledgement of the leader's promotion boundary (the later of the committed configuration entry and its first entry of the term) and a successful AppendEntries response within the leadership expiration. Server peer readers follow voter role changes. `TRaftServer::ReplacePeerTarget()` can replace one local outbound endpoint without changing its voter or learner role. | Endpoint registration and replacement are local to each process. Durable KV servers can load the same catalog via `--peer-config`. Linux KV servers can reload learner additions and remote endpoint replacements on `SIGHUP`. Replacement retires the old response reader and discards that peer's progress, acknowledgement, and capability evidence; fresh responses are required. Apply endpoint changes on every replica, check readiness on every replica, and check again on the prospective leader immediately before proposing. Proposed voters must advertise application snapshot restore support; newly added voters must advertise both storage and application InstallSnapshot support. A new leader needs a locally registered learner target and must reestablish its catch-up proof. There is no cluster-wide administrator or rollout API, and the server does not update its own listener address. See [server membership reconciliation](server-membership-reconciliation.md). |
| Membership admin API | A membership request (`TCommandRequest::EMembership`, any node; followers forward it) carries a target voter set, endpoints for added nodes and ids to retire. The leader logs it as a replicated control entry and reconciles towards the newest committed target through learner staging, the joint entry, a draining leadership transfer and finalization; every replica registers the target's endpoints and drops retired ones. `EMembershipStatus` reports the leader, configuration and target. The KV example offers `kv --admin ip:port status | add | remove`. | Admin requests need an authorizer (`TRaftServer::SetMembershipAdminAuthorizer`; KV: `--membership-admin-from`), and forwarded ones trust the forwarding peer, so untrusted networks also need peer authentication. A compare-and-set (`ExpectedConfigurationIndex`) is refused while another change is in flight; `--force` replaces it. Targets survive snapshot installs (the leader re-appends a copy) and restarts (`SetMembershipTargetFile`). Every member must advertise membership target support. See [membership admin API](membership-admin-api-design.md). |
| Retiring a removed peer | A target can be removed after the stable successor commits. Native TCP and sockets with a safe shutdown hook can be retired while I/O unwinds. | Some socket wrappers, including the current raw TLS wrapper, cannot be safely retired after a response reader starts. Keep those endpoints until server shutdown or use the retirable TLS wrapper. |

## Snapshots and recovery

| Capability | Available | Requirements and limits |
| --- | --- | --- |
| Application checkpoints | KV and SQL provide snapshot callbacks and size bounds. On Linux, SQL implements range-readable capture, staged SQLite validation and installation, and an immutable application-generation lifecycle. Its node-local SQLite generation is durably published before Raft atomically records the reference, then activated after Raft publication; recovery verifies and restores it before serving requests. Capture rejects a known over-limit image before retaining its source, and restore validates complete application images. | The core streaming capture and manifest path supports versioned images up to 256 MiB, subject to configured limits and resource budgets; the default per-node limit is 128 MiB. Opt-in large-image mode (`TLogLimits::MaxLargeSnapshotImageBytes`; `kv --large-snapshot-image-bytes`, which needs the staging options) raises the ceiling to 255 GiB (`TSnapshot::MaxLargeBytes`); the nightly linearizability workflow runs it with a 300 MiB image, and the large-snapshot design's exit test, a 64 GiB image, has not been run. KV remains capped at or below 128 MiB; SQL source-backed capture and installation can exceed 128 MiB up to the streamed-image ceiling, while its string-based compatibility APIs remain capped below 128 MiB. Another RSM must implement and budget its larger-image validation and restore path. Raft retains a range source directly instead of copying it into a complete payload string; it charges source size by default, while `ISnapshotSourceHeapUsage` lets a source report its retained heap bound. Memory-backed snapshots charge retained string capacity. The same accounting applies to capture and startup recovery. Original formats, `EncodeSnapshot()`, the non-owning `DecodeSnapshot()` view, and legacy chunk RPCs remain capped at 128 MiB; peers without size negotiation retain the 64 MiB limit, and images above 128 MiB require manifest-transfer support. The all-voter compaction barrier certifies the active limit. Legacy applications without a size bound retain the post-capture check. When configured with the application-generation resolver, both durable backends store only snapshot metadata in their Raft sidecars; applications without a generation lifecycle keep the payload there. The dummy application has no snapshot implementation. TRaft::CompactShared() remains synchronous; callers on a poller should use TRaftServer::RunSerializedRaftTask(), which keeps network I/O and timers running while serialized Raft callbacks wait behind the snapshot. See [snapshot foundation](snapshots.md), [SQL snapshots](sql-snapshots.md), and [streamed snapshot design](snapshot-streaming-design.md). |
| Log compaction | `TState`, Linux `TDurableState` and `TDiskState` publish a snapshot with the retained suffix and hide the covered prefix from Raft. `CheckCompactionMembershipReadiness()` reports missing storage and application snapshot-install capabilities, committed-configuration acknowledgements, and follower barrier state, plus whether a follower has received the leader's barrier. | MRFTD009 binds the encoded snapshot length and SHA-256 digest to the manifest. Without an application-generation resolver, the immutable Raft sidecar contains the snapshot payload. With one, either backend validates the referenced generation and stores only snapshot metadata in the sidecar. The reference is atomic with the snapshot boundary, membership metadata, commit index and retained suffix. The SQL example configures this path for both backends and stores immutable per-node SQLite generations beside its database. Ordinary durable tail appends write only new log records and the small manifest; suffix replacement and compaction publish a copy-on-write log generation. Recovery removes matching regular orphan sidecars, log generations and incomplete temps after validating the selected manifest. If a sidecar is present without its manifest, startup rejects fresh initialization rather than risk resetting migrated state. Fresh `TDiskState` snapshot generations compact the active entries file and reclaim the prior generation after metadata publication. MRFTL006 adds the same optional application-generation reference to its metadata; MRFTL001 through MRFTL006 remain readable. MRFTD009 and MRFTL007 also store the newest committed compaction certificate covered by the snapshot, so it survives a restart. A leader blocks compaction until every remote active voter positively advertises storage and application snapshot-install support, in the current term or, for a voter it has not heard from, through a committed compaction certificate of the same configuration that has not expired; a never-certified or explicitly unsupported voter blocks it ([compaction certificates](compaction-certificate-design.md)). At membership-bearing boundaries, every active voter must also acknowledge the committed configuration. Followers, including on the zero-index initial voter baseline, require a current-term all-voter capability barrier. Storage or application snapshot failures can still reject `Compact()` after preflight. Safely remove an offline voter through joint consensus first. See [compaction](compaction.md). |
| InstallSnapshot | Leaders send bounded chunks, stop-and-wait or, to peers advertising `SnapshotTransferWindow` on the manifest transfer, up to 128 ranges in flight, after the target advertises backend and application restore support; followers validate the image, boundary and application payload before durable installation and acknowledgement. `TState`, Linux `TDurableState` and `TDiskState` support installation. | `TDiskState` atomically publishes a compacted entries generation, retained-suffix index and snapshot before switching metadata. The negotiated manifest path supports versioned images up to 256 MiB, subject to configured limits and resource budgets. Legacy complete-image transfer remains capped at 128 MiB; peers without size negotiation are limited to 64 MiB. On Linux, configuring both `SnapshotStagingDirectory` and a stable, per-group-unique `SnapshotStagingNamespace` writes negotiated manifest payload ranges to namespaced files and persists an atomic cursor once per `SnapshotStagingSyncBytes` (4 MiB by default) and at the end of the payload; manifest transfers resume after receiver restart from the last synced batch. Without that configuration, manifest assemblies use budgeted memory and restart from offset zero. Legacy complete-image receives and captures may use anonymous temporary files, but do not resume after restart. In-memory assemblies, covered-boundary prefixes, final decoding, fallback source materialization, retained snapshots and live outgoing InstallSnapshot frames share a 256 MiB snapshot-heap category by default. Outgoing frame leases follow each message holder through custom and built-in transports. Accounted `TRaftServer` inbound and outbound queue buffers use separate categories under the same 1 GiB process root by default, with category limits and reserved headroom. Memory-backed strings are charged by retained capacity. File-backed sources can report zero payload heap use; unmarked sources are charged by size. Staging files have a separate 256 MiB budget. Chunks are capped at 64 KiB. A voter with no positive capability acknowledgement blocks leader compaction until support is advertised or the voter is safely removed. A correlated rejection invalidates cached peer capabilities; the leader probes the compacted boundary with AppendEntries before retrying the image. Custom RSMs default to unsupported and must opt in through `SupportsApplicationSnapshotInstall()` after implementing correct atomic image validation and restore. See [snapshot pin and receive budgets](snapshot-pin-budget.md) and [compaction](compaction.md). |
| Membership-aware recovery | Stable and joint snapshots preserve configuration identity and bounded transition history. Recovery and installation validate the receiver's committed history before accepting membership metadata. | AppendEntries feature bits negotiate lineage support and the 32-, 256- and 1,024-transition MRFTS006/007, MRFTS008/009 and MRFTS010/011 formats. A lineage-capable peer without history support receives predecessor-only MRFTS004/MRFTS005. A peer without lineage receives MRFTS003 stable or MRFTS002 joint identity metadata without transition history. MRFTS002 requires the exact committed joint configuration. MRFTS003 can match a committed stable configuration or complete the stable successor of the receiver's exact committed joint configuration when the sender belongs to the new set. Fresh learners use a separate constrained bootstrap path. These formats cannot recover a stale store across unknown membership changes. A stale store needs an exact trusted anchor within transferred history, and the sender must satisfy voter-set lineage checks. Disjoint or out-of-window history may require a fresh learner baseline or independently verified history. Snapshot CRC and metadata do not authenticate a sender or prove commitment. See [configuration entries](configuration-entries.md) and [durable configuration snapshots](durable-configuration-snapshots.md). |
| Fresh learner bootstrap | An empty learner can install a stable or joint configuration-bearing snapshot and remains a learner afterward. | The learner must have no prior log, commit, snapshot, vote or application progress, and its configured voter set must exactly match the stable set or joint union. Existing voters and nonempty stores require matching committed history. See [online learner staging](online-learner-staging.md). |
| Legacy-store migration | An offline converter plus durable-store and split-store voter-binding CLI modes are available. Both binding modes support dry runs and trusted-history validation; split-store binding requires an explicit commit index. | Old durable and 20-byte `TDiskState` metadata cannot establish the complete original voter set or commit boundary; supply these from independently trusted records. Baseline binding cannot validate retained configuration entries or configuration-bearing snapshots; those need a complete history anchored to the original voters. The offline CLI can bind a split store directly when that history remains available. See [legacy disk-state migration](legacy-disk-state-migration.md) and [trusted legacy voter binding](trusted-legacy-voter-binding.md). |

## Peer authentication and TLS

Authentication is opt-in. Without it a server trusts the IDs that connections claim, as before. The
design, with its open items, is in [peer authentication](peer-authentication-design.md).

| Capability | Available | Requirements and limits |
| --- | --- | --- |
| Mutual TLS | `kv` and `sql` take `--tls-cert`, `--tls-key` and `--tls-ca` (all three). Every connection, between peers and from clients, then needs a certificate verified against that CA in both directions, and plaintext is refused. `kv --client` and `kv --admin` take the same three options, and `sql --client` too. | By default the listener serves clients and peers alike, so every client needs a certificate from the same CA; the client-only listener below separates them. `kv --client --idempotent` does not support TLS. `kv --admin` and the clients check the server's certificate against the CA only, unless `--tls-expect-node` is given. The Raft library itself works with any socket: TLS is chosen by the application. |
| Node identity | A connection's certificate maps to a node ID: by default one `miniraft://<cluster>/node/<id>` URI name (`--tls-cluster-id <cluster>`), so a certificate issued for another cluster that trusts the same CA is refused, or the single Common Name read as a decimal ID (`--tls-identity cn`, with no cluster scope). Outbound connections also check that the remote's ID equals the configured one. | Ambiguous names resolve to nothing: two names in our scheme, a zero, signed or zero-padded ID, an ID above 32 bits, or extra path text. A certificate is accepted as a peer only if its ID is in the configured peers. Embedders use `NPeerIdentity::MakeResolver` and pass the resolver to `TRaftServer`. |
| Required authentication | `EPeerAuthMode::Required`, the last `TRaftServer` constructor argument, makes construction throw unless a resolver is supplied. `kv` and `sql` use it whenever TLS options are given. | The library constructor defaults to `Disabled`, so an embedder must opt in. `kv` and `sql` log one warning at startup when they listen on a non-loopback address (anything but 127.0.0.0/8, `::1` and `localhost`, so `0.0.0.0` and unresolved names count) without TLS. The warning is the only effect: such a server still starts. |
| What a peer connection may do | With a resolver, a Raft message's source ID must equal the authenticated ID, a capability probe needs an authenticated ID, and the forwarding messages (`TForwardedCommandRequest`, the session-forwarded pair and their responses) are accepted only from a configured peer. A client cannot skip the membership admin authorizer by setting `EForwarded`, directly or inside a forwarding envelope. | Which configured peer may lead or send a snapshot is a Raft decision under the dissertation's section 4.1 rules, not a transport one, so a configured non-voter's higher-term messages are still followed. On the main listener any certificate from the CA may connect as a client, unless `--peers-only-main-port` is set. |
| Membership admin authorization | With TLS, `--membership-admin-cert-name <name>` (repeatable) lets a client whose certificate has the single name `miniraft://<cluster>/admin/<name>` send membership requests. Status requests stay open to any client of the cluster. | Needs the URI identity and a cluster id. `--membership-admin-from` judges by address, which a TLS socket does not expose, so it has no effect under TLS. A node certificate is not an administrator, and an administrator certificate is not a node. |
| Client-only listener | `kv --server` and `sql --server` `--client-listen ip:port --client-tls-ca pem [--client-tls-cert pem --client-tls-key pem]` adds a second listener with the node's certificate and key (or its own, with `--client-tls-cert` and `--client-tls-key`, reloaded on `SIGHUP`) that verifies clients against its own CA. Its connections take client requests only: Raft messages, capability probes and forwarded envelopes close the connection, and the `EForwarded` flag is never trusted. The library call is `TRaftServer::SetClientListener`. Peer-CA certificates (a peer's included) are refused on it, and client-CA certificates on the peer port. | Reloaded on `SIGHUP` with the other files. With `--tls-crl`, the file needs a list for the client CA too. By default the peer port still accepts clients with peer-CA certificates, so existing clients keep working. `--peers-only-main-port` (needs `--client-listen`; library `SetPeersOnlyOnMainListener`, needs a resolver) closes any connection on the main port whose certificate does not name a node, so clients must use the client port. Admin names are read from the client-listener certificates the same way, so an admin certificate must come from the client CA to use that port. |
| Server identity for clients | `--tls-expect-node <id>` (`kv --client`, `kv --admin`, `sql --client`, with `--tls-cluster-id` or `--tls-identity cn`) refuses a server whose certificate does not name that node, so a certificate the CA issued to another node is not accepted as the one dialed. | Optional: without it clients check only the CA. `kv` reconnects are checked too. |
| Revocation | `--tls-crl <pem>` (`kv` and `sql`, servers and `--client`) adds the PEM certificate revocation lists in that file to the TLS contexts and checks the certificates of peers and clients against them. A list is reloaded on `SIGHUP` with the certificates, and its next update is reported like a certificate expiry ("needs replacing soon", or "is out of date"). | Checking is on whenever the option is given: a certificate whose issuer has no list in the file fails, so the file needs a list for every CA in the trust file, including one added during a CA change. A list past its next update makes every new connection fail until it is replaced. The next update is reported at startup, on each `SIGHUP`, and then every `--tls-expiry-report-seconds` (default 86400) while the node runs, the same as the certificate expiry. A server refuses to start when a CA in its trust file has no list in the file. Only the leaf is checked, which suits a single-level CA. Revocation reaches new connections only: one already open stays up. No OCSP. `kv --admin` takes `--tls-crl` too. |
| Rotation and expiry | `kv --server` and `sql --server` reload their certificate, key and CA files on `SIGHUP`: it builds both contexts first and replaces them together, so a bad file changes nothing and is logged. New connections use the new files. At startup, and after each reload, they log when the certificate expires within `--tls-expiry-warn-days` (default 7; 0 for no early warning), and always when it has expired. | Connections already established keep the context they started with, so a replaced or revoked certificate stays usable on an open connection until it closes. There is no OCSP check. A running server repeats the expiry report every `--tls-expiry-report-seconds` (default 86400). |

## Inbound connections and frames

| Capability | Available | Requirements and limits |
| --- | --- | --- |
| Frame memory | A frame's buffer is reserved and allocated as its bytes arrive (64 KiB first, doubling up to the length its header claims), so a connection that sends a header and stops holds 64 KiB, not up to 16 MiB. Frames from connections that are not authenticated peers hold at most `MaxUntrustedBytes` (128 MiB) of the server's 256 MiB inbound budget. `test_kv_inbound_budget`. | Untrusted means the client-only listener, and connections without a peer identity when a resolver is configured; without one, every connection counts as a peer. A sender that delivers real bytes can still fill the untrusted share (or, without peer authentication, the whole budget) until the 60 s idle timeout. |
| Connection slots | When all `MaxConnections` (1024) are taken, the connection that has gone longest without a complete message (at least `EvictionMinimumIdle`, 1 s) is closed and the newcomer accepted. Authenticated peers are never closed this way. `test_kv_connection_slots`. | An attacker that completes a message on each socket at least once a second is not evicted, and newcomers are refused. Under pressure an idle client, or a follower's idle connection to the leader, may be closed and must reconnect. |

Both were found and fixed on 2026-12-07; before, about 400 bytes or 1024 silent
sockets per node could leave a `kv` cluster without a leader or refusing clients.
Details and measurements are in [network frames](network-frames.md).

## Operational sequence for a voter change

1. Upgrade every voter to a compatible build and snapshot format.
2. Register replication targets on every replica for all current and proposed
   voters. Stage new nodes as learners.
3. Check readiness on every replica. On the leader, wait for each added voter
   to acknowledge through the committed boundary and advertise InstallSnapshot
   support; recheck immediately before proposing.
4. Propose the joint configuration and wait for both majorities to commit it.
   If removing the leader, transfer to a caught-up voter in the new set.
5. Commit the stable successor. Only then retire removed endpoints.
6. Compact after the active voters have acknowledged the committed
   configuration. If an offline voter blocks the barrier, remove it safely
   before compacting; it can later rejoin as a learner using supported history.

With the membership admin API, one request (for example
`kv --admin ip:port add <id> <ip:port>`) replaces steps 2 to 5: every replica
registers the new endpoint, and the leader stages the learner, waits for
readiness, commits the joint entry, transfers leadership if it leaves, and
finalizes. Step 1 and the snapshot-support prerequisites still apply.

With TLS:

- Before step 2, issue each new node a certificate from the cluster CA that names
  it (`miniraft://<cluster>/node/<id>`). Peers refuse a connection whose
  certificate ID is not the configured one, so a node without one cannot join.
  Start it with the same CA and cluster id.
- To change the CA, add the new CA to every node's trust file and send `SIGHUP`
  to each before any node presents a certificate from it. Replace certificates
  the same way: write the new files, send `SIGHUP`, and look for "TLS
  certificates reloaded" in the log (a failed reload says it kept the old ones).
  Remove the old CA only once no certificate from it is in use. An open
  connection keeps its old certificate until it closes.
- With `--tls-crl`, add a list for the new CA to the file before trusting it, and
  keep every list current: an out-of-date list fails all new connections.
  Revoke a certificate by adding it to its CA's list and sending `SIGHUP` to each
  node; connections it already holds stay open until they close.
- To authorize an administrator, give a client a certificate named
  `miniraft://<cluster>/admin/<name>` and start every server with
  `--membership-admin-cert-name <name>`. Run `kv --admin` with the three `--tls-*`
  options.
- Moving a running plaintext cluster to TLS needs every node restarted: a TLS
  listener does not accept plaintext, so plaintext and TLS nodes cannot talk
  during the change. Restart one node at a time while a majority stays reachable,
  or accept a short outage.

## Remaining gaps

- Peer authentication: no OCSP, and a replaced or revoked
  certificate stays valid on connections already open; only the leaf of a
  certificate is revocation-checked; the library defaults to unauthenticated, and
  only the `kv` and `sql` examples warn about it on a non-loopback address; clients
  check which node a server names only with `--tls-expect-node`; the client
  listener and `--peers-only-main-port` are optional, and the client port uses the
  node's certificate and key unless `--client-tls-cert` and `--client-tls-key` are given. No independent security review is claimed.
- Cluster-wide endpoint changes for existing peers: `kv --admin move <id> <ip:port>`
  commits a new address for a voter and every replica switches to it with
  `ReplacePeerTarget` (see [the membership admin design](membership-admin-api-design.md)).
  The leader refuses a second request built from the same configuration while a move is
  uncommitted, and each new target carries forward the previous target's endpoints (for
  voters and known learners) and pending retirements, because only the newest target
  survives a restart or compaction; `kv --admin` rejects an unparsable address or node id
  before proposing, and keeps retrying through a leader change (`test_kv_move_leader_immediately`
  moves the leader at once: 7 to 10.4 s over 17 runs, 12 of them with every core busy, of a retry budget of about 30 s, set with `--admin-timeout <seconds>`; when it runs out the client says
  `gave up after N s (M attempts): <last reason>`; the same budget bounds the whole command, so
  a node that accepts and never answers, a stuck TLS handshake or an unreachable address ends with
  `timed out after N s waiting for a reply | the TLS handshake | a connection`, tested by
  `test_kv_admin_timeout`; when the change itself was sent and no reply came, the client asks once more (a budget of at most 5 s) whether a newer committed target has the requested voters and exits 3 if so, 4 if not (the leader may still commit it later; the report shows voters, not endpoints, so a `move` is told only by a newer target index), or 1 if it could not ask. Exit 3 means the change is in although the command did not get its reply; `test_kv_admin_lost_reply` checks 3 and 4 against a real three-node cluster through a TCP proxy that drops the reply or the request, without TLS). The timeout, lost-reply and six move variants passed 80 of 80 runs (10 each) with 24 busy loops on 24 cores, as did the three `test_sql_membership_admin*` variants (10 runs each). The whole suite (49 tests) passed 5 of 5 runs with the same load. Open: the moved node still restarts with its own new address by hand;
  learners cannot be moved from the admin client; the leader does not validate endpoint
  text (the library treats it as opaque, so a hand-built request can commit one no replica
  can parse); a replica that is far behind and sees only the newest target after the leader
  retired a peer does not retire it (best-effort cleanup); a hand-moved peer
  (`SIGHUP` peer-config reload) is not reconciled with the committed target.
- `sql --server` takes `--membership-admin`, `--membership-admin-from` and
  `--membership-admin-cert-name` like `kv`, and `kv --admin` administers it (the protocol is
  not application specific). `sql --server --peer-config <file>` reads the same voter/learner
  catalog as `kv` at start and again on `SIGHUP` (new learners, changed addresses and retired endpoints; a new
  voter is refused), so a new node can start as a learner. `test_sql_membership_admin` adds a
  fourth node that installs a snapshot, moves a voter, and removes one;
  `test_sql_membership_admin_mutual_tls` does the same with peer authentication and a
  certificate-named administrator; `test_sql_membership_admin_hardened` adds the client-only
  listener, `--peers-only-main-port` and a CRL, and revokes the removed node's certificate.
  Not covered: a `kv` equivalent of revoking a removed node, and the same flows under
  fault injection.
- End-to-end streaming or logical-object snapshots for large application state,
  plus allocator-wide accounting for application-owned state and untracked
  callback allocations. Tracked snapshot and server transport buffers now share
  a process root, but allocations outside those accounting paths remain outside
  the cap. Range-source
  capture retains the source and charges its declared heap bound, defaulting to
  payload size; incremental snapshot writers extend their lease before appending.
  Retained payloads and live InstallSnapshot frame buffers use the snapshot-heap
  category. The tracked snapshot and server transport categories share a process
  root. Legacy `SaveSnapshot()` callbacks without a bound reserve the maximum
  accepted payload before invocation and shrink the lease to retained capacity.
  Callback allocations beyond that bound, application-owned state and other
  untracked allocations remain outside it. The required
  staged-image and durable-manifest contract is outlined in [the streaming design](snapshot-streaming-design.md);
  [the large-snapshot design](large-snapshot-design.md) has phases 1 to 3
  (measurement, off-worker capture and digests, windowed transfer) done and
  phase 4, the opt-in large-image mode up to 255 GiB, implemented but not yet
  run at its 64 GiB exit size; phase 5, logical-object snapshots, has not started.
- Automatic recovery when a stale store lacks an allowed history anchor, or
  its transition chain is disjoint from the sender's voter lineage.
- Storage throughput beyond group commit. A leader under `TRaftServer` stages
  client entries and publishes them together (`TLogLimits::GroupCommit`, on by
  default there; one flush covers every entry appended by worker jobs ahead of
  it, see [the replication pipeline design](replication-pipeline-design.md)),
  and `TDurableState::TOptions::AsyncPublication` moves publication to an I/O
  thread (off by default in the library; `kv` and `sql` turn it on unless
  `--sync-storage` is given). A follower publishes each state-changing
  `AppendEntries` request, with any commit advance it carries, as one
  operation; requests are not merged. The leader pipelines: a peer whose last
  reply was a success gets up to `TLogLimits::MaxInflightAppends` (16) batches
  and `MaxInflightAppendBytes` (8 MiB) in flight, sending a partial batch
  behind others at most once per `PipelineHold` (10 ms); after a rejection or an RPC
  timeout it is probed one batch per round trip (stage 3 of that design). `TDurableState`
  appends ordinary tail records to the selected log generation and publishes a
  small manifest. Suffix replacement and compaction publish a copy-on-write log
  generation.
  Legacy `TDiskState` writes append-only follower batches before one log/index
  sync and versioned metadata publication. Conflicting suffix replacements
  write a new entries/index generation and switch the retained prefix,
  replacement entries and commit boundary through one versioned metadata
  publication; the old generation remains selected until that switch. Fresh
  `TDiskState` stores checksum records; older split files and their record
  encoding remain readable after trusted-baseline migration.

The membership, compaction, transfer and legacy disk-publication paths have deterministic regression
coverage described in their design notes. Joint-election tests also enumerate
every reply ordering for overlapping and disjoint voter sets, checking each
delivery prefix before both majorities are present. The live-membership fault
harness also enumerates five voter-set and partition schedules, including
disjoint and overlapping changes, unavailable old or new majorities, and a
transition that retains the current leader. Those scenarios exercise transfer,
finalization, joint and stable snapshot installation, and follower restart.
Durable-state tests stop a child process at each ordinary-publication and
snapshot-install publication hook, and inject `RLIMIT_FSIZE` write errors during
append and snapshot installation. `TDiskState` tests inject partial writes into
compacted-log generation, snapshot-image generation, and metadata publication,
and fail metadata rename after syncing its temporary image and snapshot-image
rename after writing its temporary image. A post-rename directory-sync failure
also verifies restart loads the fully published image after the directory path
is restored. Recovery checks that only manifest-selected state survives and
incomplete files are reclaimed. These tests do not establish hardware power-loss
behavior or cover every filesystem failure. They do not replace independent
review. Peer authentication is covered separately, by the unit and smoke tests
named in the [peer authentication](peer-authentication-design.md) design.
