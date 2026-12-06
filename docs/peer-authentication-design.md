# Peer authentication design

Status: implemented for the `kv` and `sql` examples and the library (2026-12-06).
The sections below keep the original analysis; each gap and section says what
became of it. What is still open is under "Open questions" and in
`docs/capability-matrix.md` ("Remaining gaps").

## What exists

- `TRaftServer` takes an optional `TPeerIdentityResolver`
  (`std::function<std::optional<uint32_t>(const TSocket&)>`). It is opt-in; without
  it the transport behaves as it always did and trusts claimed source IDs.
- Inbound (`server.cpp`, `InboundConnection`): the resolver runs once per
  connection, on the first message. With a resolver, a capability probe from an
  unauthenticated connection is refused, and any message that carries a `Src`
  (`TMessageEx`) must match the resolved ID.
- Outbound (`node_impl.h`, `SetExpectedPeerIdentity`): after connect, the
  resolved ID of the remote must equal the configured node ID, or the socket is
  shut down and the connect fails.
- coroio has `TSslContext::MutualTlsClient` and `MutualTlsServer` (verify peer
  against a CA file; the server requires a client certificate) and
  `TSslSocket::GetPeerCertificate()`.
- `examples/server.cpp` wires these with a resolver that maps the certificate's
  single Common Name, parsed as a decimal node ID, to the peer ID.
  `test/test_read_write.cpp` covers one mutual-TLS round trip.

## Gaps (as found, with what became of each)

1. **Only the example server uses it.** (Done: section 1, and `kv` and `sql` use it.) `examples/kv.cpp`, the application the
   membership admin API, the KV harness and the SQL example run on, has no TLS or
   resolver option. The resolver lives in `examples/server.cpp` rather than the
   library, so every embedder rewrites the OpenSSL name parsing.
2. **Opt-in and silent.** (Done for the examples: section 2. The library still defaults to `Disabled`.) Forgetting the resolver gives the legacy trust model
   with no warning.
3. **Messages without `Src` are not tied to an identity (forwarding fixed, 2026-12-05).** The check applies to
   `TMessageEx` only. `TForwardedCommandRequest`,
   `TSessionForwardedCommandRequest`, their responses, and `TCommandRequest`
   carry no `Src`, so a connection authenticated as *anyone* the CA signed can
   send them. Nothing requires the sender to be a current voter or learner.
4. **Admin bypass (fixed, 2026-12-05).** `server.cpp` skipped the membership
   authorizer when a `TCommandRequest` had `EMembership | EForwarded`, a flag any
   client could set. `test_membership_admin_cli` reproduced it. The skip now
   requires a connection that resolved to a configured peer.
5. **Client and peer traffic share a listener.** (Done, optional: the client-facing listener section below.) There is no separation between
   a client and a cluster peer, so identity cannot gate "peer-only" messages.
6. **Identity is one string.** (Done: the SAN URI identity with a cluster id.) A CN parsed as a decimal ID has no cluster or
   group scoping: a certificate for node 2 of cluster A is accepted by cluster B
   if both trust the same CA. CN is also deprecated for names in X.509.
7. **No rotation or revocation.** (Done: section 6, apart from OCSP.) Contexts are built once. There is no
   reload of certificates or CA, and no CRL or OCSP check, so a compromised node
   key is trusted until the process restarts with a new CA.
8. **Identity is not bound to log-stored membership.** (Left as is, and recorded under open questions.) A certificate for ID 7
   is accepted from a node that is not in the configuration. That is by design
   today, so that learners can connect (the CA is the issuer), but it should be
   a decision, not an accident.
9. **Snapshot senders.** (Withdrawn: section 7.) Snapshot CRC and metadata do not authenticate the
   sender (stated in the capability matrix). With gap 3 closed, an
   InstallSnapshot can be tied to an authenticated voter or leader.

## Design

### 1. Library resolver (done)

`miniraft/net/peer_identity.h`, namespace `NPeerIdentity`: `TPolicy`,
`ResolveNodeIdFromCertificate`, `MakeResolver<TSocket>(policy)` and
`ValidatePolicy`. `examples/server.cpp` uses it with the Common Name policy.
Tests are in `test/test_peer_identity.cpp`. The design below is what was built,
except that the cluster id is limited to letters, digits, `.`, `_` and `-`.

Add `TCertificateIdentity` helpers to `miniraft/net` (OpenSSL-only, compiled
only with TLS support):

- `ResolveNodeIdFromCertificate(const X509&, const TIdentityPolicy&)`.
- Policy `TIdentityPolicy`:
  - `Source`: `SanUri` (default: `miniraft://<cluster>/node/<id>`), or
    `CommonName` (legacy, still supported for existing deployments).
  - `ClusterId`: a required string for `SanUri`. A certificate from a
    different cluster resolves to `nullopt`.
  - Exactly one matching SAN entry; zero or several resolve to `nullopt`.
  - ID must be a non-zero decimal that fits `uint32_t`, no sign, no leading zeros.
- Move the example's parsing here, with tests for each rejection.

Rationale for a URI SAN: it carries cluster scope, is what current X.509
guidance prefers over CN, and mirrors SPIFFE-style IDs without depending on it.

### 2. Make authentication explicit (done)

`EPeerAuthMode`, the last parameter of the `TRaftServer` constructor:

- `Disabled` (the default): today's behavior. With no resolver, claimed IDs are
  trusted.
- `Required`: the constructor throws `std::invalid_argument` unless a resolver is
  supplied. `kv --server` passes `Required` whenever its TLS flags are given.

The legacy constructor form is unchanged, so existing embedders and tests are
unaffected. `kv` and `sql` log one warning at startup when they listen on a non-loopback
address without TLS (`IsLoopbackAddress` in `examples/tls_options.h`). Embedders
that use `TRaftServer` directly get no warning.

### 3. Peer-only messages need a peer identity

Classify messages:

| Class | Messages | Requirement under `Required` |
| --- | --- | --- |
| Raft RPC | `TMessageEx` family | `Src` equals the resolved ID (done); the ID is a configured peer (already enforced by `TRaft::ValidateRpc`) |
| Peer transport | forwarded command and session-forwarded request/response, capability probe | resolved ID present, and a known voter or learner |
| Client | `TCommandRequest` without `EForwarded`, idempotent requests, status | any authenticated or authorized client per the existing authorizers |

"Known" means present in the node's current peer dictionary, which already
follows committed membership.

The check lives in `InboundConnection` next to the existing `Src` check, using
`authenticatedPeerId`, so it costs one set lookup per message.

### 4. The `EForwarded` hole (done)

A membership `TCommandRequest` with `EForwarded` skips the admin authorizer only
when its inbound connection resolved to an ID in the peer dictionary. Without a
resolver nothing qualifies, so the authorizer judges forwarded requests too and
must allow peer addresses. The extended forwarding envelopes
(`TForwardedCommandRequest` and the session-forwarded pair) carry the same flags
and went straight to the request processor, so a client could reach the leader's
membership path through them too. They now need the same authorization.

### 5. KV and SQL flags (done)

`kv --server` takes `--tls-cert`, `--tls-key` and `--tls-ca` (all three together)
and either `--tls-cluster-id <name>` (SAN URI identity, the default) or
`--tls-identity cn`. Peers and the listener then use `TRetirableSslSocket` with
mutual TLS, and the resolver is `NPeerIdentity::MakeResolver`. Misconfiguration
fails at startup. `test_kv_mutual_tls` starts three nodes, replicates a write
through TLS peer connections, and checks the refusals: no client certificate, a
certificate from another CA, plaintext, and a certificate of another cluster's
node using the peer protocol.

Also done, in the same test:

- `kv --client` and `kv --admin` take `--tls-ca`, `--tls-cert` and `--tls-key`.
  By default the admin client checks the server's certificate against the CA
  only, so the CA is the root of trust for who receives admin requests;
  `--tls-expect-node` (below) adds a check of the node named. `kv --client --idempotent` refuses TLS, because the idempotent
  transport builds its own sockets.
- Membership requests over TLS are authorized by certificate: a server started
  with `--membership-admin-cert-name <name>` (repeatable; needs the SAN identity)
  accepts them from clients whose certificate carries the single name
  `miniraft://<cluster>/admin/<name>`. `NPeerIdentity::ResolveAdminNameFromCertificate`
  reads it, and a node certificate is not an administrator or the reverse.
  `--membership-admin-from` still judges by address, which a TLS socket does not
  expose, so it has no effect under TLS. Status requests stay open to any client
  of the cluster.

`sql` takes the same `--tls-*` options through `examples/tls_options.h`, with
`EPeerAuthMode::Required` when they are given. `test_sql_mutual_tls` replicates a
write across three TLS nodes and checks that a client without a certificate, with
a certificate from another CA, or in plaintext gets no data. `kv` still has its
own copy of the option parsing and could use the shared header.

By default the one listener serves clients and peers alike, so with TLS on every
client needs a certificate from the same CA; the optional client-facing listener
below separates them. `sql` has no membership administration, so nothing there
needs the certificate-based admin authorizer.

### 6. Rotation and revocation (done, apart from OCSP)

- `kv --server` and `sql --server` reload their `--tls-cert`, `--tls-key` and
  `--tls-ca` files on `SIGHUP` (for `kv`, the same signal that reloads
  `--peer-config`). Both TLS contexts are
  built from the files first, and only then replace the live ones, so a bad file
  logs "TLS reload failed, keeping the current certificates" and changes
  nothing. New connections use the new files. Connections already established
  keep the context they started with and are not interrupted, so a revoked or
  replaced certificate stays in use on existing connections until they close.
  `test_kv_mutual_tls` replaces node 1's certificate and trust store, checks that
  new connections see them, that a connection opened before the reload survives,
  and that a corrupt key file is rejected. `test_sql_mutual_tls` does the same
  for `sql`, apart from the held connection.
- Revocation (done for `kv` and `sql`): `--tls-crl <pem>` loads the lists into
  both contexts' verify stores with `X509_V_FLAG_CRL_CHECK`, at start and on
  `SIGHUP`, so a revoked certificate is refused on new connections. The check is on
  for every certificate verified, so each CA in the trust file needs a list in the
  file, and a list past its next update makes every new connection fail; the
  list's next update is therefore reported like a certificate expiry. A failed
  reload keeps the previous lists. `test_kv_mutual_tls` revokes a client
  certificate and checks that a reloaded node refuses it, a node that did not
  reload still serves it, and a connection opened earlier stays up. A server
  refuses to start when a CA in its trust file has no list in the file. No OCSP:
  it adds an online dependency to an election path. `kv --admin` takes
  `--tls-crl` too.
- Expiry warning (done for `kv` and `sql`): at startup, and after each good
  reload, the server reads the leaf certificate's `notAfter` and logs
  "TLS certificate <file> expires soon (in N days)" when it is within
  `--tls-expiry-warn-days` (default 7; 0 turns the early warning off), or "has
  expired" once it has. An expired or unreadable certificate is always reported
  and does not stop the server. A running server repeats the report every
  `--tls-expiry-report-seconds` (default 86400), for the revocation list's next
  update as well.

### 7. Snapshot senders (withdrawn, 2026-12-06)

The first draft required an `InstallSnapshot` sender to be a voter in the
committed configuration, on top of the existing checks. Reading the receive path
showed that this is not needed and would conflict with a recorded decision:

- With a resolver, a message's `Src` must already equal the authenticated
  identity (`InboundConnection`), and `TRaft::ValidateRpc` drops any message
  whose `Src` is not a configured peer. A snapshot also needs
  `LeaderId == Src`. So a snapshot can only come from the node that
  authenticated as that peer.
- Which configured peer may lead is a Raft question, not a transport one. The
  project follows the Raft dissertation, section 4.1 here: a node's
  configuration can predate the change that made the current leader a voter, so
  a higher-term message from a configured non-voter is followed, and role-based
  filtering of votes and appends was dropped
  (`test_higher_term_leader_outside_local_voters_is_followed`). The snapshot
  metadata probe still requires the leader to be in the voter sets it can
  prove (the committed configuration, or a lineage-checked history for a stale
  store), and that is where a recovering node that has fallen behind is allowed
  to follow a leader outside its stale configuration.
- A transport rule "sender must be a committed voter" would break that
  recovery and reintroduce the role filter.

So nothing is added for snapshots. What authentication adds for them is the
binding of `Src` to a certificate identity, which section 3 covers. The same
applies to the "known voter or learner" requirement for Raft RPCs in section 3's
table: `Nodes.contains(Src)` in `ValidateRpc` is that check.

## Compatibility and rollout

- No wire format change. A TLS listener does not accept plaintext, so moving a
  running cluster to TLS needs every node restarted with the new flags. During
  that rolling restart, nodes on different sides of the change cannot talk to
  each other, so run it one node at a time and keep a majority reachable, or
  accept a short outage. Whether a dual-listener transition is worth building is
  an open question below.
- `Disabled` stays the default for the library constructor, so existing
  embedders and tests are unaffected.

## Tests

1. `ResolveNodeIdFromCertificate`: each rejection (no SAN, two SANs, wrong
   cluster, ID zero, leading zero, overflow, CN with trailing text); both sources.
2. Confirm gap 4 first with a failing test, then fix.
3. A server in `Required` mode refuses: an unauthenticated forwarded request; a
   forwarded request from an authenticated but unknown ID; a `Src` mismatch (already
   covered, keep). (The snapshot-sender case was withdrawn: section 7.)
4. A learner added by the admin API can connect once its ID is in the peer
   dictionary and not before.
5. Context reload: a connection opened before `SIGHUP` survives; one opened after
   uses the new CA; an old CA is refused.
6. KV harness: one run with `--tls-*` on all nodes, including the membership
   admin flow and a snapshot install, in the combined simulation step.
7. Fuzz: add the resolver's certificate parsing to a new fuzz target
   (`fuzz_peer_certificate.cpp`) with DER seeds from `make_seeds.cpp`.

## Slices

1. Done: the `EForwarded` bypass (gap 4) and the stale text in the 2026-11-17 review.
2. Done: the resolver in the library with the policy and its unit tests.
3. Done: peer-only classification of forwarding messages (section 3). The snapshot-sender check (section 7) was withdrawn.
4. KV server, client and admin flags, the certificate-based admin authorizer and
   `EPeerAuthMode` and the SQL flags: done.
5. Context reload, expiry warning (also on a timer) and CRL: done for KV and SQL.
6. Done: the operational sequence update in the capability matrix, and
   `test_kv_mutual_tls_join`: a fourth node, added with `kv --admin add` and an
   administrator certificate, installs a snapshot from the compacted voters over
   TLS peer connections and settles into the four-voter configuration. The
   in-process simulation (`test_simulation`) does not use sockets, so it has no
   TLS variant.
7. Done: `--tls-expect-node`, the client-facing listener and `--peers-only-main-port`.

## Open questions

- Whether to support a dual plaintext and TLS listener for a no-outage migration.
- Should `Required` mode refuse a peer ID that is in the dictionary but whose
  certificate was issued before the node was added? Without a certificate
  serial or issue time recorded in the replicated configuration, the answer is no.
- Client-facing TLS with a separate CA exists as an option (`--client-listen`).
  Should it become the default? That would break clients that use the peer port
  today, which `--peers-only-main-port` is meant to migrate.
- Whether to authenticate by certificate public-key pin in the replicated
  membership target instead of a CA. This would remove the CA from the trust
  base, but it needs a new control-entry field and a format bump.

## Server identity check in clients (done)

`--tls-expect-node <id>` on `kv --client`, `kv --admin` and `sql --client` resolves the
server certificate with the same policy as peers (`--tls-cluster-id`, or
`--tls-identity cn`) and refuses a mismatch. Without it clients still check only the CA.
`kv --client` repeats the check on every reconnect. Covered in `test_kv_mutual_tls` and
`test_sql_mutual_tls`.

## Client-facing listener (done for kv and sql)

`TRaftServer::SetClientListener` adds a second accept loop whose connections are
client-only (no Raft messages, probes or forwarded envelopes; `EForwarded` is never
trusted; the membership authorizer still applies). `kv` and `sql` `--client-listen` and
`--client-tls-ca` use it with a TLS context built from the node's own certificate and
key and the client CA, reloaded on `SIGHUP` and covered by `--tls-crl`. `--peers-only-main-port` (library `SetPeersOnlyOnMainListener`) makes the main port refuse any connection whose certificate does not resolve to a node ID on its first message.
