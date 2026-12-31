# Pending request lifecycle: v0.1.0-alpha.5

This milestone prevents pending writes from receiving a replacement command's
reply after leadership changes. It also releases disconnected clients and
unused application replies, and makes pre-election requests progress when the
local node becomes leader.

## Reproduced failure

A leader accepted an uncommitted command at index 3. After a partition, another
leader replaced that index with a different command and committed it. When the
old leader rejoined, its request processor returned the replacement command's
successful reply to the original client. Requests and application replies were
matched only by index, with no leadership term or lifecycle validation. A
replacement no-op could instead leave no application reply and hit an assertion.

## Completion and cancellation contract

Local writes, default leader reads and strong reads now belong to the leadership
term in which they were admitted. Losing leadership or changing term rejects
pending operations with ErrorCode=1 and the original cookie. Re-election cannot
redeem an earlier term's request. Pruning runs before admission, application,
completion and leader-wait queue processing; unchanged terms/roles avoid rescans.

Write application replies are retained only while a matching local request is
pending. Both index and term must match before a success is returned. Replies
for follower/background application are released immediately. Completion,
leadership cancellation and disconnect cleanup remove cached replies and their
pending-write records.

## Bounded request admission

Each `TRequestProcessor` now admits at most 1024 pending client requests and
64 MiB of their request frames by default. This budget is shared across ordinary
and strong reads, writes, requests waiting for leader discovery, and forwarded
requests. `TRequestProcessor` and `TRaftServer` constructors accept smaller or
larger limits for deployments.
Requests over either limit receive ErrorCode=3 (`Overloaded`) before
application validation, append or forwarding, so that response means the
request was not admitted.

Every admitted request also has a 30-second default deadline measured from
admission using the monotonic clock. Configure `TAdmissionLimits::RequestTimeout`
to change it. The deadline covers local reads and writes, strong reads, leader
discovery and forwarded routes. The server's periodic timer expires requests
even when no network traffic arrives; directly managed processors must keep
calling their normal polling methods. Expired requests receive ErrorCode=4
(`TimedOut`) and release their pending-request and cached-reply reservations.
Older clients can treat this as any other nonzero error.

A request that arrives while the node knows no leader (a candidate, or a
follower that has not yet heard from one) waits for one. A node cut off from
a majority never learns a leader, so by default its clients wait out the
whole request timeout. `TAdmissionLimits::LeaderWaitTimeout` bounds that
wait: past it the request receives ErrorCode=1 (`Failed`), which a client
retries, possibly through another node. Zero, the default, waits until
`RequestTimeout`. Requests already forwarded are unaffected: they are
answered by the leader, failed when the node loses its leader or the leader's
connection, or time out at `RequestTimeout`. The KV example sets the bound
to twice the election timeout (`--leader-wait-ms`).

Cached local write replies have a separate 64 MiB default limit. If a committed
write's application reply cannot fit, the request processor drops that cached
result and returns a small ErrorCode=1 response when completing the waiter; the
command has already applied, so its outcome is unknown to the client.
Admissions are released on completion, forwarding response, role cancellation,
disconnect cleanup and deadline expiry.

Expiration cancels response tracking, not replicated work. A write already
appended can still commit and apply after its caller receives `TimedOut`; its
outcome is unknown and callers should not blindly retry non-idempotent writes.
Forwarding deadlines are local to each processor because the request wire
format has no deadline field. The originating processor still responds at its
own deadline and drops late replies, while a remote leader may retain and apply
the forwarded write independently until its own deadline or completion.

These limits bound request-processor memory. They do not bound the persistent
uncommitted Raft log: a write already appended remains in the log after its
client disconnects. Raft now also bounds that suffix independently: by default,
each node accepts at most 256 MiB and 65,536 uncommitted entries, counting full
serialized log-entry frames. One entry and its frame size are reserved from
application proposals for a leader's current-term no-op. The limits are
configurable through `TRaft::TLogLimits`; committed entries do not consume the
budget, and a recovered suffix already above the configured limit is retained
but blocks further local proposals.

A local proposal that would cross its budget is rejected before storage append
with ErrorCode=3 (`Overloaded`). A follower preflights the complete incoming
AppendEntries suffix and rejects the RPC without partial mutation if it would
cross its hard log limit. Replication then retries through the normal Raft
backoff path. The finite control reserve protects a current-term no-op when
application entries fill their quota, but repeated uncommitted leadership terms
can consume it. An operator can raise the hard limits in place with
`TRaft::RaiseUncommittedLogLimits()` without discarding the retained suffix. Use
compatible limits on every replica before replication resumes; the leader
appends its current-term no-op when capacity permits. The raised limits are
process-local and must be supplied again after restart. The API rejects a raise
that does not leave room for the retained suffix, one control entry and any
joint stable successor.

Cancellation concerns the response, not the replicated command. Committed
commands still apply even if their client disconnected or their leader changed.
An error can therefore mean UNKNOWN OUTCOME: the write may already have
committed. It is not a rollback indication and must not trigger a blind retry of
a non-idempotent operation. The ordinary `TCommandRequest` path has no durable
request identity or replicated deduplication. The repository separately
provides an opt-in idempotent request protocol and client helper; its contract,
requirements and remaining integration limits are described in
[durable client write deduplication](client-idempotency-design.md). The KV,
SQL and debug clients now display errors rather than printing a successful
commit for nonzero ErrorCode responses.

CleanUp removes a disconnected endpoint from ordinary, strong-read and
leader-wait queues, plus forwarded-request routing. Disconnect cleanup sends no
reply and does not retract entries already appended to the log.

Explicit stale reads are independent of leadership terms and target the known
committed prefix, rather than an uncommitted tail. Default reads remain weaker
than strong reads but are cancelled if their admitting leadership ends. FIFO
queueing can still delay a stale read behind an earlier pending request.

## Leader discovery and timer progress

A newly elected leader records its own ID. Higher-term stepdown clears stale
leader routing until AppendEntries identifies the new leader. Requests waiting
for leader discovery can execute locally after election, including a single-node
election. Invalid or self-directed follower routes remain queued rather than
asserting or dereferencing a missing peer.

The server's idle timer now runs request-state checks, committed application and
completion processing after Raft timeouts, using the same ordering as inbound
events. Progress therefore does not require an unrelated incoming message.

## Validation and self-review

Twelve new deterministic tests cover replacement by another command or no-op,
stepdown before application, already-committed but unanswered writes, re-election
without intermediate application polls, default reads of lost tails, requests
queued before single/three-node elections, disconnects from all local queues,
cached reply release, unused follower replies and stale reads of a committed
prefix. Weak references verify ownership is actually released. The initial ten
tests all fail against alpha.4.

All 81 tests pass locally under ASan/UBSan, with core Debug/Release verification.
Hosted CI executes the same targets; its results are separate from local checks.
The wire format and public request-processor methods are unchanged.

The bounded-admission follow-up adds deterministic count and byte rejection,
completion/disconnect release, forwarded-route release and cached-reply budget
coverage. The focused correctness and forwarding targets pass with 40 and 16
tests respectively.

Self-review checked index-and-term matching, reply-cache bounds, cancellation
before log application, disconnect ownership, leader routing and timer/inbound
ordering. Access must remain serialized and callbacks must not re-enter the
processor. No independent reviewer approval is claimed.

## Remaining gaps

The ordinary `TCommandRequest` path remains at-least-once: it has no durable
request IDs or replicated deduplication. The opt-in idempotent protocol covers
retries when all replicas use a conforming `IIdempotentRsm` and the application
persists deduplication state in snapshots; deployment-specific application
storage integration and physical power-loss validation remain open. See
[durable client write deduplication](client-idempotency-design.md). Forwarding
deadlines are local to each processor rather than propagated on the wire.
Generated history/linearizability testing remains open. The log budget bounds
resource growth but can stop progress at exhaustion, as described above. This
change does not promise successful completion during quorum loss or establish
library-wide linearizability. Unanswered writes after process crashes also
have unknown outcomes.
