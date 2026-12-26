# Raft timing

Set timing on each `TRaft` instance through `TRaft::TLogLimits` before it
processes traffic.

| Setting | Default | Meaning |
| --- | --- | --- |
| `ElectionTimeout` | 5 s | A follower campaigns after a randomized delay between this and twice this without leader contact. |
| `HeartbeatInterval` | 2.5 s | How often a leader contacts each peer. Must be shorter than `ElectionTimeout`. |
| `RpcTimeout` | 10 s | When an unanswered vote, replication or barrier request is retried. |
| `LeadershipExpiration` | 10 s | See [leadership expiration](leadership-expiration.md). Must exceed `HeartbeatInterval`. |
| `LeadershipTransferRetry` | 1 s | How often a pending leadership transfer request is resent. |
| `SnapshotTransferIdle` | 30 s | See [snapshot transfer expiry](snapshot-transfer-expiry.md). Must exceed `HeartbeatInterval`. |
| `ConfigurationBarrierRefresh` | 30 s | How often a compaction certificate is advertised again. |

Each value must be positive and, apart from `LeadershipExpiration`, at most 24
hours. `TLogLimits::ValidateTiming()` checks these rules.

Use the same `ElectionTimeout` and `HeartbeatInterval` on every replica. A
leader whose heartbeat is slower than a follower's election timeout causes
repeated elections. The validation only rejects impossible combinations: leave
several heartbeats within one election timeout if the network or storage can
stall.

Timers act only when `ProcessTimeout` is called. `TRaftServer` ticks every half
heartbeat interval, at most every 100 ms and at least every 1 ms. Its connect,
reconnect, capability negotiation and connection idle intervals are separate and
not changed by these settings.

The KV example accepts `--election-timeout-ms`, `--heartbeat-ms`,
`--rpc-timeout-ms` and `--leadership-expiration-ms`. Given only an election
timeout, it uses half of it for the heartbeat, twice it for the RPC timeout and
twice it for leadership expiration. Without one it uses etcd's timing rather
than the library's: a 1000 ms election timeout, a 100 ms heartbeat, and 2 s for
the RPC timeout and leadership expiration.

## Failover time

Killing the leader of three kv nodes, until a write through a survivor's
gateway succeeds (2026-12-26, loopback): 1.65 to 1.96 s with kv's defaults
(once 2.96 s), 6.7 to 8.4 s with a 5000 ms election timeout.

The election timeout sets this, not the leadership expiration (1000 ms
instead of 2000 ms gave the same 1.85 to 1.96 s) or the RPC timeout. A
follower grants a pre-vote only once its own randomized election deadline
has passed, one to two election timeouts after its last leader contact
(`LeaderContactDue`). The first survivor to time out is refused until the
other's deadline passes too, so a failover takes about the later of the two
survivors' deadlines, plus an election and a commit. etcd refuses votes only
within the fixed election timeout after leader contact, which would make it
about the earlier one. A node's sequence of randomized deadlines is the same
on every run (`TRaft` seeds it from the node id), so repeated runs give the
same times. `TRaftServer` prints its state line at most every 2 s, so its log
cannot time a failover more finely than that.
