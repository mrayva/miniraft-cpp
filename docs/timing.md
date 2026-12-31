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

`--leader-wait-ms` bounds how long a request waits on a node that knows no
leader before it fails with "leader changed" (etcd code 14), which clients
retry. It defaults to twice the election timeout, which covers a normal
election; 0 waits for the 30 s request timeout. A node cut off from a
majority keeps starting pre-votes it cannot win and never learns a leader,
so without the bound its clients would wait out the whole request timeout.

## Failover time

Killing the leader of three kv nodes, until a write through a survivor's
gateway succeeds (2026-12-26, loopback): 1.01 to 1.66 s with kv's defaults,
6.7 to 8.4 s with a 5000 ms election timeout.

The election timeout sets this, not the leadership expiration or the RPC
timeout. A follower refuses pre-votes for one fixed election timeout after
leader contact (`LeaderContactDue`), as etcd's check-quorum lease does, and
campaigns at its own randomized deadline, one to two timeouts after it. The
first survivor to time out therefore wins at once: a failover takes about
the earlier of the survivors' deadlines, plus an election and a commit.
Until 2026-12 the refusal lasted until the follower's own randomized
deadline, so a failover waited for the later one (1.65 to 1.96 s here).

A node's sequence of randomized deadlines is the same on every run (`TRaft`
seeds it from the node id), so repeated runs give similar times.
`TRaftServer` prints its state line at most every 2 s, so its log cannot
time a failover more finely than that.

## Silent peers

A leader sends to each peer over its own outbound connection, and the peer
answers over the peer's outbound connection. A leader's outbound connection
can stay open while it delivers nothing. Nothing notices: the leader's writes
succeed, and the peer reads no error. A middlebox does this when it keeps its
side of a connection open after the far end closed, for example a Windows
`netsh` port proxy in front of WSL whose close was lost in a network cut.

pg_miniraft hit this on 2026-12-30. The two nodes closed each other's idle
peer connections (the 60 s inbound idle timeout) during an iptables cut, so
both closes were lost. Node 3 reached node 1 through the port proxy, and node
3's side stayed open. After a transfer made node 3 leader, its messages to
node 1 vanished. Node 1 started pre-votes that node 2 refused, because node 2
still heard node 3, so node 1 stayed behind and leaderless for 64 s. The next
leader change ended it.

`TRaftServer::SetPeerSilenceTimeout` handles this on the leader. A voter that
has answered nothing in the leader's term for the timeout makes the server
shut down that voter's outbound connection, so the connector dials again.
Silence is counted from the voter's last answer, or from when this node
started leading. A replacement connection gets the full timeout before it can
be reset. The timeout is off by default in the library. It must be at least
two heartbeat intervals, because a healthy voter answers once per heartbeat.
A peer that is down rather than silent is not connected, so nothing is reset.
A frozen peer is redialled once per timeout. That costs a connection, and the
messages it would have queued are resent by the RPC timeout. A connection
whose capability probe is in flight is not reset, and one whose probe timed
out gets the whole timeout again from then. A peer that was stopped, or is
working through a backlog, can answer that probe late; the connection then
stays. Until 2026-12-31 the probe timeout and the reset fired in the same
tick: the next connection skipped its probe as a legacy fallback, and was
redialled 5 s later to probe again. pg_miniraft saw this after a 5 s freeze;
`test_kv_silent_peer_freeze` stops a node for 12 s and checks for one reset
and no fallback.

pg_miniraft's one-hour soaks on 2026-12-31 checked this. Each run had three
nodes, one of them on another host over a 32–67 ms link, a fault every 2–4
minutes, and seed 20261231:
- On 47a4c1a (before #199), one freeze of node 1 got the double reset. The
  probe timeout and a second reset fired in the same millisecond, and the next
  connection was an unknown-peer legacy fallback for 5 s.
- On 74dfe96 (#199), node 1 was once frozen for about 22 s. Its replacement
  connection was reset one timeout after its probe timed out, as #199
  intends. The connection after that fell back as an unknown peer and was
  reset again while node 1 stayed stopped.
- On 4774627 (#199 and #200), 145,326 writes were acknowledged and none lost.
  The nodes logged six resets in all: one for each of three freezes that
  stopped a voter for more than 5 s, and one for each of three cuts of node
  3. None came from a follower, no probe was skipped, and no legacy fallback
  happened. In one freeze the replacement's probe timed out while node 1 was
  still stopped. Node 1 answered it 0.6 s later, 5651 ms after it was sent,
  and the connection stayed up.

None of these freezes exercised #200, which turns an unknown-peer fallback
like the 22 s one into a known-peer fallback that is reprobed after 0.5 s.
A deliberate 20 s freeze of follower node 1 under leader 2 on 4774627 did:
- the leader reset the connection after 5 s;
- the replacement's probe timed out 5 s later, and the connection was
  reset one timeout after that;
- the next connection skipped its probe as a known-peer fallback, which
  ended after 504 ms;
- the reprobe was answered when node 1 resumed, 4436 ms after it was sent.
The term did not change. In this run the gain over an unknown-peer fallback
was small: a 5 s fallback would also have ended about when node 1 resumed.
What it changes is that the leader waits for a probed connection instead of
sending legacy snapshot chunks over the fallback.

kv sets the timeout with `--peer-silence-ms`. The default is four election
timeouts, at least 5 s; 0 turns it off. The leader logs
`Peer N answered nothing for T ms or more while connection G stayed up;
reconnecting`. `test_kv_silent_peer` puts a proxy between the leader and one
voter and turns the open connection into a black hole. With the default the
voter caught up 5.1 to 5.2 s after the cut (five runs, 2026-12-31, loopback);
with `--peer-silence-ms 0` it was still behind 30 s later.

The follower watches the other direction. If its own connection to the
leader goes silent, it keeps receiving entries, but the leader never hears
them acknowledged. Once a batch goes unanswered for the RPC timeout, the
leader resends from the last index it heard about, which is below what the
follower acknowledged. A follower that sees every AppendEntries from its
leader start below an acknowledged index for the same timeout
(`TRaft::LeaderMissingAnswers`) resets its connection to the leader. It logs
`Leader N has missed this node's answers for T ms or more while connection G
stayed up; reconnecting`. While the follower is still waiting for the
acknowledged entries to become durable, the answer has not been sent, so
the clock does not start: a slow disk is not taken for a silent link. In the
same incident the leader also resets its own working connection to that
follower, which costs one redial.

`test_kv_silent_follower_link` black-holes node 1's connection to the
leader. Node 1 caught up in 8.1 s in four runs: the 2 s RPC timeout, then
the 5 s timeout, then the redial. With `--peer-silence-ms 0` it was still
behind 40 s later. An idle cluster sends no batches, so nothing is resent
and nothing is detected until the next write, which is when the silence
starts to matter.
