# KV etcd v3 JSON gateway

`kv --server --gateway-listen ip:port` also answers HTTP/1.1 requests in the
JSON form of etcd's gRPC gateway, so etcd v3 clients that speak JSON (Patroni's
etcd3 client, `curl`) can use the kv store. It covers the KV, lease and
watch calls, the member list, the status and the login call that Patroni
makes, and Patroni's own etcd3 client passes against it (see
[Tests](#tests)).

```
kv --server --id 1 --node ... --durable --gateway-listen 127.0.0.1:2379
curl -s localhost:2379/v3/kv/put -d '{"key":"Zm9v","value":"YmFy"}'
curl -s localhost:2379/v3/kv/range -d '{"key":"Zm9v"}'
```

## Calls

| Path | Request | Notes |
|---|---|---|
| `POST /v3/kv/range` | `RangeRequest` | `serializable: true` reads the node's own state; otherwise linearizable |
| `POST /v3/kv/put` | `PutRequest` | One-put transaction: `prev_kv`, `lease`, `ignore_value`, `ignore_lease` |
| `POST /v3/kv/deleterange` | `DeleteRangeRequest` | `prev_kv` |
| `POST /v3/kv/txn` | `TxnRequest` | Compares on value, version, create, mod and lease; range, put, delete and nested txn operations |
| `POST /v3/kv/compaction` | `revision`, `physical` | Accepts any revision up to the current one and changes nothing, since no history is kept; a future revision is code 11 ([kv revisions](kv-revisions.md#compaction)) |
| `POST /v3/lease/grant` | `ID`, `TTL` | `ID` 0 lets the node pick one ([KV leases](kv-leases.md)) |
| `POST /v3/lease/revoke` | `ID` | Deletes the lease's keys. Also at `/v3/kv/lease/revoke` |
| `POST /v3/lease/keepalive` | `ID` | A stream; see below |
| `POST /v3/lease/timetolive` | `ID`, `keys` | `TTL` -1 for an unknown lease. Also at `/v3/kv/lease/timetolive` |
| `POST /v3/lease/leases` | | Also at `/v3/kv/lease/leases` |
| `POST /v3/watch` | `WatchRequest` | A chunked stream; see below |
| `POST /v3/cluster/member/list` | `linearizable` | Voters and learners; see below |
| `POST /v3/cluster/member/add` | `peerURLs`, `isLearner` | Administrators only; see [Member changes](#member-changes) |
| `POST /v3/cluster/member/remove` | `ID` | Administrators only |
| `POST /v3/cluster/member/update` | `ID`, `peerURLs` | Administrators only |
| `POST /v3/cluster/member/promote` | `ID` | Administrators only |
| `POST /v3/maintenance/hash` | | etcd's older whole-store hash. The store keeps no history, so this is the `hashkv` hash at the node's current revision (`hash` and `header` only). Not etcd's hash, so compare it between kv nodes only. It walks the whole store on the Raft worker |
| `POST /v3/maintenance/hashkv` | `revision` | A hash of the node's own keys with their values, revisions, versions and leases at its current revision (`hash_revision`; also `compact_revision`, as no older one is kept). Replicas at the same revision give the same hash. Not etcd's hash, so compare it between kv nodes only. Only the current revision or 0 can be asked for; others are code 11. It walks the whole store on the Raft worker |
| `POST /v3/maintenance/snapshot` | | A backup of the node's kv store, as `{"result":...}` lines; see [Snapshots](#snapshots) |
| `POST /v3/maintenance/transfer-leadership` | `targetID` | etcd's MoveLeader: answered once the target leads ([handing leadership to a voter](membership-admin-api-design.md#handing-leadership-to-a-voter)). Code 9 for an id that is no voter, 14 if it does not take over in two election timeouts. Not limited to administrators: any gateway client may call it, as any may write keys |
| `POST /v3/maintenance/alarm` | `action`, `memberID`, `alarm` | No alarms are ever raised (no space quota or corruption check), so `GET` and `DEACTIVATE` answer an empty list; `ACTIVATE` is code 12 |
| `POST /v3/maintenance/defragment` | | Does nothing and succeeds: the store is in memory and keeps no history |
| `POST /v3/maintenance/status` | | `version`, `leader`, `raftIndex` (commit index), `raftTerm`, `raftAppliedIndex`, `isLearner`, and, not etcd's, `leaderLeaseRemainingMs`: on the leader, how long no other node can become leader ([leader lease](leader-lease.md)); a transfer waits until it has expired |
| `POST /v3/auth/authenticate` | `name`, `password` | Code 9 `etcdserver: authentication is not enabled`: the kv store has no users |
| `GET /version` | | `{"etcdserver":"3.5.0","etcdcluster":"3.5.0"}` |
| `GET /health` | | A linearizable read; `?serializable=true` for the node alone. 503 without a leader |

`/v3beta/` and `/v3alpha/` are accepted as prefixes too, as older clients use
them. Other paths answer 404.

Ranges sort (`sort_order`, `sort_target`) and filter (`min_mod_revision`,
`max_mod_revision`, `min_create_revision`, `max_create_revision`) in the
gateway: such a range reads the whole range from the node, then filters,
sorts and applies `limit`, so it costs as much as the range without a limit.
Ranges inside a transaction take the same options, applied in the gateway to
the results of the branch that ran, nested transactions included; the store
reads such a range whole within the transaction. Transactions nest
through `request_txn`, answered as `response_txn`, up to 8 levels
([nested transactions](kv-revisions.md#extended-operations)).

### Members

The member list has every voter and learner of the node's configuration with
`ID`, `name` (`node<ID>`), `peerURLs` and `clientURLs`. `peerURLs` is the
member's address in the newest committed membership target, which a member
added or moved by `kv --admin` or the gateway has, else its `--node`
address. Clients such as Patroni connect to the `clientURLs`, and a node
knows only its own gateway address, so give every node the same list as in
etcd's static configuration:

```
kv --server --id 1 --node ... --gateway-listen 10.0.0.1:2379 \
   --gateway-member 1=http://10.0.0.1:2379 --gateway-member 2=http://10.0.0.2:2379 \
   --gateway-member 3=http://10.0.0.3:2379
```

A member that is not listed has no `clientURLs` (the node's own is
`http://` and its `--gateway-listen` address). The list and the status come
from the node's own Raft state; `linearizable` is accepted and has no effect.
Header `raft_term` is the node's term.

### Member changes

`member/add`, `remove`, `update` and `promote` commit membership targets as
`kv --admin` does ([membership admin](membership-admin-api-design.md)): each
reads the leader's status, builds the target, and sends it with the
configuration index it read, so two changes cannot overwrite each other. A
change in flight, a leader election or a busy leader is retried for up to 10
seconds, then answered with code 14. The reply comes once the target commits;
the configuration change itself (learner staging, the joint configuration)
follows, as after `kv --admin add`.

| Route | Target | Errors |
|---|---|---|
| `add` | The voters plus a new id, with its address. The id is the next free one, one more than the largest member id; the reply's `member.ID` gives it, and the new node must be started with that `--id` | Code 3 for `peerURLs` that is not one `http://` or `https://` URL of an `ip:port` |
| `add` with `isLearner` | The same voters, with the new id's address: the replicas add it as a learner | |
| `remove` | The voters without the id, which is retired, so it leaves as in etcd (`kv --admin remove` keeps it as a learner). Works for a learner too | Code 5 for an unknown id |
| `update` | The same voters, with a new address for the id, as `kv --admin move` | Code 5 for an unknown id |
| `promote` | The voters plus a learner the node knows | Code 9 for a voter, 5 for an unknown id |

A target the leader refuses (removing the last voter, a voter without the
needed support) is code 9 with its reason. A new node bootstraps like the
cluster did: with the original voters in its `--peer-config` and itself as a
learner (as in `test/smoke_kv_gateway_members.py`); it learns later members'
addresses from the committed targets.

The routes need an administrator, decided as for `kv --admin`: the node must
run with `--membership-admin`, and the client must connect from an address in
`--membership-admin-from` (plain gateway) or present a gateway client
certificate named by `--membership-admin-cert-name`
(`miniraft://<cluster>/admin/<name>`, which needs peer TLS for the cluster id
and `--gateway-tls-ca` to verify it). Anyone else gets code 7, "permission
denied". On a follower the change is forwarded to the leader over the peer
connection, which the leader checks too: over plain TCP the peers' address
must be in the leader's `--membership-admin-from`.

### Lease keep-alive

In etcd keep-alive is a bidirectional stream, and its gateway answers each
request message with one line, `{"result":{...}}`, or `{"error":{"grpc_code",
"http_code","message","http_status"}}` for a request that fails. Here the
request body may hold up to 1024 JSON objects, one keep-alive each, and the
response has one line for each, in order, once all are answered. A client that
keeps a lease alive sends one request per renewal, as Patroni does. A
keep-alive of an unknown lease answers time to live 0 (left out of the JSON),
as in etcd.

Keep-alive and time to live are answered by the leader, whose clock decides
expiry: on a follower they go to the leader like any default read. A grant
with `TTL` 0 or less is refused with code 3, where etcd would raise it to
its minimum.

### Watches

`POST /v3/watch` with `{"create_request":{...}}` opens a [kv
watch](kv-watches.md) on the node the gateway runs on: `key`, `range_end`,
`start_revision`, `prev_kv`, `progress_notify`, `filters` (`NOPUT`,
`NODELETE` or 0, 1) and `watch_id` (otherwise the lowest unused id, from 0).
The response is chunked, one line per watch frame as etcd's gateway writes
it, until the watch ends or the client goes away:

```
{"result":{"header":{"member_id":"2","revision":"5"},"created":true}}
{"result":{"header":{"member_id":"2","revision":"6"},"events":[{"kv":{"key":"dy9h","create_revision":"6","mod_revision":"6","version":"1","value":"MQ=="}}]}}
{"result":{"header":{"member_id":"2","revision":"7"},"events":[{"type":"DELETE","kv":{"key":"dy9h","mod_revision":"7"}}]}}
```

PUT, etcd's default event type, has no `type` field. A canceled watch has
`canceled`, `cancel_reason` and, when its start revision is no longer in the
history, `compact_revision`. A watch that fails (its frames overflowed the
connection) ends with a stream error line. A body may hold up to 64 create
requests, each its own watch on one response. `cancel_request` and
`progress_request` answer code 12: the whole body arrives before the
watches start, so there is nothing for them to act on; a client ends a watch
by closing the connection.

While a watch is idle the gateway checks every 20 ms whether its client has
closed the connection, so the node's watch goes at once.

## Not covered

What an etcd v3 client may expect that the gateway does not offer (as of
2026-12-26). Each answers 404 unless noted.

- **gRPC.** Only the JSON gateway over HTTP/1.1. etcdctl and Go's
  `clientv3`, which speak gRPC over HTTP/2, cannot connect.
- **History.** The kv store keeps no old revisions: a range at a past
  revision is "compacted", and `/v3/kv/compaction` has nothing to drop. A watch can
  start a little in the past, from each node's window of recent changes,
  but not before it ([kv watches](kv-watches.md)). Revisions are log
  indexes, so they jump ([kv revisions](kv-revisions.md)).
- **Auth.** No users or roles; `/v3/auth/authenticate` answers code 9
  "authentication is not enabled", which Patroni accepts. Use the
  [TLS](#tls) client certificates to restrict access.
- **Maintenance.** No `downgrade`. `alarm` and `defragment`
  answer as for a cluster with nothing to report or do.
  A snapshot restores only by replay: see [Snapshots](#snapshots).

Failover takes about 1 to 1.7 s at kv's default timing
([timing](timing.md#failover-time)).

## Snapshots

`POST /v3/maintenance/snapshot` backs up the store as etcd's gateway streams
its Snapshot call: one `{"result":...}` line per piece of up to 64 KiB, each
with `header`, `remaining_bytes` (left out when 0, on the last line) and
`blob` in base64, plus `applied_index`, the node's applied index. The blob is
the node's kv snapshot image (the format of
[kv revisions](kv-revisions.md#compatibility)) followed, as etcd's, by its
SHA-256. The image is built in memory on the Raft worker, so the call is
refused with code 8 when the store's image would exceed 64 MiB. A follower
answers from its own state, which may trail the leader's.

```
curl -s localhost:2379/v3/maintenance/snapshot -d '{}' |
  python3 -c 'import sys, json, base64; sys.stdout.buffer.write(b"".join(
    base64.b64decode(json.loads(l)["result"]["blob"]) for l in sys.stdin if l.strip()))' > backup.db
kv --admin 10.0.0.9:7001 load-image backup.db
```

`kv --admin ip:port load-image <file>` restores by replay: it checks the
SHA-256, reads the keys from the image and writes them into a running cluster
as ordinary puts, up to 128 a transaction, retrying through elections until
`--admin-timeout`. It refuses a cluster that already has keys. Restored keys
get new create and mod revisions and version 1, and leases are not restored,
so leased keys come back without one. Clients that compare revisions must
read them again after a restore; this is untested with Patroni. The puts need
no administrator rights. etcd's own restore (`etcdutl snapshot restore`) keeps revisions by
seeding a new data directory; miniraft's durable storage cannot yet start at
a snapshot.

## JSON form

As etcd's gateway writes it: keys and values are base64, 64-bit numbers are
strings (`"revision":"5"`), and fields at their default (zero, false, empty)
are left out, so a failed transaction has no `succeeded` field and an empty
range has no `kvs` and no `count`. Requests may use snake_case or camelCase
names, numbers or strings for numbers, enum names or numbers (`"target":"MOD"`
or `"target":2`), and base64 with the standard or URL-safe alphabet, padded or
not.

Every response header has `revision`, the store's revision that the answer
reflects: the index of the last entry that changed a key, so, as in etcd, it
moves only when keys change, not on a new leader's or a configuration entry
(for a write that changed keys, the revision the write made; see
[KV revisions](kv-revisions.md)); and `member_id`, the node's id. `cluster_id` and `raft_term` are left out.

## Errors

etcd's gateway form, with the HTTP status for the gRPC code:

```
{"error":"etcdserver: requested lease not found","code":5,"message":"etcdserver: requested lease not found"}
```

| Code | HTTP | When |
|---|---|---|
| 3 InvalidArgument | 400 | Bad JSON or base64, a missing key, and the kv store's own refusals (`etcdserver: ...` texts) |
| 5 NotFound | 404 | `etcdserver: requested lease not found`; an unknown path |
| 11 OutOfRange | 400 | `etcdserver: mvcc: required revision has been compacted` or `... is a future revision` |
| 12 Unimplemented | 501 | Calls and options not done yet |
| 14 Unavailable | 503 | `etcdserver: request timed out`, `etcdserver: leader changed` |
| 8 ResourceExhausted | 429 | `etcdserver: too many requests` (the node's admission limits) |

The texts come from the kv store (docs/kv-revisions.md, docs/kv-leases.md).
For this the core now puts the text of an application's `TMessageError` from
a read into the `ApplicationReadFailed` reply's Data, as it already did for
refused writes.

## How it works

The gateway runs in the kv server's own event loop. Each HTTP connection is an
in-process client of the node's request processor: `TRaftServer::
OpenLocalConnection` gives a `TLocalConnection`, `SendLocal` hands it a
`TCommandRequest` on the Raft worker as if it had come from a socket, and
`ReceiveLocal` waits for the reply. Requests therefore get everything a
network client gets: forwarding to the leader from a follower, admission
limits, linearizable reads, and the same replies. `CloseLocal` cleans up the
connection's waiting requests when the HTTP connection ends.

A write's reply comes from the leader once the write commits, which can be
before the node the gateway runs on has applied it. The gateway then waits,
up to 5 s, until that node has applied the write before answering, so a
client that stays with one node reads its own writes even with
`serializable: true`.

HTTP: requests need `Content-Length` (chunked bodies answer 411); headers are
bounded at 64 KiB and bodies at 16 MiB (413); keep-alive is the default for
HTTP/1.1, and `Expect: 100-continue` is answered. Watch responses are
chunked. A connection idle for 5
minutes is closed.

## TLS

```
kv --server ... --gateway-listen 10.0.0.1:2379 \
   --gateway-tls-cert gateway.crt --gateway-tls-key gateway.key [--gateway-tls-ca clients-ca.crt]
```

serves the gateway over HTTPS, independent of the peers' `--tls-*`. With
`--gateway-tls-ca` a client must present a certificate from that CA (as
etcd's `--client-cert-auth`), and `--gateway-tls-crl pem` refuses the client
certificates its revocation lists name (keep them current: once a list is past
its next update, every client is refused; the expiry report warns first); without it any client may connect, so bind the
listener to a network you trust. The node's own `clientURLs` entry becomes
`https://`; give `--gateway-member` `https://` URLs too. Bad files stop
startup. SIGHUP reads the files again, the revocation list included, with the peers' TLS files: new
connections get the new certificate, open ones keep theirs, and if a file is
bad the current certificates stay and the log says `Gateway TLS reload
failed`. The log reports the gateway certificate's expiry as it does the
peers' (`Gateway TLS certificate … expires soon`): at startup, after a reload
and every `--tls-expiry-report-seconds`, when fewer than
`--tls-expiry-warn-days` are left. These two options alone, with
`--gateway-tls-cert`, leave the peers without TLS.

Each TLS connection is terminated by the gateway and piped through a socket
pair to the same HTTP code as plain connections, so keep-alive, watches and
disconnect checks behave alike. A client that has not finished its handshake
within 10 s, or when the server stops, is disconnected. Without TLS, bind the
gateway to localhost or a private network.

## Tests

- `test/test_kv_gateway.cpp` runs routed calls against a `TKv`: the JSON form,
  sorting and filters, transactions, error codes and statuses, the HTTP parser,
  JSON and base64 corner cases, and `TLocalConnection`'s bounds.
- `test/patroni_kv_gateway.py` makes every call of Patroni's own etcd3
  client (the steps of pgraft's `test/etcd/patroni_calls.py`) through a
  follower's gateway on a three-node cluster: initialize, members with
  leases, leader acquire, update (with its nested transactions), take and
  delete, config, failover, history and sync keys with revision checks, the
  watch waking the other node, lease expiry, and `authentication is not
  enabled`. Then it kills that follower and checks that Patroni goes on
  through another member's `clientURLs`. With `--tls`
  (`test_kv_gateway_patroni_tls`) the gateways serve mutual TLS and Patroni
  connects with `protocol: https`, `cacert`, `cert` and `key`, under the
  strict certificate checks of current Python and urllib3. It needs Patroni and psycopg in the
  Python that runs it and is skipped otherwise:

  ```
  python3 -m venv venv && venv/bin/pip install 'patroni[etcd3]' 'psycopg[binary]'
  cmake -DMINIRAFT_PATRONI_PYTHON=$PWD/venv/bin/python ..   # or run the script directly
  ```
- `test/smoke_kv_gateway_tls.py` runs the gateways over mutual TLS: keep-alive
  requests (also after an idle pause), a watch, `https` member URLs, refusal
  of a client without a certificate and of plaintext, a revoked client
  certificate refused once SIGHUP reloads the revocation list, a SIGHUP certificate
  reload (also with a bad key file), the expiry report of a short-lived
  certificate on a node without peer TLS, and a clean stop while a
  raw connection never sends its handshake.
- `test/smoke_kv_snapshot.py` takes a snapshot of a three-node cluster
  through a follower's gateway, checks the pieces, `remaining_bytes` and the
  SHA-256, and restores it into a fresh node with `kv --admin load-image`:
  the same keys and values (binary ones included), no leases. A file whose
  checksum fails and a second load into the non-empty node are refused.
- `test/smoke_kv_gateway.py` drives a follower's gateway on a three-node
  cluster with `http.client`: keep-alive read-your-writes, Patroni's
  create-if-absent transaction, errors, and writes after the leader dies,
  with the header revision unchanged across that failover (the new leader's
  entry changes no key).
