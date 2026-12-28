# MiniRaft-CPP

[![Number of GitHub stars](https://img.shields.io/github/stars/resetius/miniraft-cpp)](https://github.com/resetius/miniraft-cpp/stargazers)
![GitHub commit activity](https://img.shields.io/github/commit-activity/m/resetius/miniraft-cpp)
[![GitHub license which is BSD-2-Clause license](https://img.shields.io/github/license/resetius/miniraft-cpp)](https://github.com/resetius/miniraft-cpp)

A C++20 implementation of the Raft consensus algorithm, built on C++20
coroutines and the [coroio](https://github.com/resetius/coroio) asynchronous
I/O library. It covers leader election, log replication, persistence,
snapshots and membership changes, and ships example key-value and SQLite
services.

> **Status: experimental (alpha).** This fork hardens the upstream project
> for correctness: strict-majority commits, durable storage, compaction,
> joint-consensus membership and fault-injection testing. Read the
> [capability matrix](docs/capability-matrix.md) for what is supported and
> its operational limits, and the [correctness baseline](docs/correctness-baseline.md)
> for the remaining release gates.

## Contents

- [Features](#features)
- [Project layout](#project-layout)
- [Building](#building)
- [Quick start](#quick-start)
- [Using MiniRaft in your project](#using-miniraft-in-your-project)
- [Documentation](#documentation)
- [Media](#media)

## Features

| Area | What you get |
|---|---|
| Consensus | Leader election with [pre-vote](docs/pre-vote.md), [leadership expiration](docs/leadership-expiration.md), [leadership transfer](docs/leadership-transfer.md) and an optional [leader lease](docs/leader-lease.md); configurable [timing](docs/timing.md) |
| Reads | Linearizable [strong reads](docs/strong-reads.md) confirmed by a fresh majority |
| Storage | Checksummed, atomically published [durable state](docs/durable-state.md) (Linux), optionally written [off the event loop](docs/storage-off-event-loop-design.md) |
| Snapshots | [Log compaction](docs/compaction.md), [streamed](docs/snapshot-streaming-design.md) InstallSnapshot, and a [large-image mode](docs/large-snapshot-design.md) for images above 256 MiB |
| Membership | [Learners](docs/learners.md), [joint-consensus](docs/configuration-entries.md) voter changes and a [membership admin API](docs/membership-admin-api-design.md) |
| Clients | Leader [forwarding](docs/forwarding.md), bounded [pending requests](docs/pending-requests.md) and [idempotent writes](docs/client-idempotency-design.md) |
| Testing | Deterministic [simulation](docs/simulation.md), [fuzzing](docs/fuzzing.md), a [KV linearizability fault harness](docs/kv-linearizability.md) and [Maelstrom](docs/maelstrom.md) checks, with [coverage](docs/coverage.md) measured |

## Project layout

| Path | Contents |
|---|---|
| `miniraft/` | Core library: the Raft state machine (`raft.h`/`raft.cpp`), storage backends and snapshot format |
| `miniraft/net/` | Network server on coroio: peer connections, client handling, snapshot transfer |
| `examples/` | `kv` (key-value store), `sql` (SQLite), `maelstrom`, and the `debug_server`/`debug_client` log demo |
| `test/` | Unit, simulation and recovery tests (GoogleTest) |
| `tools/faults/` | Fault-injection harnesses (kill, pause, partition, netem, power loss) |
| `formal/` | TLA+ models |
| `docs/` | Design notes and follow-up records (see [Documentation](#documentation)) |

## Building

Requirements: a C++20 compiler, CMake 3.20+, pkg-config and GoogleTest
(`libgtest-dev`, for tests). The network layer and examples also need the coroio submodule and,
on Ubuntu, `liburing-dev`, `libssl-dev` and `libsqlite3-dev`.

```sh
git clone https://github.com/resetius/miniraft-cpp
cd miniraft-cpp
git submodule update --init --recursive
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

Pass `-DMINIRAFT_BUILD_NETWORK=OFF` to build only the core library and its
tests, without coroio.

Each GoogleTest test is its own CTest entry, named `Suite.test`, with the
label `unit`: `ctest --test-dir build -L unit -j8` runs them in parallel,
`ctest --test-dir build -R '^Raft\.'` one suite. A test binary also runs on
its own, as in `build/test/test_raft --gtest_filter='Raft.commit_advance*'`.

## Quick start

### Key-value store

Start three servers, each in its own terminal:

```sh
build/examples/kv --server --id 1 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
build/examples/kv --server --id 2 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
build/examples/kv --server --id 3 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
```

Then connect a client:

```sh
build/examples/kv --client --node 127.0.0.1:8001:1
```

| Command | Effect |
|---|---|
| `set <key> <value>` | Add or update a value |
| `get <key>` | Read a value |
| `list` | List all key/value pairs |
| `del <key>` | Delete a key |
| `rev <key>`, `range <from> <to>`, `prefix <p>` | Read keys with their revisions |
| `cas <key> <mod revision> <value>`, `cad <key> <mod revision>` | Set or delete a key only if it has not changed |
| `grant <ttl> [id]`, `revoke <id>`, `keepalive <id>`, `ttl <id>`, `leases` | Manage leases |
| `lput <key> <lease id> <value>` | Put a key attached to a lease |
| `watch <key> [revision]`, `watchprefix <p> [revision]` | Print changes as they happen |

Keys carry etcd style revisions, and the server also answers range reads and
compare-then-write transactions ([KV revisions and transactions](docs/kv-revisions.md)).
Leases expire keys when nobody keeps them alive ([KV leases](docs/kv-leases.md)),
and watches push changes to clients ([KV watches](docs/kv-watches.md)).
`--gateway-listen ip:port` serves etcd v3 JSON for the KV, lease, watch, member and status calls, over HTTPS with `--gateway-tls-cert`/`--gateway-tls-key`
([KV etcd v3 JSON gateway](docs/kv-gateway.md)).

Add `--durable` to keep state across restarts and `--snapshots N` to compact
every N entries. A durable server creates its storage only when started with
`--initialize`, the first time it runs, and refuses `--initialize` once storage
exists. A node whose storage is lost must rejoin under a new ID
([lost storage](docs/durable-state.md#lost-storage)). Run `build/examples/kv --help` for all options,
including learners, peer config files and snapshot staging.

For a supervisor (systemd, a container runtime or a parent process): once its
listeners accept connections, a server prints `ready node <id> listening on
<address>:<port>` on stdout, the only line it writes there; its logs go to
stderr. On SIGTERM or SIGINT it stops accepting
requests, closes its peer and client connections, flushes storage, prints
`Stopped` on stderr and exits with status 0. A checkpoint being written
finishes first, for up to 60 s. If it does not, if the rest of the stop
takes more than 10 s, or if a second signal arrives, the server exits at
once with status 1.
Durable storage survives that, as it survives a kill.
SIGHUP rereads the peer config and TLS files that were given and is
harmless without them (the server logs "SIGHUP: nothing to reload"), so a
supervisor may send it on every reload.

Options can also come from a file, `--config node.conf`, one per line: `name
value`, `name=value` or a bare `name` for a switch, with or without the leading
`--`; blank lines and `#` comments are skipped. The file's options take the place
of `--config`, so options after it on the command line override single-valued
ones, and `--node` and `--learner` add to the file's. An error in the file names
its line. `--data-dir dir` keeps the storage files there instead of in the
working directory; other relative paths, the config file's included, stay
relative to the working directory.

```sh
# node1.conf
server
id 1
node 127.0.0.1:8001:1
node 127.0.0.1:8002:2
node 127.0.0.1:8003:3
durable
data-dir /var/lib/kv/node1
```

### Log replication demo

`debug_server` and `debug_client` replicate plain strings. Start the servers
the same way (`build/examples/debug_server --id 1 --node ...`), then run
`build/examples/debug_client --node 127.0.0.1:8001:1`. Each line you type is
appended to the log; `_ N` reads entry N.

## Using MiniRaft in your project

Install the core library and use `find_package`, as described in the
[CMake package guide](docs/cmake-package.md), or add it as a git submodule:

```cmake
add_subdirectory(miniraft)        # consensus only: link miniraft
add_subdirectory(miniraft/net)    # plus networking: link miniraft.net
```

The library's `TDurableState` publishes synchronously unless constructed with
`TDurableState::TOptions{.AsyncPublication = true}`. An application that opts
in and drives `TRaft` itself, without `TRaftServer`, must call
`TRaft::ReleaseDurableMessages()` (or `ProcessTimeout`) after each completion
reported by `IState::SetCompletionCallback`; see
[storage off the event loop](docs/storage-off-event-loop-design.md).

## Documentation

Start with the [capability matrix](docs/capability-matrix.md). The rest is
grouped by topic.

**Overview**
- [Capability matrix](docs/capability-matrix.md) and [correctness baseline](docs/correctness-baseline.md)
- [Repository review (2026-11-17)](docs/repository-review-2026-11-17.md)
- [Upstream sync record](docs/upstream-sync.md)

**Consensus and replication**
- [Consensus validation](docs/consensus-validation.md), [proposal admission](docs/proposal-admission.md), [legacy log terms](docs/legacy-log-terms.md)
- [Pre-vote](docs/pre-vote.md), [leadership expiration](docs/leadership-expiration.md), [leadership transfer](docs/leadership-transfer.md), [leader lease](docs/leader-lease.md), [timing](docs/timing.md)
- [Strong reads](docs/strong-reads.md), [replication pipeline](docs/replication-pipeline-design.md)
- [Memory log ownership](docs/memory-log-ownership.md), [term lookups](docs/term-lookups.md)

**Networking and clients**
- [Network frames](docs/network-frames.md), [message extents](docs/message-extents.md), [outbound queue bounds](docs/outbound-queue-bounds.md)
- [Forwarding](docs/forwarding.md), [pending requests](docs/pending-requests.md), [client idempotency](docs/client-idempotency-design.md), [server-pushed streams](docs/streams.md)
- [KV revisions and transactions](docs/kv-revisions.md), [KV leases](docs/kv-leases.md), [KV watches](docs/kv-watches.md), [KV etcd v3 JSON gateway](docs/kv-gateway.md)

**Storage and recovery**
- [Durable state](docs/durable-state.md), [storage off the event loop](docs/storage-off-event-loop-design.md), [persistence recovery](docs/persistence-recovery.md)
- [Application recovery](docs/application-recovery.md), [legacy disk-state migration](docs/legacy-disk-state-migration.md)
- Voter binding: [trusted legacy binding](docs/trusted-legacy-voter-binding.md), [its lifecycle](docs/trusted-legacy-voter-lifecycle.md), [startup proof](docs/legacy-voter-proof-startup.md)

**Snapshots and compaction**
- [Snapshots](docs/snapshots.md), [compaction](docs/compaction.md), [compaction certificates](docs/compaction-certificate-design.md), [follower compaction barrier](docs/follower-compaction-barrier.md)
- Transfer: [streaming](docs/snapshot-streaming-design.md), [large images](docs/large-snapshot-design.md), [retries](docs/snapshot-retries.md), [pinning](docs/snapshot-pinning.md), [pin budget](docs/snapshot-pin-budget.md), [transfer expiry](docs/snapshot-transfer-expiry.md)
- Validation: [committed terms](docs/snapshot-committed-terms.md), [contact validation](docs/snapshot-contact-validation.md), [covered snapshots](docs/covered-snapshot-identity.md), [unsupported term preflight](docs/unsupported-snapshot-term-preflight.md), [metadata term preflight](docs/snapshot-metadata-term-preflight.md)

**Membership**
- [Learners](docs/learners.md), [configuration entries](docs/configuration-entries.md), [joint quorum](docs/joint-quorum.md), [membership admin API](docs/membership-admin-api-design.md)
- [Online learner staging](docs/online-learner-staging.md), [network learners](docs/online-learner-network.md), [server membership reconciliation](docs/server-membership-reconciliation.md)
- [Configuration history](docs/configuration-history.md), [configuration scan](docs/configuration-scan.md), [scan identity](docs/configuration-scan-identity.md)

**Membership in snapshots**
- Joint: [joint snapshots](docs/joint-snapshots.md), [joint snapshot runtime](docs/joint-snapshot-runtime.md)
- Stable: [stable configuration snapshots](docs/stable-configuration-snapshots.md), [their runtime](docs/stable-configuration-snapshot-runtime.md), [stable membership compaction](docs/stable-membership-compaction.md), [membership install](docs/stable-snapshot-membership-install.md)
- Continuity: [configuration](docs/configuration-snapshot-continuity.md), [metadata](docs/stable-snapshot-metadata-continuity.md), [storage](docs/stable-snapshot-storage-continuity.md), [checkpoints](docs/stable-snapshot-checkpoint-continuity.md), [durable configuration snapshots](docs/durable-configuration-snapshots.md)

**Applications**
- [Application payloads](docs/application-payloads.md)
- SQL: [application](docs/sql-application.md), [read-only policy](docs/sql-readonly.md), [read budgets](docs/sql-read-budgets.md), [snapshots](docs/sql-snapshots.md)

**Testing**
- [Simulation](docs/simulation.md), [fuzzing](docs/fuzzing.md), [KV linearizability harness](docs/kv-linearizability.md), [Maelstrom](docs/maelstrom.md), [coverage](docs/coverage.md), [CI and known intermittent failures](docs/ci.md)

## Media

1. [Implementation of the Raft Consensus Algorithm Using C++20 Coroutines](https://dzone.com/articles/implementation-of-the-raft-consensus-algorithm-usi)
2. [Разработка сетевой библиотеки на C++20: интеграция асинхронности и алгоритма Raft (часть 1)](https://www.linux.org.ru/articles/development/17447126)
3. [Разработка сетевой библиотеки на C++20: интеграция асинхронности и алгоритма Raft (часть 2)](https://www.linux.org.ru/articles/development/17449693)
4. [High-performance network library using C++20 coroutines](https://habr.com/ru/articles/768418/)
5. [Simplifying Raft with C++20 coroutines](https://youtu.be/xztv-zIDLxc?si=3amGsi0Co9ZP6flT)
