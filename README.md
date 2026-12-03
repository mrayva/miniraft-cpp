# MiniRaft-CPP

This fork's first milestone fixes strict-majority commit selection and FIFO
request completion, and adds deterministic consensus failure tests.
See the [correctness baseline and review](docs/correctness-baseline.md) for
validation, build instructions and remaining production release gates.
The core library installs a CMake package for downstream `find_package`
consumers; see the [CMake package guide](docs/cmake-package.md).
The milestone is experimental; durable crash recovery is not established.
For the current membership, snapshot and recovery capabilities and their
operational limits, see the [capability matrix](docs/capability-matrix.md).
The [persistence recovery follow-up](docs/persistence-recovery.md) rejects
incomplete or structurally corrupt storage and fixes truncation/restart behavior.
Legacy `--persist` now syncs log and index files before atomically replacing
hard-state metadata, then syncs the containing directory. It still lacks the
checksummed whole-image format, persisted commit boundary and snapshot support
of the durable backend.
For new Linux stores, the opt-in [durable state backend](docs/durable-state.md)
adds checksummed atomic publication with file and directory synchronization.
The KV example selects it with `--durable`.
The KV and SQL examples publish that durable state on an I/O thread by default
(`--sync-storage` publishes on the Raft worker instead); the library's
`TDurableState` stays synchronous unless constructed with
`TDurableState::TOptions{.AsyncPublication = true}`. An application that opts in
and drives `TRaft` itself, without `TRaftServer`, must call
`TRaft::ReleaseDurableMessages()` (or `ProcessTimeout`) after each completion
reported by `IState::SetCompletionCallback`, or Raft messages and commits wait
for its next tick; see [storage off the event loop](docs/storage-off-event-loop-design.md).
The [strong-read follow-up](docs/strong-reads.md) requires a fresh majority for
`--consistent` reads and rejects pending reads when their leadership term ends.
Election, heartbeat, RPC and transfer intervals are configurable per instance;
see [Raft timing](docs/timing.md).
The [leadership-expiration follow-up](docs/leadership-expiration.md) makes a
leader yield after it stops hearing from a fresh quorum of active voters.
The [pre-vote follow-up](docs/pre-vote.md) probes the active stable or joint
quorum before persisting a new election term; all voters must be upgraded
together because older wire protocols do not recognize the new message types.
The [pending request follow-up](docs/pending-requests.md) prevents replacement
write acknowledgements, cleans up obsolete or disconnected requests, and bounds
pending request admission and lifetime, cached write replies and uncommitted
Raft log growth.
The [forwarding follow-up](docs/forwarding.md) preserves client cookies and binds
forwarded replies to their original leader, term and outbound peer.
The [network framing follow-up](docs/network-frames.md) handles fragmented input
and enforces type, frame, batch and AppendEntries payload bounds.
The [outbound queue follow-up](docs/outbound-queue-bounds.md) bounds per-peer
retained traffic and coalesces obsolete Raft retries.
The [consensus validation follow-up](docs/consensus-validation.md) checks RPC
identities and indices, protects committed prefixes and correlates acknowledgements.
The [application payload follow-up](docs/application-payloads.md) validates KV,
SQL and dummy-RSM data before access and provides pre-admission validation hooks.
The [SQL read policy](docs/sql-readonly.md) prevents requests marked as reads
from executing unreplicated mutations or connection controls.
The [SQL application follow-up](docs/sql-application.md) protects managed write
transactions and commits application progress together with successful changes.
The [SQL read budget follow-up](docs/sql-read-budgets.md) interrupts expensive
reads and bounds serialized output before appending each field or separator.
The [application recovery follow-up](docs/application-recovery.md) preserves
recovered progress and prevents committed commands from being applied again.
The [legacy log-term follow-up](docs/legacy-log-terms.md) rejects impossible
stored term sequences before they influence elections or log matching.
The [snapshot foundation](docs/snapshots.md) adds opt-in durable KV checkpoints
and tail-only application recovery with `--durable --snapshots N`. Logs remain
fully retained in that baseline. The [compaction follow-up](docs/compaction.md)
enables prefix deletion and chunked InstallSnapshot catch-up; a persisted
original voter binding remains required. Upgrade all voters
before enabling the new compaction behavior.
The [learner follow-up](docs/learners.md) adds non-voting catch-up and durable
voter binding. KV uses `--learner id` on every replica's configuration. The
[live joint-membership step](docs/configuration-entries.md) adds a durable-store
`TRaft` API for adding and removing nonleader voters through joint consensus;
local compaction now works after a committed stable transition. The bounded
[leadership-transfer follow-up](docs/leadership-transfer.md) enables removing
the active leader after the joint configuration commits. Joint snapshot
installation requires matching committed history and the
[joint snapshot runtime follow-up](docs/joint-snapshot-runtime.md) documents its
compaction barrier. A stable snapshot can cross a committed membership
transition when the receiver has the exact committed
stable identity and voter set. The network server reconciles peer response
readers as voters change roles.
The [snapshot retry follow-up](docs/snapshot-retries.md) prevents timeout retries
and strong-read traffic from starving delayed snapshot acknowledgements, and
prevents stale reader failures from destroying newer reconnect attempts.
The [snapshot pinning follow-up](docs/snapshot-pinning.md) lets an active transfer
finish while the leader continues compacting newer application state, and avoids
restarting a transfer when newer snapshots are published. Peer reconnects use a
five-second deadline when the socket adapter supports deadline-aware connect;
the `coroio` adapter cancels the timed-out connect and its poller event. Custom
adapters that expose only `Connect()` still rely on OS connection-failure timing.
The [proposal admission follow-up](docs/proposal-admission.md) restricts direct
Append calls to leaders, preventing nonleaders from creating conflicting commands
at the same log index and term.
The [memory log ownership follow-up](docs/memory-log-ownership.md) prevents
caller-owned entry buffers from changing entries already stored in TState.
The [term lookup follow-up](docs/term-lookups.md) avoids copying full payloads
when Raft needs only a retained entry's term.
The [joint quorum foundation](docs/joint-quorum.md) adds and tests dual-majority
arithmetic used by the live membership transition path.
The [joint snapshot metadata foundation](docs/joint-snapshots.md) adds a versioned
representation for a joint configuration at a snapshot boundary. The
[joint snapshot runtime follow-up](docs/joint-snapshot-runtime.md) enables local
compaction, recovery and transfer after the receiver commits the exact same
joint configuration; the configuration-entry protocol remains the only way to
change membership. The [follower compaction barrier follow-up](docs/follower-compaction-barrier.md)
retries the all-voter ACK certificate so each replica can checkpoint safely.
Leaders learn support from a reserved AppendEntries response bit before sending
the new RPC, so older peers are not sent an unknown message type. A peer on an
older version can continue replicating, but cannot compact a membership-bearing
snapshot locally until upgraded.
The [snapshot term preflight follow-up](docs/unsupported-snapshot-term-preflight.md)
rejects unsupported snapshot formats before a higher RPC term changes hard state.
The [snapshot metadata preflight follow-up](docs/snapshot-metadata-term-preflight.md)
checks the boundary, fixed voters, and stable identity before that term update.
The [configuration entry support](docs/configuration-entries.md) describes the
live joint-to-stable transition API and snapshot catch-up across committed
transitions. Joint snapshot transfer requires matching committed history.
Snapshot peers advertise configuration-lineage support and support for the
32-, 256- and 1,024-transition MRFTS006/007, MRFTS008/009 and MRFTS010/011
formats in AppendEntries responses. The leader selects the highest advertised
level. A peer that supports lineage but no history receives predecessor-only
MRFTS004/MRFTS005 metadata; a peer without lineage receives MRFTS003 stable or
MRFTS002 joint metadata without predecessor or transition history. MRFTS002
requires the exact committed joint configuration. MRFTS003 can match a
committed stable configuration or complete that exact committed joint
configuration's stable successor when the sender belongs to the new set. Fresh
learners have a separate bootstrap path. These formats cannot recover a stale
store across an unknown membership transition; recovery may require a fresh
learner if the trusted history anchor predates the metadata the peer supports.
Leader compaction rejects active voters that advertise no storage support for
InstallSnapshot or application snapshot restore. Offline peers must still
advertise both capabilities when they return. Custom RSMs default to
unsupported and must opt in after implementing complete validation and atomic
restore; older peers cannot distinguish application restore from storage
installation.
The [stable snapshot membership follow-up](docs/stable-snapshot-membership-install.md)
documents the committed-history checks for snapshot transfer after a voter
change.
The [configuration history validator](docs/configuration-history.md) checks an
offline retained-log sequence against a trusted baseline or joint snapshot.
The [configuration log scanner](docs/configuration-scan.md) validates a retained
suffix at a caller-supplied commit boundary and at its end.
The [configuration state comparison follow-up](docs/configuration-scan-identity.md)
includes phase and voter sets when reporting an uncommitted configuration.
The [online learner staging API](docs/online-learner-staging.md) lets embedders
add and remove leader-local, non-voting replication targets.
The [network learner follow-up](docs/online-learner-network.md) connects that
API to the built-in server's runtime drain loop.
The [server membership reconciliation follow-up](docs/server-membership-reconciliation.md)
starts peer response readers as staged learners become voters.
The [covered-snapshot follow-up](docs/covered-snapshot-identity.md) validates
snapshot boundary and voter metadata before acknowledging an already-covered image.
The [snapshot contact follow-up](docs/snapshot-contact-validation.md) waits for
a supported metadata prefix before a same-term image can refresh leader contact.
The [snapshot transfer expiry follow-up](docs/snapshot-transfer-expiry.md)
releases incomplete incoming images after 30 seconds without a valid chunk,
including on learners.
The [snapshot pin budget follow-up](docs/snapshot-pin-budget.md) bounds outgoing
transfer retention to two image generations and defers local compaction at the cap.
The [stable configuration snapshot foundation](docs/stable-configuration-snapshots.md)
preserves configuration identity. Raft can recover and install stable metadata
snapshots after local compaction across a stable membership change. The runtime
accepts them when the receiver's committed active set and stable identity match.
MRFTS002 joint snapshots can also be compacted and installed when the receiver
has the exact committed joint history. A snapshot may confirm a receiver's exact
validated pending transition at its boundary, but cannot introduce unknown
membership history. A receiver with that exact committed joint snapshot can
also install its stable successor when the image names the joint new voter set
and a voter in that stable set sends it. See the
[joint snapshot runtime rules](docs/joint-snapshot-runtime.md).
MRFTS004 stable and MRFTS005 joint snapshots retain the immediately preceding
stable voter set, its configuration identity, and the joint entry identity.
MRFTS006 stable and MRFTS007 joint snapshots add a bounded chain of up to 32
membership transitions. MRFTS008 stable and MRFTS009 joint snapshots extend
that limit to 256 transitions; MRFTS010 stable and MRFTS011 joint snapshots
extend it to 1,024 transitions. The leader selects among these formats from
the peer's advertised history level; an unadvertised peer receives only
predecessor lineage. A nonempty stale store can recover across
multiple compacted transitions when a transition in the chain matches its
exact trusted stable configuration and the sender belongs to every old and new
voter set in the suffix from that anchor. For a joint snapshot, the sender must belong to
both sets in each completed transition and to at least one side of the active
joint configuration. The runtime checks this metadata before persisting a
higher term. A disjoint transition, a chain that exceeds the bound, or a sender
missing from a required set still needs a fresh learner baseline or
independently verified history. Snapshot metadata and CRC do not authenticate
a peer or prove commitment by themselves. MRFTS006/MRFTS007 remain capped at 32
transitions; MRFTS008/MRFTS009 use the same payload with an explicit format
version and a 256-transition cap; MRFTS010/MRFTS011 raise the cap to 1,024.
The leader selects the history format from the peer's AppendEntries feature
advertisement and sends at most that format's history limit.
The [durable configuration snapshot follow-up](docs/durable-configuration-snapshots.md)
documents its voter-binding requirement and recovery boundary.
The [trusted legacy voter binding follow-up](docs/trusted-legacy-voter-binding.md)
adds an explicit migration path when an operator has an independent record of the original set.
The [migration lifecycle follow-up](docs/trusted-legacy-voter-lifecycle.md)
enforces that migration happens before Raft attaches to an unbound legacy store.
The [legacy voter startup proof follow-up](docs/legacy-voter-proof-startup.md)
requires recovered durable stores to provide voter proof before Raft can start.
The [legacy disk-state migration guide](docs/legacy-disk-state-migration.md)
documents the offline converter from split `TDiskState` files to a new durable base.
The [stable snapshot runtime follow-up](docs/stable-configuration-snapshot-runtime.md)
carries that identity through restore, InstallSnapshot, and later compaction.
The [stable membership compaction follow-up](docs/stable-membership-compaction.md)
preserves the active voter set when compacting after a completed transition and
recovers it from the snapshot while retaining the original storage binding.
The [metadata continuity follow-up](docs/stable-snapshot-metadata-continuity.md)
preserves the known identity across legacy-format refreshes and rejects conflicts.
The [storage continuity follow-up](docs/stable-snapshot-storage-continuity.md)
applies the same identity rule to direct memory and durable snapshot installs.
The [checkpoint restore follow-up](docs/stable-snapshot-checkpoint-continuity.md)
rejects standalone application checkpoints with a conflicting stable identity.
The [snapshot term validation fix](docs/snapshot-committed-terms.md) rejects
snapshot boundaries that contradict the follower's committed prefix.
The [message buffer follow-up](docs/message-extents.md) checks allocated buffer
and batch extents before accepting locally constructed frames.
The [SQL snapshot follow-up](docs/sql-snapshots.md) adds bounded SQLite snapshot
capture, validated restore and recovery from an application checkpoint left
behind a durably installed Raft snapshot.
The [Maelstrom checks](docs/maelstrom.md) run a miniraft node under Jepsen's
Maelstrom workbench and check its `lin-kv` history for linearizability under
network partitions.
The [KV fault harness](docs/kv-linearizability.md) checks five durable KV
servers for linearizability while it kills, pauses and partitions them.
The [upstream sync record](docs/upstream-sync.md) lists which upstream
miniraft-cpp and coroio commits were ported, are already covered, or do not
apply, as of the last review.

[![Number of GitHub stars](https://img.shields.io/github/stars/resetius/miniraft-cpp)](https://github.com/resetius/miniraft-cpp/stargazers)
![GitHub commit activity](https://img.shields.io/github/commit-activity/m/resetius/miniraft-cpp)
[![GitHub license which is BSD-2-Clause license](https://img.shields.io/github/license/resetius/miniraft-cpp)](https://github.com/resetius/miniraft-cpp)

## Table of Contents
- [Overview](#overview)
- [Key Features](#key-features)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Building the Project](#building-the-project)
  - [Running the Application](#running-the-application)
- [Example: State Machine (RSM) with Key-Value Store](#example-state-machine-rsm-with-key-value-store)
  - [Server Mode](#server-mode)
  - [Client Mode](#client-mode)
- [Media](#media)

---

## Overview
**MiniRaft-CPP** is a C++20 implementation of the Raft consensus algorithm.
It uses the [coroio library](https://github.com/resetius/coroio) for efficient asynchronous I/O and
aims to provide a straightforward reference for how Raft handles leader election,
log replication, and fault tolerance in a distributed system.

---

## Key Features
- **Leader Election** (supported)
- **Log Replication** (supported)
- **Persistence** (supported)
- **Snapshots** (opt-in KV compaction and InstallSnapshot; Linux durable backend, with stable/joint membership metadata when receiver history matches)
- **Membership Change** (durable joint-consensus add/remove, leadership transfer for leader removal, and matching-history snapshot recovery)

The project focuses on a clear, modular design that leverages C++20 coroutines to simplify asynchronous flows.

---

## Project Structure

- **`miniraft/`**
  This directory contains the **MiniRaft library**, which implements all core components required for Raft consensus.
  - **`raft.h` / `raft.cpp`**: Core files defining the Raft algorithm (leader election, log replication, etc.).

- **`miniraft/net/`**
  A **network library** that builds on top of MiniRaft and uses [coroio](https://github.com/resetius/coroio) for asynchronous I/O.
  - **`server.h` / `server.cpp`**: Main networking/server implementation for node-to-node communication and client handling.

- **`examples/`**
  Contains sample applications that demonstrate how to use the MiniRaft libraries:
  - **`kv.cpp`**: A distributed key-value store implemented on top of Raft.


### Using MiniRaft as a Git Submodule
If you want to embed this project into your own codebase as a submodule, you can do one of the following:

1. **Consensus Only**: If you only need the Raft consensus logic without networking, you can include:
```cmake
   add_subdirectory(miniraft)
```

Then link against the miniraft library.

2. **Consensus + Networking**: If you also need the built-in server/network layer, add:

```cmake
add_subdirectory(miniraft)
add_subdirectory(miniraft/net)
```

Then link against miniraft.net which also brings in miniraft internally.

---

## Getting Started

### Prerequisites
- A C++20-compatible compiler
- CMake 3.20 or newer
- [Cmocka](https://cmocka.org/) (for unit tests only)

Durable KV servers can share a [peer config file](docs/online-learner-staging.md#share-startup-endpoints-across-kv-replicas)
for voter and learner endpoints. On Linux, `SIGHUP` reloads supported endpoint
changes while the server is running.

### Building the Project
1. Clone the repository:
   ```
   git clone https://github.com/resetius/miniraft-cpp
   ```
2. Initialize and update the submodule:
   ```
   git submodule init
   git submodule update
   ```
3. Navigate to the project directory:
   ```
   cd miniraft-cpp
   ```
4. Build the project using CMake:
   ```
   cmake .
   make
   ```

### Running the Application

This is a simple application designed to demonstrate log replication in the Raft consensus algorithm.

To start the application, launch the servers with the following commands:
```
./server --id 1 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
./server --id 2 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
./server --id 3 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
```

To interact with the system, run the client as follows:
```
./client --node 127.0.0.1:8001:1
```
The client expects an input string to be added to the distributed log. If the input string starts with an underscore (`_`), it should be followed by a number (e.g., `_ 3`). In this case, the client will attempt to read the log entry at the specified number.

### Example: State Machine (RSM) with Key-Value Store

MiniRaft-CPP includes an example of a distributed Key-Value store implemented as a replicated state machine on top of Raft. The source code for this example resides in examples/kv.cpp

#### Server Mode

To start the KV store servers, use:
```
./kv --server --id 1 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
./kv --server --id 2 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
./kv --server --id 3 --node 127.0.0.1:8001:1 --node 127.0.0.1:8002:2 --node 127.0.0.1:8003:3
```

#### Client Mode

To run the KV client, use:
```
./kv --client --node 127.0.0.1:8001:1
```
The KV client expects commands as input:
1. `set <key> <value>` - Adds or updates a value in the KV store.
2. `get <key>` - Retrieves a value by its key.
3. `list` - Displays all key/value pairs in the store.
4. `del <key>` - Deletes a key from the store.

---

## Media
1. [Implementation of the Raft Consensus Algorithm Using C++20 Coroutines](https://dzone.com/articles/implementation-of-the-raft-consensus-algorithm-usi)
2. [Разработка сетевой библиотеки на C++20: интеграция асинхронности и алгоритма Raft (часть 1)](https://www.linux.org.ru/articles/development/17447126)
3. [Разработка сетевой библиотеки на C++20: интеграция асинхронности и алгоритма Raft (часть 2)](https://www.linux.org.ru/articles/development/17449693)
4. [High-performance network library using C++20 coroutines](https://habr.com/ru/articles/768418/)
5. [Simplifying Raft with C++20 coroutines](https://youtu.be/xztv-zIDLxc?si=3amGsi0Co9ZP6flT)
