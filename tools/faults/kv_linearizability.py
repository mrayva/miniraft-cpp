#!/usr/bin/env python3
"""Real-process linearizability check for the KV example.

Five durable `kv` servers run on localhost. Concurrent clients read and write
registers while a nemesis kills (SIGKILL) and restarts servers, pauses them
(SIGSTOP/SIGCONT), and partitions them. Every server reaches every peer through
its own TCP proxy, so a partition cuts both proxies of a pair. Each key's
history is checked for linearizability with a Wing-Gong/Lowe search, the
algorithm Porcupine uses.

    tools/faults/kv_linearizability.py [--binary build/examples/kv] [--seconds 60]
        [--seed N] [--reads consistent|leader|stale] [--idempotent] [--membership]
        [--power-loss --lazyfs PATH [--torn-writes|--reorder-writes]
                                    [--lying-fsync N [--lying-fsync-target all|log|snapshot]|
                                     --disk-rollback N|--forced-rollback]]
        [--clock-skew|--clock-drift [--faketime LIB]] [--lease-check]
        [--netem] [--storage-faults] [--slow-disk] [--corruption] [--snapshot-transfer-window N] [--value-bytes N] [--large-image MIB]
        [--workdir DIR] [--keep]

--reads leader sends reads without quorum confirmation (flags 0), which the
library documents as possibly stale while two leaders overlap; it is there to
probe that window, chiefly after pause-leader. --reads stale lets followers
answer from their own state (flags 2), which is not linearizable; the harness
must report it, which shows that it detects stale reads end to end.

--clock-skew runs each server under libfaketime with its own fixed clock rate:
the rates 0.5, 0.75, 1, 1.5 and 2 are shuffled over the five servers from the
seed. libfaketime scales the monotonic clock and the process's sleeps alike,
so a server at rate 2 lives through its election timeouts, heartbeats and
leadership expiration twice as fast as real time. Raft must stay safe under
any rates; only availability may suffer. A restarted server keeps its rate.
The run reports each server's leadership by rate, and fails if a skewed
server's process does not have libfaketime mapped.

--clock-drift starts from the same rates and then, every 3-8 s, gives one
server a different rate while it runs. Each server reads its spec from
n<i>/faketime.spec. Because libfaketime applies a rate from the process start,
the harness shifts the offset with each change, so the clock never steps back
(it may step forward by up to 0.05 s times the rate change). A restarted
server begins at offset 0 with its current rate.

--lease-check gives every server a gateway (--gateway-listen) and polls each
running server's /v3/maintenance/status every 20 ms. A reported
leaderLeaseRemainingMs promises that no other node leads until the harness
time read before the request plus that many milliseconds
(docs/leader-lease.md). The run fails if another server names itself leader
of a newer term before such a promise ends, or if no lease was ever reported.
The nemesis also asks the leader to transfer leadership through its gateway,
which must wait for its reported lease. With --clock-skew or --clock-drift the
promise rests on clock rates the faults break, so overlaps are reported, not
failed: they show the margin a client needs. The closest handover (the time
from the end of the last lease of an earlier term to the first sighting of a
new leader) is reported either way.

--netem runs the whole cluster in a private network namespace (the harness
re-executes itself under `unshare -rn`, which needs no root where unprivileged
user namespaces are allowed) and, alongside the other faults, shapes its
loopback with tc netem: episodes of 3-8 s, separated by 1-4 s without
shaping. An episode applies a random profile (delay 1-80 ms with jitter, which
also reorders packets, up to 5% loss, up to 2% duplication, up to 20%
reordering) to the whole loopback, or up to three profiles to chosen directed
server-to-server links, or 100% loss in one direction of one link (an
asymmetric partition). Links are told apart by their proxies' ports, with u32
filters into a prio qdisc's bands; the run reports how many packets crossed
the per-link profiles and fails if they saw none. The episodes come from their own
random stream, so the other faults keep their schedule.

--slow-disk preloads tools/faults/storage_fault.c into every server and,
alongside the other faults, slows one running server's disk at a time: every
2-6 s, for 3-8 s, each of its matching storage calls (the Raft store's syncs,
all its writes, or everything in its directory) stalls 20-500 ms of real time
before it runs. Half of the episodes pick the leader. A slow disk is a gray
failure: the server stays up, so the cluster must stay correct and keep
serving through a slow leader or follower. The run reports the ok operations
per second during episodes and otherwise, and fails if no episode stalled a
call. The episodes come from their own random stream.

--corruption adds a nemesis fault that stops a server, damages one of its
storage files at rest and restarts it: a flipped bit, a zeroed 512-byte block
or a truncation, in the Raft store's manifest, a log generation, a snapshot
sidecar or payload, or kv's checkpoint export. Damaged storage must make the
server exit with "Cannot open Raft storage" (or "Cannot open checkpoint
export") before it serves; the harness then puts the original bytes back and
the server must start. The run fails on a crash, a server that started from
a damaged manifest or export, or a run without a damaged file.

--value-bytes N pads each plain write's value to N bytes (at most 60000), so
snapshot images grow to megabytes; the history keeps only the value tag.
--snapshot-transfer-window N passes that option to every server. Each run
reports the InstallSnapshot traffic the proxies forwarded.

--large-image MIB runs the servers in large-image mode (1 GiB limit, a staging
directory each, compaction every 1000 entries) and, before the workload,
writes MIB of 60 KB filler values to distinct keys outside the checked
history; n3 (n4 if n3 leads after the warm-up) is down for all but the first
63 MiB, which let the leader mint a compaction certificate holding its large
limit. Servers use a 3 s election
timeout in this mode, since a large compaction blocks the Raft worker for
seconds. That server then restarts and must catch up from a snapshot
image of about MIB over the proxies; the run fails if no complete transfer
of an image above 256 MiB is seen within 300 s. MIB must exceed 256.

--idempotent runs the servers with --idempotent and writes through the KV
example's idempotent protocol: each client owns a session (epoch 1), and a
write is retried with the same session, sequence and payload, on any server,
until it gets a definite answer. Every write must then end ok or definitely
failed, and each session's reply log indexes must increase with its sequence
(a write applied twice would also reappear as an old value).

--membership starts nodes 1-4 as voters and node 5 as a learner (each from its
own --peer-config), then changes the voter set while the faults continue: it
promotes node 5 after 12 s and removes voter 1 after 32 s, by rewriting the
shared --membership-file and sending SIGUSR1 to every running server. The run
fails unless a server reports the final voter set active within 30 s of the end.

--membership-long runs a longer schedule (use --seconds 70 or more): promote
learner 5 at 10 s, demote voter 1 to a learner at 20 s, demote voter 4 at
30 s and, once voters 2,3,5 are active, remove learner 4 (stop it, rewrite
every peer config without it, SIGHUP); re-promote learner 1 at 40 s; at 52 s
demote voter 3 and 0.3 s later re-promote it, so the second target lands
while the first transition is in progress. A server that lags behind the removal rejects the
reload (its log still has 4 as a voter) and is signalled again every 2 s; one
that restarts meanwhile starts with an unreachable placeholder for 4; n1 is
kept down from just before the 2,3,5 change until 4 is retired, so at least
one restart must take that path. It fails
unless voters 1,2,3,5 become active after that pair, learner 4 was removed and
no server's latest reload failed; it reports which earlier targets became active and the status lines
logged since the pair.

--power-loss puts each server's working directory, where its durable state
lives, on its own LazyFS mount (https://github.com/dsrhaslab/lazyfs; --lazyfs
names the binary, with libpcache next to its build directory). Kills become
power losses: the server is killed, LazyFS drops everything it had not synced
(lazyfs::clear-cache), and the server restarts on the same mount. Data that a
server acknowledged before syncing it is then lost, which shows up as a
non-linearizable history or a failed recovery.

LazyFS runs single-threaded (FUSE's -s) unless --lazyfs-multithreaded is given.
Multi-threaded LazyFS races on its page cache's tables
(https://github.com/dsrhaslab/lazyfs/issues/19): it aborts with "Resource
deadlock avoided", segfaults or hangs, and its mount then disconnects. Two of
ten copies of one large-image seed failed that way on GitHub's runners.

--torn-writes (with --power-loss) makes the first fault a torn write and turns
half of the later single-server power losses into torn writes; a run in which
no tear was applied fails: LazyFS splits the next write to the server's current durable log into
two parts, persists only the first and crashes, losing all other unsynced
data. The server is killed, the mount remounted on the same root, and the
server restarted. Servers then compact every 2000 entries instead of 50, so the
targeted log file is not replaced before the next write reaches it. It must recover, discarding the torn tail, without losing
acknowledged entries; refusing to start counts as a crash.

--reorder-writes (with --power-loss) is --torn-writes with the write's later
bytes reaching the disk before its earlier ones: LazyFS splits the write into
thirds and persists a random set that is not a prefix (only the second, only
the third, the first and third, or the second and third), as a disk that
reorders an unsynced write's pages would. Each append is one write followed by
fdatasync, so there is no second unsynced write to the same file to reorder.

--lying-fsync N (with --power-loss, N of 1 or 2) models a device that
acknowledges flushes it never performs: the first fault, and later half the
power losses, make N servers' fsync and fdatasync calls in their data
directories return success without syncing (the storage shim's ERRNO=LIE), for
1-4 s, and then cut their power, so LazyFS drops everything those syncs
covered. Renames are metadata, which LazyFS passes through, so they survive. A
restarted server must either refuse its storage ("Cannot open Raft storage:
..."), and then stays down, or recover; any other exit is a crash. Lying
faults stop once refusals would leave fewer than three servers.
--lying-fsync-target log fakes only the Raft log sidecar's syncs
(state.durable.<i>.log.<n>): the manifest, which names the log and its size,
is still synced, so recovery meets a log shorter than its manifest says.
--lying-fsync-target snapshot fakes only snapshot files' syncs (any path
with ".snapshot.": the Raft store's snapshot sidecars and the kv state
snapshot). The default, all, fakes every sync in the data directory.

--disk-rollback N (N of 1-3) instead saves N servers' disks (their LazyFS
roots, synced data only) and 1-4 s later cuts their power and restores the
copies: every write, sync and rename since is lost, so each disk looks
consistent but has forgotten votes and log entries it acknowledged. Raft is
not specified to survive this; with the servers that kept their disks still
up, they normally win the next election and repair the others.
--forced-rollback is the positive control: every fault rolls back the leader
and two others while the remaining two stay down for 10 s, so the stale
majority elects a leader and takes writes. Meanwhile a verifier reads every
key written since the disks were saved, so the stale majority's answers enter
the history before a later write replaces a lost one. The run passes only if
the checker finds the lost writes (NOT linearizable).

Exit status 0 means every key was linearizable and no server crashed.
Exit status 3 means the run failed because a server's LazyFS exited or its
mount disconnected, and nothing else was wrong: the history checked
linearizable and every crashed server had lost its mount, or the run stopped
when a fault command found LazyFS gone. It prints a line starting
"INFRASTRUCTURE:". A non-linearizable history is status 1 whatever LazyFS did.
--kill-lazyfs SECONDS (with --power-loss) tests that path: that many seconds
into the run it SIGKILLs one server's LazyFS, so the run should end with
status 3.
Writes whose outcome is unknown (timeout, connection loss, an error that may
still commit) may or may not take effect; failed reads are discarded.
"""
import argparse
import atexit
import asyncio
import bisect
import os
import random
import glob
import json
import resource
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import zlib
from dataclasses import dataclass, field

NODES = 5
CLIENTS = 10
KEYS_PER_EPOCH = 3
EPOCH_SECONDS = 5
OP_TIMEOUT = 2.0
DEFINITE_WRITE_ERRORS = {3, 5}  # Overloaded, Unsupported: refused before the log.
# --value-bytes: plain writes pad their value tag to this many bytes, so that
# snapshot images grow to megabytes. The history keeps only the tag.
VALUE_BYTES = 0


EXIT_INFRASTRUCTURE = 3


# --reorder-writes: (parts, persisted parts) of a torn write, never a prefix.
REORDERED_PARTS = [(3, "2"), (3, "3"), (3, "1,3"), (3, "2,3")]


class LazyFSFailure(RuntimeError):
    """A server's LazyFS exited, its mount disconnected, or it did not mount:
    a failure of the test's file system, not of miniraft."""


def pad_value(tag):
    return tag + "." * (VALUE_BYTES - len(tag)) if VALUE_BYTES > len(tag) else tag


def unpad_value(stored):
    # A value of any other length keeps its padding and so matches no write.
    return stored.rstrip(".") if VALUE_BYTES and len(stored) == VALUE_BYTES else stored


def port_is_free(port):
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def server_ports(seed):
    """Server ports from a block below the kernel's ephemeral range (where the
    proxies and clients get theirs), chosen by seed so that runs in parallel
    with different seeds do not race for the same port."""
    for attempt in range(2000):
        # A busy block falls back by a large stride, not into the next seed's.
        base = 10000 + ((seed + attempt * 977) % 2000) * 10
        ports = {i: base + i for i in range(1, NODES + 1)}
        if all(port_is_free(port) for port in ports.values()):
            return ports
    raise RuntimeError("no free server port block")


# ---------------------------------------------------------------- proxies
INSTALL_SNAPSHOT_REQUEST = 6
INSTALL_SNAPSHOT_RANGE_REQUEST = 23
RANGE_FLAGS_OFFSET = 84  # TMessageEx (32) + five uint64 + LeaderId, Phase, ManifestVersion.
RANGE_WINDOWED = 1 << 1
# InstallSnapshot traffic the proxies forwarded between servers, so a run
# shows whether it exercised snapshot transfer at all.
SNAPSHOT_TRAFFIC = {"chunks": 0, "ranges": 0, "windowed": 0, "bytes": 0,
                    "largest_image": 0, "large_completed": 0}
# Checksum ranges of images above 256 MiB, by the receiving server's port.
LARGE_COMPLETED_TO = {}
# Per proxied link (sender id, receiver id): legacy InstallSnapshot chunks,
# and windowed or plain ranges sent after the link's first legacy chunk.
LEGACY_CHUNKS_BY_LINK = {}
RANGES_AFTER_LEGACY = {}
RANGE_SIZES_OFFSET = 48  # MetadataBytes, PayloadBytes (uint64 each).
RANGE_PHASE_OFFSET = 76
RANGE_PHASE_CHECKSUM = 3
STREAMED_MAX_BYTES = 256 * 2**20  # TSnapshot::MaxStreamedBytes.


class FrameCounter:
    """Counts InstallSnapshot frames in one direction of a proxied stream."""

    def __init__(self, target_port=None, link=None):
        self.target_port = target_port
        self.link = link  # (sender id, receiver id)
        self.buffer = bytearray()
        self.skip = 0
        self.broken = False

    def feed(self, data):
        if self.broken:
            return
        if self.skip:
            taken = min(self.skip, len(data))
            self.skip -= taken
            data = data[taken:]
        self.buffer += data
        while len(self.buffer) >= 8:
            kind, length = struct.unpack_from("<II", self.buffer)
            if length < 8:
                self.broken = True  # Not a frame boundary; stop counting this stream.
                return
            if kind == INSTALL_SNAPSHOT_RANGE_REQUEST:
                if len(self.buffer) < RANGE_FLAGS_OFFSET + 4:
                    return
                flags, = struct.unpack_from("<I", self.buffer, RANGE_FLAGS_OFFSET)
                metadata, payload = struct.unpack_from("<QQ", self.buffer, RANGE_SIZES_OFFSET)
                phase, = struct.unpack_from("<I", self.buffer, RANGE_PHASE_OFFSET)
                image = metadata + payload + 4
                SNAPSHOT_TRAFFIC["largest_image"] = max(SNAPSHOT_TRAFFIC["largest_image"], image)
                if phase == RANGE_PHASE_CHECKSUM and image > STREAMED_MAX_BYTES:
                    SNAPSHOT_TRAFFIC["large_completed"] += 1
                    LARGE_COMPLETED_TO[self.target_port] = LARGE_COMPLETED_TO.get(self.target_port, 0) + 1
                SNAPSHOT_TRAFFIC["ranges"] += 1
                SNAPSHOT_TRAFFIC["bytes"] += length
                SNAPSHOT_TRAFFIC["windowed"] += bool(flags & RANGE_WINDOWED)
                if self.link in LEGACY_CHUNKS_BY_LINK:
                    RANGES_AFTER_LEGACY[self.link] = RANGES_AFTER_LEGACY.get(self.link, 0) + 1
            elif kind == INSTALL_SNAPSHOT_REQUEST:
                SNAPSHOT_TRAFFIC["chunks"] += 1
                SNAPSHOT_TRAFFIC["bytes"] += length
                if self.link:
                    LEGACY_CHUNKS_BY_LINK[self.link] = LEGACY_CHUNKS_BY_LINK.get(self.link, 0) + 1
            if length <= len(self.buffer):
                del self.buffer[:length]
            else:
                self.skip = length - len(self.buffer)
                self.buffer.clear()
                return


class Link:
    """A one-way TCP proxy from one server to a peer's listening port."""

    def __init__(self, target_port, link=None):
        self.port = None  # Assigned by the kernel when the proxy starts.
        self.target_port = target_port
        self.link = link  # (sender id, receiver id)
        self.cut = False
        self.pairs = set()
        self.server = None

    async def start(self):
        self.server = await asyncio.start_server(self.accept, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]

    async def accept(self, reader, writer):
        if self.cut:
            writer.close()
            return
        try:
            up_reader, up_writer = await asyncio.wait_for(
                asyncio.open_connection("127.0.0.1", self.target_port), 1)
        except (OSError, asyncio.TimeoutError):
            writer.close()
            return
        pair = (writer, up_writer)
        self.pairs.add(pair)

        async def pipe(src, dst, counter=None):
            try:
                while data := await src.read(65536):
                    if self.cut:
                        break
                    if counter:
                        counter.feed(data)
                    dst.write(data)
                    await dst.drain()
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                for w in pair:
                    w.close()

        await asyncio.gather(pipe(reader, up_writer, FrameCounter(self.target_port, self.link)), pipe(up_reader, writer))
        self.pairs.discard(pair)

    def set_cut(self, cut):
        self.cut = cut
        if cut:
            for pair in list(self.pairs):
                for w in pair:
                    w.close()


# ---------------------------------------------------------------- servers
class Cluster:
    def __init__(self, binary, workdir, idempotent=False, seed=0, membership=False, lazyfs=None):
        self.lazyfs = lazyfs
        self.lazyfs_multithreaded = False  # --lazyfs-multithreaded; FUSE -s otherwise.
        self.torn_writes = False
        self.reorder_writes = False  # Torn writes persist a non-prefix part set.
        self.sync_storage = False  # Servers publish synchronously (--sync-storage).
        self.sync_compaction = False  # Checkpoints publish synchronously (--sync-compaction).
        self.snapshot_window = None  # --snapshot-transfer-window for every server.
        self.large_image = False  # Large-image mode (--large-image).
        self.snapshot_heap_mib = None  # Servers' held-capture heap budget (--snapshot-heap-mib).
        self.election_timeout_ms = 300
        self.max_inflight_appends = None  # --max-inflight-appends for every server.
        self.pipeline_hold_ms = None  # --pipeline-hold-ms for every server.
        self.leadership_expiration_ms = None  # --leadership-expiration-ms for every server.
        self.faketime = None
        self.clock_rates = {}  # Server id -> libfaketime rate.
        self.faketime_checked = set()
        self.clock_drift = False
        self.link_shaped_packets = 0  # Packets through per-link netem profiles.
        # Per-link episodes that shaped a link of the leader at their start or
        # end, and the packets through their profiles. Followers send each
        # other nothing, so an episode of follower links alone can see none.
        self.leader_link_episodes = 0
        self.leader_link_packets = 0
        self.clock_offsets = {}
        self.clock_starts = {}
        self.faketime_missing = set()
        self.mounts = {}
        self.unmount_registered = False
        self.membership = membership
        self.membership_file = os.path.join(workdir, "membership")
        # Membership targets go to the servers as admin requests
        # (--membership-admin) unless --membership-file-target is given.
        self.membership_admin = True
        self.target_generation = 0
        self.admin_requests = []  # (voters, outcome) per request
        self.idempotent = idempotent
        self.binary = binary
        self.workdir = workdir
        self.ports = server_ports(seed)
        self.links = {(i, j): Link(self.ports[j], (i, j))
                      for i in self.ports for j in self.ports if i != j}
        self.procs = {}
        self.expected_down = set()
        self.paused = set()
        self.retired = set()  # Removed from the cluster during the run.
        self.held = set()  # Kept down; the nemesis must not restart them.
        # Started at least once: later starts must find their storage, so a
        # server never silently recreates lost state (docs/durable-state.md).
        self.initialized = set()
        # --storage-faults: the shim every server preloads (inert until its arm
        # file exists), and faults that fired without stopping the server.
        self.storage_fault_lib = None
        self.lying_fsync = 0     # --lying-fsync N
        self.lying_fsync_target = "all"  # --lying-fsync-target
        self.disk_rollback = 0   # --disk-rollback N
        self.forced_rollback = False
        self.refused = set()     # Lied-to servers that refused their storage.
        self.lie_outcomes = []   # (server, "refused: <reason>" or "recovered")
        self.storage_survivals = []
        # --slow-disk: the same shim, whose delay arm stalls storage calls.
        self.shim_lib = None
        self.slow_disk = False
        self.slow_episodes = []  # (server, on leader, ms, began, ended, stalled)
        # --corruption: (server, kind, damage, outcome) per episode.
        self.corruption = False
        self.corruptions = []
        self.start_offsets = {}
        self.pending_reload = set()
        self.crashes = []
        # --lease-check: each server's gateway port, and the lease records.
        self.gateway_ports = {}
        self.leases = None

    def args(self, i):
        nodes = []
        for j, port in self.ports.items():
            via = port if j == i else self.links[(i, j)].port
            nodes += ["--node", f"127.0.0.1:{via}:{j}"]
        if self.membership:
            nodes = ["--peer-config", self.write_peer_config(i)] + (
                ["--membership-admin", "--membership-admin-from", "127.0.0.1"] if self.membership_admin
                else ["--membership-file", self.membership_file])
        return [self.binary, "--server", "--id", str(i), *nodes, "--durable",
                *(["--sync-storage"] if self.sync_storage else []),
                *(["--sync-compaction"] if self.sync_compaction else []),
                *(["--snapshot-transfer-window", str(self.snapshot_window)] if self.snapshot_window else []),
                *(["--snapshot-staging-dir", self.staging_dir(i), "--snapshot-staging-namespace", "kv",
                   "--large-snapshot-image-bytes", str(2**30)] if self.large_image else []),
                *(["--snapshot-heap-bytes", str(self.snapshot_heap_mib * 2**20)]
                  if self.snapshot_heap_mib else []),
                # Torn writes target the current log file, which each
                # compaction replaces; compact less often so it stays current.
                # A large image is captured in seconds; compact rarely.
                "--snapshots", "2000" if self.torn_writes else "1000" if self.large_image else "50",
                "--election-timeout-ms", str(self.election_timeout_ms),
                *(["--max-inflight-appends", str(self.max_inflight_appends)]
                  if self.max_inflight_appends is not None else []),
                *(["--pipeline-hold-ms", str(self.pipeline_hold_ms)]
                  if self.pipeline_hold_ms is not None else []),
                *(["--leadership-expiration-ms", str(self.leadership_expiration_ms)]
                  if self.leadership_expiration_ms is not None else []),
                *(["--idempotent"] if self.idempotent else []),
                *(["--gateway-listen", f"127.0.0.1:{self.gateway_ports[i]}"] if i in self.gateway_ports else [])]

    def leader_snapshot_bytes(self):
        """Size of the current leader's newest durable snapshot, or 0."""
        leader = self.leader()
        return 0 if leader is None else self.snapshot_bytes(leader)

    def smallest_running_snapshot_bytes(self):
        """The smallest newest durable snapshot among running servers, or 0
        if none runs. Any of them may lead when a lagging server returns,
        and catches it up from its own snapshot."""
        sizes = [self.snapshot_bytes(i) for i, proc in self.procs.items() if proc.poll() is None]
        return min(sizes) if sizes else 0

    def snapshot_bytes(self, i):
        """Size of server i's newest durable snapshot, or 0: its sidecar,
        plus its payload file when the payload was adopted
        (TDurableState::TOptions::AdoptSnapshotPayload)."""
        directory = self.data_dir(i)
        newest = {}
        for name in os.listdir(directory):
            for kind in (".snapshot.", ".payload."):
                parts = name.split(kind)
                if len(parts) == 2 and parts[0].startswith("state.durable.") and \
                        parts[1].replace(".", "").isdigit():
                    try:
                        index = int(parts[1].split(".")[0])
                        newest.setdefault(index, 0)
                        newest[index] += os.path.getsize(os.path.join(directory, name))
                    except (OSError, ValueError):
                        pass
        return newest[max(newest)] if newest else 0

    def staging_dir(self, i):
        # Not on the LazyFS mount with --power-loss: capture stages into an
        # O_TMPFILE, which FUSE does not support. Storage then copies an
        # adopted payload onto the mount instead of linking it.
        directory = os.path.join(self.workdir, f"n{i}", "staging")
        os.makedirs(directory, exist_ok=True)
        return directory

    async def start_links(self):
        for link in self.links.values():
            await link.start()

    def data_dir(self, i):
        """Where server i keeps its durable state: a LazyFS mount with --power-loss."""
        directory = os.path.join(self.workdir, f"n{i}")
        return os.path.join(directory, "data") if self.lazyfs else directory

    def mount(self, i):
        directory = os.path.join(self.workdir, f"n{i}")
        mount, root = os.path.join(directory, "data"), os.path.join(directory, "lazyfs-root")
        os.makedirs(mount, exist_ok=True)
        os.makedirs(root, exist_ok=True)
        fifo = os.path.join(directory, "faults.fifo")
        config = os.path.join(directory, "lazyfs.toml")
        with open(config, "w") as handle:
            handle.write(f'''[faults]
fifo_path="{fifo}"
[cache]
apply_eviction=false
[cache.simple]
custom_size="{"1024mb" if self.large_image else "512mb"}"
blocks_per_page=1
[filesystem]
log_all_operations=false
logfile="{os.path.join(directory, "lazyfs.log")}"
''')
        env = dict(os.environ)
        libpcache = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(self.lazyfs))),
                                 "libs", "libpcache", "build")
        env["LD_LIBRARY_PATH"] = ":".join(filter(None, [libpcache, env.get("LD_LIBRARY_PATH")]))
        output = open(os.path.join(directory, "lazyfs.out"), "ab")
        threading = [] if self.lazyfs_multithreaded else ["-s"]
        process = subprocess.Popen([self.lazyfs, mount, "--config-path", config, "-o", "modules=subdir",
                                    "-o", f"subdir={root}", "-f", *threading],
                                   stdout=output, stderr=output, env=env)
        deadline = time.monotonic() + 10
        while not os.path.ismount(mount):
            if process.poll() is not None or time.monotonic() > deadline:
                raise LazyFSFailure(f"LazyFS did not mount {mount}; see {directory}/lazyfs.out")
            time.sleep(0.05)
        self.mounts[i] = (process, mount, fifo)
        if not self.unmount_registered:
            atexit.register(self.unmount_all)  # Also when the run fails.
            self.unmount_registered = True

    def send_fault(self, i, command):
        """Writes a command to server i's LazyFS fault FIFO. Opening a FIFO for
        writing blocks until a reader opens it, so a LazyFS that had exited
        froze the whole run (a local run whose n1 mount disconnected on its own
        hung at the next power loss): open it without blocking, and fail when
        LazyFS is gone."""
        process, mount, fifo = self.mounts[i]
        directory = os.path.join(self.workdir, f"n{i}")
        if process.poll() is not None:
            raise LazyFSFailure(f"n{i}'s LazyFS exited with status {process.returncode}; "
                               f"see {directory}/lazyfs.out and lazyfs.log")
        try:
            fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        except OSError as error:
            raise LazyFSFailure(f"n{i}'s LazyFS does not read its fault FIFO ({error.strerror}); "
                               f"see {directory}/lazyfs.out and lazyfs.log") from error
        try:
            os.write(fd, command.encode())
        finally:
            os.close(fd)

    def lazyfs_failures(self):
        """Servers whose current LazyFS has exited or whose mount no longer
        answers ("Transport endpoint is not connected"), as {id: reason}.
        Call it before unmount_all."""
        failures = {}
        for i, (process, mount, _) in self.mounts.items():
            if process.poll() is not None:
                failures[i] = f"LazyFS exited with status {process.returncode}"
                continue
            try:
                os.stat(mount)
            except OSError as error:
                failures[i] = f"mount does not answer ({error.strerror})"
        return failures

    def lose_power(self, i):
        """Kill server i, then drop everything its LazyFS mount had not synced."""
        self.kill(i)
        self.send_fault(i, "lazyfs::clear-cache\n")
        time.sleep(0.2)

    def lie_about_syncs(self, i):
        """Make server i's fsync and fdatasync calls on its data directory
        succeed without syncing, until it restarts: LazyFS keeps what they
        covered unsynced, so the next power loss drops it."""
        arm = self.storage_fault_arm(i)
        with open(arm + ".tmp", "w") as handle:
            path = {"all": f"{self.data_dir(i)}/", "log": f"{self.data_dir(i)}/state.durable.{i}.log.",
                    "snapshot": ".snapshot."}[self.lying_fsync_target]
            handle.write(f"OPS=fsync,fdatasync\nERRNO=LIE\nCOUNT=0\nPATH={path}\n")
        os.replace(arm + ".tmp", arm)

    def save_disk(self, i):
        """Copy what server i's disk holds now (its LazyFS root: synced data
        only), with the server stopped so no rename lands mid-copy."""
        root = os.path.join(self.workdir, f"n{i}", "lazyfs-root")
        saved = root + ".saved"
        shutil.rmtree(saved, ignore_errors=True)
        self.pause(i)
        try:
            # LazyFS may still finish a rename the server had sent: retry.
            for attempt in range(5):
                try:
                    shutil.copytree(root, saved, symlinks=True)
                    break
                except shutil.Error:
                    shutil.rmtree(saved, ignore_errors=True)
                    if attempt == 4:
                        raise
                    time.sleep(0.05)
        finally:
            self.resume(i)

    def roll_back_disk(self, i):
        """Power loss that also loses every write, sync and rename since
        save_disk: unmount, restore the copy; start() mounts it again."""
        self.kill(i)
        process, mount, _ = self.mounts.pop(i)
        subprocess.run(["fusermount3", "-uz", mount], capture_output=True)
        process.kill()
        process.wait()
        root = os.path.join(self.workdir, f"n{i}", "lazyfs-root")
        shutil.rmtree(root)
        os.rename(root + ".saved", root)

    async def await_lied_restart(self, i, since, log):
        """After a lying power loss and restart: a server that lost synced
        data must refuse its storage ("Cannot open Raft storage: ...") or
        recover; any other exit is a crash. A refusal keeps it down."""
        self.expected_down.add(i)  # check_alive must not race this check.
        proc = self.procs[i]
        for _ in range(80):
            if proc.poll() is not None:
                break
            await asyncio.sleep(0.1)
        path = os.path.join(self.workdir, f"n{i}", "server.log")
        with open(path, errors="replace") as handle:
            handle.seek(since)
            refusal = re.search(r"^Cannot open Raft storage: (.*)$", handle.read(), re.M)
        if proc.poll() is None:
            self.expected_down.discard(i)
            outcome = "recovered"
        elif refusal:
            self.refused.add(i)
            outcome = f"refused: {refusal.group(1).strip()}"
        else:
            self.crashes.append((i, proc.returncode, "restart after lying fsync"))
            outcome = f"exited with status {proc.returncode}"
        log(f"  n{i} {outcome}")
        self.lie_outcomes.append((i, outcome))

    async def torn_write(self, i, log, parts=2, persist="1"):
        """Tear the next write to server i's durable log into `parts` equal
        parts, persist those listed in `persist`, then crash its LazyFS mount
        and restart everything on the same root. Returns False if no write
        arrived in time (an ordinary power loss is applied instead)."""
        process, mount, fifo = self.mounts[i]
        root = os.path.join(self.workdir, f"n{i}", "lazyfs-root")
        logs = sorted(glob.glob(os.path.join(root, f"state.durable.{i}.log.*")),
                      key=lambda path: int(path.rsplit(".", 1)[1]))
        self.expected_down.add(i)
        torn = False
        if logs:
            log(f"  tearing the next write to {os.path.basename(logs[-1])} "
                f"into {parts} parts, persisting {persist}")
            self.send_fault(i, f"lazyfs::torn-op::file={logs[-1]}::persist={persist}::parts={parts}"
                               f"::occurrence=1\n")
            # LazyFS kills itself after the torn write. Wait without blocking
            # the event loop: the clients' writes are what reach the log.
            for _ in range(50):
                if process.poll() is not None:
                    torn = True
                    break
                await asyncio.sleep(0.1)
        if not torn:
            log(f"  no write to n{i}'s log in time; plain power loss instead")
            self.lose_power(i)
        self.resume(i)
        self.procs[i].kill()
        self.procs[i].wait()
        subprocess.run(["fusermount3", "-uz", mount], capture_output=True)
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
        del self.mounts[i]
        # Keep the crashed mount's LazyFS log; the new mount starts its own.
        directory = os.path.join(self.workdir, f"n{i}")
        previous = len(glob.glob(os.path.join(directory, "lazyfs.*.log")))
        os.replace(os.path.join(directory, "lazyfs.log"), os.path.join(directory, f"lazyfs.{previous + 1}.log"))
        self.mount(i)
        return torn

    def unmount_all(self):
        for process, mount, _ in self.mounts.values():
            subprocess.run(["fusermount3", "-u", mount], capture_output=True)
            try:
                process.wait(timeout=10)
            except Exception:
                process.kill()
        self.mounts.clear()

    def start(self, i):
        if i in self.retired or i in self.held or i in self.refused:
            return  # Removed, held down by the membership schedule, or refused its storage.
        if i in self.procs and self.procs[i].poll() is None:
            # Already running: the membership schedule restarted it before a
            # nemesis restart that was scheduled when it was killed. A second
            # process would fail to lock the durable state.
            return
        directory = os.path.join(self.workdir, f"n{i}")
        os.makedirs(directory, exist_ok=True)
        if self.lazyfs and i not in self.mounts:
            self.mount(i)
        log = open(os.path.join(directory, "server.log"), "ab")
        # Line-buffered, so the leader can be found from the log. stdbuf
        # preloads a library, which sanitizer builds must allow.
        env = dict(os.environ)
        env["ASAN_OPTIONS"] = ":".join(filter(None, [env.get("ASAN_OPTIONS"), "verify_asan_link_order=0"]))
        command = self.args(i)
        if i not in self.initialized:
            command.append("--initialize")
            self.initialized.add(i)
        preloads = []
        if self.shim_lib:
            preloads.append(self.shim_lib)
        # A fault armed for the previous process must not fire on restart: a
        # restart ends a slow-disk episode too.
        for wanted, arm, variable in ((self.storage_fault_lib or self.lying_fsync, self.storage_fault_arm(i),
                                       "STORAGE_FAULT_ARM"),
                                      (self.slow_disk, self.storage_delay_arm(i), "STORAGE_DELAY_ARM")):
            if wanted:
                if os.path.exists(arm):
                    os.remove(arm)
                env[variable] = arm
        if i in self.clock_rates:
            preloads.append(self.faketime)
            env["FAKETIME_NO_CACHE"] = "1"
            if self.clock_drift:
                # A new process starts its fake clock afresh: offset 0.
                self.clock_offsets[i] = 0.0
                env["FAKETIME_TIMESTAMP_FILE"] = self.write_clock_spec(i)
            else:
                env["FAKETIME"] = f"+0 x{self.clock_rates[i]}"
        if preloads:
            # Some stdbuf implementations replace LD_PRELOAD rather than add to
            # it, so add the libraries after stdbuf; exec keeps the process id.
            env["MINIRAFT_PRELOAD"] = ":".join(preloads)
            command = ["sh", "-c", 'LD_PRELOAD="$LD_PRELOAD${LD_PRELOAD:+:}$MINIRAFT_PRELOAD" exec "$@"',
                       "kv", *command]
        def allow_core():
            # A crash leaves a core file in the server's directory for gdb.
            _, hard = resource.getrlimit(resource.RLIMIT_CORE)
            resource.setrlimit(resource.RLIMIT_CORE, (hard, hard))
        # Recorded just before the fork, so never after libfaketime's start.
        self.clock_starts[i] = time.monotonic()
        self.procs[i] = subprocess.Popen(
            ["stdbuf", "-oL", "-eL", *command], cwd=self.data_dir(i), stdout=log, stderr=log, env=env,
            preexec_fn=allow_core)
        self.expected_down.discard(i)

    def storage_fault_arm(self, i):
        return os.path.join(self.workdir, f"n{i}", "storage-fault.arm")

    def storage_delay_arm(self, i):
        return os.path.join(self.workdir, f"n{i}", "storage-delay.arm")

    def storage_files(self, i):
        """Server i's storage files by kind: the Raft store's manifest, its log
        generations, snapshot sidecars and payloads, and kv's checkpoint
        export. Temporary images, locks and empty files are left out."""
        directory = self.data_dir(i)
        kinds = {}
        for name in sorted(os.listdir(directory)):
            path = os.path.join(directory, name)
            if name.endswith((".tmp", ".lock")) or not os.path.isfile(path) or not os.path.getsize(path):
                continue
            if name == f"state.durable.{i}":
                kind = "manifest"
            elif name.startswith(f"state.durable.{i}.log."):
                kind = "log"
            elif ".payload." in name:
                kind = "payload"
            elif name.startswith(f"state.durable.{i}.snapshot."):
                kind = "sidecar"
            elif name == f"state.snapshot.{i}":
                kind = "export"
            else:
                continue
            kinds.setdefault(kind, []).append(path)
        return kinds

    async def corrupt(self, i, rng, log):
        """Stop server i, damage one of its storage files at rest (a flipped
        bit, a zeroed 512-byte block or a truncation) and restart it. Returns
        (kind, damage, outcome): "refused" (it exited 1 naming its Raft storage
        or checkpoint export), "started", "crash", or "unchanged" (the zeroed
        block was zero already). A refused server gets its original bytes back
        and must then start; "restore failed" if it does not. The bytes are
        put back only to keep the cluster at full strength: a real node with
        damaged storage is replaced under a new ID."""
        self.kill(i)
        kinds = {kind: [path for path in paths if os.path.getsize(path) <= 64 << 20]
                 for kind, paths in self.storage_files(i).items()}
        kinds = {kind: paths for kind, paths in kinds.items() if paths}
        if not kinds:
            self.start(i)
            return None, None, "no files"
        kind = rng.choice(sorted(kinds))
        path = rng.choice(kinds[kind])
        size = os.path.getsize(path)
        damage = rng.choice(["flip", "zero", "truncate"])
        with open(path, "r+b") as handle:
            original = handle.read()
            if damage == "flip":
                offset = rng.randrange(size)
                handle.seek(offset)
                handle.write(bytes([original[offset] ^ (1 << rng.randrange(8))]))
                where = f"bit at {offset}"
            elif damage == "zero":
                offset = rng.randrange(size) // 512 * 512
                length = min(512, size - offset)
                handle.seek(offset)
                handle.write(bytes(length))
                where = f"{length} bytes at {offset}"
            else:
                offset = rng.randrange(size)
                handle.truncate(offset)
                where = f"to {offset} of {size} bytes"
        log(f"corrupt n{i}: {damage} {where} in {os.path.basename(path)} ({kind})")
        with open(path, "rb") as handle:
            if handle.read() == original:
                self.start(i)
                return kind, damage, "unchanged"
        outcome = await self.restart_outcome(i)
        if outcome == "refused":
            with open(path, "wb") as handle:
                handle.write(original)
                handle.flush()
                os.fsync(handle.fileno())
            if await self.restart_outcome(i) != "started":
                return kind, damage, "restore failed"
        return kind, damage, outcome

    async def restart_outcome(self, i):
        """Start server i and classify its startup: "refused", "crash" or
        "started". It has started once it opens its peer connections, after
        storage recovery; a loaded disk can delay that by many seconds (seed
        11000143 refused after 5 s). A server that exits stays in
        expected_down."""
        path = os.path.join(self.workdir, f"n{i}", "server.log")
        self.start_offsets[i] = os.path.getsize(path)
        self.start(i)
        self.expected_down.add(i)
        proc = self.procs[i]
        deadline = time.monotonic() + 30
        while proc.poll() is None and time.monotonic() < deadline and \
                not re.search(r"^(Connecting \d+|Accepted)$", self.server_log_since_start(i), re.M):
            await asyncio.sleep(0.1)
        await asyncio.sleep(0.3)  # An exit right after the marker still counts.
        if proc.poll() is None:
            self.expected_down.discard(i)
            return "started"
        await asyncio.sleep(0.2)  # Let the log catch up.
        text = self.server_log_since_start(i)
        refused = "Cannot open Raft storage: " in text or "Cannot open checkpoint export: " in text
        return "refused" if proc.returncode == 1 and refused else "crash"

    def server_log_since_start(self, i):
        with open(os.path.join(self.workdir, f"n{i}", "server.log"), errors="replace") as handle:
            handle.seek(self.start_offsets.get(i, 0))
            return handle.read()

    async def storage_fault(self, i, settings):
        """Arm server i's storage fault and wait for its outcome: "fail-stop"
        (the server reported a fatal storage error and exited), "survived" (the
        fault fired and the server kept running; recorded for the report),
        "not triggered", or "crash" (it exited without the fatal message)."""
        path = os.path.join(self.workdir, f"n{i}", "server.log")
        since = os.path.getsize(path)
        self.expected_down.add(i)
        arm = self.storage_fault_arm(i)
        with open(arm + ".tmp", "w") as handle:
            handle.write("".join(f"{key}={value}\n" for key, value in settings.items()))
        os.replace(arm + ".tmp", arm)
        proc = self.procs[i]

        def logged():
            with open(path, errors="replace") as handle:
                handle.seek(since)
                return handle.read()
        deadline = time.monotonic() + 8
        while proc.poll() is None and time.monotonic() < deadline:
            await asyncio.sleep(0.1)
        await asyncio.sleep(0.2)  # Let the log catch up.
        text = logged()
        # A fault that fired late in the wait may not have played out yet: the
        # server is still on its way to the fatal exit, or kv has not logged
        # the failed checkpoint export (seed 11000048 on a loaded disk). Give
        # it a few more seconds before calling it a survival.
        grace = time.monotonic() + 5
        while proc.poll() is None and time.monotonic() < grace and "storage fault: " in text and \
                "Checkpoint failed: " not in text:
            await asyncio.sleep(0.1)
            text = logged()
        await asyncio.sleep(0.2)
        text = logged()
        if os.path.exists(arm):
            os.remove(arm)
        fired = [line for line in text.splitlines() if line.startswith("storage fault: ")]
        if proc.poll() is not None:
            if "Fatal durable storage error" in text or "Fatal Raft storage error" in text:
                return "fail-stop"
            self.expected_down.discard(i)  # check_alive reports it as a crash.
            return "crash"
        self.expected_down.discard(i)
        if fired:
            # A failed checkpoint export (state.snapshot.N, not the Raft store)
            # is only a shortcut that the next checkpoint replaces. Durable
            # storage's own errors name it ("fsync durable state", ...).
            failures = [line for line in text.splitlines() if line.startswith("Checkpoint failed: ")]
            if all(".durable." not in line for line in fired) and failures and \
                    all("durable" not in line for line in failures):
                return "checkpoint export failed"
            after = text[text.index(fired[0]):].splitlines()[1:6]
            self.storage_survivals.append((i, fired[0], after))
            return "survived"
        return "not triggered"

    def write_clock_spec(self, i):
        """Write server i's libfaketime spec (offset and rate) atomically."""
        path = os.path.join(self.workdir, f"n{i}", "faketime.spec")
        with open(path + ".tmp", "w") as handle:
            handle.write(f"{self.clock_offsets[i]:+.6f} x{self.clock_rates[i]}\n")
        os.replace(path + ".tmp", path)
        return path

    def change_clock_rate(self, i, rate):
        """Change a running server's clock rate without stepping its clock back.
        libfaketime computes fake time as start + (real - start) * rate + offset,
        so a new rate alone would apply retroactively from the process start;
        shift the offset to keep the clock continuous. The start is estimated
        no later than the real one, and the margin turns the remaining error
        (startup delay, the server's next clock read) into a short step forward."""
        old = self.clock_rates[i]
        elapsed = time.monotonic() - self.clock_starts[i]
        self.clock_offsets[i] += elapsed * (old - rate) + 0.05 * abs(old - rate)
        self.clock_rates[i] = rate
        self.write_clock_spec(i)

    def check_faketime(self):
        """Record skewed servers whose process does not have libfaketime
        mapped: their clock would run at the real rate unnoticed."""
        name = os.path.basename(self.faketime or "")
        for i in self.clock_rates:
            proc = self.procs.get(i)
            if proc is None or proc.poll() is not None:
                continue
            try:
                with open(f"/proc/{proc.pid}/maps") as handle:
                    loaded = name in handle.read()
            except OSError:
                continue
            self.faketime_checked.add(i)
            if not loaded:
                self.faketime_missing.add(i)

    def leadership(self):
        """Per server: the terms it led, and its share of the real time spent
        as leader. A server prints its state every 2 s of its own clock while
        the state changes, so each Leader line is weighted by 1/rate."""
        terms, lines = {}, {}
        for i in self.ports:
            path = os.path.join(self.workdir, f"n{i}", "server.log")
            led = re.findall(r"^Leader, Term: (\d+)", open(path, errors="replace").read(), re.M)
            terms[i], lines[i] = len(set(led)), len(led) / self.clock_rates.get(i, 1)
        total = sum(lines.values()) or 1
        return {i: (terms[i], lines[i] / total) for i in self.ports}

    def leader(self):
        """The running, unpaused server whose last state line says Leader with
        the highest term, or None."""
        best = None
        for i, proc in self.procs.items():
            if proc.poll() is not None or i in self.paused:
                continue
            path = os.path.join(self.workdir, f"n{i}", "server.log")
            with open(path, "rb") as handle:
                handle.seek(max(0, os.path.getsize(path) - 65536))
                tail = handle.read().decode(errors="replace")
            states = re.findall(r"^(Leader|Follower|Candidate), Term: (\d+)", tail, re.M)
            if states and states[-1][0] == "Leader":
                term = int(states[-1][1])
                if best is None or term > best[1]:
                    best = (i, term)
        return best[0] if best else None

    def write_peer_config(self, i):
        """Server i's peer config: bootstrap voters 1-4 and learner 5, each
        reached through i's proxies, without retired nodes."""
        config = os.path.join(self.workdir, f"n{i}", "peers.conf")
        with open(config + ".tmp", "w") as handle:
            for j, port in self.ports.items():
                if j in self.retired and j != i:
                    continue
                via = port if j == i else self.links[(i, j)].port
                handle.write(f"{'learner' if j == NODES else 'voter'} 127.0.0.1:{via}:{j}\n")
        os.replace(config + ".tmp", config)
        return config

    def retire(self, j):
        """Remove non-voter j for good: stop it, drop its endpoint from every
        peer config and tell the running servers to reload (SIGHUP)."""
        self.retired.add(j)
        self.kill(j)
        for i, proc in self.procs.items():
            if i in self.retired:
                continue
            self.write_peer_config(i)
            if proc.poll() is None and i not in self.paused:
                os.kill(proc.pid, signal.SIGHUP)
            elif proc.poll() is None:
                self.pending_reload.add(i)  # Paused: signal on resume.

    def reload_status(self, i):
        """'ok' or 'failed' for server i's latest peer config reload, or None."""
        status = None
        with open(os.path.join(self.workdir, f"n{i}", "server.log"), errors="replace") as handle:
            for line in handle:
                if line.startswith("Reloaded peer config"):
                    status = "ok"
                elif line.startswith("Peer config reload failed"):
                    status = "failed"
        return status

    def active(self):
        """Server ids that faults and clients may use."""
        return [i for i in self.ports if i not in self.retired]

    def set_voters(self, voters, retire=()):
        """Publish a target voter set: as an admin request to the servers, or
        in the membership file that every running server rereads."""
        if self.membership_admin:
            self.target_generation += 1
            asyncio.get_running_loop().create_task(
                self.request_voters(list(voters), self.target_generation, list(retire)))
            return
        temporary = self.membership_file + ".tmp"
        with open(temporary, "w") as handle:
            handle.write(" ".join(str(v) for v in voters) + "\n")
        os.replace(temporary, self.membership_file)
        for i, proc in self.procs.items():
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGUSR1)

    async def request_voters(self, voters, generation, retire=()):
        """Send a membership target to running servers, any of them (a
        follower forwards it), until one accepts it or a newer target is set."""
        frame_data = encode_membership_target(voters, retire=retire)
        outcome = "superseded"
        deadline = time.monotonic() + 30
        while generation == self.target_generation and time.monotonic() < deadline:
            candidates = [i for i, proc in self.procs.items()
                          if proc.poll() is None and i not in self.paused and i not in self.retired]
            random.shuffle(candidates)
            for i in candidates:
                if generation != self.target_generation:
                    break
                writer = None
                try:
                    reader, writer = await asyncio.wait_for(
                        asyncio.open_connection("127.0.0.1", self.ports[i]), 1)
                    cookie = 7000 + generation
                    frame = struct.pack("<IIII", 8, 16 + len(frame_data), 16, cookie) + frame_data
                    got, error, data = await asyncio.wait_for(exchange(reader, writer, frame), 5)
                except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
                    continue
                finally:
                    if writer:
                        writer.close()
                if got == cookie and error == 0:
                    outcome = f"accepted by n{i}"
                    self.admin_requests.append((voters, outcome))
                    return
                outcome = f"refused by n{i}: error {error} {data.decode(errors='replace')}".strip()
            await asyncio.sleep(0.5)
        if generation == self.target_generation:
            outcome = "not accepted within 30 s; last " + outcome
        self.admin_requests.append((voters, outcome))

    def log_sizes(self):
        return {i: os.path.getsize(os.path.join(self.workdir, f"n{i}", "server.log")) for i in self.ports}

    def membership_lines(self, since=None):
        """Each server's "Membership: ..." status lines, only those logged after
        `since` (log sizes from log_sizes()) when given."""
        lines = []
        for i in self.ports:
            path = os.path.join(self.workdir, f"n{i}", "server.log")
            with open(path, errors="replace") as handle:
                if since:
                    handle.seek(since.get(i, 0))
                for line in handle:
                    if line.startswith("Membership: ") and not line.startswith("Membership: waiting"):
                        lines.append((i, line.strip()))
        return lines

    def kill(self, i):
        self.expected_down.add(i)
        self.resume(i)
        self.procs[i].kill()
        self.procs[i].wait()

    def pause(self, i):
        if self.procs[i].poll() is not None:
            return  # Already exited; check_alive reports it.
        self.paused.add(i)
        os.kill(self.procs[i].pid, signal.SIGSTOP)

    def resume(self, i):
        if i in self.paused:
            self.paused.discard(i)
            if self.procs[i].poll() is None:
                os.kill(self.procs[i].pid, signal.SIGCONT)
                if i in self.pending_reload:
                    os.kill(self.procs[i].pid, signal.SIGHUP)
        self.pending_reload.discard(i)

    def partition(self, group):
        for (i, j), link in self.links.items():
            link.set_cut((i in group) != (j in group))

    def heal(self):
        for link in self.links.values():
            link.set_cut(False)

    def check_alive(self, phase="run"):
        for i, proc in self.procs.items():
            if i not in self.expected_down and proc.poll() is not None:
                self.crashes.append((i, proc.returncode, phase))
                self.expected_down.add(i)

    def backtraces(self):
        """gdb backtraces from core files left by crashed servers."""
        out = []
        for i in sorted({crash[0] for crash in self.crashes}):
            for core in glob.glob(os.path.join(self.data_dir(i), "core*")):
                result = subprocess.run(["gdb", "-batch", "-ex", "thread apply all bt 30", self.binary, core],
                                        capture_output=True, text=True, timeout=120)
                out.append(f"--- n{i} {core}\n{result.stdout[-6000:]}")
        return out

    def stop_all(self):
        for i in list(self.paused):
            self.resume(i)
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in self.procs.values():
            try:
                proc.wait(timeout=10)
            except Exception:
                proc.kill()
                # Never leave a server behind: it would keep its ports.
                proc.wait(timeout=30)


# ---------------------------------------------------------------- clients
@dataclass
class Op:
    key: str
    kind: str           # "r", "w" or "cas"
    value: object       # written value, value read (None for missing), or (expected, new) for a cas
    call: float
    ret: float          # float("inf") when the outcome is unknown
    status: str         # ok, info (unknown), fail (definitely did not happen)


@dataclass
class Stats:
    ok: int = 0
    info: int = 0
    fail: int = 0
    faults: dict = field(default_factory=dict)
    retries: int = 0          # Idempotent write attempts after the first.
    retry_reasons: dict = field(default_factory=dict)
    protocol_errors: list = field(default_factory=list)
    cas_swapped: int = 0      # --cas: compares that held.
    cas_refused: int = 0      # --cas: compares that did not (recorded as reads).


def encode_membership_target(voters, endpoints=(), retire=()):
    """TMembershipTarget's wire format (miniraft/membership_target.cpp)."""
    body = struct.pack("<II", 1, len(voters)) + b"".join(struct.pack("<I", v) for v in sorted(voters))
    body += struct.pack("<I", len(endpoints))
    for node, address in sorted(endpoints):
        body += struct.pack("<II", node, len(address)) + address.encode()
    body += struct.pack("<I", len(retire)) + b"".join(struct.pack("<I", v) for v in sorted(retire))
    return body + struct.pack("<I", zlib.crc32(body))


async def exchange(reader, writer, frame):
    writer.write(frame)
    await writer.drain()
    kind, length = struct.unpack("<II", await reader.readexactly(8))
    if kind != 9 or not 24 <= length <= 16 * 1024 * 1024:
        raise ConnectionError(f"unexpected frame {kind} {length}")
    body = await reader.readexactly(length - 8)
    index, cookie, error = struct.unpack("<QII", body[:16])
    return cookie, error, body[16:]


IDEMPOTENT_REQUEST, IDEMPOTENT_RESPONSE = 21, 22
# Answers that leave the write pending, as TIdempotentTransport does for any
# non-success: Failed and TimedOut (outcome unknown), Overloaded and Unsupported
# (refused before the log; Unsupported is transient while a restarted peer's
# capabilities or sessionized forwarding are renegotiated). Anything else
# (gap, stale epoch, conflict, closed, already completed) is a protocol error.
RETRYABLE_IDEMPOTENT = {1, 3, 4, 5}
GIVE_UP_SECONDS = 20


async def idempotent_exchange(reader, writer, frame):
    writer.write(frame)
    await writer.drain()
    kind, length = struct.unpack("<II", await reader.readexactly(8))
    if kind != IDEMPOTENT_RESPONSE or not 64 <= length <= 16 * 1024 * 1024:
        raise ConnectionError(f"unexpected frame {kind} {length}")
    body = await reader.readexactly(length - 8)
    _, _, index, epoch, high, low, sequence, cookie, error = struct.unpack("<IIQQQQQII", body[:56])
    return cookie, error, index, (epoch, high, low, sequence)


class Session:
    """One idempotent client session: epoch 1, sequences from 1, one write at a time."""

    def __init__(self, rng):
        self.high = rng.getrandbits(64)
        self.low = rng.getrandbits(64) or 1
        self.sequence = 0
        self.last_index = 0
        self.cookie = 0

    async def write(self, cluster, rng, key, value, stats, give_up):
        """Retry one write until a definite answer. Returns (ok, return time, error)."""
        self.sequence += 1
        kb, vb = key.encode(), value.encode()
        payload = struct.pack("<HH", len(kb), len(vb)) + kb + vb
        identity = (1, self.high, self.low, self.sequence)
        attempts = 0
        while time.monotonic() < give_up:
            attempts += 1
            node = rng.choice(cluster.active())
            self.cookie = (self.cookie + 1) & 0xffffffff
            frame = struct.pack("<IIIIQQQQII", IDEMPOTENT_REQUEST, 56 + len(payload), 1, 0,
                                *identity, 1, self.cookie) + payload
            writer = None
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection("127.0.0.1", cluster.ports[node]), 1)
                cookie, error, index, echoed = await asyncio.wait_for(
                    idempotent_exchange(reader, writer, frame), OP_TIMEOUT)
                if cookie != self.cookie or echoed != identity:
                    raise ConnectionError("reply for another request")
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError) as failure:
                reason = type(failure).__name__
                stats.retry_reasons[reason] = stats.retry_reasons.get(reason, 0) + 1
                await asyncio.sleep(0.1)
                continue
            finally:
                if writer:
                    writer.close()
            if error in RETRYABLE_IDEMPOTENT:
                reason = f"error {error}"
                stats.retry_reasons[reason] = stats.retry_reasons.get(reason, 0) + 1
                await asyncio.sleep(0.1)
                continue
            stats.retries += attempts - 1
            if error:
                stats.protocol_errors.append((key, value, self.sequence, error))
                return False, time.monotonic(), error
            if index <= self.last_index:
                stats.protocol_errors.append((key, value, self.sequence, f"index {index} <= {self.last_index}"))
            self.last_index = index
            return True, time.monotonic(), 0
        stats.retries += attempts - 1
        return None, float("inf"), None


# Runs with the storage fault shim preloaded: arms it twice, as the harness
# does, and prints each call's outcome. Every arm must fail exactly one call.
STORAGE_FAULT_SELF_CHECK = r"""
import errno, os, sys
arm, target = os.environ["STORAGE_FAULT_ARM"], sys.argv[1]
def arm_with(text):
    with open(arm + ".tmp", "w") as handle:
        handle.write(text)
    os.replace(arm + ".tmp", arm)
def outcome(call):
    try:
        call()
        return "ok"
    except OSError as error:
        return errno.errorcode[error.errno]
fd = os.open(target, os.O_WRONLY | os.O_CREAT, 0o644)
results = []
arm_with("OPS=write\nERRNO=EIO\n")
results += [outcome(lambda: os.write(fd, b"a")), outcome(lambda: os.write(fd, b"b"))]
os.remove(arm)
arm_with("OPS=fsync\nERRNO=ENOSPC\n")
results += [outcome(lambda: os.write(fd, b"c")), outcome(lambda: os.fsync(fd)), outcome(lambda: os.fsync(fd))]
print(" ".join(results))
"""


def check_storage_fault_shim(library, workdir):
    """A process can be armed again after a fault it survived: each arm file
    brings its own settings and fails one call (soak seeds 5000093, 5000110,
    5000157, 5000366: a once-only shim left every later arm inert)."""
    directory = os.path.join(workdir, "storage-fault-self-check")
    os.makedirs(directory, exist_ok=True)
    env = dict(os.environ, LD_PRELOAD=library, STORAGE_FAULT_ARM=os.path.join(directory, "arm"))
    result = subprocess.run([sys.executable, "-I", "-c", STORAGE_FAULT_SELF_CHECK,
                             os.path.join(directory, "check.durable.log")],
                            env=env, capture_output=True, text=True)
    expected = "EIO ok ok ENOSPC ok"
    if result.returncode != 0 or result.stdout.strip() != expected:
        raise SystemExit(f"storage fault shim self-check: expected {expected!r}, got "
                         f"{result.stdout.strip()!r} (exit {result.returncode}) {result.stderr.strip()}")


# Runs with the shim preloaded: arms its delay for fsync, then times two
# fsyncs (every call is delayed while armed) and a write, then an fsync once
# the arm is gone.
STORAGE_DELAY_SELF_CHECK = r"""
import os, sys, time
arm, target = os.environ["STORAGE_DELAY_ARM"], sys.argv[1]
def timed(call):
    began = time.monotonic()
    call()
    return "slow" if time.monotonic() - began >= 0.3 else "fast"
fd = os.open(target, os.O_WRONLY | os.O_CREAT, 0o644)
with open(arm + ".tmp", "w") as handle:
    handle.write("OPS=fsync\nMS=400\n")
os.replace(arm + ".tmp", arm)
results = [timed(lambda: os.fsync(fd)), timed(lambda: os.fsync(fd)), timed(lambda: os.write(fd, b"a"))]
os.remove(arm)
results.append(timed(lambda: os.fsync(fd)))
print(" ".join(results))
"""


def check_storage_delay_shim(library, workdir):
    """The shim's delay arm stalls exactly the calls it names, while it exists.
    The timed file lives on tmpfs where there is one, so an undelayed fsync is
    fast however busy the disk is (seed 11000140: 0.18 s on a loaded disk)."""
    directory = os.path.join(workdir, "storage-delay-self-check")
    os.makedirs(directory, exist_ok=True)
    shm = "/dev/shm" if os.path.isdir("/dev/shm") and os.access("/dev/shm", os.W_OK) else None
    target_dir = tempfile.mkdtemp(prefix="storage-delay-", dir=shm or directory)
    env = dict(os.environ, LD_PRELOAD=library, STORAGE_DELAY_ARM=os.path.join(directory, "arm"))
    try:
        result = subprocess.run([sys.executable, "-I", "-c", STORAGE_DELAY_SELF_CHECK,
                                 os.path.join(target_dir, "check.durable.log")],
                                env=env, capture_output=True, text=True)
    finally:
        shutil.rmtree(target_dir, ignore_errors=True)
    expected = "slow slow fast fast"
    if result.returncode != 0 or result.stdout.strip() != expected:
        raise SystemExit(f"storage delay shim self-check: expected {expected!r}, got "
                         f"{result.stdout.strip()!r} (exit {result.returncode}) {result.stderr.strip()}")


class PreloadStalled(Exception):
    pass


# A preload with no acknowledged write for this long has stalled: the cluster
# stopped committing. Without a bound its workers retried forever (nightly run
# 47955125157: a large-image preload sat at 3000 values until the 6-hour job
# limit, and no server logs were kept).
PRELOAD_STALL_SECONDS = 120


async def preload(cluster, total_bytes, log, workers=8, first_key=0):
    """Writes about total_bytes of 60 KB values to distinct keys from
    fill{first_key}, outside the checked history, through any running server.
    Raises PreloadStalled when no write succeeds for PRELOAD_STALL_SECONDS."""
    value = ("f" * 60000).encode()
    count = (total_bytes + len(value) - 1) // len(value)
    next_key = first_key
    count += first_key
    written = 0
    last_progress = time.monotonic()
    failures = {}  # Why writes failed since the last success, by reason.

    async def worker(number):
        nonlocal next_key, written
        rng = random.Random(number)
        connection = None
        while True:
            if next_key >= count:
                break
            key = f"fill{next_key}".encode()
            next_key += 1
            while True:
                if connection is None:
                    node = rng.choice([i for i in cluster.active() if i not in cluster.expected_down])
                    try:
                        connection = await asyncio.wait_for(
                            asyncio.open_connection("127.0.0.1", cluster.ports[node]), 1)
                    except (OSError, asyncio.TimeoutError) as e:
                        reason = f"n{node} connect {type(e).__name__}"
                        failures[reason] = failures.get(reason, 0) + 1
                        await asyncio.sleep(0.1)
                        continue
                frame = (struct.pack("<IIIIHH", 8, 24 + len(key) + len(value), 1, 1, len(key), len(value))
                         + key + value + bytes(4))
                try:
                    _, error, _ = await asyncio.wait_for(exchange(*connection, frame), 10)
                except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError) as e:
                    reason = f"n{node} {type(e).__name__}"
                    failures[reason] = failures.get(reason, 0) + 1
                    connection[1].close()
                    connection = None
                    await asyncio.sleep(0.1)
                    continue
                if not error:
                    written += 1
                    last_progress = time.monotonic()
                    failures.clear()
                    if (first_key + written) % 1000 == 0:
                        log(f"preload: {first_key + written}/{count} values")
                    break
                reason = f"n{node} error {error}"
                failures[reason] = failures.get(reason, 0) + 1
                await asyncio.sleep(0.05)  # No leader yet, or overloaded.
        if connection:
            connection[1].close()

    async def watchdog():
        while True:
            await asyncio.sleep(5)
            stalled = time.monotonic() - last_progress
            if stalled >= PRELOAD_STALL_SECONDS:
                reasons = ", ".join(f"{reason} x{n}" for reason, n in
                                    sorted(failures.items(), key=lambda item: -item[1])[:6]) or "none"
                raise PreloadStalled(
                    f"preload stalled at {first_key + written}/{count} values: no write acknowledged for "
                    f"{stalled:.0f} s, leader {cluster.leader()}, failures {reasons}")

    workers_done = asyncio.gather(*(worker(n) for n in range(workers)))
    guard = asyncio.create_task(watchdog())
    try:
        await asyncio.wait({workers_done, guard}, return_when=asyncio.FIRST_COMPLETED)
        if guard.done():
            workers_done.cancel()
            try:
                await workers_done
            except asyncio.CancelledError:
                pass
            guard.result()  # Raises PreloadStalled.
    finally:
        guard.cancel()
    await workers_done
    return written * len(value)


def bytes_field(data):
    return struct.pack("<I", len(data)) + data


def encode_cas(key, expected, new):
    """An extended kv transaction (examples/kv_ops.h): if the key's value is
    expected (None: if the key is absent), put new; otherwise read the key."""
    kb = key.encode()
    if expected is None:
        compare = struct.pack("<BB", 2, 0) + bytes_field(kb) + bytes_field(b"") + struct.pack("<Q", 0)
    else:
        compare = struct.pack("<BB", 0, 0) + bytes_field(kb) + bytes_field(b"") + bytes_field(pad_value(expected).encode())
    put = struct.pack("<B", 2) + bytes_field(kb) + bytes_field(pad_value(new).encode()) + struct.pack("<QBBB", 0, 0, 0, 0)
    read = struct.pack("<B", 1) + bytes_field(kb) + bytes_field(b"") + struct.pack("<QQBB", 0, 0, 0, 0)
    return (b"\0\0\0\0KVX1\x01" + struct.pack("<I", 1) + compare + struct.pack("<I", 1) + put
            + struct.pack("<I", 1) + read)


def decode_cas_result(data):
    """(succeeded, value read by the failure branch or None)."""
    succeeded, count = struct.unpack("<BI", data[:5])
    if succeeded:
        return True, None
    offset = 5
    kind, _, _, kvs = struct.unpack("<BQBI", data[offset:offset + 14])
    offset += 14
    if kind != 1 or count != 1:
        raise ConnectionError("unexpected cas result")
    if not kvs:
        return False, None
    key_length, = struct.unpack("<I", data[offset:offset + 4])
    offset += 4 + key_length
    value_length, = struct.unpack("<I", data[offset:offset + 4])
    offset += 4
    return False, unpad_value(data[offset:offset + value_length].decode())


async def client(number, cluster, ops, stats, deadline, start, read_flags, idempotent=False, cas=False):
    session = Session(random.Random(number * 104729 + 1)) if idempotent else None
    # --cas: the value this client last saw for each key, its cas's expectation.
    seen = {}
    rng = random.Random(number * 7919)
    connection = None
    cookie = 0
    sequence = 0
    while time.monotonic() < deadline:
        if connection is None:
            node = rng.choice(cluster.active())
            try:
                connection = await asyncio.wait_for(
                    asyncio.open_connection("127.0.0.1", cluster.ports[node]), 1)
            except (OSError, asyncio.TimeoutError):
                await asyncio.sleep(0.1)
                continue
        reader, writer = connection
        epoch = int((time.monotonic() - start) / EPOCH_SECONDS)
        key = f"e{epoch}k{rng.randrange(KEYS_PER_EPOCH)}"
        kb = key.encode()
        cookie = (cookie + 1) & 0xffffffff
        if idempotent and rng.random() >= 0.5:
            sequence += 1
            value = f"c{number}-{sequence}"
            call = time.monotonic()
            ok, ret, error = await session.write(cluster, rng, key, value, stats,
                                                 max(deadline, call) + GIVE_UP_SECONDS)
            if ok:
                ops.append(Op(key, "w", value, call, ret, "ok"))
                stats.ok += 1
            elif ok is None:
                ops.append(Op(key, "w", value, call, float("inf"), "info"))
                stats.info += 1
            else:
                stats.fail += 1
            await asyncio.sleep(rng.uniform(0.01, 0.05))
            continue
        choice = rng.random()
        if cas and choice < 0.3:
            sequence += 1
            kind, value = "cas", (seen.get(key), f"c{number}-{sequence}")
            payload = encode_cas(key, *value)
            frame = struct.pack("<IIII", 8, 16 + len(payload), 1, cookie) + payload
        elif idempotent or choice < (0.65 if cas else 0.5):
            kind, value = "r", None
            frame = struct.pack("<IIIIH", 8, 24 + len(kb), read_flags, cookie, len(kb)) + kb + bytes(6)
        else:
            sequence += 1
            kind, value = "w", f"c{number}-{sequence}"
            vb = pad_value(value).encode()
            frame = (struct.pack("<IIIIHH", 8, 24 + len(kb) + len(vb), 1, cookie, len(kb), len(vb))
                     + kb + vb + bytes(4))
        call = time.monotonic()
        try:
            got, error, data = await asyncio.wait_for(exchange(reader, writer, frame), OP_TIMEOUT)
            ret = time.monotonic()
            if got != cookie:
                raise ConnectionError("reply for another request")
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
            writer.close()
            connection = None
            if kind in ("w", "cas"):
                ops.append(Op(key, kind, value, call, float("inf"), "info"))
                stats.info += 1
            else:
                stats.fail += 1
            continue
        if error:
            if kind in ("w", "cas") and error not in DEFINITE_WRITE_ERRORS:
                ops.append(Op(key, kind, value, call, float("inf"), "info"))
                stats.info += 1
            else:
                stats.fail += 1
            await asyncio.sleep(0.05)
            continue
        if kind == "r":
            value = unpad_value(data.decode()) if data else None
            seen[key] = value
        elif kind == "w":
            seen[key] = value
        else:
            succeeded, current = decode_cas_result(data)
            if succeeded:
                seen[key] = value[1]
                stats.cas_swapped += 1
            else:
                stats.cas_refused += 1
                # A failed compare read the key: record it as that read.
                kind, value = "r", current
                seen[key] = current
        ops.append(Op(key, kind, value, call, ret, "ok"))
        stats.ok += 1
        await asyncio.sleep(rng.uniform(0.01, 0.05))
    if connection:
        connection[1].close()


async def verify_reads(cluster, keys, until, log):
    """Read each key once, retrying across servers until one answers or
    until passes, and record the reads in the history. The forced-rollback
    control uses it while only the stale majority is up, so a write the
    rollback lost is observed before a client's later write replaces it."""
    pending = list(keys)
    rng = random.Random(len(cluster.history))
    cookie = 0
    while pending and time.monotonic() < until:
        key = pending[0]
        kb = key.encode()
        cookie = (cookie + 1) & 0xffffffff
        node = rng.choice(cluster.active())
        frame = struct.pack("<IIIIH", 8, 24 + len(kb), cluster.read_flags, cookie, len(kb)) + kb + bytes(6)
        writer = None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection("127.0.0.1", cluster.ports[node]), 1)
            call = time.monotonic()
            got, error, data = await asyncio.wait_for(exchange(reader, writer, frame), OP_TIMEOUT)
            ret = time.monotonic()
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
            got, error = None, True
        finally:
            if writer:
                writer.close()
        if got != cookie or error:
            await asyncio.sleep(0.1)
            continue
        value = unpad_value(data.decode()) if data else None
        cluster.history.append(Op(key, "r", value, call, ret, "ok"))
        pending.pop(0)
    log(f"  verifier read {len(keys) - len(pending)} of {len(keys)} keys")
    return len(keys) - len(pending)


# ---------------------------------------------------------------- nemesis
# ---------------------------------------------------------------- leases
def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def gateway_post(port, path, body, timeout):
    """POST a JSON body to a gateway; (HTTP status, parsed reply)."""
    async def exchange():
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            data = json.dumps(body).encode()
            writer.write(f"POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
                         f"Content-Length: {len(data)}\r\n\r\n".encode() + data)
            await writer.drain()
            head = (await reader.readuntil(b"\r\n\r\n")).decode(errors="replace")
            length = re.search(r"(?im)^content-length:\s*(\d+)", head)
            payload = await reader.readexactly(int(length.group(1))) if length else b""
            return int(head.split()[1]), json.loads(payload or b"{}")
        finally:
            writer.close()
    return await asyncio.wait_for(exchange(), timeout)


class LeaseWatch:
    """--lease-check: what each server's status said, on the harness clock."""

    def __init__(self):
        self.ends = {}        # (server, term) -> latest promised end of its lease
        self.first_led = {}   # (server, term) -> first time it named itself leader
        self.samples = 0
        self.leased = 0
        self.transfers = []   # (from, to, outcome, seconds)

    def record(self, i, sent, received, info):
        self.samples += 1
        term = int(info.get("raftTerm", "0"))
        remaining = int(info.get("leaderLeaseRemainingMs", "0"))
        if remaining:
            self.leased += 1
            # The server measured from a moment after `sent`, so this end is
            # no later than the one it promised.
            self.ends[(i, term)] = max(self.ends.get((i, term), 0), sent + remaining / 1000)
        if int(info.get("leader", "0")) != i:
            return
        # i led term at some moment no later than `received`.
        self.first_led.setdefault((i, term), received)

    @property
    def overlaps(self):
        """(old, old term, new, new term) -> seconds the new leadership began
        before the old lease ended. Worked out from every sample, since an
        old leader's sample may promise a lease after the newer leader was
        already seen."""
        found = {}
        for (i, term), seen in self.first_led.items():
            for (old, old_term), end in self.ends.items():
                if old != i and old_term < term and end > seen:
                    found[(old, old_term, i, term)] = end - seen
        return found

    def closest_handover(self):
        """Seconds from the end of the latest earlier-term lease to the first
        sighting of the next leader, at its smallest, or None."""
        gaps = []
        for (i, term), seen in self.first_led.items():
            ends = [end for (old, old_term), end in self.ends.items() if old != i and old_term < term]
            if ends:
                gaps.append(seen - max(ends))
        return min(gaps) if gaps else None


async def lease_watcher(cluster, deadline):
    """Poll every running, unpaused server's status, one loop per server."""
    async def watch(i):
        while time.monotonic() < deadline:
            proc = cluster.procs.get(i)
            if proc is not None and proc.poll() is None and i not in cluster.paused and i not in cluster.retired:
                sent = time.monotonic()
                try:
                    status, info = await gateway_post(cluster.gateway_ports[i], "/v3/maintenance/status", {}, 0.5)
                except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ValueError, IndexError):
                    status = None
                if status == 200:
                    cluster.leases.record(i, sent, time.monotonic(), info)
            await asyncio.sleep(0.02)
    await asyncio.gather(*(watch(i) for i in cluster.ports))


async def clock_drifter(cluster, stats, deadline, rng, log):
    """Every 3-8 s, give one server a different clock rate. A server that is
    down gets the rate when it restarts."""
    while time.monotonic() < deadline - 8:
        await asyncio.sleep(rng.uniform(3, 8))
        i = rng.choice(sorted(cluster.clock_rates))
        rate = rng.choice([r for r in (0.5, 0.75, 1, 1.5, 2) if r != cluster.clock_rates[i]])
        log(f"clock n{i} x{cluster.clock_rates[i]} -> x{rate}")
        cluster.change_clock_rate(i, rate)
        stats.faults["clock-drift"] = stats.faults.get("clock-drift", 0) + 1


async def slow_disks(cluster, stats, deadline, rng, log):
    """Every 2-6 s, slow one running server's disk for 3-8 s: each matching
    storage call stalls 20-500 ms, then runs. Half of the episodes slow the
    leader. The server must stay up and correct; only its speed may suffer."""
    while time.monotonic() < deadline - 10:
        await asyncio.sleep(rng.uniform(2, 6))
        running = [i for i in cluster.active() if i in cluster.procs and cluster.procs[i].poll() is None]
        if not running:
            continue
        leader = cluster.leader()
        victim = leader if leader in running and rng.random() < 0.5 else rng.choice(running)
        ms = rng.choice([20, 50, 100, 200, 500])
        # The Raft store's syncs, all its writes, or everything in the
        # server's directory (snapshot images, the checkpoint export).
        ops, where = rng.choice([("fsync,fdatasync", ".durable."),
                                 ("write,pwrite,fsync,fdatasync", ".durable."),
                                 ("write,pwrite,fsync,fdatasync,rename", cluster.data_dir(victim))])
        hold = rng.uniform(3, 8)
        on_leader = victim == leader
        log(f"slow disk n{victim}{' (leader)' if on_leader else ''}: {ops} on {where} +{ms} ms "
            f"for {hold:.1f} s")
        path = os.path.join(cluster.workdir, f"n{victim}", "server.log")
        since = os.path.getsize(path)
        arm = cluster.storage_delay_arm(victim)
        with open(arm + ".tmp", "w") as handle:
            handle.write(f"OPS={ops}\nPATH={where}\nMS={ms}\n")
        os.replace(arm + ".tmp", arm)
        began = time.monotonic()
        await asyncio.sleep(hold)
        if os.path.exists(arm):
            os.remove(arm)
        with open(path, errors="replace") as handle:
            handle.seek(since)
            stalled = any(line.startswith("storage delay: ") for line in handle)
        cluster.slow_episodes.append((victim, on_leader, ms, began, time.monotonic(), stalled))
        for name in ("slow-disk", "slow-disk stalled" if stalled else "slow-disk idle"):
            stats.faults[name] = stats.faults.get(name, 0) + 1


def tc(*args, check=True):
    return subprocess.run(["tc", *args], check=check, capture_output=True, text=True)


def netem(spec):
    """Replace the loopback's queueing discipline: a netem profile, or none."""
    tc("qdisc", "del", "dev", "lo", "root", check=False)
    if spec:
        tc("qdisc", "add", "dev", "lo", "root", "netem", *spec.split())


def shape_links(cluster, everywhere=None, links=()):
    """Shape the loopback: `everywhere` (a netem spec or None) for traffic no
    link profile claims, and `links`, up to three (spec, directed links) pairs.
    Data from server i to server j crosses the loopback either to the port of
    i's proxy towards j or from the port of j's proxy towards i; a u32 filter
    pair per directed link sends both into that profile's band."""
    tc("qdisc", "del", "dev", "lo", "root", check=False)
    if not everywhere and not links:
        return
    # Bands 1-3 hold the link profiles; unmatched traffic takes band 4.
    tc("qdisc", "add", "dev", "lo", "root", "handle", "1:", "prio", "bands", "4",
       "priomap", *["3"] * 16)
    if everywhere:
        tc("qdisc", "add", "dev", "lo", "parent", "1:4", "handle", "40:", "netem", *everywhere.split())
    for band, (spec, directed) in enumerate(links, start=1):
        tc("qdisc", "add", "dev", "lo", "parent", f"1:{band}", "handle", f"{band}0:", "netem", *spec.split())
        for i, j in directed:
            for field, port in (("dport", cluster.links[(i, j)].port), ("sport", cluster.links[(j, i)].port)):
                tc("filter", "add", "dev", "lo", "parent", "1:", "protocol", "ip", "prio", "1", "u32",
                   "match", "ip", field, str(port), "0xffff", "flowid", f"1:{band}")


def link_profile_packets():
    """Packets the per-link netem qdiscs (handles 10-30) sent or dropped."""
    out = tc("-s", "qdisc", "show", "dev", "lo", check=False).stdout
    return sum(int(sent) + int(dropped) for sent, dropped in re.findall(
        r"qdisc netem [123]0: .*\n\s*Sent \d+ bytes (\d+) pkt \(dropped (\d+)", out))


def random_profile(rng):
    delay = rng.randint(1, 80)
    parts = [f"delay {delay}ms {rng.randint(0, delay // 2)}ms"]
    if rng.random() < 0.6:
        parts.append(f"loss {rng.choice([0.5, 1, 2, 5])}%")
    if rng.random() < 0.3:
        parts.append(f"duplicate {rng.choice([0.5, 1, 2])}%")
    if rng.random() < 0.3:
        parts.append(f"reorder {rng.choice([5, 10, 20])}%")
    return " ".join(parts)


async def network_shaper(cluster, stats, deadline, rng, log):
    """Alternate shaping episodes with unshaped intervals. An episode shapes
    the whole loopback, chosen directed links (one or both directions, up to
    three profiles), or drops everything one way on one link."""
    def count(name):
        stats.faults[name] = stats.faults.get(name, 0) + 1
    nodes = sorted(cluster.ports)
    shaped = []
    while time.monotonic() < deadline - 8:
        await asyncio.sleep(rng.uniform(1, 4))
        kind = rng.choice(["everywhere", "links", "links", "one-way"])
        leaders = {cluster.leader()}
        if kind == "everywhere":
            spec = random_profile(rng)
            log(f"netem everywhere: {spec}")
            shape_links(cluster, everywhere=spec)
        elif kind == "links":
            links = []
            for _ in range(rng.randint(1, 3)):
                directed = set()
                for _ in range(rng.randint(1, 3)):
                    i, j = rng.sample(nodes, 2)
                    directed.add((i, j))
                    if rng.random() < 0.5:
                        directed.add((j, i))
                links.append((random_profile(rng), sorted(directed)))
            shaped = [link for _, d in links for link in d]
            log("netem links: " + "; ".join(
                f"{' '.join(f'{i}->{j}' for i, j in d)}: {spec}" for spec, d in links))
            shape_links(cluster, links=links)
        else:
            i, j = rng.sample(nodes, 2)
            shaped = [(i, j)]
            log(f"netem one-way: {i}->{j} loss 100%")
            shape_links(cluster, links=[("loss 100%", [(i, j)])])
        count(f"netem {kind}")
        await asyncio.sleep(rng.uniform(3, 8))
        if kind != "everywhere":
            packets = link_profile_packets()
            cluster.link_shaped_packets += packets
            leaders.add(cluster.leader())
            if any(i in leaders or j in leaders for i, j in shaped):
                cluster.leader_link_episodes += 1
                cluster.leader_link_packets += packets
        shape_links(cluster)
    shape_links(cluster)


def cpu_times():
    """The aggregate /proc/stat line: (busy, iowait, total) jiffies. Busy
    counts user, nice, system, irq, softirq and steal."""
    with open("/proc/stat") as handle:
        fields = [int(value) for value in handle.readline().split()[1:]]
    fields += [0] * (8 - len(fields))
    user, nice, system, idle, iowait, irq, softirq, steal = fields[:8]
    return user + nice + system + irq + softirq + steal, iowait, sum(fields[:8])


def peak_rss(pid):
    """A process's peak resident set (VmHWM) in KiB, or None once it is gone."""
    try:
        with open(f"/proc/{pid}/status") as handle:
            for line in handle:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1])
    except (OSError, ValueError):
        pass
    return None


async def sample_memory(memory, cluster):
    """Lowest MemAvailable and highest swap use, in KiB, sampled every
    second: LazyFS keeps unsynced data in each server's cache. Also each
    server's peak RSS across its restarts (VmHWM, so peaks between samples
    count while the process lives), the CPU: each second's busy and I/O-wait
    shares and the 1-minute load."""
    previous = cpu_times()
    while True:
        servers = memory.setdefault("server_rss", {})
        for i, proc in list(cluster.procs.items()):
            if proc.poll() is None and (peak := peak_rss(proc.pid)) is not None:
                servers[i] = max(servers.get(i, 0), peak)
        fields = {}
        with open("/proc/meminfo") as handle:
            for line in handle:
                name, value = line.split(":", 1)
                fields[name] = int(value.split()[0])
        available = fields.get("MemAvailable", 0)
        swap = fields.get("SwapTotal", 0) - fields.get("SwapFree", 0)
        memory["available"] = min(memory.get("available", available), available)
        memory["swap"] = max(memory.get("swap", swap), swap)
        current = cpu_times()
        total = current[2] - previous[2]
        if total > 0:
            memory.setdefault("busy", []).append((current[0] - previous[0]) / total)
            memory.setdefault("iowait", []).append((current[1] - previous[1]) / total)
        previous = current
        with open("/proc/loadavg") as handle:
            load = float(handle.read().split()[0])
        memory["load"] = max(memory.get("load", load), load)
        await asyncio.sleep(1)


async def nemesis(cluster, stats, deadline, rng, log):
    halfway = time.monotonic() + (deadline - time.monotonic()) / 2
    while time.monotonic() < deadline - 8:
        await asyncio.sleep(rng.uniform(2, 4))
        fault = rng.choice(["kill", "pause", "pause-leader", "partition", "partition", "kill-two"] +
                           ["storage-fault"] * (3 if cluster.storage_fault_lib else 0) +
                           ["corrupt"] * (3 if cluster.corruption else 0) +
                           ["transfer"] * (2 if cluster.leases is not None else 0))
        # Every storage-fault run stops at least one server: from halfway
        # through, until one has, each fault is a storage fault on the
        # leader's Raft log that fires on its next append (random ones can
        # all miss: 3 of 150 soak runs, seeds 4000133, 4000270, 4000397).
        forced = bool(cluster.storage_fault_lib) and time.monotonic() >= halfway and \
            not stats.faults.get("storage fail-stop")
        if forced:
            fault = "storage-fault"
        # Likewise every corruption run damages at least one file.
        if cluster.corruption and time.monotonic() >= halfway and not cluster.corruptions:
            fault = "corrupt"
        if cluster.lazyfs:
            fault = {"kill": "power-loss", "kill-two": "power-loss-two"}.get(fault, fault)
            if cluster.torn_writes and "torn-write" not in stats.faults:
                fault = "torn-write"  # Every run tears at least one append.
            elif fault == "power-loss" and cluster.torn_writes and rng.random() < 0.5:
                fault = "torn-write"
            # Every run has at least one; later, half the power losses. A
            # lying fault stays out once refusals would leave fewer than 3.
            first = not stats.faults.get("lying-fsync") and not stats.faults.get("disk-rollback")
            if cluster.lying_fsync and len(cluster.refused) + cluster.lying_fsync <= 2 and \
                    (first or (fault.startswith("power-loss") and rng.random() < 0.5)):
                fault = "lying-fsync"
            if cluster.disk_rollback and (cluster.forced_rollback or first or
                                          (fault.startswith("power-loss") and rng.random() < 0.5)):
                fault = "disk-rollback"
        stats.faults[fault] = stats.faults.get(fault, 0) + 1
        nodes = cluster.active()
        if fault == "transfer":
            # Through the leader's gateway, as etcd's MoveLeader: it must wait
            # for the lease it reported before the target campaigns.
            leader = cluster.leader()
            targets = [i for i in nodes if i != leader and i not in cluster.paused and
                       i in cluster.procs and cluster.procs[i].poll() is None]
            if leader is None or not targets:
                continue
            target = rng.choice(targets)
            began = time.monotonic()
            try:
                status, reply = await gateway_post(cluster.gateway_ports[leader],
                                                   "/v3/maintenance/transfer-leadership",
                                                   {"targetID": target}, 5)
                outcome = "ok" if status == 200 else f"code {reply.get('code')}"
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ValueError, IndexError):
                outcome = "no answer"
            seconds = time.monotonic() - began
            log(f"transfer n{leader} -> n{target}: {outcome} in {seconds:.2f}s")
            cluster.leases.transfers.append((leader, target, outcome, seconds))
            stats.faults[f"transfer {outcome}"] = stats.faults.get(f"transfer {outcome}", 0) + 1
            continue
        if fault == "corrupt":
            running = [i for i in nodes if i not in cluster.paused and i not in cluster.held and
                       cluster.procs[i].poll() is None]
            if not running:
                continue
            victim = rng.choice(running)
            kind, damage, outcome = await cluster.corrupt(victim, rng, log)
            log(f"corrupt n{victim}: {outcome}")
            cluster.corruptions.append((victim, kind, damage, outcome))
            stats.faults[f"corrupt {kind} {outcome}"] = stats.faults.get(f"corrupt {kind} {outcome}", 0) + 1
        elif fault == "storage-fault":
            running = [i for i in nodes if i not in cluster.paused and cluster.procs[i].poll() is None]
            if not running:
                continue
            victim = rng.choice(running)
            # One failing call on the Raft store's files, its snapshot images
            # (compaction), or anything in the server's directory (the
            # directory itself, the checkpoint export), after a random number
            # of matching calls go through.
            # Each file kind with the calls that reach it: the manifest and log
            # (".durable."), snapshot images and, with large images, payload
            # files (compaction), and the directory itself (its fsync).
            where, calls = rng.choice(
                [(".durable.", ["write", "pwrite", "fsync", "fdatasync", "rename"])] * 2 +
                [(".snapshot.", ["write", "fsync", "rename"])] +
                [(".payload.", ["write", "fsync", "rename"])] * cluster.large_image +
                [(cluster.data_dir(victim), ["fsync", "write", "rename"])])
            settings = {"OPS": rng.choice(calls),
                        "ERRNO": rng.choice(["EIO", "ENOSPC"]),
                        "PATH": where,
                        # A compaction touches its image files a few times a second.
                        "SKIP": rng.randint(0, 2) if where in (".snapshot.", ".payload.") else rng.randint(0, 30)}
            leader = cluster.leader() if forced else None
            if leader in running:
                # The leader appends every client write to its log (write, and
                # fdatasync with --sync-storage), so the next one fails.
                victim = leader
                settings.update(OPS="write,pwrite,fdatasync,fsync", PATH=".durable.", SKIP=0)
            log(f"storage fault n{victim}: {settings['OPS']} {settings['ERRNO']} on {settings['PATH']} "
                f"after {settings['SKIP']} calls")
            outcome = await cluster.storage_fault(victim, settings)
            log(f"storage fault n{victim}: {outcome}")
            stats.faults[f"storage {outcome}"] = stats.faults.get(f"storage {outcome}", 0) + 1
            if outcome == "fail-stop":
                await asyncio.sleep(rng.uniform(1, 3))
                cluster.start(victim)
        elif fault == "torn-write":
            victim = rng.choice(nodes)
            log(f"torn write n{victim}")
            parts, persist = rng.choice(REORDERED_PARTS) if cluster.reorder_writes else (2, "1")
            if await cluster.torn_write(victim, log, parts, persist):
                stats.faults["torn-write applied"] = stats.faults.get("torn-write applied", 0) + 1
            await asyncio.sleep(rng.uniform(1, 4))
            cluster.start(victim)
        elif fault == "lying-fsync":
            running = [i for i in nodes if cluster.procs[i].poll() is None]
            victims = rng.sample(running, min(cluster.lying_fsync, len(running)))
            if not victims:
                continue
            seconds = rng.uniform(1, 4)
            log(f"lying fsync n{' n'.join(map(str, victims))} for {seconds:.1f}s, then power loss")
            for v in victims:
                cluster.lie_about_syncs(v)
            await asyncio.sleep(seconds)
            for v in victims:
                cluster.lose_power(v)
            await asyncio.sleep(rng.uniform(1, 3))
            since = cluster.log_sizes()
            for v in victims:
                cluster.start(v)
                cluster.expected_down.add(v)  # Until await_lied_restart has looked.
            for v in victims:
                await cluster.await_lied_restart(v, since[v], log)
        elif fault == "disk-rollback":
            running = [i for i in nodes if cluster.procs[i].poll() is None]
            if len(running) < cluster.disk_rollback:
                continue
            victims = rng.sample(running, cluster.disk_rollback)
            others = []
            if cluster.forced_rollback:
                # The control: the leader and two others roll back, and the
                # two servers with the full log stay down while the stale
                # majority elects a leader and takes writes.
                leader = cluster.leader()
                if leader in running and leader not in victims:
                    victims[0] = leader
                others = [i for i in running if i not in victims]
            seconds = rng.uniform(1, 4)
            log(f"disk rollback n{' n'.join(map(str, victims))}: saved, power loss in {seconds:.1f}s "
                f"loses every write, sync and rename since")
            saved_at = time.monotonic()
            for v in victims:
                cluster.save_disk(v)
            await asyncio.sleep(seconds)
            for v in victims:
                cluster.roll_back_disk(v)
            stats.faults["disk-rollback applied"] = stats.faults.get("disk-rollback applied", 0) + 1
            for o in others:
                cluster.kill(o)
            await asyncio.sleep(rng.uniform(1, 3))
            for v in victims:
                cluster.start(v)
            if others:
                log(f"  holding n{' n'.join(map(str, others))} down for 10s")
                held_until = time.monotonic() + 10
                # Read every key written since the save, in the epochs that
                # no client writes any more and in the current one, while
                # only the stale majority can answer.
                first_epoch = int((saved_at - cluster.started) / EPOCH_SECONDS)
                last_epoch = int((time.monotonic() - cluster.started) / EPOCH_SECONDS)
                keys = [f"e{e}k{k}" for e in range(first_epoch, last_epoch + 1)
                        for k in range(KEYS_PER_EPOCH)]
                read = await verify_reads(cluster, keys, held_until, log)
                stats.faults["verifier reads"] = stats.faults.get("verifier reads", 0) + read
                await asyncio.sleep(max(0, held_until - time.monotonic()))
                for o in others:
                    cluster.start(o)
        elif fault == "power-loss":
            victim = rng.choice(nodes)
            log(f"power loss n{victim}")
            cluster.lose_power(victim)
            await asyncio.sleep(rng.uniform(1, 4))
            cluster.start(victim)
        elif fault == "power-loss-two":
            victims = rng.sample(nodes, 2)
            log(f"power loss n{victims[0]} n{victims[1]}")
            for v in victims:
                cluster.lose_power(v)
            await asyncio.sleep(rng.uniform(1, 3))
            for v in victims:
                cluster.start(v)
        elif fault == "kill":
            victim = rng.choice(nodes)
            log(f"kill -9 n{victim}")
            cluster.kill(victim)
            await asyncio.sleep(rng.uniform(1, 4))
            cluster.start(victim)
        elif fault == "kill-two":
            victims = rng.sample(nodes, 2)
            log(f"kill -9 n{victims[0]} n{victims[1]}")
            for v in victims:
                cluster.kill(v)
            await asyncio.sleep(rng.uniform(1, 3))
            for v in victims:
                cluster.start(v)
        elif fault == "pause-leader":
            # The classic stale-read schedule: the leader stops, a successor is
            # elected and accepts writes, then the old leader resumes and may
            # answer requests queued on its sockets before it hears the news.
            victim = cluster.leader()
            if victim is None:
                log("pause-leader: no leader found")
                continue
            # Shorter than the clients' timeout, so their requests are still
            # queued, and often shorter than the leadership expiration (two
            # election timeouts), so the old leader may not yet have stepped down.
            pause = rng.uniform(0.4, 2.0)
            log(f"SIGSTOP leader n{victim} for {pause:.1f}s")
            cluster.pause(victim)
            await asyncio.sleep(pause)
            cluster.resume(victim)
        elif fault == "pause":
            victim = rng.choice(nodes)
            log(f"SIGSTOP n{victim}")
            cluster.pause(victim)
            await asyncio.sleep(rng.uniform(1, 4))
            cluster.resume(victim)
        else:
            minority = set(rng.sample(nodes, rng.choice([1, 2])))
            log(f"partition {sorted(minority)} from the rest")
            cluster.partition(minority)
            await asyncio.sleep(rng.uniform(2, 5))
            cluster.heal()
        cluster.check_alive()
    cluster.heal()
    for i in list(cluster.paused):
        cluster.resume(i)


# ---------------------------------------------------------------- checker
# Steps the self-check's search may take: about 7 s at the 3 million steps a
# second CPython manages here, a few times that on a slow runner. A pruned
# history is rejected in far fewer.
SELF_CHECK_MAX_STEPS = 20_000_000


class Entry:
    __slots__ = ("op", "id", "is_call", "match", "prev", "next", "time")


def prune_unread_unknown_writes(history):
    """A write with an unknown outcome whose value no read returned can be
    placed after everything else, so dropping it cannot change the verdict;
    keeping it only multiplies the search."""
    read_values = {op.value for op in history if op.kind == "r" and op.status == "ok"}
    # A cas expects a value as a read does; an unknown cas writes like a write.
    read_values |= {op.value[0] for op in history if op.kind == "cas"}
    return [op for op in history
            if not (op.kind in ("w", "cas") and op.status == "info"
                    and (op.value if op.kind == "w" else op.value[1]) not in read_values)]


def linearizable(ops, max_steps=None):
    """Wing-Gong/Lowe search over one register's history, with memoization.
    Unknown writes return at infinity, so they may be placed anywhere after
    their call, including after every completed operation. With max_steps,
    returns None once the search has taken that many steps without a verdict."""
    entries = []
    for index, op in enumerate(ops):
        call, ret = Entry(), Entry()
        call.op, call.id, call.is_call, call.time = op, index, True, op.call
        ret.op, ret.id, ret.is_call, ret.time = op, index, False, op.ret
        call.match = ret
        entries += [call, ret]
    entries.sort(key=lambda e: (e.time, 0 if e.is_call else 1))
    head = Entry()
    head.next, head.prev = None, None
    previous = head
    for entry in entries:
        previous.next, entry.prev = entry, previous
        previous = entry
    previous.next = None

    def lift(entry):
        entry.prev.next = entry.next
        if entry.next:
            entry.next.prev = entry.prev
        match = entry.match
        match.prev.next = match.next
        if match.next:
            match.next.prev = match.prev

    def unlift(entry):
        match = entry.match
        match.prev.next = match
        if match.next:
            match.next.prev = match
        entry.prev.next = entry
        if entry.next:
            entry.next.prev = entry

    state, linearized = None, 0
    stack, seen = [], set()
    entry = head.next
    steps = 0
    while head.next is not None:
        steps += 1
        if max_steps is not None and steps > max_steps:
            return None
        if entry.is_call:
            op = entry.op
            if op.kind == "w":
                ok, new_state = True, op.value
            elif op.kind == "cas":
                # A cas that succeeded found its expected value. One with an
                # unknown outcome either did or found another value and
                # changed nothing (the search may also place it last).
                if op.status == "ok":
                    ok, new_state = state == op.value[0], op.value[1]
                else:
                    ok, new_state = True, op.value[1] if state == op.value[0] else state
            else:
                ok, new_state = state == op.value, state
            if ok:
                bits = linearized | (1 << entry.id)
                if (bits, new_state) not in seen:
                    seen.add((bits, new_state))
                    stack.append((entry, state))
                    state, linearized = new_state, bits
                    lift(entry)
                    entry = head.next
                    continue
            entry = entry.next
        else:
            if not stack:
                return False
            entry, state = stack.pop()
            linearized &= ~(1 << entry.id)
            unlift(entry)
            entry = entry.next
    return True


# ---------------------------------------------------------------- main
async def run(args):
    # Servers run in their own directories, so a relative path would not
    # reach the files written here.
    workdir = os.path.abspath(args.workdir) if args.workdir else tempfile.mkdtemp(prefix="miniraft-kv-lin-")
    os.makedirs(workdir, exist_ok=True)
    rng = random.Random(args.seed)
    started = time.monotonic()

    def log(message):
        print(f"[{time.monotonic() - started:6.1f}s] {message}", flush=True)

    if args.kill_lazyfs is not None and not args.power_loss:
        raise SystemExit("--kill-lazyfs needs --power-loss")
    if args.power_loss and not args.lazyfs:
        raise SystemExit("--power-loss needs --lazyfs PATH")
    if args.reorder_writes:
        args.torn_writes = True
    if args.torn_writes and not args.power_loss:
        raise SystemExit("--torn-writes and --reorder-writes need --power-loss")
    if args.forced_rollback:
        args.disk_rollback = 3
    if (args.lying_fsync or args.disk_rollback) and not args.power_loss:
        raise SystemExit("--lying-fsync, --disk-rollback and --forced-rollback need --power-loss")
    if (args.lying_fsync or args.disk_rollback) and (args.membership or args.membership_long):
        raise SystemExit("--lying-fsync, --disk-rollback and --forced-rollback do not combine with --membership")
    if args.lying_fsync and args.storage_faults:
        raise SystemExit("--lying-fsync and --storage-faults share the storage shim's fault arm")
    if args.lying_fsync_target != "all" and not args.lying_fsync:
        raise SystemExit("--lying-fsync-target needs --lying-fsync")
    if args.lying_fsync and args.disk_rollback:
        raise SystemExit("choose one of --lying-fsync and --disk-rollback")
    if args.membership_long:
        args.membership = True
    cluster = Cluster(os.path.abspath(args.binary), workdir, args.idempotent, args.seed, args.membership,
                      os.path.abspath(args.lazyfs) if args.power_loss else None)
    cluster.torn_writes = args.torn_writes
    cluster.reorder_writes = args.reorder_writes
    cluster.lazyfs_multithreaded = args.lazyfs_multithreaded
    cluster.sync_storage = args.sync_storage
    cluster.corruption = args.corruption
    cluster.lying_fsync = args.lying_fsync
    cluster.lying_fsync_target = args.lying_fsync_target
    cluster.disk_rollback = args.disk_rollback
    cluster.forced_rollback = args.forced_rollback
    if args.storage_faults or args.slow_disk or args.lying_fsync:
        # The shim fails one storage call each time its fault is armed, and
        # stalls storage calls while its delay is armed (tools/faults/storage_fault.c).
        library = os.path.join(workdir, "storage_fault.so")
        subprocess.run(["cc", "-O2", "-shared", "-fPIC", "-o", library,
                        os.path.join(os.path.dirname(os.path.abspath(__file__)), "storage_fault.c"), "-ldl"],
                       check=True)
        cluster.shim_lib = library
        if args.storage_faults:
            check_storage_fault_shim(library, workdir)
            cluster.storage_fault_lib = library
        if args.slow_disk:
            check_storage_delay_shim(library, workdir)
            cluster.slow_disk = True
    cluster.sync_compaction = args.sync_compaction
    cluster.snapshot_window = args.snapshot_transfer_window
    cluster.large_image = bool(args.large_image)
    cluster.snapshot_heap_mib = args.snapshot_heap_mib
    cluster.max_inflight_appends = args.max_inflight_appends
    cluster.pipeline_hold_ms = args.pipeline_hold_ms
    cluster.leadership_expiration_ms = args.leadership_expiration_ms
    # Compaction holds the Raft worker while it captures: seconds for a
    # 300 MiB image. At 300 ms every large compaction could cost an election,
    # and each election ages the compaction certificate that lets the leader
    # compact while n3 is down. kv exports its checkpoint on a thread of its
    # own, so only the capture counts.
    cluster.election_timeout_ms = args.election_timeout_ms or (3000 if args.large_image else 300)
    if args.clock_drift:
        args.clock_skew = True
        cluster.clock_drift = True
    if args.clock_skew:
        if not os.path.exists(args.faketime):
            raise SystemExit(f"--clock-skew and --clock-drift need libfaketime: {args.faketime} not found (--faketime LIB)")
        cluster.faketime = os.path.abspath(args.faketime)
        rates = [0.5, 0.75, 1, 1.5, 2]
        random.Random(args.seed * 7919 + 1).shuffle(rates)
        cluster.clock_rates = dict(zip(sorted(cluster.ports), rates))
    if args.lease_check:
        cluster.leases = LeaseWatch()
        cluster.gateway_ports = {i: free_port() for i in cluster.ports}
    cluster.membership_admin = not args.membership_file_target
    if args.membership and not cluster.membership_admin:
        with open(cluster.membership_file, "w") as handle:
            handle.write("1 2 3 4\n")
    await cluster.start_links()
    for i in cluster.ports:
        cluster.start(i)
    await asyncio.sleep(2)  # First election.
    log(f"servers up in {workdir} (monotonic {started:.3f})")
    memory = {}
    sampler = asyncio.create_task(sample_memory(memory, cluster)) if os.path.exists("/proc/meminfo") else None
    if cluster.clock_rates:
        log("clock rates: " + ", ".join(f"n{i} x{rate}" for i, rate in sorted(cluster.clock_rates.items())))
        cluster.check_faketime()
    large_transfer_seconds = None

    async def setup_preload(*a, **kw):
        # Setup runs before the fault phase's cleanup guard: never leave
        # servers or mounts behind, and keep their logs.
        try:
            return await preload(*a, **kw)
        except PreloadStalled as stalled:
            log(f"FAIL: {stalled}")
            if sampler:
                sampler.cancel()
            cluster.stop_all()
            cluster.unmount_all()
            log(f"server logs kept in {workdir}")
            raise SystemExit(1)

    if args.large_image:
        # A lagging server (n3, or n4 when n3 leads) misses most of the
        # preload; the leader compacts past it meanwhile, so it must catch up
        # from the large image. While it is down the leader compacts on a
        # compaction certificate, which holds each voter's limit when it was
        # minted: the first one, minted at startup, can hold its 128 MiB
        # limit from before its connection negotiated manifests. So first
        # write 1100 values with every server up: the leader compacts at 1000
        # and mints a certificate with its large-image limit.
        began = time.monotonic()
        warmup = 1100 * 60000
        await setup_preload(cluster, warmup, log)
        await asyncio.sleep(3)  # The new certificate commits.
        # The lagging server is n3 unless n3 leads: killing the leader would
        # add an election and a new leader's first certificate to the
        # catch-up, which is not what this mode measures.
        leader = cluster.leader()
        lagger = 3 if leader != 3 else next(i for i in (4, 5, 2, 1) if i in cluster.ports)
        if lagger != 3:
            log(f"n3 leads after the warm-up; n{lagger} lags instead")
        cluster.kill(lagger)
        loaded = warmup + await setup_preload(cluster, args.large_image * 2**20 - warmup, log, first_key=1100)
        # The lagging server receives its leader's newest snapshot, whose
        # size depends on when the 1000-entry compactions ran. Keep writing
        # until every running server's own snapshot exceeds 256 MiB: the
        # leader can change when the lagging server returns (a synchronous
        # capture can stall the leader for seconds), and a new leader with a
        # smaller snapshot sent 251 MiB instead (CI run 47470786457).
        next_key = (loaded + 59999) // 60000
        # At most 1.5 times the target: a leader whose compactions stay
        # deferred would otherwise be pushed past the 1 GiB image limit.
        while (smallest := cluster.smallest_running_snapshot_bytes()) <= STREAMED_MAX_BYTES and \
                time.monotonic() - began < 240 and loaded < args.large_image * 2**20 * 3 // 2:
            loaded += await setup_preload(cluster, 200 * 60000, log, first_key=next_key)
            next_key += 200
            await asyncio.sleep(1.5)  # kv checks for compaction every second.
        snapshot = cluster.leader_snapshot_bytes()
        log(f"preload: {loaded / 2**20:.0f} MiB in {time.monotonic() - began:.1f} s, "
            f"n{lagger} down after the first {warmup / 2**20:.0f} MiB; "
            f"leader snapshot {snapshot / 2**20:.1f} MiB, smallest on a running server "
            f"{smallest / 2**20:.1f} MiB")
        began = time.monotonic()
        # Other followers may have received large images during the preload;
        # count only transfers to the lagging server from here on.
        before = LARGE_COMPLETED_TO.get(cluster.ports[lagger], 0)
        cluster.start(lagger)
        while LARGE_COMPLETED_TO.get(cluster.ports[lagger], 0) == before and time.monotonic() - began < 300:
            await asyncio.sleep(0.5)
        if LARGE_COMPLETED_TO.get(cluster.ports[lagger], 0) > before:
            large_transfer_seconds = time.monotonic() - began
            log(f"large image: n{lagger} received an image of about {snapshot / 2**20:.1f} MiB "
                f"in {large_transfer_seconds:.1f} s after restarting")
        else:
            log(f"large image: no complete transfer above 256 MiB within 300 s "
                f"(largest image seen {SNAPSHOT_TRAFFIC['largest_image'] / 2**20:.1f} MiB)")

    ops, stats = [], Stats()
    start = time.monotonic()
    deadline = start + args.seconds
    read_flags = {"consistent": 4, "leader": 0, "stale": 2}[args.reads]
    cluster.history, cluster.started, cluster.read_flags = ops, start, read_flags
    tasks = [asyncio.create_task(client(n, cluster, ops, stats, deadline, start, read_flags,
                                        args.idempotent, args.cas))
             for n in range(CLIENTS)]
    tasks.append(asyncio.create_task(nemesis(cluster, stats, deadline, rng, log)))
    if args.netem:
        tasks.append(asyncio.create_task(network_shaper(cluster, stats, deadline, random.Random(args.seed * 131 + 3), log)))
    if args.kill_lazyfs is not None:
        async def kill_lazyfs():
            await asyncio.sleep(max(0, start + args.kill_lazyfs - time.monotonic()))
            victim = random.Random(args.seed * 17 + 5).choice(sorted(cluster.mounts))
            log(f"kill-lazyfs: SIGKILL n{victim}'s LazyFS (testing the INFRASTRUCTURE path)")
            cluster.mounts[victim][0].kill()
            stats.faults["lazyfs killed"] = stats.faults.get("lazyfs killed", 0) + 1
        tasks.append(asyncio.create_task(kill_lazyfs()))
    if cluster.slow_disk:
        tasks.append(asyncio.create_task(slow_disks(cluster, stats, deadline, random.Random(args.seed * 37 + 11), log)))
    if cluster.leases is not None:
        tasks.append(asyncio.create_task(lease_watcher(cluster, deadline)))
    if cluster.clock_drift:
        tasks.append(asyncio.create_task(clock_drifter(cluster, stats, deadline, random.Random(args.seed * 31 + 7), log)))
    final_voters = None
    learner_removed = None  # Set by the long schedule's learner removal.
    final_since = None  # Log sizes when the final target was written.

    def reached(voters, since=None):
        wanted = "Membership: voters " + ",".join(map(str, voters)) + " active"
        return any(line == wanted for _, line in cluster.membership_lines(since))

    if args.membership_long:
        # Promote, demote twice, remove the demoted learner, then two changes
        # back to back; the leader reconciles towards the newest target.
        schedule = [(10, [1, 2, 3, 4, 5]), (20, [2, 3, 4, 5]), (30, [2, 3, 5]),
                    (40, [1, 2, 3, 5]), (52, [1, 2, 5]), (52.3, [1, 2, 3, 5])]
        final_voters = schedule[-1][1]
        learner_removed = False
        # Between [1, 2, 3, 5] and the back-to-back pair, drop whichever
        # server leads then, so it must transfer leadership under load.
        leader_removal = None  # (leader, voters) once set.

        reload_retries = 0

        async def retry_reloads():
            """A lagging server rejects the reload while its own log still has
            4 as a voter; signal it again until it accepts."""
            nonlocal reload_retries
            while time.monotonic() < deadline:
                await asyncio.sleep(2)
                for i in cluster.active():
                    proc = cluster.procs.get(i)
                    if proc and proc.poll() is None and i not in cluster.paused and \
                            cluster.reload_status(i) == "failed":
                        os.kill(proc.pid, signal.SIGHUP)
                        reload_retries += 1

        async def membership():
            nonlocal learner_removed, final_since, leader_removal
            retrier = None
            for step, (delay, voters) in enumerate(schedule):
                if step == len(schedule) - 2:
                    await asyncio.sleep(max(0, start + 46 - time.monotonic()))
                    # Faults may leave no visible leader for a moment.
                    leader = cluster.leader()
                    for _ in range(8):
                        if leader in schedule[3][1]:
                            break
                        await asyncio.sleep(0.5)
                        leader = cluster.leader()
                    if leader in schedule[3][1]:
                        without = [v for v in schedule[3][1] if v != leader]
                        leader_removal = (leader, without)
                        log(f"membership target {without} (without leader n{leader})")
                        cluster.set_voters(without)
                        # Let the removal finish (joint entry, transfer under
                        # load, finalization) before the next targets replace
                        # it; faults can slow it down.
                        wait_until = time.monotonic() + 8
                        while time.monotonic() < wait_until and not reached(without):
                            await asyncio.sleep(0.5)
                        log(f"membership: {without} {'active' if reached(without) else 'NOT active after 8 s'}")
                    else:
                        log(f"membership: no leader among {schedule[3][1]} to remove (found {leader})")
                await asyncio.sleep(max(0, start + delay - time.monotonic()))
                if step == len(schedule) - 2:
                    final_since = cluster.log_sizes()  # The back-to-back pair starts here.
                if voters == [2, 3, 5]:
                    # Keep n1 down through the removal so it restarts with a
                    # peer config lacking 4 while its log still has 4 as a voter.
                    log("membership: n1 down through the removal of 4")
                    cluster.held.add(1)
                    cluster.kill(1)
                log(f"membership target {voters}")
                cluster.set_voters(voters)
                if voters == [2, 3, 5]:
                    # Retire learner 4 once the configuration without it commits.
                    wait_until = start + schedule[3][0] - 1
                    while time.monotonic() < wait_until and not reached(voters):
                        await asyncio.sleep(0.5)
                    if reached(voters):
                        log("membership: retiring learner 4 (peer configs without it, SIGHUP)")
                        cluster.retire(4)
                        learner_removed = True
                        retrier = asyncio.create_task(retry_reloads())
                    else:
                        log("membership: voters [2, 3, 5] not active in time; learner 4 not removed")
                    cluster.held.discard(1)
                    log("membership: restarting n1")
                    cluster.start(1)
            if retrier:
                await retrier
        tasks.append(asyncio.create_task(membership()))
    elif args.membership:
        final_voters = [2, 3, 4, 5]

        # With admin requests the final target also retires node 1: every
        # other replica drops its endpoint once voters 2,3,4,5 commit.
        retire_final = [1] if cluster.membership_admin else []

        concurrent_admin = []  # (command, returncode, output) of the racing admin clients

        async def admin_client(server, *command):
            # A server the nemesis just restarted counts as active before it
            # listens; retry a refused connection briefly (seed 11 picked n5
            # 3.5 s after it was killed).
            deadline = time.monotonic() + 10
            while True:
                process = await asyncio.create_subprocess_exec(
                    cluster.binary, "--admin", f"127.0.0.1:{cluster.ports[server]}", *command,
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
                output, _ = await process.communicate()
                text = output.decode(errors="replace").strip()
                if process.returncode == 0 or "Connection refused" not in text or time.monotonic() >= deadline:
                    break
                await asyncio.sleep(0.2)
            concurrent_admin.append((f"n{server} {' '.join(command)}", process.returncode, text))

        async def membership():
            for delay, voters in ((12, [1, 2, 3, 4, 5]), (32, final_voters)):
                await asyncio.sleep(max(0, start + delay - time.monotonic()))
                if cluster.membership_admin and voters != final_voters:
                    # Two admin clients built from the same configuration race:
                    # one is accepted, the other is refused as in progress, waits
                    # and rebuilds, so the voters end up as 1,2,3,5.
                    servers = random.sample([i for i in cluster.active() if i != 1], 2)
                    log(f"membership: concurrent kv --admin add 5 (via n{servers[0]}) "
                        f"and remove 4 (via n{servers[1]})")
                    await asyncio.gather(
                        admin_client(servers[0], "add", "5", f"127.0.0.1:{cluster.ports[5]}"),
                        admin_client(servers[1], "remove", "4"))
                    continue
                retire = retire_final if voters == final_voters else []
                log(f"membership target {voters}" + (f", retiring {retire}" if retire else ""))
                cluster.set_voters(voters, retire)
        tasks.append(asyncio.create_task(membership()))
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        # Never leave servers or mounts behind.
        cluster.stop_all()
        cluster.unmount_all()
        raise
    membership_done = True
    if final_voters:
        # The long schedule's final set also occurred earlier: count only
        # status lines logged since its back-to-back pair was written.
        since = final_since if args.membership_long else None
        done_by = time.monotonic() + 30
        while time.monotonic() < done_by and not reached(final_voters, since):
            cluster.set_voters(final_voters)  # Reach servers restarted since.
            await asyncio.sleep(1)
        membership_done = reached(final_voters, since)
    cluster.check_alive("after the run")
    if cluster.clock_rates:
        cluster.check_faketime()  # Also covers servers restarted during the run.
    cluster.stop_all()
    cluster.unmount_all()
    for i, proc in cluster.procs.items():
        if proc.returncode not in (0, -signal.SIGTERM, -signal.SIGKILL) and i not in cluster.expected_down:
            cluster.crashes.append((i, proc.returncode, "shutdown"))

    # Sanitizer reports by server and kind, and each distinct summary line.
    sanitizer = {}
    summaries = {}
    checkpoint_failures = {}
    markers = {"asan": "ERROR: AddressSanitizer", "tsan": "WARNING: ThreadSanitizer",
               "ubsan": "runtime error:"}
    for i in cluster.ports:
        path = os.path.join(workdir, f"n{i}", "server.log")
        with open(path, errors="replace") as handle:
            text = handle.read()
        counts = {kind: text.count(marker) for kind, marker in markers.items() if marker in text}
        if counts:
            sanitizer[i] = counts
        for line in text.splitlines():
            if line.startswith("SUMMARY: ") and "Sanitizer" in line:
                summaries[line] = summaries.get(line, 0) + 1
            # kv logs expected compaction waits as "Checkpoint deferred";
            # a failed checkpoint is a bug, such as an invalid snapshot.
            if line.startswith("Checkpoint failed: "):
                # With --storage-faults an injected error may fail a checkpoint
                # export, which is only a shortcut: the Raft store keeps the
                # snapshot.
                if cluster.storage_fault_lib and ("Input/output error" in line or
                                                  "No space left on device" in line):
                    continue
                checkpoint_failures[line] = checkpoint_failures.get(line, 0) + 1

    by_key = {}
    for op in ops:
        by_key.setdefault(op.key, []).append(op)
    bad = []
    check_started = time.monotonic()
    unread_unknown = 0
    pruned_by_key = {}
    for key, history in sorted(by_key.items()):
        pruned = prune_unread_unknown_writes(history)
        pruned_by_key[key] = pruned
        unread_unknown += len(history) - len(pruned)
        if not linearizable(pruned):
            bad.append(key)
    log(f"checked {len(by_key)} keys, {len(ops)} operations in {time.monotonic() - check_started:.1f}s "
        f"({unread_unknown} unknown-outcome writes never read were left out)")
    # The checker must reject the busiest history once a read is corrupted. It
    # is pruned as the check above prunes it: rejecting a history means
    # exhausting every ordering, and each unread unknown-outcome write left in
    # doubles them (an unpruned history with hundreds of them searched for
    # tens of minutes: membership, seed 700012). The step budget bounds what
    # remains; running out of it is reported, not counted as a failure.
    if not ops:
        # Nothing to check, and nothing for the self-check to corrupt; the
        # report below still says why (servers that exited, for instance).
        log("no client operation was recorded")
        bad.append("<no operations>")
    busiest = max(pruned_by_key.values(), key=len, default=[])
    reads = [i for i, op in enumerate(busiest) if op.kind == "r" and op.status == "ok"]
    if reads:
        corrupted = list(busiest)
        victim = corrupted[reads[len(reads) // 2]]
        corrupted[reads[len(reads) // 2]] = Op(victim.key, "r", "never written", victim.call, victim.ret, "ok")
        self_check_started = time.monotonic()
        verdict = linearizable(corrupted, max_steps=SELF_CHECK_MAX_STEPS)
        if verdict is None:
            log(f"checker self-check inconclusive: no verdict on {victim.key} ({len(busiest)} ops) "
                f"within {SELF_CHECK_MAX_STEPS} steps ({time.monotonic() - self_check_started:.1f}s)")
        elif verdict:
            log("checker self-check FAILED: a corrupted history passed")
            bad.append("<checker>")
        else:
            log(f"checker self-check: a corrupted read in {victim.key} ({len(busiest)} ops) is rejected "
                f"in {time.monotonic() - self_check_started:.1f}s")
    log(f"ops ok={stats.ok} info={stats.info} fail={stats.fail}; faults {stats.faults}")
    if args.cas:
        log(f"cas: {stats.cas_swapped} swapped, {stats.cas_refused} refused")
    log("snapshot traffic between servers: {ranges} ranges ({windowed} windowed), {chunks} legacy chunks, "
        "{mib:.1f} MiB".format(mib=SNAPSHOT_TRAFFIC["bytes"] / 2**20, **SNAPSHOT_TRAFFIC))
    if LEGACY_CHUNKS_BY_LINK:
        # A transfer started over a connection in legacy fallback (its
        # capability probe failed) sends legacy chunks; ranges afterwards on
        # the same link mean a later connection negotiated them.
        log("legacy snapshot chunks by link: " + ", ".join(
            f"n{i}->n{j} {count}, then {RANGES_AFTER_LEGACY.get((i, j), 0)} ranges"
            for (i, j), count in sorted(LEGACY_CHUNKS_BY_LINK.items())))
    if args.large_image:
        log("large images: {large_completed} complete transfers above 256 MiB, largest image "
            "{mib:.1f} MiB".format(mib=SNAPSHOT_TRAFFIC["largest_image"] / 2**20, **SNAPSHOT_TRAFFIC))
        if large_transfer_seconds is None:
            bad.append("<large-image transfer>")
    if args.idempotent:
        log(f"idempotent writes: {stats.retries} retries {stats.retry_reasons}, "
            f"{stats.info} unresolved, {len(stats.protocol_errors)} protocol errors")
        for problem in stats.protocol_errors[:10]:
            print(f"  protocol error {problem}")
    if args.torn_writes:
        discarded = [line for path in glob.glob(os.path.join(cluster.workdir, "n*", "server.log"))
                     for line in open(path, errors="replace") if line.startswith("Durable log: discarded")]
        log(f"recoveries that discarded an unpublished log tail: {len(discarded)}")
        torn_applied = stats.faults.get("torn-write applied", 0)
        if not torn_applied:
            log("no torn write was applied: the run did not test torn appends")
    if cluster.clock_drift:
        share = cluster.leadership()
        log("terms led (rates changed during the run): " +
            ", ".join(f"n{i} {share[i][0]}" for i in sorted(share)))
    if cluster.clock_rates and not cluster.clock_drift:
        share = cluster.leadership()
        log("leadership by clock rate: " + ", ".join(
            f"n{i} x{cluster.clock_rates[i]}: {share[i][0]} terms, {share[i][1]:.0%} of leader time"
            for i in sorted(cluster.clock_rates, key=lambda i: cluster.clock_rates[i])))
    if cluster.clock_rates:
        if cluster.faketime_missing or cluster.faketime_checked != set(cluster.clock_rates):
            log(f"libfaketime NOT loaded in servers {sorted(cluster.faketime_missing)} "
                f"(checked {sorted(cluster.faketime_checked)}): the clocks were not skewed")
        else:
            log(f"libfaketime loaded in every skewed server ({len(cluster.faketime_checked)} checked)")
    if cluster.crashes:
        log(f"servers exited unexpectedly (id, status, phase): {cluster.crashes}")
        for trace in cluster.backtraces():
            print(trace)
    if sanitizer:
        log(f"sanitizer reports by server: {sanitizer}")
        for line, count in sorted(summaries.items(), key=lambda item: -item[1]):
            print(f"  {count}x {line}")
    if checkpoint_failures:
        log(f"checkpoint failures: {sum(checkpoint_failures.values())}")
        for line, count in sorted(checkpoint_failures.items(), key=lambda item: -item[1]):
            print(f"  {count}x {line}")
    if bad:
        log(f"NOT linearizable: {bad}")
        for key in bad[:3]:
            # Pseudo-keys such as <checker> and <large-image transfer> have no history.
            for op in sorted(by_key.get(key, []), key=lambda o: o.call):
                print(f"  {key} {op.kind} {op.value!r} {op.call - start:.3f}..{op.ret - start:.3f} {op.status}")
    if final_voters:
        seen = set()
        for i, line in cluster.membership_lines():
            if (i, line) not in seen:
                seen.add((i, line))
                print(f"  n{i} {line}")
        log(f"membership {'reached' if membership_done else 'DID NOT reach'} voters {final_voters}")
        if cluster.membership_admin:
            log("admin requests: " + "; ".join(f"{voters} {outcome}" for voters, outcome in cluster.admin_requests))
            if any(outcome.startswith("not accepted") for _, outcome in cluster.admin_requests):
                membership_done = False
        if args.membership and not args.membership_long and cluster.membership_admin:
            log("concurrent admin clients: " + "; ".join(
                f"{command} -> {code}: {output}" for command, code, output in concurrent_admin))
            both = len(concurrent_admin) == 2 and all(code == 0 for _, code, _ in concurrent_admin)
            log(f"voters 1,2,3,5 {'reached' if reached([1, 2, 3, 5]) else 'NOT reached'} after them")
            if not both or not reached([1, 2, 3, 5]):
                membership_done = False
            retired_on = sorted(i for i in cluster.ports if i != 1 and "Membership: retired peer 1" in open(
                os.path.join(workdir, f"n{i}", "server.log"), errors="replace").read())
            log(f"peer 1 retired on {retired_on}")
            if retired_on != [i for i in sorted(cluster.ports) if i != 1]:
                membership_done = False
        if args.membership_long:
            log("membership targets reached: " + ", ".join(
                f"{voters} {'yes' if reached(voters) else 'no'}" for _, voters in schedule[:-2]))
            transfers = sorted({line for _, line in cluster.membership_lines()
                                if "transferring leadership" in line or "writes paused" in line})
            if leader_removal:
                log(f"leader n{leader_removal[0]} removal: {leader_removal[1]} "
                    f"{'reached' if reached(leader_removal[1]) else 'NOT reached'}; transfer status lines "
                    "in the run: " + ("; ".join(line.removeprefix("Membership: ") for line in transfers) or "none"))
            pair = sorted({line for _, line in cluster.membership_lines(final_since)
                           if not line.startswith("Membership: not ready")})
            log("back-to-back [1, 2, 5] then [1, 2, 3, 5]: " + "; ".join(
                line.removeprefix("Membership: ") for line in pair))
            logs = {i: open(os.path.join(workdir, f"n{i}", "server.log"), errors="replace").read()
                    for i in cluster.ports}
            reloads = sorted(i for i, text in logs.items() if "\nReloaded peer config" in text)
            rejected = sum(text.count("Peer config reload failed") for text in logs.values())
            still_failed = sorted(i for i in cluster.active() if cluster.reload_status(i) == "failed")
            placeholders = sum(text.count("stays unreachable") for text in logs.values())
            log(f"learner 4 {'removed' if learner_removed else 'NOT removed'}; peer config reloaded on "
                f"{reloads}; {rejected} reloads rejected while lagging, {reload_retries} retries, "
                f"still failing on {still_failed}; {placeholders} restarts with an unreachable voter placeholder")
            if not learner_removed or still_failed or not placeholders:
                membership_done = False
            # A quick transfer may finish between status lines, so require
            # the voter set without the old leader, not a transfer line.
            if not leader_removal or not reached(leader_removal[1]):
                membership_done = False
    torn_ok = not args.torn_writes or stats.faults.get("torn-write applied", 0) > 0
    link_episodes = stats.faults.get("netem links", 0) + stats.faults.get("netem one-way", 0)
    if args.netem:
        log(f"packets through per-link netem profiles: {cluster.link_shaped_packets} "
            f"in {link_episodes} episodes; {cluster.leader_link_packets} in the "
            f"{cluster.leader_link_episodes} that shaped a link of the leader")
        # A link of the leader carries its heartbeats, so silence there means
        # the filters match nothing. Links between followers may be idle.
        if cluster.leader_link_episodes and not cluster.leader_link_packets:
            log("per-link netem profiles saw no packets on the leader's links: the link filters match nothing")
            torn_ok = False
    modes_ok = torn_ok and not cluster.faketime_missing and \
        cluster.faketime_checked == set(cluster.clock_rates)
    if args.storage_faults:
        # Every storage error stops the server (fail-stop) and it recovers on
        # restart; a fault that fired while the server kept running is listed.
        log("storage faults: " + ", ".join(f"{count} {name.removeprefix('storage ')}"
                                           for name, count in sorted(stats.faults.items())
                                           if name.startswith("storage ")))
        for i, line, after in cluster.storage_survivals:
            print(f"  n{i} kept running after {line.removeprefix('storage fault: ')}")
            for following in after:
                print(f"      {following}")
        if not stats.faults.get("storage fail-stop"):
            log("no storage fault stopped a server")
            modes_ok = False
        if cluster.storage_survivals:
            log("a server kept running after a failed call on its Raft store")
            modes_ok = False
    if args.corruption:
        # Damaged storage must stop the server with a clear error before it
        # serves. A log, sidecar or payload may also start if the damage missed
        # every byte recovery reads (an unpublished tail); the history then
        # shows whether it served anything wrong.
        tally = {}
        for _, kind, damage, outcome in cluster.corruptions:
            tally[(kind, outcome)] = tally.get((kind, outcome), 0) + 1
        log("corruption: " + (", ".join(f"{kind} {outcome} {count}" for (kind, outcome), count
                                         in sorted(tally.items())) or "no episodes"))
        bad_corruption = [(i, kind, damage, outcome) for i, kind, damage, outcome in cluster.corruptions
                          if outcome in ("crash", "restore failed")
                          or (kind in ("manifest", "export") and outcome == "started")]
        for i, kind, damage, outcome in bad_corruption:
            log(f"corruption: n{i} {outcome} after a {damage} in its {kind}")
        if bad_corruption:
            modes_ok = False
        if not any(outcome not in ("no files", "unchanged") for *_, outcome in cluster.corruptions):
            log("no corruption episode damaged a file")
            modes_ok = False
    if args.slow_disk:
        # Slow disks cost speed, never correctness: compare the ok operations
        # that completed during episodes with the rest of the run.
        episodes = cluster.slow_episodes
        slow_time = sum(ended - began for *_, began, ended, _ in episodes)
        during = sum(1 for op in ops if op.status == "ok" and
                     any(began <= op.ret <= ended for *_, began, ended, _ in episodes))
        rest = stats.ok - during
        other_time = max(args.seconds - slow_time, 1e-9)
        log(f"slow disk: {len(episodes)} episodes, {sum(1 for e in episodes if e[1])} on the leader, "
            f"{sum(1 for e in episodes if e[5])} that stalled calls, {slow_time:.0f} s slowed; "
            f"ok operations {during / max(slow_time, 1e-9):.0f}/s during episodes, "
            f"{rest / other_time:.0f}/s otherwise")
        if not any(e[5] for e in episodes):
            log("no slow-disk episode stalled a storage call")
            modes_ok = False
    if args.lying_fsync:
        # Each server whose syncs lied must refuse its storage at restart or
        # recover (nothing it lost was published); await_lied_restart records
        # any other exit as a crash.
        log("lying fsync: " + (", ".join(f"n{i} {outcome}" for i, outcome in cluster.lie_outcomes)
                               or "no fault applied"))
        if not cluster.lie_outcomes:
            modes_ok = False
    if args.disk_rollback:
        log(f"disk rollbacks applied: {stats.faults.get('disk-rollback applied', 0)}")
        if not stats.faults.get("disk-rollback applied"):
            modes_ok = False
    if cluster.leases is not None:
        watch = cluster.leases
        closest = watch.closest_handover()
        answered = [seconds for _, _, outcome, seconds in watch.transfers if outcome == "ok"]
        log(f"leases: {watch.leased} of {watch.samples} status samples carried one; "
            f"{len(watch.first_led)} leaderships seen; closest handover "
            + ("none" if closest is None else f"{closest * 1000:+.0f} ms") +
            f"; transfers {len(answered)} answered of {len(watch.transfers)}"
            + (f", {min(answered):.2f}-{max(answered):.2f} s" if answered else ""))
        for (old, old_term, new, new_term), overlap in sorted(watch.overlaps.items()):
            print(f"  n{new} led term {new_term} {overlap * 1000:.0f} ms before n{old}'s lease "
                  f"of term {old_term} ended")
        if not watch.leased:
            log("no status sample carried a lease")
            modes_ok = False
        if watch.overlaps:
            if cluster.clock_rates:
                log(f"lease overlaps under skewed clocks: {len(watch.overlaps)}, longest "
                    f"{max(watch.overlaps.values()) * 1000:.0f} ms (reported, not failed)")
            else:
                log(f"LEASE BROKEN: {len(watch.overlaps)} leaderships began inside another server's lease")
                modes_ok = False
    ok = not bad and not cluster.crashes and not sanitizer and not checkpoint_failures and \
        membership_done and modes_ok and \
        (not args.idempotent or (not stats.info and not stats.protocol_errors))
    if args.forced_rollback:
        # The control inverts the verdict on the history: a majority that
        # forgot acknowledged writes and elected a leader must show up.
        log("forced rollback control: " + (f"the checker found the lost writes in {len(bad)} key{'s' if len(bad) != 1 else ''}"
                                           if bad else "the checker found NO lost write"))
        ok = bool(bad) and not cluster.crashes and not sanitizer and not checkpoint_failures and modes_ok
    # A failed run is LazyFS's fault only if the history checked out, nothing
    # but crashes went wrong, and every crashed server had lost its mount.
    lazyfs_failures = cluster.lazyfs_failures() if cluster.lazyfs else {}
    if lazyfs_failures:
        log("LazyFS failures: " + ", ".join(f"n{i}: {reason}" for i, reason in sorted(lazyfs_failures.items())))
    infrastructure = not ok and bool(lazyfs_failures) and not bad and not sanitizer and \
        not checkpoint_failures and modes_ok and \
        {crash[0] for crash in cluster.crashes} <= set(lazyfs_failures)
    # Checkpoint costs from every server log, so a passing run's own output
    # carries them (CI keeps server logs only when a job fails).
    worker, capture, install, background = [], [], [], []
    # Checkpoints of images above 256 MiB, apart: in large-image mode the
    # preload's smaller ones can outnumber them (on CI's slower disk, most).
    large_worker, large_capture = [], []
    for i in sorted(cluster.ports):
        text = open(os.path.join(workdir, f"n{i}", "server.log"), errors="replace").read()
        for size, total, captured, spent in re.findall(
                r"Checkpoint \d+: (\d+) MiB, Raft worker (\d+) ms \(.*?capture (\d+),.*?install (\d+)\)", text):
            worker.append(int(total))
            capture.append(int(captured))
            install.append(int(spent))
            if int(size) > 256:
                large_worker.append(int(total))
                large_capture.append(int(captured))
        background += [int(m) for m in re.findall(r"published in the background after (\d+) ms", text)]
    if worker:
        def spread(values):
            values = sorted(values)
            return f"median {values[len(values) // 2]} ms, max {values[-1]} ms"
        log(f"checkpoints: {len(worker)}, Raft worker {spread(worker)}, capture {spread(capture)}, "
            f"install {spread(install)}; "
            f"{len(background)} still unpublished when their export finished" +
            (f" (published {spread(background)} after export began)" if background else ""))
        if cluster.large_image:
            log(f"checkpoints above 256 MiB: {len(large_worker)}" + (
                f", Raft worker {spread(large_worker)}, capture {spread(large_capture)}"
                if large_worker else ""))
    # Capability probes from every server log: how long replies took to be
    # read, and how many probes timed out or were skipped for legacy fallback.
    answered, probe_timeouts, legacy = [], 0, 0
    for i in sorted(cluster.ports):
        text = open(os.path.join(workdir, f"n{i}", "server.log"), errors="replace").read()
        answered += [int(m) for m in re.findall(r"Capability probe to \S+ answered on connection \d+ after (\d+) ms", text)]
        probe_timeouts += len(re.findall(r"Capability probe to \S+ timed out on connection", text))
        legacy += len(re.findall(r"skips its capability probe \(legacy fallback", text))
    if answered or probe_timeouts:
        ordered = sorted(answered)
        log(f"capability probes: {len(answered)} answered" +
            (f", read median {ordered[len(ordered) // 2]} ms, max {ordered[-1]} ms after sending" if ordered else "") +
            f"; {probe_timeouts} timed out, {legacy} connections in legacy fallback")
    if args.latency:
        # kv logs when each compaction began, on the monotonic clock this
        # process shares: a write called within 2 s of one counts as near it.
        began = sorted(int(m) / 1000 for i in cluster.ports for m in re.findall(
            r"began at (\d+) ms monotonic",
            open(os.path.join(workdir, f"n{i}", "server.log"), errors="replace").read()))

        def near(op):
            index = bisect.bisect_left(began, op.call - 2)
            return index < len(began) and began[index] <= op.call + 2

        def summary(name, writes):
            writes = sorted(writes)
            if not writes:
                return f"{name}: none"
            at = lambda q: writes[min(len(writes) - 1, int(q * len(writes)))] * 1000
            return (f"{name}: {len(writes)} writes, p50 {at(0.5):.0f} ms, p90 {at(0.9):.0f} ms, "
                    f"p99 {at(0.99):.0f} ms, max {writes[-1] * 1000:.0f} ms, "
                    f"{sum(w >= 0.25 for w in writes)} at 250 ms or more, {sum(w >= 1 for w in writes)} at 1 s or more")
        acknowledged = [op for op in ops if op.kind == "w" and op.status == "ok"]
        log("write latency " + summary("all", [op.ret - op.call for op in acknowledged]))
        if began:
            log(f"write latency near {len(began)} checkpoint starts (2 s either side) " + summary(
                "near", [op.ret - op.call for op in acknowledged if near(op)]) + "; " + summary(
                "elsewhere", [op.ret - op.call for op in acknowledged if not near(op)]))
    if sampler:
        sampler.cancel()
        if memory:
            servers = memory.get("server_rss", {})
            peaks = (", kv peak RSS " + ", ".join(
                f"n{i} {servers[i] / 2**10:.0f}" for i in sorted(servers)) + " MiB") if servers else ""
            log(f"memory: lowest available {memory['available'] / 2**10:.0f} MiB, "
                f"most swap used {memory['swap'] / 2**10:.0f} MiB{peaks}")
        if memory.get("busy"):
            busy, iowait = memory["busy"], memory["iowait"]
            log(f"cpu: {os.cpu_count()} CPUs, busy {100 * sum(busy) / len(busy):.0f}% on average, "
                f"{sum(b >= 0.95 for b in busy)} of {len(busy)} seconds at 95% or more, "
                f"I/O wait {100 * sum(iowait) / len(iowait):.0f}% on average and "
                f"{100 * max(iowait):.0f}% at most, 1-minute load at most {memory['load']:.1f}")
    if infrastructure:
        log("INFRASTRUCTURE: the history checked linearizable, and the run failed only where LazyFS failed "
            f"under {', '.join(f'n{i}' for i in sorted(lazyfs_failures))}")
    log(("PASS: the control's lost writes were detected" if args.forced_rollback
         else "PASS: every key linearizable, no crashes") if ok else "FAIL")
    if ok and not args.keep and not args.workdir:
        shutil.rmtree(workdir, ignore_errors=True)
    return 0 if ok else EXIT_INFRASTRUCTURE if infrastructure else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", default=os.path.join(os.path.dirname(__file__), "../../build/examples/kv"))
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--workdir")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--reads", choices=["consistent", "leader", "stale"], default="consistent")
    parser.add_argument("--idempotent", action="store_true")
    parser.add_argument("--cas", action="store_true",
                        help="clients also compare-and-swap values with extended kv transactions")
    parser.add_argument("--membership", action="store_true")
    parser.add_argument("--membership-long", action="store_true")
    parser.add_argument("--membership-file-target", action="store_true",
                        help="send membership targets through the membership file and SIGUSR1, "
                             "not as admin requests")
    parser.add_argument("--sync-storage", action="store_true",
                        help="servers publish durable state synchronously, on the Raft worker "
                             "(the default is an I/O thread)")
    parser.add_argument("--async-storage", action="store_true",
                        help="the default; accepted for older command lines")
    parser.add_argument("--latency", action="store_true",
                        help="report the latency of acknowledged writes")
    parser.add_argument("--sync-compaction", action="store_true",
                        help="servers publish checkpoints synchronously, on the Raft worker (the "
                             "default with asynchronous storage writes a checkpoint's files in the "
                             "background and switches to them with a later publication)")
    parser.add_argument("--async-compaction", action="store_true",
                        help="the default; accepted for older command lines")
    parser.add_argument("--snapshot-transfer-window", type=int,
                        help="snapshot ranges a leader keeps in flight (1 is stop-and-wait; "
                             "the server default is 128)")
    parser.add_argument("--value-bytes", type=int, default=0,
                        help="pad written values to this size (at most 60000), for snapshot "
                             "images of megabytes; not with --idempotent")
    parser.add_argument("--large-image", type=int, default=0, metavar="MIB",
                        help="large-image mode: preload this many MiB (above 256) with n3 down, "
                             "then require n3 to catch up from that image; not with --idempotent")
    parser.add_argument("--snapshot-heap-mib", type=int, default=0, metavar="MIB",
                        help="with --large-image and asynchronous compaction: the servers' heap "
                             "budget for checkpoint images held in memory (default one image at "
                             "the 1 GiB limit); below the image size every capture is staged")
    parser.add_argument("--election-timeout-ms", type=int, default=0, metavar="MS",
                        help="servers' election timeout (default 300, or 3000 with --large-image)")
    parser.add_argument("--max-inflight-appends", type=int, metavar="N",
                        help="servers' AppendEntries window per peer (default kv's, 16)")
    parser.add_argument("--pipeline-hold-ms", type=int, metavar="MS",
                        help="servers' pipeline hold (default kv's, 10)")
    parser.add_argument("--leadership-expiration-ms", type=int, metavar="MS",
                        help="servers' leadership expiration (default kv's, twice the election timeout)")
    parser.add_argument("--power-loss", action="store_true")
    parser.add_argument("--torn-writes", action="store_true")
    parser.add_argument("--reorder-writes", action="store_true",
                        help="torn writes persist later parts of the write without earlier ones")
    parser.add_argument("--lying-fsync", type=int, default=0, choices=range(0, 3), metavar="N",
                        help="N (1-2) servers' fsync and fdatasync succeed without syncing for 1-4 s, "
                             "then they lose power; each must refuse its storage or recover")
    parser.add_argument("--lying-fsync-target", choices=("all", "log", "snapshot"), default="all",
                        help="with --lying-fsync, which syncs to fake: every one in the data directory (all), "
                             "the Raft log sidecar's (log; the manifest stays synced) or snapshot files' (snapshot)")
    parser.add_argument("--disk-rollback", type=int, default=0, choices=range(0, 4), metavar="N",
                        help="N (1-3) servers lose power and every write, sync and rename of the "
                             "last 1-4 s (not a failure Raft is specified to survive)")
    parser.add_argument("--forced-rollback", action="store_true",
                        help="control: every fault rolls back the leader and two others while the "
                             "other two stay down; passes only if the checker finds the lost writes")
    parser.add_argument("--storage-faults", action="store_true",
                        help="make one storage call (write, fsync, rename, ...) fail with EIO or "
                             "ENOSPC in a running server; it must stop, and recover on restart")
    parser.add_argument("--slow-disk", action="store_true",
                        help="stall one server's storage calls (20-500 ms each) for 3-8 s at a time")
    parser.add_argument("--corruption", action="store_true",
                        help="stop a server, damage one of its storage files and restart it")
    parser.add_argument("--clock-skew", action="store_true")
    parser.add_argument("--clock-drift", action="store_true")
    parser.add_argument("--lease-check", action="store_true")
    parser.add_argument("--netem", action="store_true")
    parser.add_argument("--faketime", default="/usr/lib/x86_64-linux-gnu/faketime/libfaketimeMT.so.1")
    parser.add_argument("--lazyfs", help="LazyFS binary (lazyfs/build/lazyfs in its source tree)")
    parser.add_argument("--kill-lazyfs", type=float, metavar="SECONDS",
                        help="SIGKILL one server's LazyFS this far into the run (tests exit status 3)")
    parser.add_argument("--lazyfs-multithreaded", action="store_true",
                        help="run LazyFS with FUSE's worker threads, which race (lazyfs issue #19)")
    args = parser.parse_args()
    if args.cas and args.idempotent:
        raise SystemExit("--cas cannot be combined with --idempotent")
    if args.value_bytes:
        if args.idempotent or not 0 < args.value_bytes <= 60000:
            raise SystemExit("--value-bytes takes 1..60000 and cannot be combined with --idempotent")
        global VALUE_BYTES
        VALUE_BYTES = args.value_bytes
    if args.large_image and (args.idempotent or args.large_image <= 256 or args.large_image > 900):
        raise SystemExit("--large-image takes 257..900 MiB (the servers' limit is 1 GiB) "
                         "and cannot be combined with --idempotent")
    if args.snapshot_heap_mib and (not args.large_image or args.sync_compaction or args.sync_storage
                                   or not 0 < args.snapshot_heap_mib <= 1024):
        raise SystemExit("--snapshot-heap-mib takes 1..1024 and needs --large-image with "
                         "asynchronous compaction and storage")
    if args.netem:
        if args.power_loss:
            raise SystemExit("--netem cannot be combined with --power-loss (FUSE mounts)")
        if os.environ.get("MINIRAFT_NETNS") != "1":
            # A private network namespace whose loopback netem may shape: the
            # user namespace grants CAP_NET_ADMIN over it without root.
            os.environ["MINIRAFT_NETNS"] = "1"
            try:
                os.execvp("unshare", ["unshare", "-rn", sys.executable, *sys.argv])
            except OSError as error:
                raise SystemExit(f"--netem needs unshare: {error}")
        subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
        try:
            netem("delay 1ms")
            netem(None)
        except subprocess.CalledProcessError as error:
            raise SystemExit(f"--netem: tc netem is not usable here: {error.stderr.decode().strip()}")
    try:
        status = asyncio.run(run(args))
    except LazyFSFailure as error:
        # Raised where the run cannot go on, such as a power loss whose fault
        # command finds LazyFS gone; no history was checked.
        print(f"INFRASTRUCTURE: {error}", flush=True)
        status = EXIT_INFRASTRUCTURE
    sys.exit(status)


if __name__ == "__main__":
    main()
