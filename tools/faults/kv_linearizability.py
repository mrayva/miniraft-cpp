#!/usr/bin/env python3
"""Real-process linearizability check for the KV example.

Five durable `kv` servers run on localhost. Concurrent clients read and write
registers while a nemesis kills (SIGKILL) and restarts servers, pauses them
(SIGSTOP/SIGCONT), and partitions them. Every server reaches every peer through
its own TCP proxy, so a partition cuts both proxies of a pair. Each key's
history is checked for linearizability with a Wing-Gong/Lowe search, the
algorithm Porcupine uses.

    tools/faults/kv_linearizability.py [--binary build/examples/kv] [--seconds 60]
        [--seed N] [--reads consistent|leader|stale] [--workdir DIR] [--keep]

--reads leader sends reads without quorum confirmation (flags 0), which the
library documents as possibly stale while two leaders overlap; it is there to
probe that window, chiefly after pause-leader. --reads stale lets followers
answer from their own state (flags 2), which is not linearizable; the harness
must report it, which shows that it detects stale reads end to end.

Exit status 0 means every key was linearizable and no server crashed.
Writes whose outcome is unknown (timeout, connection loss, an error that may
still commit) may or may not take effect; failed reads are discarded.
"""
import argparse
import asyncio
import os
import random
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field

NODES = 5
CLIENTS = 10
KEYS_PER_EPOCH = 3
EPOCH_SECONDS = 5
OP_TIMEOUT = 2.0
DEFINITE_WRITE_ERRORS = {3, 5}  # Overloaded, Unsupported: refused before the log.


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


# ---------------------------------------------------------------- proxies
class Link:
    """A one-way TCP proxy from one server to a peer's listening port."""

    def __init__(self, target_port):
        self.port = None  # Assigned by the kernel when the proxy starts.
        self.target_port = target_port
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

        async def pipe(src, dst):
            try:
                while data := await src.read(65536):
                    if self.cut:
                        break
                    dst.write(data)
                    await dst.drain()
            except (OSError, asyncio.IncompleteReadError):
                pass
            finally:
                for w in pair:
                    w.close()

        await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
        self.pairs.discard(pair)

    def set_cut(self, cut):
        self.cut = cut
        if cut:
            for pair in list(self.pairs):
                for w in pair:
                    w.close()


# ---------------------------------------------------------------- servers
class Cluster:
    def __init__(self, binary, workdir):
        self.binary = binary
        self.workdir = workdir
        self.ports = {i: free_port() for i in range(1, NODES + 1)}
        self.links = {(i, j): Link(self.ports[j])
                      for i in self.ports for j in self.ports if i != j}
        self.procs = {}
        self.expected_down = set()
        self.paused = set()
        self.crashes = []

    def args(self, i):
        nodes = []
        for j, port in self.ports.items():
            via = port if j == i else self.links[(i, j)].port
            nodes += ["--node", f"127.0.0.1:{via}:{j}"]
        return [self.binary, "--server", "--id", str(i), *nodes, "--durable",
                "--snapshots", "50", "--election-timeout-ms", "300"]

    async def start_links(self):
        for link in self.links.values():
            await link.start()

    def start(self, i):
        directory = os.path.join(self.workdir, f"n{i}")
        os.makedirs(directory, exist_ok=True)
        log = open(os.path.join(directory, "server.log"), "ab")
        # Line-buffered, so the leader can be found from the log. stdbuf
        # preloads a library, which sanitizer builds must allow.
        env = dict(os.environ)
        env["ASAN_OPTIONS"] = ":".join(filter(None, [env.get("ASAN_OPTIONS"), "verify_asan_link_order=0"]))
        self.procs[i] = subprocess.Popen(
            ["stdbuf", "-oL", "-eL", *self.args(i)], cwd=directory, stdout=log, stderr=log, env=env)
        self.expected_down.discard(i)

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

    def kill(self, i):
        self.expected_down.add(i)
        self.resume(i)
        self.procs[i].kill()
        self.procs[i].wait()

    def pause(self, i):
        self.paused.add(i)
        os.kill(self.procs[i].pid, signal.SIGSTOP)

    def resume(self, i):
        if i in self.paused:
            self.paused.discard(i)
            os.kill(self.procs[i].pid, signal.SIGCONT)

    def partition(self, group):
        for (i, j), link in self.links.items():
            link.set_cut((i in group) != (j in group))

    def heal(self):
        for link in self.links.values():
            link.set_cut(False)

    def check_alive(self):
        for i, proc in self.procs.items():
            if i not in self.expected_down and proc.poll() is not None:
                self.crashes.append((i, proc.returncode))
                self.expected_down.add(i)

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


# ---------------------------------------------------------------- clients
@dataclass
class Op:
    key: str
    kind: str           # "r" or "w"
    value: object       # written value, or value read (None for missing)
    call: float
    ret: float          # float("inf") when the outcome is unknown
    status: str         # ok, info (unknown), fail (definitely did not happen)


@dataclass
class Stats:
    ok: int = 0
    info: int = 0
    fail: int = 0
    faults: dict = field(default_factory=dict)


async def exchange(reader, writer, frame):
    writer.write(frame)
    await writer.drain()
    kind, length = struct.unpack("<II", await reader.readexactly(8))
    if kind != 9 or not 24 <= length <= 16 * 1024 * 1024:
        raise ConnectionError(f"unexpected frame {kind} {length}")
    body = await reader.readexactly(length - 8)
    index, cookie, error = struct.unpack("<QII", body[:16])
    return cookie, error, body[16:]


async def client(number, cluster, ops, stats, deadline, start, read_flags):
    rng = random.Random(number * 7919)
    connection = None
    cookie = 0
    sequence = 0
    while time.monotonic() < deadline:
        if connection is None:
            node = rng.choice(list(cluster.ports))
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
        if rng.random() < 0.5:
            kind, value = "r", None
            frame = struct.pack("<IIIIH", 8, 24 + len(kb), read_flags, cookie, len(kb)) + kb + bytes(6)
        else:
            sequence += 1
            kind, value = "w", f"c{number}-{sequence}"
            vb = value.encode()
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
            if kind == "w":
                ops.append(Op(key, kind, value, call, float("inf"), "info"))
                stats.info += 1
            else:
                stats.fail += 1
            continue
        if error:
            if kind == "w" and error not in DEFINITE_WRITE_ERRORS:
                ops.append(Op(key, kind, value, call, float("inf"), "info"))
                stats.info += 1
            else:
                stats.fail += 1
            await asyncio.sleep(0.05)
            continue
        if kind == "r":
            value = data.decode() if data else None
        ops.append(Op(key, kind, value, call, ret, "ok"))
        stats.ok += 1
        await asyncio.sleep(rng.uniform(0.01, 0.05))
    if connection:
        connection[1].close()


# ---------------------------------------------------------------- nemesis
async def nemesis(cluster, stats, deadline, rng, log):
    while time.monotonic() < deadline - 8:
        await asyncio.sleep(rng.uniform(2, 4))
        fault = rng.choice(["kill", "pause", "pause-leader", "partition", "partition", "kill-two"])
        stats.faults[fault] = stats.faults.get(fault, 0) + 1
        nodes = list(cluster.ports)
        if fault == "kill":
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
            # queued, and often shorter than the leadership expiration (four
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
class Entry:
    __slots__ = ("op", "id", "is_call", "match", "prev", "next", "time")


def linearizable(ops):
    """Wing-Gong/Lowe search over one register's history, with memoization.
    Unknown writes return at infinity, so they may be placed anywhere after
    their call, including after every completed operation."""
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
    while head.next is not None:
        if entry.is_call:
            op = entry.op
            if op.kind == "w":
                ok, new_state = True, op.value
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
    workdir = args.workdir or tempfile.mkdtemp(prefix="miniraft-kv-lin-")
    os.makedirs(workdir, exist_ok=True)
    rng = random.Random(args.seed)
    started = time.monotonic()

    def log(message):
        print(f"[{time.monotonic() - started:6.1f}s] {message}", flush=True)

    cluster = Cluster(os.path.abspath(args.binary), workdir)
    await cluster.start_links()
    for i in cluster.ports:
        cluster.start(i)
    await asyncio.sleep(2)  # First election.
    log(f"servers up in {workdir}")

    ops, stats = [], Stats()
    start = time.monotonic()
    deadline = start + args.seconds
    read_flags = {"consistent": 4, "leader": 0, "stale": 2}[args.reads]
    tasks = [asyncio.create_task(client(n, cluster, ops, stats, deadline, start, read_flags))
             for n in range(CLIENTS)]
    tasks.append(asyncio.create_task(nemesis(cluster, stats, deadline, rng, log)))
    await asyncio.gather(*tasks)
    cluster.check_alive()
    cluster.stop_all()
    for i, proc in cluster.procs.items():
        if proc.returncode not in (0, -signal.SIGTERM, -signal.SIGKILL) and i not in cluster.expected_down:
            cluster.crashes.append((i, proc.returncode))

    sanitizer = []
    for i in cluster.ports:
        path = os.path.join(workdir, f"n{i}", "server.log")
        with open(path, errors="replace") as handle:
            text = handle.read()
        if "AddressSanitizer" in text or "runtime error:" in text:
            sanitizer.append(i)

    by_key = {}
    for op in ops:
        by_key.setdefault(op.key, []).append(op)
    bad = []
    check_started = time.monotonic()
    for key, history in sorted(by_key.items()):
        if not linearizable(history):
            bad.append(key)
    log(f"checked {len(by_key)} keys, {len(ops)} operations in {time.monotonic() - check_started:.1f}s")
    # The checker must reject the busiest history once a read is corrupted.
    busiest = max(by_key.values(), key=len)
    reads = [i for i, op in enumerate(busiest) if op.kind == "r" and op.status == "ok"]
    if reads:
        corrupted = list(busiest)
        victim = corrupted[reads[len(reads) // 2]]
        corrupted[reads[len(reads) // 2]] = Op(victim.key, "r", "never written", victim.call, victim.ret, "ok")
        if linearizable(corrupted):
            log("checker self-check FAILED: a corrupted history passed")
            bad.append("<checker>")
        else:
            log(f"checker self-check: a corrupted read in {victim.key} ({len(busiest)} ops) is rejected")
    log(f"ops ok={stats.ok} info={stats.info} fail={stats.fail}; faults {stats.faults}")
    if cluster.crashes:
        log(f"servers exited unexpectedly: {cluster.crashes}")
    if sanitizer:
        log(f"sanitizer reports in servers: {sanitizer}")
    if bad:
        log(f"NOT linearizable: {bad}")
        for key in bad[:3]:
            for op in sorted(by_key[key], key=lambda o: o.call):
                print(f"  {key} {op.kind} {op.value!r} {op.call - start:.3f}..{op.ret - start:.3f} {op.status}")
    ok = not bad and not cluster.crashes and not sanitizer
    log("PASS: every key linearizable, no crashes" if ok else "FAIL")
    if ok and not args.keep and not args.workdir:
        shutil.rmtree(workdir, ignore_errors=True)
    return 0 if ok else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", default=os.path.join(os.path.dirname(__file__), "../../build/examples/kv"))
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--workdir")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--reads", choices=["consistent", "leader", "stale"], default="consistent")
    args = parser.parse_args()
    sys.exit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
