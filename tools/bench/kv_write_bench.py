#!/usr/bin/env python3
"""Write throughput and latency of three local durable KV servers.

Starts three `kv --server --durable` replicas on this machine, waits for a
leader, and runs CLIENTS connections to it, each keeping IN_FLIGHT writes of
100-byte values outstanding. Reports writes/s and latency percentiles over the
measured interval, after a warm-up. Each configuration starts from empty
state in a fresh directory, which should be on the disk being measured (not
tmpfs).

  tools/bench/kv_write_bench.py --binary build/examples/kv \\
      --workdir ~/.cache/miniraft-bench --modes sync,async --shapes 1x1,32x1,128x1,1x100

A shape is CLIENTSxIN_FLIGHT. --modes picks the storage: sync is --durable,
async is its default (an I/O thread publishes durable state).

--open-loop RATES instead offers writes at fixed total rates (writes/s,
comma-separated), as a seeded Poisson process spread round-robin over
--connections connections, without waiting for replies. Latency is measured
from each write's scheduled arrival, so a late send cannot hide a delay. More
than --max-outstanding writes unanswered counts the arrival as skipped
instead of sending it. Closed-loop clients send in step with the leader's
batches; independent arrivals show how long a write waits behind a batch in
flight.

--variant NAME=ARGS (repeatable) runs every measurement once per variant, with
ARGS added to each server's command line, alternating within each repeat so
the variants see the same disk conditions; a Variant column names them:

  tools/bench/kv_write_bench.py --modes async --open-loop 50,400 --repeats 2 \\
      --variant "w1=--max-inflight-appends 1" --variant "h10=--pipeline-hold-ms 10"

--first-write N instead starts a single-node cluster N times per mode, with a
300 ms election timeout, and reports how long the first write takes to be
acknowledged after the server starts: mostly the election timeout, plus the
time the sole voter needs to become leader and commit.
"""
import argparse
import asyncio
import os
import random
import re
import shlex
import shutil
import socket
import struct
import subprocess
import sys
import time

NODES = 3
VALUE = b"v" * 100


def free_ports(count):
    ports = []
    sockets = []
    for _ in range(count):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        sockets.append(s)
        ports.append(s.getsockname()[1])
    for s in sockets:
        s.close()
    return ports


class Servers:
    def __init__(self, binary, workdir, extra, nodes=NODES):
        self.ports = dict(zip(range(1, nodes + 1), free_ports(nodes)))
        self.workdir = workdir
        self.procs = {}
        nodes = []
        for i, port in self.ports.items():
            nodes += ["--node", f"127.0.0.1:{port}:{i}"]
        for i in self.ports:
            directory = os.path.join(workdir, f"n{i}")
            os.makedirs(directory)
            log = open(os.path.join(directory, "server.log"), "ab")
            self.procs[i] = subprocess.Popen(
                ["stdbuf", "-oL", "-eL", binary, "--server", "--id", str(i), *nodes, "--durable", "--initialize", *extra],
                cwd=directory, stdout=log, stderr=log)

    def leader(self):
        best = None
        for i in self.ports:
            text = open(os.path.join(self.workdir, f"n{i}", "server.log"), errors="replace").read()
            states = re.findall(r"^(Leader|Follower|Candidate), Term: (\d+)", text, re.M)
            if states and states[-1][0] == "Leader" and (best is None or int(states[-1][1]) > best[1]):
                best = (i, int(states[-1][1]))
        return best[0] if best else None

    def stop(self):
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in self.procs.values():
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def alive(self):
        return all(proc.poll() is None for proc in self.procs.values())


async def connection(port, number, in_flight, start_at, stop_at, latencies, errors):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    pending = {}
    slots = asyncio.Semaphore(in_flight)
    done = False

    async def read_replies():
        while not done or pending:
            kind, length = struct.unpack("<II", await reader.readexactly(8))
            body = await reader.readexactly(length - 8)
            _, cookie, error = struct.unpack("<QII", body[:16])
            sent = pending.pop(cookie, None)
            if sent is not None:
                now = time.monotonic()
                if error:
                    errors.append(error)
                elif start_at <= sent and now <= stop_at:
                    latencies.append(now - sent)
                slots.release()

    replies = asyncio.create_task(read_replies())
    cookie = 0
    sequence = 0
    try:
        while time.monotonic() < stop_at:
            await slots.acquire()
            cookie = (cookie + 1) & 0xffffffff
            sequence += 1
            key = f"c{number}k{sequence % 64}".encode()
            frame = (struct.pack("<IIIIHH", 8, 24 + len(key) + len(VALUE), 1, cookie, len(key), len(VALUE))
                     + key + VALUE + bytes(4))
            pending[cookie] = time.monotonic()
            writer.write(frame)
            await writer.drain()
        done = True
        await asyncio.wait_for(replies, 10)
    except asyncio.TimeoutError:
        replies.cancel()
    finally:
        writer.close()


async def measure(port, clients, in_flight, warmup, seconds):
    latencies, errors = [], []
    start_at = time.monotonic() + warmup
    stop_at = start_at + seconds
    await asyncio.gather(*(connection(port, n, in_flight, start_at, stop_at, latencies, errors)
                           for n in range(clients)))
    return latencies, errors


async def measure_open(port, rate, connections, warmup, seconds, max_outstanding, seed):
    """Offer `rate` writes/s as a Poisson process; latency from scheduled arrival."""
    latencies, errors = [], []
    pending = {}  # cookie -> scheduled arrival time
    streams = await asyncio.gather(*(asyncio.open_connection("127.0.0.1", port) for _ in range(connections)))
    # The clock starts once every connection is up: with added delay, opening
    # them takes a round trip each.
    start_at = time.monotonic() + warmup
    stop_at = start_at + seconds

    async def read_replies(reader):
        while True:
            _, length = struct.unpack("<II", await reader.readexactly(8))
            body = await reader.readexactly(length - 8)
            _, cookie, error = struct.unpack("<QII", body[:16])
            arrival = pending.pop(cookie, None)
            if arrival is None:
                continue
            if error:
                errors.append(error)
            elif start_at <= arrival < stop_at:
                latencies.append(time.monotonic() - arrival)

    readers = [asyncio.create_task(read_replies(reader)) for reader, _ in streams]
    rng = random.Random(seed)
    skipped = 0
    offered = 0
    arrival = time.monotonic()
    cookie = 0
    try:
        while True:
            arrival += rng.expovariate(rate)
            if arrival >= stop_at:
                break
            delay = arrival - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            measured = start_at <= arrival
            offered += measured
            if len(pending) >= max_outstanding:
                skipped += measured
                continue
            cookie = (cookie + 1) & 0xffffffff
            key = f"o{cookie % 4096}".encode()
            frame = (struct.pack("<IIIIHH", 8, 24 + len(key) + len(VALUE), 1, cookie, len(key), len(VALUE))
                     + key + VALUE + bytes(4))
            pending[cookie] = arrival
            _, writer = streams[cookie % connections]
            writer.write(frame)
        drain_until = time.monotonic() + 10
        while pending and time.monotonic() < drain_until:
            await asyncio.sleep(0.01)
    finally:
        for task in readers:
            task.cancel()
        for _, writer in streams:
            writer.close()
    return latencies, errors, offered, skipped + len(pending)


def run_open(binary, workdir, mode, rate, connections, warmup, seconds, max_outstanding, seed,
             server_args=(), name=""):
    directory = os.path.join(workdir, f"{mode}-open-{rate:g}{'-' + name if name else ''}")
    shutil.rmtree(directory, ignore_errors=True)
    os.makedirs(directory)
    servers = Servers(binary, directory, [*(["--sync-storage"] if mode == "sync" else []), *server_args])
    try:
        deadline = time.monotonic() + 20
        leader = None
        while leader is None and time.monotonic() < deadline:
            time.sleep(0.2)
            leader = servers.leader()
        if leader is None:
            raise RuntimeError("no leader within 20 s")
        latencies, errors, offered, lost = asyncio.run(measure_open(
            servers.ports[leader], rate, connections, warmup, seconds, max_outstanding, seed))
        if not servers.alive():
            raise RuntimeError("a server exited during the run")
    finally:
        servers.stop()
    return (offered / seconds, len(latencies) / seconds, percentile(latencies, 0.5),
            percentile(latencies, 0.99), len(errors), lost)


def percentile(values, fraction):
    if not values:
        return float("nan")
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def run(binary, workdir, mode, clients, in_flight, warmup, seconds, server_args=(), name=""):
    directory = os.path.join(workdir, f"{mode}-{clients}x{in_flight}{'-' + name if name else ''}")
    shutil.rmtree(directory, ignore_errors=True)
    os.makedirs(directory)
    servers = Servers(binary, directory, [*(["--sync-storage"] if mode == "sync" else []), *server_args])
    try:
        deadline = time.monotonic() + 20
        leader = None
        while leader is None and time.monotonic() < deadline:
            time.sleep(0.2)
            leader = servers.leader()
        if leader is None:
            raise RuntimeError("no leader within 20 s")
        latencies, errors = asyncio.run(measure(servers.ports[leader], clients, in_flight, warmup, seconds))
        if not servers.alive():
            raise RuntimeError("a server exited during the run")
    finally:
        servers.stop()
    return len(latencies) / seconds, percentile(latencies, 0.5), percentile(latencies, 0.99), len(errors)


def write_frame(cookie):
    key = b"first"
    return (struct.pack("<IIIIHH", 8, 24 + len(key) + len(VALUE), 1, cookie, len(key), len(VALUE))
            + key + VALUE + bytes(4))


async def first_write(port, started, deadline):
    """Seconds from started until a write is acknowledged."""
    cookie = 0
    while time.monotonic() < deadline:
        cookie += 1
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), 1)
        except (OSError, asyncio.TimeoutError):
            await asyncio.sleep(0.002)
            continue
        try:
            writer.write(write_frame(cookie))
            await writer.drain()
            _, length = struct.unpack("<II", await asyncio.wait_for(reader.readexactly(8), 5))
            body = await reader.readexactly(length - 8)
            _, got, error = struct.unpack("<QII", body[:16])
            if got == cookie and not error:
                return time.monotonic() - started
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
        await asyncio.sleep(0.002)
    raise RuntimeError("no write acknowledged within the deadline")


def run_first_write(binary, workdir, mode, repeats):
    times = []
    for repeat in range(repeats):
        directory = os.path.join(workdir, f"first-{mode}-{repeat}")
        shutil.rmtree(directory, ignore_errors=True)
        os.makedirs(directory)
        extra = ["--election-timeout-ms", "300", *(["--sync-storage"] if mode == "sync" else [])]
        started = time.monotonic()
        servers = Servers(binary, directory, extra, nodes=1)
        try:
            times.append(asyncio.run(first_write(servers.ports[1], started, started + 20)))
        finally:
            servers.stop()
        shutil.rmtree(directory, ignore_errors=True)
    times.sort()
    return times


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", default=os.path.join(os.path.dirname(__file__), "../../build/examples/kv"))
    parser.add_argument("--workdir", default=os.path.expanduser("~/.cache/miniraft-bench"))
    parser.add_argument("--modes", default="sync,async")
    parser.add_argument("--shapes", default="1x1,32x1,128x1,1x100")
    parser.add_argument("--warmup", type=float, default=2)
    parser.add_argument("--seconds", type=float, default=10)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--open-loop", metavar="RATES",
                        help="offer writes at these total rates (writes/s) instead of the shapes")
    parser.add_argument("--connections", type=int, default=32, help="connections for --open-loop")
    parser.add_argument("--max-outstanding", type=int, default=4096,
                        help="unanswered writes above which --open-loop skips an arrival")
    parser.add_argument("--seed", type=int, default=1, help="arrival process seed for --open-loop")
    parser.add_argument("--first-write", type=int, metavar="N",
                        help="measure a single node's first acknowledged write N times per mode")
    parser.add_argument("--variant", action="append", default=[], metavar="NAME=ARGS",
                        help="server arguments to compare, e.g. w1='--max-inflight-appends 1'; "
                             "repeatable; variants run alternately within each repeat")
    args = parser.parse_args()
    binary = os.path.abspath(args.binary)
    variants = []
    for spec in args.variant:
        name, sep, server_args = spec.partition("=")
        if not sep or not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
            parser.error(f"--variant needs NAME=ARGS with a plain name: {spec!r}")
        variants.append((name, shlex.split(server_args)))
    if not variants:
        variants = [("", [])]
    named = bool(args.variant)
    column = "| Variant " if named else ""
    rule = "| --- " if named else ""
    if args.first_write:
        print("| Storage | Runs | Mean ms | Median ms | Min ms | Max ms |")
        print("| --- | ---: | ---: | ---: | ---: | ---: |")
        for mode in args.modes.split(","):
            times = run_first_write(binary, args.workdir, mode, args.first_write)
            print(f"| {mode} | {len(times)} | {1000 * sum(times) / len(times):.0f} | "
                  f"{1000 * times[len(times) // 2]:.0f} | {1000 * times[0]:.0f} | {1000 * times[-1]:.0f} |",
                  flush=True)
        return 0
    if args.open_loop:
        print(f"{column}| Storage | Offered/s | Writes/s | p50 ms | p99 ms | Errors | Skipped or unanswered |")
        print(f"{rule}| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for rate in (float(part) for part in args.open_loop.split(",")):
            for repeat in range(args.repeats):
                for mode in args.modes.split(","):
                    for name, server_args in variants:
                        offered, done, p50, p99, errors, lost = run_open(
                            binary, args.workdir, mode, rate, args.connections, args.warmup, args.seconds,
                            args.max_outstanding, args.seed + repeat, server_args, name)
                        label = f"| {name} " if named else ""
                        print(f"{label}| {mode} | {offered:,.0f} | {done:,.0f} | {p50 * 1000:.1f} | "
                              f"{p99 * 1000:.1f} | {errors} | {lost} |", flush=True)
        return 0
    print(f"{column}| Storage | Clients x in flight | Writes/s | p50 ms | p99 ms | Errors |")
    print(f"{rule}| --- | --- | ---: | ---: | ---: | ---: |")
    for shape in args.shapes.split(","):
        clients, in_flight = (int(part) for part in shape.split("x"))
        for repeat in range(args.repeats):
            for mode in args.modes.split(","):
                for name, server_args in variants:
                    rate, p50, p99, errors = run(binary, args.workdir, mode, clients, in_flight,
                                                 args.warmup, args.seconds, server_args, name)
                    label = f"| {name} " if named else ""
                    print(f"{label}| {mode} | {clients}x{in_flight} | {rate:,.0f} | {p50 * 1000:.1f} | "
                          f"{p99 * 1000:.1f} | {errors} |", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
