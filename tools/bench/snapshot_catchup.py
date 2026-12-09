#!/usr/bin/env python3
"""Time a follower's snapshot catch-up over loopback with netem delay.

Run it in a private network namespace, where unprivileged users may shape the
loopback:

    unshare -rn tools/bench/snapshot_catchup.py build/examples/kv WORKDIR DELAY_MS WINDOW [VALUES]

Three durable kv servers start on ports 21001-21003, and node 3 is stopped once
it has acknowledged the configuration. VALUES (default 1000) writes of 60 KB
follow; the leader compacts every 50 entries. Then netem delays every loopback
packet by DELAY_MS (the RTT is twice that), node 3 restarts with
--snapshot-transfer-window WINDOW, and the script prints the time until node 3
serves the last value (a stale read). The time includes server startup and
leader contact: subtract a DELAY_MS 0 run.

LO_MTU=1500 sets the loopback MTU. Use it: at loopback's default 64 KiB MTU, a
receive buffer of the default 128 KiB holds about one segment, so TCP receive
autotuning stays near one segment per round trip and a 50 ms link runs at about
2 MB/s whatever the window. SS_AFTER=S prints `ss -tinm` S seconds after node 3
restarts.
"""
import asyncio, os, struct, subprocess, sys, time

binary, workdir = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
delay, window = int(sys.argv[3]), int(sys.argv[4])
values = int(sys.argv[5]) if len(sys.argv) > 5 else 1000
ports = {1: 21001, 2: 21002, 3: 21003}
procs = {}


def start(i):
    d = os.path.join(workdir, f"n{i}")
    # The first start creates the node's storage; a restart must find it.
    first = not os.path.isdir(d)
    os.makedirs(d, exist_ok=True)
    nodes = []
    for j, p in ports.items():
        nodes += ["--node", f"127.0.0.1:{p}:{j}"]
    procs[i] = subprocess.Popen(
        [binary, "--server", "--id", str(i), *nodes, "--durable", *(["--initialize"] if first else []), "--snapshots", "50",
         "--election-timeout-ms", "1000", "--snapshot-transfer-window", str(window)],
        cwd=d, stdout=open(os.path.join(d, "server.log"), "ab"), stderr=subprocess.STDOUT)


async def request(port, frame):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(frame)
        await writer.drain()
        kind, length = struct.unpack("<II", await reader.readexactly(8))
        body = await reader.readexactly(length - 8)
        _, _, error = struct.unpack("<QII", body[:16])
        return error, body[16:]
    finally:
        writer.close()


def write_frame(key, value):
    kb, vb = key.encode(), value.encode()
    return struct.pack("<IIIIH", 8, 24 + len(kb) + len(vb), 1, 1, len(kb)) + struct.pack("<H", len(vb)) + kb + vb + bytes(4)


def read_frame(key, flags):
    kb = key.encode()
    return struct.pack("<IIIIH", 8, 24 + len(kb), flags, 1, len(kb)) + kb + bytes(6)


async def write(key, value):
    while True:
        for port in (ports[1], ports[2]):
            try:
                error, _ = await asyncio.wait_for(request(port, write_frame(key, value)), 5)
                if not error:
                    return
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
                pass
        await asyncio.sleep(0.05)


async def main():
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
    if os.environ.get("LO_MTU"):
        subprocess.run(["ip", "link", "set", "lo", "mtu", os.environ["LO_MTU"]], check=True)
    # Node 3 must acknowledge the configuration, or the leader defers
    # compaction and node 3 catches up from the log instead.
    for i in (1, 2, 3):
        start(i)
    await asyncio.sleep(4)
    procs[3].kill()
    procs[3].wait()
    padding = "x" * 59990
    for n in range(values):
        await write(f"k{n}", f"{n}:{padding}")
    last = f"{values - 1}:{padding}"
    if delay:
        subprocess.run(["tc", "qdisc", "add", "dev", "lo", "root", "netem", "delay", f"{delay}ms",
                        "limit", "100000"], check=True)
    began = time.monotonic()
    start(3)
    async def show_tcp():
        await asyncio.sleep(float(os.environ.get("SS_AFTER", "0")) or 1e9)
        print(subprocess.run(["ss", "-tinm"], capture_output=True, text=True).stdout)
    asyncio.get_running_loop().create_task(show_tcp())
    while True:
        try:
            error, data = await asyncio.wait_for(request(ports[3], read_frame(f"k{values - 1}", 2)), 5)
            if not error and data.decode() == last:
                break
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
            pass
        if time.monotonic() - began > 600:
            print("timeout")
            break
        await asyncio.sleep(0.1)
    took = time.monotonic() - began
    print(f"delay {delay} ms each way (RTT {2 * delay} ms), window {window}: "
          f"{values} x 60 KB caught up in {took:.1f} s, {values * 60000 / 1e6 / took:.1f} MB/s")
    snapshots = [f for f in os.listdir(os.path.join(workdir, "n3")) if ".snapshot." in f and not f.endswith(".lock")]
    print(f"  node 3 snapshot files: {snapshots}")
    for p in procs.values():
        p.terminate()
    for p in procs.values():
        p.wait()


asyncio.run(main())
