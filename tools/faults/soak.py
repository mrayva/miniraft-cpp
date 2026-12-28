#!/usr/bin/env python3
"""Soak the kv fault harness: run tools/faults/kv_linearizability.py in a loop,
several runs at a time, rotating through harness modes with consecutive
seeds, for a fixed number of hours.

    tools/faults/soak.py --hours 3                    # every local mode
    tools/faults/soak.py --hours 1 --modes storage    # a named group
    tools/faults/soak.py --hours 2 --modes membership,clock-skew --seed-base 7000000
    tools/faults/soak.py --hours 2 --modes netem

Each run's line (time, seed, mode, exit status, duration) is appended to
OUT/results.txt. A passing run's log and work directory are deleted; a failing
run keeps OUT/SEED-MODE.log and OUT/w/SEED for diagnosis, and its line shows how
to reproduce it. Runs use a private copy of the binary (OUT/kv), so rebuilding
the tree during a soak cannot change the binary under a running server. The
harness itself is read from this checkout: do not switch to a branch that
changes tools/faults while a soak runs.

Exits 1 if any run failed, 0 otherwise.
"""
import argparse
import itertools
import os
import shutil
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
HARNESS = os.path.join(ROOT, "tools", "faults", "kv_linearizability.py")

# Name, harness flags, run seconds. The modes that need nothing beyond the
# build, plus libfaketime for the clock modes and sch_netem with unprivileged
# user namespaces for the netem modes (the harness shapes the loopback of its
# own network namespace).
MODES = {
    "default": ([], 90),
    "idempotent": (["--idempotent"], 90),
    "membership": (["--membership"], 90),
    "membership-long": (["--membership-long"], 70),
    "sync-storage": (["--sync-storage", "--idempotent"], 90),
    "storage-faults": (["--storage-faults"], 90),
    "storage-faults-sync": (["--storage-faults", "--sync-storage"], 90),
    "slow-disk": (["--slow-disk"], 90),
    "slow-disk-sync": (["--slow-disk", "--sync-storage"], 90),
    # Leadership expiration at 1.2 election timeouts (360 ms) instead of 2.
    "slow-disk-tight-expiration": (["--slow-disk", "--leadership-expiration-ms", "360"], 90),
    "corruption": (["--corruption"], 90),
    "corruption-sync": (["--corruption", "--sync-storage"], 90),
    "large-values": (["--value-bytes", "60000"], 90),
    "clock-skew": (["--clock-skew"], 90),
    "clock-drift": (["--clock-drift"], 90),
    # The leader lease checked through the gateway, with transfers.
    "lease-check": (["--lease-check"], 90),
    "lease-check-clock-drift": (["--lease-check", "--clock-drift"], 90),
    "netem": (["--netem"], 90),
    "netem-pipeline": (["--netem", "--max-inflight-appends", "4", "--pipeline-hold-ms", "0"], 90),
    "netem-large-snapshot": (["--netem", "--value-bytes", "60000"], 90),
    # A 300 MiB snapshot install under netem: heavy, so in no group.
    "netem-large-image": (["--netem", "--large-image", "300"], 90),
}
GROUPS = {
    "all": ["default", "idempotent", "membership", "membership-long", "sync-storage",
            "storage-faults", "storage-faults-sync", "slow-disk", "slow-disk-sync",
            "corruption", "corruption-sync", "large-values"],
    "storage": ["storage-faults", "storage-faults-sync", "slow-disk", "slow-disk-sync",
                "slow-disk-tight-expiration", "corruption", "corruption-sync"],
    "clock": ["clock-skew", "clock-drift"],
    "lease": ["lease-check", "lease-check-clock-drift"],
    "netem": ["netem", "netem-pipeline", "netem-large-snapshot"],
}
FAKETIME = "/usr/lib/x86_64-linux-gnu/faketime/libfaketimeMT.so.1"


def parse_modes(text):
    modes = []
    for name in text.split(","):
        name = name.strip()
        for mode in GROUPS.get(name, [name]):
            if mode not in MODES:
                raise SystemExit(f"unknown mode {mode!r}; modes: {', '.join(MODES)}; "
                                 f"groups: {', '.join(GROUPS)}")
            if mode not in modes:
                modes.append(mode)
    return modes


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--hours", type=float, required=True)
    parser.add_argument("--modes", default="all",
                        help="comma-separated modes or groups (all, storage, clock, netem)")
    parser.add_argument("--seed-base", type=int, default=4_000_000,
                        help="the first run's seed; each run adds one")
    parser.add_argument("--jobs", type=int, default=5, help="runs at a time")
    parser.add_argument("--binary", default=os.path.join(ROOT, "build", "examples", "kv"))
    parser.add_argument("--out", default=os.path.join(ROOT, "build", "soak"),
                        help="results directory; must be empty or absent")
    args = parser.parse_args()
    if args.hours <= 0 or args.jobs < 1:
        raise SystemExit("--hours must be positive and --jobs at least 1")
    modes = parse_modes(args.modes)
    if any(mode.startswith("clock-") for mode in modes) and not os.path.exists(FAKETIME):
        raise SystemExit(f"the clock modes need libfaketime ({FAKETIME})")
    if any(mode.startswith("netem") for mode in modes) and subprocess.run(
            ["unshare", "-rn", "tc", "qdisc", "add", "dev", "lo", "root", "netem", "delay", "1ms"],
            capture_output=True).returncode != 0:
        raise SystemExit("the netem modes need sch_netem (sudo modprobe sch_netem) and "
                         "unprivileged user namespaces")
    out = os.path.abspath(args.out)
    if os.path.isdir(out) and os.listdir(out):
        raise SystemExit(f"{out} is not empty: move or delete the previous soak first")
    os.makedirs(os.path.join(out, "w"), exist_ok=True)
    binary = os.path.join(out, "kv")
    shutil.copy2(args.binary, binary)
    results = os.path.join(out, "results.txt")

    deadline = time.monotonic() + args.hours * 3600
    counter = itertools.count()
    lock = threading.Lock()
    tally = {mode: [0, 0] for mode in modes}

    def worker():
        while time.monotonic() < deadline:
            with lock:
                i = next(counter)
            mode = modes[i % len(modes)]
            flags, seconds = MODES[mode]
            seed = args.seed_base + i
            log = os.path.join(out, f"{seed}-{mode}.log")
            workdir = os.path.join(out, "w", str(seed))
            started = time.monotonic()
            command = [sys.executable, HARNESS, "--binary", binary, "--seed", str(seed),
                       "--seconds", str(seconds), "--workdir", workdir, *flags]
            with open(log, "w") as handle:
                try:
                    status = subprocess.run(command, cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT,
                                            timeout=seconds * 10).returncode
                except subprocess.TimeoutExpired:
                    status = "TIMEOUT"
            line = (f"{time.strftime('%H:%M:%S')} seed={seed} mode={mode} rc={status} "
                    f"{time.monotonic() - started:.0f}s")
            if status != 0:
                line += " reproduce: tools/faults/kv_linearizability.py --binary build/examples/kv " + \
                        " ".join([f"--seed {seed}", f"--seconds {seconds}", *flags])
            with lock:
                tally[mode][0] += 1
                tally[mode][1] += status != 0
                with open(results, "a") as handle:
                    handle.write(line + "\n")
            if status == 0:
                os.remove(log)
                shutil.rmtree(workdir, ignore_errors=True)
            else:
                print(line, flush=True)

    print(f"soaking {', '.join(modes)} for {args.hours:g} h, {args.jobs} at a time, "
          f"seeds from {args.seed_base}; results in {results}", flush=True)
    threads = [threading.Thread(target=worker) for _ in range(args.jobs)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    runs = sum(total for total, _ in tally.values())
    failed = sum(failures for _, failures in tally.values())
    for mode, (total, failures) in tally.items():
        print(f"  {mode}: {total} runs, {failures} failed")
    print(f"{runs} runs, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
