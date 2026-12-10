"""Listening ports for smoke-test servers.

Binding port 0 and closing the socket returned a port from the kernel's
ephemeral range, which any outgoing connection may take as its source port
before the server binds it; under a parallel ctest the server then exited
with "Address already in use" (test_membership_admin_cli in CI). Ports here
come from below the ephemeral range, which outgoing connections never use,
and above the kv fault harness's ports (10000-29999). A lock file held for
the life of the test process keeps concurrent tests from choosing the same
port; the kernel releases it when the process exits, however it exits. The
empty lock files stay behind, at most one per port in the range.
"""

import fcntl
import os
import random
import socket
import tempfile

LOCK_DIRECTORY = os.path.join(tempfile.gettempdir(), "miniraft-smoke-ports")
HARNESS_PORTS_END = 30000
_held = []
_random = random.SystemRandom()


def port_range():
    try:
        with open("/proc/sys/net/ipv4/ip_local_port_range") as ranges:
            ephemeral_low, ephemeral_high = map(int, ranges.read().split())
    except (OSError, ValueError):
        ephemeral_low, ephemeral_high = 32768, 60999
    if ephemeral_low - HARNESS_PORTS_END >= 1000:
        return HARNESS_PORTS_END, ephemeral_low - 1
    if 65535 - ephemeral_high >= 1000:
        return ephemeral_high + 1, 65535
    raise RuntimeError(f"no port range outside the ephemeral ports {ephemeral_low}-{ephemeral_high}")


def free_port():
    os.makedirs(LOCK_DIRECTORY, exist_ok=True)
    first, last = port_range()
    for _ in range(1000):
        port = _random.randint(first, last)
        lock = os.open(os.path.join(LOCK_DIRECTORY, f"{port}.lock"), os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o666)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", port))
        except OSError:
            os.close(lock)
            continue
        _held.append(lock)
        return port
    raise RuntimeError(f"no free port in {first}-{last}")


def log_tail(log, limit=4000):
    """The end of a server's output file, for an assertion message."""
    log.flush()
    position = log.tell()
    log.seek(0)
    text = log.read()
    log.seek(position)
    return text[-limit:]
