"""Connections that send only a frame header must not starve a cluster.

Each such connection used to reserve the full length its header claims (up to
16 MiB) from the node's 256 MiB inbound budget while it waited for a body that
never came, so 16 of them per node refused every other frame, peer traffic
included: the leader lost contact with its followers and the cluster had none
until the 60 s idle timeout closed the sockets. Usage: smoke_kv_inbound_budget.py <kv>."""
import pathlib
import socket
import struct
import subprocess
import sys
import tempfile
import time

from smoke_kv_tls import call, free_port, no_core, wait_for

COMMAND_REQUEST = 8
CLAIMED = 16 * 1024 * 1024
PER_NODE = 16


def main():
    kv = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-inbound-budget-") as directory:
        directory = pathlib.Path(directory)
        ports = {n: free_port() for n in (1, 2, 3)}
        logs = {n: open(directory / f"{n}.log", "w") for n in ports}
        children = {n: subprocess.Popen(
            [kv, "--server", "--id", str(n),
             *[a for m in ports for a in ("--node", f"127.0.0.1:{ports[m]}:{m}")]],
            cwd=directory, stdout=logs[n], stderr=logs[n], preexec_fn=no_core) for n in ports}
        stalled = []

        def exchange(port, *args, **kwargs):
            with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                sock.settimeout(5)
                return call(sock, *args, **kwargs)

        def put(n, key, value, cookie):
            return exchange(ports[n], key, value, cookie=cookie)[0] == 0

        try:
            wait_for(lambda: put(1, b"before", b"one", 1), 40, "a committed write")
            for n in ports:
                for _ in range(PER_NODE):
                    sock = socket.create_connection(("127.0.0.1", ports[n]), timeout=3)
                    sock.sendall(struct.pack("<II", COMMAND_REQUEST, CLAIMED))
                    stalled.append(sock)
            # A write through each node needs its client frame and the peers'
            # AppendEntries and replies, all through the same inbound budgets.
            cookie = 10
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                for n in ports:
                    cookie += 1
                    assert put(n, b"during", str(cookie).encode(), cookie), f"write through node {n} failed"
                time.sleep(1)
            # A follower's default read is local, so give it time to apply the last write.
            wait_for(lambda: exchange(ports[2], b"during", cookie=999)[1] == str(cookie).encode(), 10,
                     "node 2 to apply the last write")
            for n in ports:
                assert children[n].poll() is None, f"node {n} exited"
                text = (directory / f"{n}.log").read_text(errors="replace")
                assert "Aggregate inbound message byte limit exceeded" not in text, f"node {n} refused frames"
        finally:
            for sock in stalled:
                sock.close()
            for child in children.values():
                child.kill()
                child.wait()
            for log in logs.values():
                log.close()
    print("inbound budget: ok")


if __name__ == "__main__":
    main()
