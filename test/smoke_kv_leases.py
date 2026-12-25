"""kv leases on a live three-node cluster: expiry, keep-alive, and a leader failover.

The leader revokes a lease once its time to live passes without a keep-alive;
a new leader gives every lease its time to live plus the election timeout
from when it takes over (docs/kv-leases.md).
"""
from smoke_storage import initialize_if_new
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from smoke_ports import free_port as port

ELECTION_MS = 1000


class Server:
    def __init__(self, binary, root, node_id, nodes):
        cwd = root / f"node{node_id}"
        cwd.mkdir(exist_ok=True)
        args = [binary, "--server", "--id", str(node_id), *nodes, "--durable",
                "--election-timeout-ms", str(ELECTION_MS), *initialize_if_new(cwd, node_id)]
        self.process = subprocess.Popen(args, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.stdout, self.stderr = [], []
        for stream, lines in ((self.process.stdout, self.stdout), (self.process.stderr, self.stderr)):
            threading.Thread(target=self.collect, args=(stream, lines), daemon=True).start()

    @staticmethod
    def collect(stream, lines):
        for line in stream:
            lines.append(line)

    def leads(self):
        return self.process.poll() is None and any(line.startswith("Leader, Term") for line in self.stderr[-50:])

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


def client(binary, node, *commands):
    """Runs commands through kv --client; returns its output lines without prompts."""
    done = subprocess.run([binary, "--client", "--node", node], input="".join(c + "\n" for c in commands),
                          capture_output=True, text=True, timeout=20)
    lines = [line.removeprefix("> ").strip() for line in done.stdout.splitlines()]
    return [line for line in lines if line and line != "Connected"]


def eventually(check, seconds, what):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.2)
    raise AssertionError(f"{what} within {seconds} s")


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-leases-"))
    servers = []
    try:
        ports = [port() for _ in range(3)]
        nodes = [arg for i, p in enumerate(ports, 1) for arg in ("--node", f"127.0.0.1:{p}:{i}")]
        servers = [Server(binary, root, i, nodes) for i in (1, 2, 3)]
        eventually(lambda: all(s.stdout for s in servers), 20, "all nodes ready")
        eventually(lambda: any(s.leads() for s in servers), 20, "a leader")
        leader = next(i for i, s in enumerate(servers) if s.leads())
        follower = (leader + 1) % 3
        via = f"127.0.0.1:{ports[follower]}:{follower + 1}"  # Writes and lease reads are forwarded.

        # A lease nobody renews expires, and takes its key with it.
        out = client(binary, via, "grant 2 11", "lput a 11 x", "ttl 11")
        assert out[:2] == ["Granted lease 11, ttl 2", "Ok, revision " + out[1].split()[-1]], out
        assert out[2].startswith("Lease 11: ") and out[3] == "a", out
        eventually(lambda: client(binary, via, "rev a")[0].endswith(", 0 key(s)"), 10, "a revoked")
        assert client(binary, via, "ttl 11") == ["Lease 11 not found"]

        # Keep-alives hold a lease well past its time to live.
        client(binary, via, "grant 2 12", "lput b 12 y")
        for _ in range(8):
            assert client(binary, via, "keepalive 12") == ["Lease 12 renewed, ttl 2"]
            time.sleep(0.5)
        assert client(binary, via, "rev b")[0].endswith(", 1 key(s)")

        # The leader dies just after a grant: the new leader extends the lease
        # past its 4 s, then revokes it.
        assert client(binary, via, "grant 4 13", "lput c 13 z")[0] == "Granted lease 13, ttl 4"
        began = time.monotonic()
        servers[leader].process.kill()
        servers[leader].process.wait()
        survivors = [s for i, s in enumerate(servers) if i != leader]
        eventually(lambda: any(s.leads() for s in survivors), 15, "a new leader")
        time.sleep(max(0.0, 4.5 - (time.monotonic() - began)))
        out = client(binary, via, "ttl 13")
        assert re.fullmatch(r"Lease 13: [1-5] of 4 s left, 1 key\(s\)", out[0]), out
        eventually(lambda: client(binary, via, "ttl 13") == ["Lease 13 not found"], 15, "lease 13 revoked")
        assert client(binary, via, "rev c")[0].endswith(", 0 key(s)")
        print("kv leases: expiry, keep-alive and failover OK")
    finally:
        for server in servers:
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
