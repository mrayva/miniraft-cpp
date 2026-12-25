"""kv watches on a live three-node cluster.

A watch is served by the node it reaches from what that node applies
(docs/kv-watches.md): a watch on a follower keeps delivering through a leader
failover, sees a lease expiry as a delete, and a new watch catches up from a
past revision.
"""
from smoke_storage import initialize_if_new
import pathlib
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from smoke_ports import free_port as port

ELECTION_MS = 1000


class Process:
    """A process whose output lines are queued as they arrive."""

    def __init__(self, args, cwd=None, stdin=subprocess.DEVNULL):
        self.process = subprocess.Popen(args, cwd=cwd, stdin=stdin, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, text=True, bufsize=1)
        self.lines, self.stderr = queue.Queue(), []
        threading.Thread(target=self.collect, args=(self.process.stdout, self.lines.put), daemon=True).start()
        threading.Thread(target=self.collect, args=(self.process.stderr, self.stderr.append), daemon=True).start()

    @staticmethod
    def collect(stream, put):
        for line in stream:
            put(line.rstrip("\n"))

    def expect(self, predicate, seconds, what):
        deadline = time.monotonic() + seconds
        seen = []
        while time.monotonic() < deadline:
            try:
                line = self.lines.get(timeout=0.2).removeprefix("> ")
            except queue.Empty:
                continue
            seen.append(line)
            if predicate(line):
                return line
        raise AssertionError(f"no {what} within {seconds} s; saw {seen}")

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


def client(binary, node, *commands):
    done = subprocess.run([binary, "--client", "--node", node], input="".join(c + "\n" for c in commands),
                          capture_output=True, text=True, timeout=20)
    lines = [line.removeprefix("> ").strip() for line in done.stdout.splitlines()]
    return [line for line in lines if line and line != "Connected"]


def watch(binary, node, command):
    """A client left running with one watch command."""
    reader = Process([binary, "--client", "--node", node], stdin=subprocess.PIPE)
    reader.process.stdin.write(command + "\n")
    reader.process.stdin.flush()
    reader.expect(lambda line: line.startswith("Watching, revision "), 10, "watch created")
    return reader


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-watches-"))
    processes = []
    try:
        ports = [port() for _ in range(3)]
        nodes = [arg for i, p in enumerate(ports, 1) for arg in ("--node", f"127.0.0.1:{p}:{i}")]
        servers = []
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            servers.append(Process([binary, "--server", "--id", str(i), *nodes, "--durable",
                                    "--election-timeout-ms", str(ELECTION_MS), *initialize_if_new(cwd, i)], cwd=cwd))
        processes += servers
        for server in servers:
            server.expect(lambda line: line.startswith("ready node "), 20, "ready line")

        def leader():
            for i, server in enumerate(servers):
                if server.process.poll() is None and any(l.startswith("Leader, Term") for l in server.stderr[-50:]):
                    return i
            return None

        deadline = time.monotonic() + 20
        while leader() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        old = leader()
        assert old is not None, "no leader"
        follower = (old + 1) % 3
        via = f"127.0.0.1:{ports[follower]}:{follower + 1}"

        live = watch(binary, via, "watchprefix w/")
        processes.append(live)
        assert client(binary, via, "set w/1 a")[0].startswith("Ok")
        live.expect(lambda line: line.startswith("PUT w/1 = a "), 10, "w/1 event")

        # The leader dies; the follower's watch keeps going with the new leader's writes.
        servers[old].process.kill()
        servers[old].process.wait()
        deadline = time.monotonic() + 20
        while leader() in (None, old) and time.monotonic() < deadline:
            time.sleep(0.1)
        assert leader() not in (None, old), "no new leader"
        written = None
        deadline = time.monotonic() + 15
        while written is None and time.monotonic() < deadline:
            out = client(binary, via, "set w/2 b")
            written = out[0] if out and out[0].startswith("Ok") else None
            time.sleep(0.2)
        assert written, "no write after failover"
        live.expect(lambda line: line.startswith("PUT w/2 = b "), 10, "w/2 event after failover")

        # A lease nobody renews takes its key: the watch sees a delete.
        client(binary, via, "grant 1 77", "lput w/3 77 c")
        live.expect(lambda line: line.startswith("PUT w/3 = c "), 10, "w/3 event")
        live.expect(lambda line: line.startswith("DELETE w/3 at revision "), 15, "w/3 expiry")

        # A new watch from revision 1 catches up from history.
        resumed = watch(binary, via, "watchprefix w/ 1")
        processes.append(resumed)
        for expected in ("PUT w/1 = a ", "PUT w/2 = b ", "PUT w/3 = c ", "DELETE w/3 "):
            resumed.expect(lambda line, e=expected: line.startswith(e), 10, expected.strip())
        print("kv watches: live events, failover, lease expiry and catch-up OK")
    finally:
        for process in processes:
            process.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
