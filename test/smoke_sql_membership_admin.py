"""sql --membership-admin: kv --admin moves and removes a voter of a SQL cluster.

The admin client speaks the generic membership protocol, so kv --admin works
against sql servers. Usage: smoke_sql_membership_admin.py <sql> <kv>."""
import pathlib
import re
import signal
import subprocess
import sys
import tempfile
import time

from smoke_kv_tls import free_port, no_core, wait_for


def main():
    sql = str(pathlib.Path(sys.argv[1]).resolve())
    kv = str(pathlib.Path(sys.argv[2]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-sql-admin-") as directory:
        root = pathlib.Path(directory)
        ports = {n: free_port() for n in (1, 2, 3)}
        new_port = free_port()
        children = {}

        def start(n, third_port, *extra):
            node_ports = {**ports, 3: third_port}
            directory = root / f"node{n}"
            directory.mkdir(exist_ok=True)
            log = (directory / "output.log").open("a+")
            children[n] = subprocess.Popen(
                [sql, "--server", "--id", str(n), "--durable", *extra,
                 *[a for m in (1, 2, 3) for a in ("--node", f"127.0.0.1:{node_ports[m]}:{m}")]],
                cwd=directory, stdout=log, stderr=log, preexec_fn=no_core)

        def client(port, script):
            return subprocess.run([sql, "--client", "--node", f"127.0.0.1:{port}:1"], input=script,
                                  capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)

        def admin(*args, via=1):
            return subprocess.run([kv, "--admin", f"127.0.0.1:{ports[via]}", *args],
                                  capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)

        def rows(port):
            return client(port, "select * from t\n").stdout

        extra = ["--membership-admin", "--membership-admin-from", "127.0.0.1"]
        try:
            for n in (1, 2, 3):
                start(n, ports[3], *extra)
            wait_for(lambda: "commitIndex" in client(ports[1], "create table t (a integer)\n").stdout, 40,
                     "a committed write")
            wait_for(lambda: "commitIndex" in client(ports[1], "insert into t values (1)\n").stdout, 30, "an insert")
            status = admin("status")
            assert status.returncode == 0 and "configuration" in status.stdout, status
            wait_for(lambda: re.search(r"(?m)^1$", rows(ports[3])), 30, "node 3 to replicate")

            # Node 3 restarts on a new port; move tells the others.
            children[3].send_signal(signal.SIGTERM)
            children[3].wait(timeout=10)
            start(3, new_port, *extra)
            wait_for(lambda: "commitIndex" in client(ports[1], "insert into t values (2)\n").stdout, 40,
                     "a write while node 3 is unreachable")
            moved = admin("move", "3", f"127.0.0.1:{new_port}")
            assert moved.returncode == 0 and "accepted target 1 2 3" in moved.stdout, moved
            wait_for(lambda: re.search(r"(?m)^2$", rows(new_port)), 60, "node 3 to catch up at its new address")
            wait_for(lambda: "commitIndex" in client(ports[1], "insert into t values (3)\n").stdout, 30,
                     "a write after the move")
            wait_for(lambda: re.search(r"(?m)^3$", rows(new_port)), 30, "node 3 to follow after the move")

            # Remove node 3: a two-voter configuration that keeps serving.
            removed = admin("remove", "3")
            assert removed.returncode == 0 and "accepted target 1 2" in removed.stdout, removed

            def settled():
                text = admin("status").stdout
                return "->" not in text and re.search(r"\b1,2\b", text) and "3" not in text.split("configuration")[1][:12]
            wait_for(settled, 60, "the two-voter configuration to settle")
            wait_for(lambda: "commitIndex" in client(ports[1], "insert into t values (4)\n").stdout, 30,
                     "a write in the two-voter cluster")

            # The options are checked at startup.
            for bad in (["--membership-admin-from", "127.0.0.1"], ["--membership-admin-cert-name", "ops"],
                        ["--membership-admin", "--membership-admin-cert-name", "ops"]):
                result = subprocess.run([sql, "--server", "--id", "1", "--node", "127.0.0.1:1:1", "--durable", *bad],
                                        capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                assert result.returncode == 1 and "membership-admin" in result.stderr, (bad, result)
            result = subprocess.run([sql, "--server", "--id", "1", "--node", "127.0.0.1:1:1", "--membership-admin"],
                                    capture_output=True, text=True, timeout=10, preexec_fn=no_core)
            assert result.returncode == 1 and "requires --durable" in result.stderr, result
        finally:
            for child in children.values():
                child.send_signal(signal.SIGTERM)
            for child in children.values():
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
    print("sql membership admin: ok")


if __name__ == "__main__":
    main()
