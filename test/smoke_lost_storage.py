"""A KV node whose storage is lost cannot rejoin under its ID; it rejoins under a new one.

A voter that comes back with empty storage has forgotten its votes and the
entries it acknowledged, and can help elect a leader that lacks committed
entries (docs/durable-state.md, "Lost storage"). Three durable voters take
writes; node 3's directory is then wiped, and the server must refuse to start
without --initialize. --initialize is refused where storage exists. The
documented recovery follows: remove ID 3, start the replacement as node 4 with
--initialize, add it, and check that it holds every write."""
from smoke_storage import initialize_if_new
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import tempfile

from smoke_kv_tls import call, free_port, no_core, wait_for


def main():
    kv = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-lost-storage-") as directory:
        root = pathlib.Path(directory)
        ports = {n: free_port() for n in (1, 2, 3, 4)}
        endpoint = {n: f"127.0.0.1:{ports[n]}:{n}" for n in ports}
        children, logs = {}, {}

        def node_dir(n):
            path = root / f"node{n}"
            path.mkdir(exist_ok=True)
            return path

        def command(n, *extra):
            return [kv, "--server", "--id", str(n), "--durable", "--membership-admin",
                    "--membership-admin-from", "127.0.0.1", *extra]

        def start(n, *extra):
            logs[n] = (node_dir(n) / "output.log").open("a+")
            children[n] = subprocess.Popen(command(n, *extra), cwd=node_dir(n), stdout=logs[n], stderr=logs[n],
                                           preexec_fn=no_core)

        def stop(n):
            children[n].send_signal(signal.SIGTERM)
            children[n].wait(timeout=10)

        def refused(n, *extra):
            """Runs node n to completion and returns its output; it must exit with 1."""
            result = subprocess.run(command(n, *extra), cwd=node_dir(n), capture_output=True, text=True,
                                    timeout=30, preexec_fn=no_core)
            assert result.returncode == 1, result
            return result.stderr

        def admin(*args):
            return subprocess.run([kv, "--admin", f"127.0.0.1:{ports[1]}", *args, "--admin-timeout", "60"],
                                  capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)

        def status():
            result = admin("status")
            return result.stdout if result.returncode == 0 else ""

        def exchange(n, key, value=None, cookie=17):
            with socket.create_connection(("127.0.0.1", ports[n]), timeout=3) as sock:
                sock.settimeout(5)
                return call(sock, key, value, cookie=cookie)

        voters = [a for m in (1, 2, 3) for a in ("--node", endpoint[m])]
        try:
            # Without --initialize a node that never ran has nothing to open.
            stderr = refused(1, *voters)
            assert "No Raft storage for node 1" in stderr and "new ID" in stderr, stderr
            assert not any(node_dir(1).glob("state.*")), "a refused start must not create storage"

            for n in (1, 2, 3):
                start(n, *initialize_if_new(node_dir(n), n), *voters)
            wait_for(lambda: "configuration 0 1,2,3\n" in status() and "leader 0" not in status(), 60,
                     "a settled three-node cluster")
            keys = {f"key{i}".encode(): f"value{i}".encode() for i in range(20)}
            for i, (key, value) in enumerate(keys.items()):
                wait_for(lambda: exchange(1 + i % 3, key, value, cookie=100 + i)[0] == 0, 40, "a committed write")

            # --initialize where storage exists is refused, and changes nothing.
            stop(3)
            before = sorted(p.name for p in node_dir(3).iterdir())
            stderr = refused(3, "--initialize", *voters)
            assert "already exists" in stderr, stderr
            assert sorted(p.name for p in node_dir(3).iterdir()) == before

            # The disk is replaced: node 3 must not come back as node 3.
            shutil.rmtree(node_dir(3))
            stderr = refused(3, *voters)
            assert "No Raft storage for node 3" in stderr and "must not rejoin as node 3" in stderr, stderr

            # Recovery: retire ID 3, then add the replacement under a new ID.
            removed = admin("remove", "3")
            assert removed.returncode == 0 and "accepted target 1 2" in removed.stdout, removed
            wait_for(lambda: "configuration " in status() and " 1,2\n" in status() and "->" not in status(), 60,
                     "the two-voter configuration")
            config = root / "node4.conf"
            config.write_text(f"voter {endpoint[1]}\nvoter {endpoint[2]}\nlearner {endpoint[4]}\n")
            start(4, "--initialize", "--peer-config", str(config))
            added = admin("add", "4", f"127.0.0.1:{ports[4]}")
            assert added.returncode == 0 and "accepted target 1 2 4" in added.stdout, added
            wait_for(lambda: all(exchange(4, key, cookie=300)[1] == value for key, value in keys.items()), 90,
                     "node 4 to hold every write")
            wait_for(lambda: " 1,2,4\n" in status() and "->" not in status(), 90,
                     "the configuration 1,2,4 to settle")
        finally:
            for child in children.values():
                if child.poll() is None:
                    child.send_signal(signal.SIGTERM)
            for child in children.values():
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
            for log in logs.values():
                log.close()
    print("kv lost storage: ok")


if __name__ == "__main__":
    main()
