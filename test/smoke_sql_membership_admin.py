"""sql --membership-admin: kv --admin moves and removes a voter of a SQL cluster.

The admin client speaks the generic membership protocol, so kv --admin works
against sql servers. Usage: smoke_sql_membership_admin.py <sql> <kv> [tls]; with "tls"
the cluster runs over mutual TLS and the administrator is named by certificate."""
import shutil
import pathlib
import re
import signal
import subprocess
import sys
import tempfile
import time

from smoke_kv_checkpoints import snapshot_boundary
from smoke_kv_tls import Authority, CLUSTER, free_port, no_core, wait_for


def main():
    sql = str(pathlib.Path(sys.argv[1]).resolve())
    kv = str(pathlib.Path(sys.argv[2]).resolve())
    use_tls = "tls" in sys.argv[3:]
    if use_tls and not shutil.which("openssl"):
        print("skipped: no openssl command")
        return
    with tempfile.TemporaryDirectory(prefix="miniraft-sql-admin-") as directory:
        root = pathlib.Path(directory)
        ports = {n: free_port() for n in (1, 2, 3, 4)}
        new_port = free_port()
        children = {}
        if use_tls:
            ca = Authority(root, "ca")
            certs = {n: ca.issue(f"node{n}", f"URI:miniraft://{CLUSTER}/node/{n}") for n in (1, 2, 3, 4)}
            client_identity = ca.issue("client", "DNS:client.example.com")
            admin_identity = ca.issue("ops", f"URI:miniraft://{CLUSTER}/admin/ops")

        def identity_flags(identity):
            return ["--tls-ca", str(ca.cert), "--tls-cert", str(identity[0]), "--tls-key", str(identity[1])] \
                if use_tls else []

        def node_tls(n):
            return [*identity_flags(certs[n]), "--tls-cluster-id", CLUSTER] if use_tls else []

        def start(n, third_port, *extra):
            node_ports = {**ports, 3: third_port}
            directory = root / f"node{n}"
            directory.mkdir(exist_ok=True)
            log = (directory / "output.log").open("a+")
            children[n] = subprocess.Popen(
                [sql, "--server", "--id", str(n), "--durable", *node_tls(n), *extra,
                 *[a for m in (1, 2, 3) for a in ("--node", f"127.0.0.1:{node_ports[m]}:{m}")]],
                cwd=directory, stdout=log, stderr=log, preexec_fn=no_core)

        def client(port, script):
            return subprocess.run([sql, "--client", "--node", f"127.0.0.1:{port}:1",
                                   *identity_flags(client_identity if use_tls else None)], input=script,
                                  capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)

        def admin(*args, via=1):
            return subprocess.run([kv, "--admin", f"127.0.0.1:{ports[via]}", *args,
                                   *identity_flags(admin_identity if use_tls else None)],
                                  capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)

        def rows(port):
            return client(port, "select * from t\n").stdout

        extra = ["--membership-admin", "--snapshots", "1",
                 *(["--membership-admin-cert-name", "ops"] if use_tls else ["--membership-admin-from", "127.0.0.1"])]
        try:
            for n in (1, 2, 3):
                start(n, ports[3], *extra)
            wait_for(lambda: "commitIndex" in client(ports[1], "create table t (a integer)\n").stdout, 40,
                     "a committed write")
            wait_for(lambda: "commitIndex" in client(ports[1], "insert into t values (1)\n").stdout, 30, "an insert")
            status = admin("status")
            assert status.returncode == 0 and "configuration" in status.stdout, status
            wait_for(lambda: re.search(r"(?m)^1$", rows(ports[3])), 30, "node 3 to replicate")
            if use_tls:
                # Only the administrator's certificate may change membership.
                other = subprocess.run([kv, "--admin", f"127.0.0.1:{ports[1]}", "move", "3",
                                        f"127.0.0.1:{ports[3]}", *identity_flags(client_identity)],
                                       capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)
                assert other.returncode == 1 and "not authorized" in other.stderr, other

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

            # Add a real fourth node. The voters first compact their logs, so it can only
            # get the old prefix by installing a snapshot.
            for i in range(4, 40):
                wait_for(lambda i=i: "commitIndex" in client(ports[1], f"insert into t values ({i})\n").stdout, 30,
                         "an insert")
            third = {1: ports[1], 2: ports[2], 3: new_port}

            def compacted():
                return all(snapshot_boundary(root / f"node{n}" / f"sql_state.durable.{n}") >= 30 for n in (1, 2, 3))
            wait_for(compacted, 60, "the voters to compact their logs")
            config = root / "node4.conf"
            config.write_text("".join(f"voter 127.0.0.1:{third[n]}:{n}\n" for n in (1, 2, 3)) +
                              f"learner 127.0.0.1:{ports[4]}:4\n")
            directory4 = root / "node4"
            directory4.mkdir()
            log4 = (directory4 / "output.log").open("a+")
            children[4] = subprocess.Popen([sql, "--server", "--id", "4", "--durable", *node_tls(4), "--peer-config", str(config)],
                                           cwd=directory4, stdout=log4, stderr=log4, preexec_fn=no_core)
            added = admin("add", "4", f"127.0.0.1:{ports[4]}")
            assert added.returncode == 0 and "accepted target 1 2 3 4" in added.stdout, added
            wait_for(lambda: re.search(r"(?m)^39$", rows(ports[4])), 90, "node 4 to hold every row")
            # Node 4 takes no snapshots itself, so a boundary in its durable state means an
            # install (published a moment after the rows arrive).
            wait_for(lambda: snapshot_boundary(directory4 / "sql_state.durable.4") > 0, 30,
                     "node 4 to record the snapshot it installed")

            def settled(voters):
                text = admin("status").stdout
                return "->" not in text and text.rstrip().endswith(voters)
            wait_for(lambda: settled("1,2,3,4"), 60, "the four-voter configuration to settle")

            # SIGHUP rereads node 4's catalog: a new learner is registered, and a change
            # that is not allowed (here, a new voter) is refused and changes nothing.
            def log4_count(text):
                return log4_path.read_text().count(text)
            log4_path = directory4 / "output.log"
            before = log4_count("Reloaded peer config")
            config.write_text(config.read_text() + f"learner 127.0.0.1:{free_port()}:5\n")
            children[4].send_signal(signal.SIGHUP)
            wait_for(lambda: log4_count("Reloaded peer config") > before, 15, "node 4 to reload its catalog")
            failed_before = log4_count("Peer config reload failed")
            config.write_text(config.read_text() + f"voter 127.0.0.1:{free_port()}:6\n")
            children[4].send_signal(signal.SIGHUP)
            wait_for(lambda: log4_count("Peer config reload failed") > failed_before, 15, "a refused reload")
            assert children[4].poll() is None

            # Remove node 3: a configuration of the others that keeps serving.
            removed = admin("remove", "3")
            assert removed.returncode == 0 and "accepted target 1 2 4" in removed.stdout, removed
            wait_for(lambda: settled("1,2,4"), 60, "the configuration without node 3 to settle")
            wait_for(lambda: "commitIndex" in client(ports[1], "insert into t values (100)\n").stdout, 30,
                     "a write after the removal")
            wait_for(lambda: re.search(r"(?m)^100$", rows(ports[4])), 30, "node 4 to follow after the removal")

            # The options are checked at startup.
            for bad in (["--membership-admin-from", "127.0.0.1"], ["--membership-admin-cert-name", "ops"],
                        ["--membership-admin", "--membership-admin-cert-name", "ops"]):
                result = subprocess.run([sql, "--server", "--id", "1", "--node", "127.0.0.1:1:1", "--durable", *bad],
                                        capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                assert result.returncode == 1 and "membership-admin" in result.stderr, (bad, result)
            for bad in (["--peer-config", str(config), "--node", "127.0.0.1:1:1"], ["--peer-config", str(config)],
                        ["--peer-config", str(root / "missing.conf"), "--durable"]):
                result = subprocess.run([sql, "--server", "--id", "4", *bad],
                                        capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                assert result.returncode == 1 and "peer" in result.stderr.lower(), (bad, result)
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
    print("sql membership admin" + (" over mutual TLS" if use_tls else "") + ": ok")


if __name__ == "__main__":
    main()
