"""A fourth node joins a three-node KV cluster over mutual TLS.

The existing nodes compact their logs (--snapshots 1), so the new node can only
catch up by installing a snapshot over its TLS peer connection. The join is
requested with kv --admin and an administrator certificate. Needs openssl."""
from smoke_storage import initialize_if_new
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

from smoke_kv_checkpoints import snapshot_boundary
from smoke_kv_tls import Authority, CLUSTER, call, free_port, no_core, tls_client, wait_for


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    if not shutil.which("openssl"):
        print("skipped: no openssl command")
        return
    with tempfile.TemporaryDirectory(prefix="miniraft-kv-tls-join-") as directory:
        root = pathlib.Path(directory)
        ca = Authority(root, "ca")
        certs = {n: ca.issue(f"node{n}", f"URI:miniraft://{CLUSTER}/node/{n}") for n in (1, 2, 3, 4)}
        client_identity = ca.issue("client", "DNS:client.example.com")
        admin_identity = ca.issue("ops", f"URI:miniraft://{CLUSTER}/admin/ops")
        ports = {n: free_port() for n in (1, 2, 3, 4)}
        endpoint = {n: f"127.0.0.1:{ports[n]}:{n}" for n in ports}
        children, logs = {}, {}

        def tls(n):
            return ["--tls-cert", str(certs[n][0]), "--tls-key", str(certs[n][1]), "--tls-ca", str(ca.cert),
                    "--tls-cluster-id", CLUSTER]

        def start(n, *extra):
            directory = root / f"node{n}"
            directory.mkdir(exist_ok=True)
            logs[n] = (directory / "output.log").open("w+")
            children[n] = subprocess.Popen(
                [binary, "--server", "--id", str(n), "--durable", *initialize_if_new(directory, n), "--membership-admin",
                 "--membership-admin-cert-name", "ops", *tls(n), *extra],
                cwd=directory, stdout=logs[n], stderr=logs[n], preexec_fn=no_core)

        client = tls_client(ca.cert, client_identity)

        def exchange(n, action):
            with socket.create_connection(("127.0.0.1", ports[n]), timeout=3) as raw:
                raw.settimeout(5)
                with client.wrap_socket(raw) as sock:
                    return action(sock)

        try:
            for n in (1, 2, 3):
                start(n, "--snapshots", "1", *[a for m in (1, 2, 3) for a in ("--node", endpoint[m])])
            keys = {f"key{i}".encode(): f"value{i}".encode() for i in range(40)}
            for i, (key, value) in enumerate(keys.items()):
                wait_for(lambda: exchange(1 + i % 3, lambda sock: call(sock, key, value, cookie=100 + i))[0] == 0,
                         40, "a committed write")
            # Wait until every voter has compacted its log into a snapshot, so the
            # newcomer can only get the old prefix from an install.
            def compacted():
                return all(snapshot_boundary(root / f"node{n}" / f"state.durable.{n}") >= len(keys)
                           for n in (1, 2, 3))
            wait_for(compacted, 60, "the voters to compact their logs")
            # Node 4 knows the voters and itself as a learner.
            config = root / "node4.conf"
            config.write_text("".join(f"voter {endpoint[n]}\n" for n in (1, 2, 3)) +
                              f"learner {endpoint[4]}\n")
            start(4, "--peer-config", str(config))
            tls_flags = ["--tls-ca", str(ca.cert), "--tls-cert", str(admin_identity[0]),
                         "--tls-key", str(admin_identity[1])]
            joined = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "add", "4",
                                     f"127.0.0.1:{ports[4]}", *tls_flags],
                                    capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)
            assert joined.returncode == 0 and "accepted target" in joined.stdout, joined

            def caught_up():
                return all(exchange(4, lambda sock, k=key: call(sock, k, cookie=300))[1] == value
                           for key, value in keys.items())
            wait_for(caught_up, 90, "node 4 to hold every key")

            def settled():
                status = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "status", *tls_flags],
                                        capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                return status.returncode == 0 and "1,2,3,4" in status.stdout and "->" not in status.stdout
            wait_for(settled, 90, "the four-voter configuration to settle")
            # Node 4 takes no snapshots itself (no --snapshots), so a snapshot boundary in
            # its durable state means the leader installed one over the TLS connection.
            boundary = snapshot_boundary(root / "node4" / "state.durable.4")
            assert boundary > 0, "node 4 caught up without installing a snapshot"
        finally:
            for child in children.values():
                child.send_signal(signal.SIGTERM)
            for child in children.values():
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
    print("kv mutual TLS join: ok")


if __name__ == "__main__":
    main()
