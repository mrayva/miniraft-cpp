"""Moving a voter to a new address with kv --admin move.

Node 3 is restarted on another port (its own configuration lists the new one).
Nodes 1 and 2 still dial the old address until the committed membership target
carries the new one; then they reach node 3 and it catches up. With a second
argument "tls" the cluster runs over mutual TLS (needs openssl)."""
import pathlib
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import signal

from smoke_kv_tls import Authority, CLUSTER, call, free_port, no_core, tls_client, wait_for


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    use_tls = len(sys.argv) > 2 and sys.argv[2] == "tls"
    if use_tls and not shutil.which("openssl"):
        print("skipped: no openssl command")
        return
    with tempfile.TemporaryDirectory(prefix="miniraft-kv-move-") as directory:
        root = pathlib.Path(directory)
        ca = Authority(root, "ca")
        certs = {n: ca.issue(f"node{n}", f"URI:miniraft://{CLUSTER}/node/{n}") for n in (1, 2, 3)}
        client_identity = ca.issue("client", "DNS:client.example.com")
        admin_identity = ca.issue("ops", f"URI:miniraft://{CLUSTER}/admin/ops")
        ports = {n: free_port() for n in (1, 2, 3)}
        new_port = free_port()
        children, logs = {}, {}

        def tls_flags(n):
            return ["--tls-cert", str(certs[n][0]), "--tls-key", str(certs[n][1]), "--tls-ca", str(ca.cert),
                    "--tls-cluster-id", CLUSTER, "--membership-admin-cert-name", "ops"] if use_tls else \
                ["--membership-admin-from", "127.0.0.1"]

        def start(n, third_port):
            node_ports = {**ports, 3: third_port}
            directory = root / f"node{n}"
            directory.mkdir(exist_ok=True)
            logs[n] = (directory / "output.log").open("a+")
            children[n] = subprocess.Popen(
                [binary, "--server", "--id", str(n), "--durable", "--membership-admin", *tls_flags(n),
                 *[a for m in (1, 2, 3) for a in ("--node", f"127.0.0.1:{node_ports[m]}:{m}")]],
                cwd=directory, stdout=logs[n], stderr=logs[n], preexec_fn=no_core)

        client = tls_client(ca.cert, client_identity) if use_tls else None

        def exchange(port, action):
            with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                raw.settimeout(5)
                if client:
                    with client.wrap_socket(raw) as sock:
                        return action(sock)
                return action(raw)

        def put(n, key, value, cookie):
            return exchange(ports[n], lambda sock: call(sock, key, value, cookie=cookie))[0] == 0

        def get(port, key):
            return exchange(port, lambda sock: call(sock, key, cookie=900))[1]

        try:
            for n in (1, 2, 3):
                start(n, ports[3])
            wait_for(lambda: put(1, b"before", b"one", 1), 40, "a committed write")
            wait_for(lambda: get(ports[3], b"before") == b"one", 30, "node 3 to replicate")

            # Node 3 restarts on a new port. Nodes 1 and 2 know only the old one.
            children[3].send_signal(signal.SIGTERM)
            children[3].wait(timeout=10)
            start(3, new_port)
            wait_for(lambda: put(1, b"after", b"two", 2), 40, "a write while node 3 is unreachable")
            assert refuses(lambda: get(new_port, b"after") == b"two"), "node 3 got the write without being moved"

            tls_args = ["--tls-ca", str(ca.cert), "--tls-cert", str(admin_identity[0]),
                        "--tls-key", str(admin_identity[1])] if use_tls else []
            moved = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "move", "3",
                                    f"127.0.0.1:{new_port}", *tls_args],
                                   capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)
            assert moved.returncode == 0 and "accepted target 1 2 3" in moved.stdout, moved
            wait_for(lambda: get(new_port, b"after") == b"two", 60, "node 3 to catch up at its new address")
            # And it keeps following: a write after the move reaches it.
            wait_for(lambda: put(2, b"later", b"three", 3), 30, "a write after the move")
            wait_for(lambda: get(new_port, b"later") == b"three", 30, "node 3 to get the later write")
            assert "peer 3 moved to" in (root / "node1" / "output.log").read_text()
            # A restarted node applies the saved target to its own configuration.
            children[2].send_signal(signal.SIGTERM)
            children[2].wait(timeout=10)
            start(2, ports[3])  # Its configuration still names node 3's old port.
            wait_for(lambda: put(1, b"final", b"four", 4), 40, "a write after node 2 restarted")
            wait_for(lambda: get(new_port, b"final") == b"four", 60, "node 3 to follow through the restarted node")
            assert "peer 3 moved to" in (root / "node2" / "output.log").read_text()
            # Moving a node that is not a voter is refused.
            refused = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "move", "9",
                                      "127.0.0.1:1", *tls_args],
                                     capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)
            assert refused.returncode == 1 and "current voter" in refused.stderr, refused
        finally:
            for child in children.values():
                child.send_signal(signal.SIGTERM)
            for child in children.values():
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
    print("kv move" + (" over mutual TLS" if use_tls else "") + ": ok")


def refuses(action):
    try:
        return not action()
    except (OSError, ConnectionError, ssl.SSLError, AssertionError):
        return True


if __name__ == "__main__":
    main()
