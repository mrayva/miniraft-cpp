"""Moving a voter to a new address with kv --admin move.

Node 3 is restarted on another port (its own configuration lists the new one).
Nodes 1 and 2 still dial the old address until the committed membership target
carries the new one; then they reach node 3 and it catches up. With a second
argument "tls" the cluster runs over mutual TLS (needs openssl). With "leader" the
node that moves is the current leader, found from its log."""
from smoke_storage import initialize_if_new
import os
import pathlib
import re
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import signal

from smoke_kv_tls import Authority, CLUSTER, call, free_port, no_core, tls_client, wait_for


# stdbuf preloads a library, which an AddressSanitizer build must be told to allow.
NODE_ENV = dict(os.environ, ASAN_OPTIONS=":".join(filter(None, [os.environ.get("ASAN_OPTIONS"), "verify_asan_link_order=0"])))


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    use_tls = "tls" in sys.argv[2:]
    # "immediate" moves the leader at once, with no write in between: the move is asked for
    # while the others have no leader, or a new one that has not committed in its own term.
    immediate = "immediate" in sys.argv[2:]
    move_leader = "leader" in sys.argv[2:] or immediate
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

        moved = 3

        def start(n, moved_port):
            node_ports = {**ports, moved: moved_port}
            directory = root / f"node{n}"
            directory.mkdir(exist_ok=True)
            logs[n] = (directory / "output.log").open("a+")
            children[n] = subprocess.Popen(
                ["stdbuf", "-oL", binary, "--server", "--id", str(n), "--durable", *initialize_if_new(directory, n), "--membership-admin", *tls_flags(n),
                 # The immediate move counts on there being no leader yet
                 # for its 1 s budget: the library's 5 s election timeout,
                 # not kv's 1 s default.
                 *(["--election-timeout-ms", "5000"] if immediate else []),
                 *[a for m in (1, 2, 3) for a in ("--node", f"127.0.0.1:{node_ports[m]}:{m}")]],
                cwd=directory, stdout=logs[n], stderr=logs[n], env=NODE_ENV, preexec_fn=no_core)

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
            wait_for(lambda: get(ports[moved], b"before") == b"one", 30, "node 3 to replicate")
            if move_leader:
                def leader():
                    best = (0, 0)
                    for n in (1, 2, 3):
                        for line in (root / f"node{n}" / "output.log").read_text().splitlines():
                            if line.startswith("Leader, Term: "):
                                best = max(best, (int(line.split("Term: ")[1].split(",")[0]), n))
                    return best if best[1] else None
                old_term, moved = wait_for(leader, 30, "a leader in the logs")
            survivors = [n for n in (1, 2, 3) if n != moved]
            via, restarted = survivors

            # The moved node restarts on a new port. The others know only the old one.
            children[moved].send_signal(signal.SIGTERM)
            children[moved].wait(timeout=10)
            start(moved, new_port)
            if not immediate:
                wait_for(lambda: put(via, b"after", b"two", 2), 40, "a write while the moved node is unreachable")
                assert refuses(lambda: get(new_port, b"after") == b"two"), "node 3 got the write without being moved"

            tls_args = ["--tls-ca", str(ca.cert), "--tls-cert", str(admin_identity[0]),
                        "--tls-key", str(admin_identity[1])] if use_tls else []
            # An address no replica could parse is refused by the client before anything is proposed.
            for bad in ("127.0.0.1:99999", "127.0.0.1", "nonsense:"):
                refused_move = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[via]}", "move", str(moved),
                                               bad, *tls_args],
                                              capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                assert refused_move.returncode == 2 and "invalid address" in refused_move.stderr, (bad, refused_move)
            if immediate:
                # With no leader yet, a short budget runs out and the client says why; nothing is proposed.
                short = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[via]}", "move", str(moved),
                                        f"127.0.0.1:{new_port}", "--admin-timeout", "1", *tls_args],
                                       capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)
                assert short.returncode == 1 and re.search(r"gave up after 1 s \(\d+ attempts\): \S", short.stderr), short
            move_result = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[via]}", "move", str(moved),
                                    f"127.0.0.1:{new_port}", *tls_args],
                                   capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)
            assert move_result.returncode == 0 and "accepted target 1 2 3" in move_result.stdout, move_result
            if immediate:
                wait_for(lambda: put(via, b"after", b"two", 2), 40, "a write after the move")
            wait_for(lambda: get(new_port, b"after") == b"two", 60, "node 3 to catch up at its new address")
            if move_leader:
                # The old leader went down, so another node leads in a later term.
                def new_leader():
                    terms = [int(line.split("Term: ")[1].split(",")[0])
                             for n in survivors
                             for line in (root / f"node{n}" / "output.log").read_text().splitlines()
                             if line.startswith("Leader, Term: ")]
                    return bool(terms) and max(terms) > old_term
                wait_for(new_leader, 30, "a new leader after the old one moved")
            # And it keeps following: a write after the move reaches it.
            wait_for(lambda: put(via, b"later", b"three", 3), 30, "a write after the move")
            wait_for(lambda: get(new_port, b"later") == b"three", 30, "node 3 to get the later write")
            # Node {via} logs the move when its own reconciliation pass applies the
            # committed address, which can come after the leader has already
            # replicated to the moved node (CI sanitizers job, run 52008800741).
            wait_for(lambda: f"peer {moved} moved to" in (root / f"node{via}" / "output.log").read_text(),
                     30, f"node {via} to log the move")
            # A second target, about another node, replaces the first as the newest. It must
            # still carry the moved node's address, which a restarted node learns from it.
            saved = root / f"node{restarted}" / f"state.membership-target.{restarted}"
            saved_before = saved.read_bytes()
            same = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[via]}", "move", str(restarted),
                                   f"127.0.0.1:{ports[restarted]}", *tls_args],
                                  capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)
            assert same.returncode == 0 and "accepted target 1 2 3" in same.stdout, same
            # The node keeps the newest committed target on disk and reads it first when it restarts.
            wait_for(lambda: saved.read_bytes() != saved_before, 30, "the restarted node to save the newest target")
            restarted_log = root / f"node{restarted}" / "output.log"
            moves_seen = restarted_log.read_text().count(f"peer {moved} moved to")
            # A restarted node applies the saved target to its own configuration.
            children[restarted].send_signal(signal.SIGTERM)
            children[restarted].wait(timeout=10)
            start(restarted, ports[moved])  # Its configuration still names the old port.
            wait_for(lambda: put(via, b"final", b"four", 4), 40, "a write after a node restarted")
            wait_for(lambda: get(new_port, b"final") == b"four", 60, "the moved node to follow through the restart")
            wait_for(lambda: restarted_log.read_text().count(f"peer {moved} moved to") > moves_seen, 30,
                     "the restarted node to learn the moved address from the newest target")
            # An id that is not a node number is refused by the client, not read as another node.
            for bad_id in ("0", "abc", "4294967297"):
                refused_id = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[via]}", "move", bad_id,
                                             "127.0.0.1:1", *tls_args],
                                            capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                assert refused_id.returncode == 2 and "invalid node id" in refused_id.stderr, (bad_id, refused_id)
            # Moving a node that is not a voter is refused.
            refused = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[via]}", "move", "9",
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
    print("kv move" + (" of the leader at once" if immediate else " of the leader" if move_leader else "") + (" over mutual TLS" if use_tls else "") + ": ok")


def refuses(action):
    try:
        return not action()
    except (OSError, ConnectionError, ssl.SSLError, AssertionError):
        return True


if __name__ == "__main__":
    main()
