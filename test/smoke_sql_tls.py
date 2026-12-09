"""A three-node SQL cluster over mutual TLS (sql --tls-*).

A write replicates through certificate-authenticated peer connections, and a
client needs a certificate from the cluster CA. Needs the openssl command line
tool."""
from smoke_storage import initialize_if_new
import hashlib
import pathlib
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
sys.dont_write_bytecode = True
from smoke_kv_tls import Authority, CLUSTER, free_port, no_core, startup_output, tls_client, wait_for


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    if not shutil.which("openssl"):
        print("skipped: no openssl command")
        return
    with tempfile.TemporaryDirectory(prefix="miniraft-sql-tls-") as directory:
        root = pathlib.Path(directory)
        ca, other_ca = Authority(root, "ca"), Authority(root, "other-ca")
        node_certs = {n: ca.issue(f"node{n}", f"URI:miniraft://{CLUSTER}/node/{n}") for n in (1, 2, 3)}
        client_identity = ca.issue("client", "DNS:client.example.com")
        stranger = other_ca.issue("stranger", "DNS:client.example.com")
        # A client certificate that is revoked before the servers start. With list
        # checking on, each CA a node trusts needs a list in the file.
        revoked_identity = ca.issue("revoked", "DNS:client.example.com")
        ca.revoke(revoked_identity[0])
        ca.write_crl(root / "ca-crl.pem")
        other_ca.write_crl(root / "other-ca-crl.pem")
        # The CA of the client-only listener; its certificates are no peers'.
        client_ca = Authority(root, "client-ca")
        app_identity = client_ca.issue("app", "DNS:app.example.com")
        admin_identity = ca.issue("ops", f"URI:miniraft://{CLUSTER}/admin/ops")
        # What the client port presents: a certificate and key of its own.
        frontend = ca.issue("frontend", "DNS:sql.example.com")
        client_ca.write_crl(root / "client-ca-crl.pem")
        crl = root / "crl.pem"
        crl.write_bytes((root / "ca-crl.pem").read_bytes() + (root / "other-ca-crl.pem").read_bytes() +
                        (root / "client-ca-crl.pem").read_bytes())

        def flags(identity):
            return ["--tls-ca", str(ca.cert), "--tls-cert", str(identity[0]), "--tls-key", str(identity[1])]

        # Listening beyond this machine without TLS is reported once; loopback, or
        # TLS on any address, is not.
        for address, tls, warned in (("0.0.0.0", False, True), ("127.0.0.1", False, False),
                                     ("0.0.0.0", True, False)):
            extra = [*flags(node_certs[1]), "--tls-cluster-id", CLUSTER] if tls else []
            running, output = startup_output(binary, root, address, *extra, storage="sql_state")
            assert running, (address, tls, output)
            assert output.count("WARNING: listening on") == (1 if warned else 0), (address, tls, output)

        # The client listener options go together and need a TLS server.
        for bad in (["--client-listen", "127.0.0.1:1"], ["--client-tls-ca", str(ca.cert)],
                    ["--client-listen", "nonsense", "--client-tls-ca", str(ca.cert), *flags(node_certs[1]),
                     "--tls-cluster-id", CLUSTER],
                    ["--client-listen", "127.0.0.1:1", "--client-tls-ca", str(ca.cert)]):
            result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1", *bad],
                                    capture_output=True, text=True, timeout=10, preexec_fn=no_core)
            assert result.returncode == 1 and "client-" in result.stderr, (bad, result)

        # A running server repeats the expiry report, so an expiring certificate is
        # logged without a SIGHUP: at start, then each interval.
        running, output = startup_output(binary, root, "127.0.0.1", *[*flags(node_certs[1]), "--tls-cluster-id", CLUSTER],
                                         "--tls-expiry-report-seconds", "1", wait=4.5, storage="sql_state")
        assert running and output.count("expires soon") >= 4, output
        running, output = startup_output(binary, root, "127.0.0.1", *[*flags(node_certs[1]), "--tls-cluster-id", CLUSTER], storage="sql_state", wait=3)
        assert running and output.count("expires soon") == 1, output
        result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1", *[*flags(node_certs[1]), "--tls-cluster-id", CLUSTER],
                                 "--tls-expiry-report-seconds", "0"],
                                capture_output=True, text=True, timeout=10, preexec_fn=no_core)
        assert result.returncode == 1 and "positive number of seconds" in result.stderr, result

        # Misconfiguration fails at startup.
        for bad in (["--tls-cert", "x"], ["--tls-cert", "x", "--tls-key", "y", "--tls-ca", "z", "--tls-cluster-id", "a/b"],
                    ["--tls-cert", "x", "--tls-cert", "y"]):
            result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1", *bad],
                                    capture_output=True, text=True, timeout=10, preexec_fn=no_core)
            assert result.returncode == 1, (bad, result)

        # Node 1 reads its own copies of the trust store and identity, so the
        # test can change them and send SIGHUP.
        node1_ca = root / "node1-ca.pem"
        node1_ca.write_bytes(ca.cert.read_bytes())
        # Node 1 also reads its own copies of the client port's certificate and key.
        front_cert, front_key = root / "node1-frontend.crt", root / "node1-frontend.key"
        shutil.copy(frontend[0], front_cert)
        shutil.copy(frontend[1], front_key)
        node1_cert, node1_key = root / "node1-identity.crt", root / "node1-identity.key"
        shutil.copy(node_certs[1][0], node1_cert)
        shutil.copy(node_certs[1][1], node1_key)

        ports = {n: free_port() for n in (1, 2, 3)}
        client_ports = {n: free_port() for n in (1, 2, 3)}
        nodes = [arg for n in ports for arg in ("--node", f"127.0.0.1:{ports[n]}:{n}")]
        children = {}
        with (root / "output.log").open("w+") as log:
            try:
                for n in ports:
                    own = ["--tls-ca", str(node1_ca), "--tls-cert", str(node1_cert), "--tls-key", str(node1_key)] \
                        if n == 1 else flags(node_certs[n])
                    children[n] = subprocess.Popen(
                        [binary, "--server", "--id", str(n), *nodes, "--durable", *initialize_if_new(root, n, "sql_state"), *own,
                         "--membership-admin", "--membership-admin-cert-name", "ops",
                         "--tls-cluster-id", CLUSTER, "--tls-crl", str(crl),
                         "--client-listen", f"127.0.0.1:{client_ports[n]}", "--client-tls-ca", str(client_ca.cert),
                         "--client-tls-cert", str(front_cert if n == 1 else frontend[0]),
                         "--client-tls-key", str(front_key if n == 1 else frontend[1]),
                         *(["--peers-only-main-port"] if n == 3 else [])],
                        cwd=root, stdout=log, stderr=log, preexec_fn=no_core)

                def client(n, script, identity=client_identity, tls=True, extra=()):
                    port = ports[n]
                    if n == 3 and identity is client_identity and tls:
                        # Node 3 serves peers only on its main port: its clients use the
                        # client port, with a certificate from the client CA.
                        port, identity = client_ports[3], app_identity
                    command = [binary, "--client", "--node", f"127.0.0.1:{port}:{n}"]
                    return subprocess.run(command + (flags(identity) if tls else []) + list(extra), input=script,
                                          capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)

                def created():
                    return "commitIndex" in client(2, "create table t (a integer)\n").stdout
                wait_for(created, 40, "a committed write")
                # A read or write through a follower can fail transiently while
                # peer connections settle, so what must succeed is retried.
                wait_for(lambda: "commitIndex" in client(1, "insert into t values (7)\n").stdout, 20,
                         "the first insert")

                def has_row(output):
                    return re.search(r"(?m)^7$", output) is not None

                def replicated(n):
                    return lambda: has_row(client(n, "select * from t\n").stdout)
                for n in ports:
                    wait_for(replicated(n), 20, f"node {n} to replicate the write")

                # No client certificate, a certificate from another CA, or
                # plaintext: no service.
                assert not has_row(client(1, "select * from t\n", tls=False).stdout)
                assert not has_row(client(1, "select * from t\n", stranger).stdout)
                # The client-only listener takes the client CA's certificates, and
                # neither CA is accepted on the other's port.
                def via_client_port(n, identity):
                    command = [binary, "--client", "--node", f"127.0.0.1:{client_ports[n]}:{n}", *flags(identity)]
                    return subprocess.run(command, input="select * from t\n", capture_output=True, text=True,
                                          timeout=30, cwd=root, preexec_fn=no_core)
                for n in ports:
                    wait_for(lambda: has_row(via_client_port(n, app_identity).stdout), 20,
                             f"node {n}'s client listener to answer")
                def presented(port, identity):
                    with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                        raw.settimeout(5)
                        with tls_client(ca.cert, identity).wrap_socket(raw) as sock:
                            return hashlib.sha256(sock.getpeercert(binary_form=True)).hexdigest()
                frontend_fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(frontend[0].read_text())).hexdigest()
                assert presented(client_ports[1], app_identity) == frontend_fingerprint
                assert presented(ports[1], client_identity) != frontend_fingerprint
                for identity in (client_identity, node_certs[2]):
                    assert not has_row(via_client_port(1, identity).stdout), identity
                assert not has_row(client(1, "select * from t\n", app_identity).stdout), "client CA on the peer port"

                # Node 3 serves peers only on its main port: a client certificate gets
                # nothing there, while node 3 still replicates as a peer.
                direct = subprocess.run([binary, "--client", "--node", f"127.0.0.1:{ports[3]}:3",
                                         *flags(client_identity)], input="select * from t\n",
                                        capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                assert not has_row(direct.stdout), direct
                wait_for(lambda: has_row(client(3, "select * from t\n").stdout), 20, "node 3 to serve its client port")

                # --tls-expect-node: node 1 serves node 1's certificate only.
                right = client(1, "select * from t\n", client_identity, extra=["--tls-expect-node", "1",
                                                                              "--tls-cluster-id", CLUSTER])
                assert has_row(right.stdout), right
                wrong = client(1, "select * from t\n", client_identity, extra=["--tls-expect-node", "2",
                                                                              "--tls-cluster-id", CLUSTER])
                assert wrong.returncode == 1 and "names node 1, not node 2" in wrong.stderr and \
                    not has_row(wrong.stdout), wrong
                # Membership admin over TLS: only a certificate named as an
                # administrator may change membership (kv --admin speaks the same
                # protocol); status is open to any client of the cluster.
                kv_admin = str(pathlib.Path(binary).with_name("kv"))

                def admin(identity, *args):
                    return subprocess.run([kv_admin, "--admin", f"127.0.0.1:{ports[1]}", *args, *flags(identity)],
                                          capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)
                status = admin(client_identity, "status")
                assert status.returncode == 0 and "configuration" in status.stdout, status
                for identity in (client_identity, node_certs[2]):
                    refusal = admin(identity, "add", "4", f"127.0.0.1:{free_port()}")
                    assert refusal.returncode == 1 and "not authorized" in refusal.stderr, refusal
                accepted = admin(admin_identity, "add", "4", f"127.0.0.1:{free_port()}")
                assert accepted.returncode == 0 and "accepted target 1 2 3 4" in accepted.stdout, accepted

                # A revoked certificate gets nothing, on any node; the same client
                # with a valid certificate does.
                for n in ports:
                    assert not has_row(client(n, "select * from t\n", revoked_identity).stdout), n
                assert "needs replacing soon" in (root / "output.log").read_text()
                for n, child in children.items():
                    assert child.poll() is None, f"node {n} exited"
                # The test certificates last two days, inside the default warning window.
                log.flush()
                assert (root / "output.log").read_text().count("expires soon") == 3
                wait_for(replicated(3), 20, "node 3 to serve the row")

                # SIGHUP reloads node 1's certificate, key and CA files for new
                # connections, and leaves established ones alone.
                def log_count(text):
                    log.flush()
                    return (root / "output.log").read_text().count(text)

                def served_fingerprint():
                    with socket.create_connection(("127.0.0.1", ports[1]), timeout=3) as raw:
                        raw.settimeout(5)
                        with tls_client(ca.cert, client_identity).wrap_socket(raw) as sock:
                            return hashlib.sha256(sock.getpeercert(binary_form=True)).hexdigest()

                def reload_node1(expected):
                    before = log_count(expected)
                    children[1].send_signal(signal.SIGHUP)
                    wait_for(lambda: log_count(expected) > before, 10, f"{expected!r} in the log")

                def stranger_reads():
                    return has_row(client(1, "select * from t\n", stranger).stdout)
                assert not stranger_reads(), "a certificate from another CA was accepted before the reload"
                old_fingerprint = served_fingerprint()
                node1_ca.write_bytes(ca.cert.read_bytes() + other_ca.cert.read_bytes())
                renewed = ca.issue("node1b", f"URI:miniraft://{CLUSTER}/node/1")
                shutil.copy(renewed[0], node1_cert)
                shutil.copy(renewed[1], node1_key)
                reload_node1("TLS certificates reloaded")
                assert served_fingerprint() != old_fingerprint, "the old certificate is still served"
                wait_for(stranger_reads, 20, "the new trust store to be used")
                # A bad file is refused and the current certificates stay in use.
                renewed_fingerprint = served_fingerprint()
                node1_key.write_text("not a key\n")
                reload_node1("TLS reload failed, keeping the current certificates")
                assert served_fingerprint() == renewed_fingerprint
                wait_for(stranger_reads, 20, "the old trust store to stay in use")
                shutil.copy(renewed[1], node1_key)
                reload_node1("TLS certificates reloaded")
                # The three startups and two good reloads each reported the expiry.
                assert log_count("expires soon") == 5, log_count("expires soon")
                # The client port's files reload too, apart from the peer port's: a
                # renewed certificate is served on new client connections, a corrupt
                # key keeps the one in use.
                def client_port_fingerprint():
                    return presented(client_ports[1], app_identity)
                peer_before = served_fingerprint()
                assert client_port_fingerprint() == frontend_fingerprint
                renewed_frontend = ca.issue("frontend2", "DNS:sql.example.com")
                shutil.copy(renewed_frontend[0], front_cert)
                shutil.copy(renewed_frontend[1], front_key)
                reload_node1("TLS certificates reloaded")
                renewed_front_fingerprint = hashlib.sha256(
                    ssl.PEM_cert_to_DER_cert(renewed_frontend[0].read_text())).hexdigest()
                assert client_port_fingerprint() == renewed_front_fingerprint
                assert served_fingerprint() == peer_before
                front_key.write_text("not a key\n")
                reload_node1("TLS reload failed, keeping the current certificates")
                assert client_port_fingerprint() == renewed_front_fingerprint
                shutil.copy(renewed_frontend[1], front_key)
                reload_node1("TLS certificates reloaded")
                # The renewed node still takes part in the cluster.
                wait_for(lambda: "commitIndex" in client(1, "insert into t values (8)\n").stdout, 20,
                         "an insert through the renewed node")
                for n in ports:
                    wait_for(lambda n=n: re.search(r"(?m)^8$", client(n, "select * from t\n").stdout) is not None,
                             20, f"node {n} to replicate after the reload")
            finally:
                for child in children.values():
                    child.terminate()
                for child in children.values():
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
    print("sql mutual TLS: ok")


if __name__ == "__main__":
    main()
