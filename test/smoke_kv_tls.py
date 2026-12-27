"""A three-node KV cluster over mutual TLS (kv --tls-*).

Replication and forwarding run over certificate-authenticated peer connections.
A client must present a certificate from the cluster CA. A certificate for a
node of another cluster is refused the peer protocol, and plaintext is refused.
Needs the openssl command line tool."""
from smoke_storage import initialize_if_new
import pathlib
import re
import resource
import hashlib
import shutil
import signal
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import time
from smoke_ports import free_port  # noqa: F401 (other smoke tests import it from here)

CLUSTER = "tlscluster"
EWRITE, ESTALE, EFORWARDED = 1, 2, 8
FORWARDED_COMMAND_REQUEST, FORWARDED_COMMAND_RESPONSE = 15, 16


def no_core():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def run(*args, **kwargs):
    subprocess.run(args, check=True, capture_output=True, **kwargs)


class Authority:
    def __init__(self, root, name):
        self.root, self.name = root, name
        run("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", str(root / f"{name}.key"), "-out", str(root / f"{name}.crt"), "-subj", f"/CN={name}",
            "-days", "2", "-addext", "basicConstraints=critical,CA:TRUE",
            # Strict verifiers (Python 3.13's ssl, urllib3 2) require key usage on a CA.
            "-addext", "keyUsage=critical,keyCertSign,cRLSign")
        self.cert = root / f"{name}.crt"
        # The state `openssl ca` keeps for revocation lists.
        self.config = root / f"{name}-ca.cnf"
        (root / f"{name}.index").write_text("")
        (root / f"{name}.crlnumber").write_text("01\n")
        self.config.write_text(f"""[ca]
default_ca = d
[d]
database = {root}/{name}.index
crlnumber = {root}/{name}.crlnumber
default_md = sha256
default_crl_days = 2
certificate = {self.cert}
private_key = {root}/{name}.key
new_certs_dir = {root}
policy = p
[p]
commonName = optional
""")

    def revoke(self, cert):
        run("openssl", "ca", "-config", str(self.config), "-revoke", str(cert))

    def write_crl(self, out):
        run("openssl", "ca", "-config", str(self.config), "-gencrl", "-out", str(out))

    def issue(self, name, alt_names, validity=("-days", "2")):
        key, request, cert = (self.root / f"{name}.{ext}" for ext in ("key", "csr", "crt"))
        extensions = self.root / f"{name}.ext"
        extensions.write_text(f"subjectAltName={alt_names}\n" if alt_names else "basicConstraints=CA:FALSE\n")
        run("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", str(key), "-out", str(request), "-subj", f"/CN=miniraft-{name}")
        run("openssl", "x509", "-req", "-in", str(request), "-CA", str(self.cert),
            "-CAkey", str(self.root / f"{self.name}.key"), "-CAcreateserial", "-out", str(cert),
            *validity, "-extfile", str(extensions))
        return cert, key


def tls_client(ca, identity=None):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(str(ca))
    if identity:
        context.load_cert_chain(*map(str, identity))
    return context


def startup_output(binary, cwd, address, *extra, wait=1.5, storage=None):
    """What a one-node server listening on `address` logs while it starts.

    `storage` names the base of the Raft storage a persistent server creates
    (it then starts with --initialize)."""
    # Its own directory: a server may leave state behind that a later cluster
    # in `cwd` would find.
    probe = pathlib.Path(tempfile.mkdtemp(prefix="probe-", dir=cwd))
    child = subprocess.Popen([binary, "--server", "--id", "1", "--node", f"{address}:{free_port()}:1",
                              *(initialize_if_new(probe, 1, storage) if storage else []), *extra],
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, cwd=probe,
                             preexec_fn=no_core)
    time.sleep(wait)
    running = child.poll() is None
    child.terminate()
    return running, child.communicate(timeout=10)[0]


def receive(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError("closed")
        data.extend(chunk)
    return bytes(data)


def kv_payload(key, value=None):
    if value is None:
        return struct.pack("<H", len(key)) + key + bytes(6)
    return struct.pack("<HH", len(key), len(value)) + key + value + bytes(4)


def call(sock, key, value=None, flags=None, cookie=17):
    flags = (EWRITE if value is not None else ESTALE) if flags is None else flags
    data = kv_payload(key, value)
    sock.sendall(struct.pack("<IIII", 8, 16 + len(data), flags, cookie) + data)
    kind, length = struct.unpack("<II", receive(sock, 8))
    assert kind == 9, kind
    body = receive(sock, length - 8)
    index, got, error = struct.unpack("<QII", body[:16])
    assert got == cookie, (got, cookie)
    return error, body[16:]


def wait_for(action, timeout, what):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            result = action()
            if result:
                return result
        except (OSError, ConnectionError, ssl.SSLError, AssertionError) as error:
            last = error
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {what}: {last!r}")


def refused(action):
    """True when the server drops the connection or fails the handshake."""
    try:
        action()
    except (OSError, ConnectionError, ssl.SSLError):
        return True
    return False


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    if not shutil.which("openssl"):
        print("skipped: no openssl command")
        return
    with tempfile.TemporaryDirectory(prefix="miniraft-kv-tls-") as directory:
        root = pathlib.Path(directory)
        ca = Authority(root, "ca")
        other_ca = Authority(root, "other-ca")
        # The CA of the client-only listener: its certificates are no peers'.
        client_ca = Authority(root, "client-ca")
        app_identity = client_ca.issue("app", "DNS:app.example.com")
        # What the client port presents: a certificate and key of its own.
        frontend = ca.issue("frontend", "DNS:kv.example.com")
        node_certs = {n: ca.issue(f"node{n}", f"URI:miniraft://{CLUSTER}/node/{n}") for n in (1, 2, 3)}
        # Same CA, other cluster: valid certificate, wrong cluster.
        foreign_node = ca.issue("foreign2", "URI:miniraft://elsewhere/node/2")
        # Same CA, no node identity at all: an ordinary client.
        client_identity = ca.issue("client", "DNS:client.example.com")
        stranger = other_ca.issue("stranger", "DNS:client.example.com")
        # Same CA, an ordinary client whose certificate is revoked later.
        revoked_identity = ca.issue("revoked", "DNS:client.example.com")
        # With list checking on, every CA a node trusts needs a list: a certificate
        # whose issuer has none fails verification. The test adds the second CA to
        # node 1's trust bundle later, so the file holds a list for each.
        crl = root / "crl.pem"

        def write_crls():
            ca.write_crl(root / "ca-crl.pem")
            other_ca.write_crl(root / "other-ca-crl.pem")
            client_ca.write_crl(root / "client-ca-crl.pem")
            crl.write_bytes((root / "ca-crl.pem").read_bytes() + (root / "other-ca-crl.pem").read_bytes() +
                            (root / "client-ca-crl.pem").read_bytes())
        write_crls()
        # Same CA, named as an administrator of this cluster.
        admin_identity = ca.issue("ops", f"URI:miniraft://{CLUSTER}/admin/ops")

        # A certificate's expiry is reported at startup. These certificates last
        # two days, which is inside the default seven-day warning window.
        def start_alone(identity, *extra, wait=2):
            """Starts a one-node server, returns what it logged in `wait` seconds."""
            command = [binary, "--server", "--id", "1", "--node", f"127.0.0.1:{free_port()}:1",
                       "--tls-cert", str(identity[0]), "--tls-key", str(identity[1]), "--tls-ca", str(ca.cert),
                       "--tls-cluster-id", CLUSTER, *extra]
            child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                     cwd=root, preexec_fn=no_core)
            time.sleep(wait)
            running = child.poll() is None
            child.terminate()
            return running, child.communicate(timeout=10)[0]
        node1 = node_certs[1]
        running, output = start_alone(node1)
        assert running and re.search(r"expires soon \(in [12] days\)", output), output
        for quiet in (("--tls-expiry-warn-days", "1"), ("--tls-expiry-warn-days", "0")):
            running, output = start_alone(node1, *quiet)
            assert running and "expires soon" not in output and "has expired" not in output, (quiet, output)
        running, output = start_alone(node1, "--tls-expiry-warn-days", "30")
        assert running and "expires soon" in output, output
        try:
            expired = ca.issue("old", f"URI:miniraft://{CLUSTER}/node/1",
                               ("-not_before", "20190101000000Z", "-not_after", "20200101000000Z"))
        except subprocess.CalledProcessError:
            expired = None  # An older openssl cannot back-date a certificate.
        if expired:
            # An expired certificate is reported, even with the early warning off,
            # and does not stop the server from starting.
            for extra in ((), ("--tls-expiry-warn-days", "0")):
                running, output = start_alone(expired, *extra)
                assert running and "has expired" in output, (extra, output)
        for bad in ("-1", "x", ""):
            result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1",
                                     "--tls-expiry-warn-days", bad], capture_output=True, text=True,
                                    timeout=10, preexec_fn=no_core)
            assert result.returncode == 1 and "tls-expiry-warn-days" in result.stderr, (bad, result)

        # A revocation list that cannot be loaded stops the server starting.
        for missing in (["--tls-crl", str(root / "missing.pem")], ["--tls-crl", str(ca.cert)]):
            result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1",
                                     "--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]),
                                     "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER, *missing],
                                    capture_output=True, text=True, timeout=10, preexec_fn=no_core)
            assert result.returncode == 1 and "Cannot set up TLS" in result.stderr, (missing, result)

        # Listening beyond this machine without TLS is reported once; loopback, or
        # TLS on any address, is not.
        for address, tls, warned in (("0.0.0.0", False, True), ("127.0.0.1", False, False),
                                     ("0.0.0.0", True, False)):
            extra = ["--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]),
                     "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER] if tls else []
            running, output = startup_output(binary, root, address, *extra)
            assert running, (address, tls, output)
            assert (output.count("WARNING: listening on") == 1) == warned and \
                output.count("WARNING: listening on") <= 1, (address, tls, output)
            if warned:
                assert "--tls-cert" in output and f"listening on {address} without TLS" in output, output

        # A running server repeats the expiry report, so an expiring certificate is
        # logged without a SIGHUP: at start, then each interval.
        running, output = startup_output(binary, root, "127.0.0.1", *["--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]), "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER],
                                         "--tls-expiry-report-seconds", "1", wait=4.5)
        assert running and output.count("expires soon") >= 4, output
        running, output = startup_output(binary, root, "127.0.0.1", *["--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]), "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER], wait=3)
        assert running and output.count("expires soon") == 1, output
        result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1", *["--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]), "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER],
                                 "--tls-expiry-report-seconds", "0"],
                                capture_output=True, text=True, timeout=10, preexec_fn=no_core)
        assert result.returncode == 1 and "positive number of seconds" in result.stderr, result

        # Misconfiguration fails at startup.
        for bad in (["--tls-cert", "x"], ["--tls-cert", "x", "--tls-key", "y", "--tls-ca", "z"]):
            result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1", *bad],
                                    capture_output=True, text=True, timeout=10, preexec_fn=no_core)
            assert result.returncode == 1, (bad, result)
        cert, key = node_certs[1]
        result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1", "--tls-cert", str(cert),
                                 "--tls-key", str(key), "--tls-ca", str(ca.cert), "--tls-cluster-id", "a/b"],
                                capture_output=True, text=True, timeout=10, preexec_fn=no_core)
        assert result.returncode == 1 and "cluster id" in result.stderr, result

        # Node 1 reads its own copies of the trust store and identity, so the
        # test can change them and send SIGHUP.
        node1_ca = root / "node1-ca.pem"
        node1_ca.write_bytes(ca.cert.read_bytes())
        node1_cert, node1_key = root / "node1-identity.crt", root / "node1-identity.key"
        shutil.copy(node_certs[1][0], node1_cert)
        shutil.copy(node_certs[1][1], node1_key)
        node_files = {1: (node1_cert, node1_key, node1_ca)}
        # Node 1 reads its own copies of the client port's certificate and key too.
        front_cert, front_key = root / "node1-frontend.crt", root / "node1-frontend.key"
        shutil.copy(frontend[0], front_cert)
        shutil.copy(frontend[1], front_key)

        ports = {n: free_port() for n in (1, 2, 3)}
        client_ports = {n: free_port() for n in (1, 2, 3)}
        # Node 1 also serves the etcd gateway over TLS, verifying clients with
        # the cluster CA, so an administrator's certificate is recognized there.
        gateway_port = free_port()
        gateway_identity = ca.issue("gateway", "IP:127.0.0.1")
        gateway_args = ["--gateway-listen", f"127.0.0.1:{gateway_port}", "--gateway-tls-cert",
                        str(gateway_identity[0]), "--gateway-tls-key", str(gateway_identity[1]),
                        "--gateway-tls-ca", str(ca.cert)]
        nodes = [arg for n in ports for arg in ("--node", f"127.0.0.1:{ports[n]}:{n}")]
        children = {}
        with (root / "output.log").open("w+") as log:
            try:
                for n in ports:
                    cert, key = node_certs[n]
                    cert, key, trust = node_files.get(n, (cert, key, ca.cert))
                    children[n] = subprocess.Popen(
                        [binary, "--server", "--id", str(n), *nodes, "--durable", *initialize_if_new(root, n), "--membership-admin",
                         "--membership-admin-cert-name", "ops", "--tls-crl", str(crl),
                         "--tls-cert", str(cert), "--tls-key", str(key),
                         "--tls-ca", str(trust), "--tls-cluster-id", CLUSTER,
                         "--client-listen", f"127.0.0.1:{client_ports[n]}", "--client-tls-ca", str(client_ca.cert),
                         "--client-tls-cert", str(front_cert if n == 1 else frontend[0]),
                         "--client-tls-key", str(front_key if n == 1 else frontend[1]),
                         *(["--peers-only-main-port"] if n == 3 else []), *(gateway_args if n == 1 else [])],
                        cwd=root, stdout=log, stderr=log, preexec_fn=no_core)
                client = tls_client(ca.cert, client_identity)

                app_context = tls_client(ca.cert, app_identity)

                def exchange(n, action, context=client):
                    port = ports[n]
                    if n == 3 and context is client:
                        # Node 3 serves peers only on its main port: its clients use the
                        # client port, with a certificate from the client CA.
                        port, context = client_ports[3], app_context
                    with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                        raw.settimeout(5)
                        with context.wrap_socket(raw) as sock:
                            return action(sock)

                # A write through any node reaches the leader over TLS peer
                # connections (followers forward it) and replicates to all.
                def write():
                    error, _ = exchange(2, lambda sock: call(sock, b"colour", b"green", cookie=31))
                    return error == 0
                wait_for(write, 40, "a committed write")

                def call_via(n, key, value):
                    return wait_for(lambda: exchange(n, lambda sock: call(sock, key, value, cookie=51))[0] == 0,
                                    30, "a write through the reloaded node")

                def replicated_key(n, key, value):
                    def check():
                        error, data = exchange(n, lambda sock: call(sock, key, cookie=52))
                        return error == 0 and data == value
                    return check

                def replicated(n):
                    def check():
                        error, data = exchange(n, lambda sock: call(sock, b"colour", cookie=32))
                        return error == 0 and data == b"green"
                    return check
                for n in ports:
                    wait_for(replicated(n), 20, f"node {n} to replicate the write")

                # The client-only listener verifies clients against their own CA.
                def via_client_port(n, identity, action):
                    with socket.create_connection(("127.0.0.1", client_ports[n]), timeout=3) as raw:
                        raw.settimeout(5)
                        with tls_client(ca.cert, identity).wrap_socket(raw) as sock:
                            return action(sock)

                def app_reads(n):
                    return via_client_port(n, app_identity, lambda sock: call(sock, b"colour", cookie=71))
                for n in ports:
                    wait_for(lambda: app_reads(n) == (0, b"green"), 20, f"node {n}'s client listener to answer")
                assert via_client_port(2, app_identity, lambda sock: call(sock, b"shade", b"teal", cookie=72))[0] == 0
                # The client port presents its own certificate, not the node's.
                def presented(port, identity):
                    return raw_peer_cert(port, identity)
                def raw_peer_cert(port, identity):
                    with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                        raw.settimeout(5)
                        with tls_client(ca.cert, identity).wrap_socket(raw) as sock:
                            return hashlib.sha256(sock.getpeercert(binary_form=True)).hexdigest()
                frontend_fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(frontend[0].read_text())).hexdigest()
                assert presented(client_ports[1], app_identity) == frontend_fingerprint
                assert presented(ports[1], client_identity) != frontend_fingerprint
                # Neither CA is accepted on the other's port, so peer-CA certificates
                # (including a peer's own) do not reach the client port, and the
                # client CA's do not reach the peer port.
                for identity in (client_identity, node_certs[2]):
                    assert refused(lambda: via_client_port(1, identity, lambda sock: call(sock, b"colour", cookie=73)))
                assert refused(lambda: exchange(1, lambda sock: call(sock, b"colour", cookie=74),
                                                tls_client(client_ca.cert, app_identity)))
                # A client-CA certificate may not use the peer protocol on its own port.
                def forwarded_on_client_port(sock):
                    payload = kv_payload(b"colour")
                    body = struct.pack("<QII", (1 << 32) + 5, EFORWARDED | ESTALE, 5) + payload
                    sock.sendall(struct.pack("<II", FORWARDED_COMMAND_REQUEST, 8 + len(body)) + body)
                    kind, _ = struct.unpack("<II", receive(sock, 8))
                    return kind
                def capability_probe(sock):
                    sock.sendall(struct.pack("<IIIIQQ", 17, 32, 1, 1, 0, 1))
                    return struct.unpack("<II", receive(sock, 8))[0]
                assert exchange(1, capability_probe, tls_client(ca.cert, node_certs[2])) == 18
                assert refused(lambda: via_client_port(1, app_identity, capability_probe)), \
                    "the client listener answered a peer capability probe"
                # Node 3 serves peers only on its main port. A client certificate is
                # closed on its first message; a peer's is served; node 3 stays in the
                # cluster (it replicated the write above, through its peers).
                def raw_exchange(port, identity, action):
                    with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                        raw.settimeout(5)
                        with tls_client(ca.cert, identity).wrap_socket(raw) as sock:
                            return action(sock)
                assert refused(lambda: raw_exchange(ports[3], client_identity,
                                                    lambda sock: call(sock, b"colour", cookie=76)))
                assert raw_exchange(ports[3], node_certs[2], capability_probe) == 18
                assert raw_exchange(ports[1], client_identity, lambda sock: call(sock, b"colour", cookie=77))[0] == 0
                assert refused(lambda: via_client_port(1, app_identity, forwarded_on_client_port)), \
                    "the client listener answered a forwarded request"
                # A membership request with the forwarded flag is judged like any other.
                forged = via_client_port(1, app_identity,
                                         lambda sock: call(sock, b"", flags=16 | EFORWARDED, cookie=75))
                assert forged[0] != 0, forged

                # The certificate and key go together and need --client-listen.
                for bad_args in (["--client-tls-cert", str(frontend[0])], ["--client-tls-key", str(frontend[1])],
                                 ["--client-tls-cert", str(frontend[0]), "--client-tls-key", str(frontend[1])]):
                    result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1",
                                             "--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]),
                                             "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER, *bad_args],
                                            capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                    assert result.returncode == 1 and "--client-tls-cert" in result.stderr, (bad_args, result)
                # The options go together and need a TLS server.
                for bad_args in (["--client-listen", "127.0.0.1:1"], ["--client-tls-ca", str(client_ca.cert)],
                                 ["--client-listen", "nonsense", "--client-tls-ca", str(client_ca.cert)]):
                    result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1",
                                             "--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]),
                                             "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER, *bad_args],
                                            capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                    assert result.returncode == 1 and "client-" in result.stderr, (bad_args, result)
                assert subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1",
                                       "--client-listen", "127.0.0.1:1", "--client-tls-ca", str(client_ca.cert)],
                                      capture_output=True, text=True, timeout=10, preexec_fn=no_core).returncode == 1

                # A peer certificate from the cluster may use the peer protocol:
                # this forwarded read is answered.
                def forwarded(sock):
                    payload = kv_payload(b"colour")
                    body = struct.pack("<QII", (1 << 32) + 5, EFORWARDED | ESTALE, 5) + payload
                    sock.sendall(struct.pack("<II", FORWARDED_COMMAND_REQUEST, 8 + len(body)) + body)
                    kind, _ = struct.unpack("<II", receive(sock, 8))
                    return kind
                peer_context = tls_client(ca.cert, node_certs[2])
                assert exchange(1, forwarded, peer_context) == FORWARDED_COMMAND_RESPONSE

                # The same request on a valid certificate of another cluster's
                # node is dropped, not answered.
                foreign_context = tls_client(ca.cert, foreign_node)
                assert refused(lambda: exchange(1, forwarded, foreign_context)), "foreign node used the peer protocol"
                # So is one from a client with no node identity.
                assert refused(lambda: exchange(1, forwarded)), "a client used the peer protocol"

                # No client certificate, or one from another CA: no service.
                assert refused(lambda: exchange(1, lambda sock: call(sock, b"colour"), tls_client(ca.cert))), \
                    "a client without a certificate was served"
                assert refused(lambda: exchange(1, lambda sock: call(sock, b"colour"),
                                                tls_client(ca.cert, stranger))), \
                    "a certificate from another CA was accepted"
                # Plaintext is not served.
                def plaintext():
                    with socket.create_connection(("127.0.0.1", ports[1]), timeout=3) as raw:
                        raw.settimeout(5)
                        call(raw, b"colour")
                assert refused(plaintext), "plaintext was served"

                # kv --client over TLS.
                def tls_flags(identity):
                    return ["--tls-ca", str(ca.cert), "--tls-cert", str(identity[0]), "--tls-key", str(identity[1])]

                def kv_client(identity, script):
                    return subprocess.run(
                        [binary, "--client", "--id", "1", "--node", f"127.0.0.1:{ports[1]}:1", *tls_flags(identity)],
                        input=script, capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                result = kv_client(client_identity, "set shade blue\nget shade\n")
                assert "Ok, commitIndex" in result.stdout and "blue" in result.stdout, result
                # A client without TLS cannot reach a TLS server.
                plain = subprocess.run([binary, "--client", "--id", "1", "--node", f"127.0.0.1:{ports[1]}:1"],
                                       input="get shade\n", capture_output=True, text=True, timeout=30,
                                       cwd=root, preexec_fn=no_core)
                assert "blue" not in plain.stdout, plain
                # Client TLS options are validated.
                bad = subprocess.run([binary, "--client", "--id", "1", "--node", "127.0.0.1:1:1", "--tls-ca", "x"],
                                     capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                assert bad.returncode == 1 and "requires --tls-cert" in bad.stderr, bad

                def admin_status(port_node, expected):
                    return subprocess.run([binary, "--admin", f"127.0.0.1:{ports[port_node]}", "status",
                                           *tls_flags(client_identity), "--tls-expect-node", expected,
                                           "--tls-cluster-id", CLUSTER],
                                          capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)

                # --tls-expect-node: the server's certificate must name the node dialed.
                # Node 1 serves node 1's certificate, so expecting 1 works and expecting
                # 2 (a certificate the CA issued to another node) is refused.
                expect = ["--tls-cluster-id", CLUSTER]
                right = subprocess.run(
                    [binary, "--client", "--id", "1", "--node", f"127.0.0.1:{ports[1]}:1",
                     *tls_flags(client_identity), "--tls-expect-node", "1", *expect],
                    input="get shade\n", capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                assert "blue" in right.stdout, right
                wrong = subprocess.run(
                    [binary, "--client", "--id", "1", "--node", f"127.0.0.1:{ports[1]}:1",
                     *tls_flags(client_identity), "--tls-expect-node", "2", *expect],
                    input="get shade\n", capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                assert wrong.returncode == 1 and "names node 1, not node 2" in wrong.stderr and \
                    "blue" not in wrong.stdout, wrong
                other_cluster = subprocess.run(
                    [binary, "--client", "--id", "1", "--node", f"127.0.0.1:{ports[1]}:1",
                     *tls_flags(client_identity), "--tls-expect-node", "1", "--tls-cluster-id", "elsewhere"],
                    input="get shade\n", capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)
                assert other_cluster.returncode == 1 and "does not name a node" in other_cluster.stderr, other_cluster
                for bad_args in (["--tls-expect-node", "1"], ["--tls-expect-node", "0", *expect],
                                 ["--tls-cluster-id", CLUSTER]):
                    result = subprocess.run([binary, "--client", "--id", "1", "--node", "127.0.0.1:1:1",
                                             *tls_flags(client_identity), *bad_args],
                                            capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                    assert result.returncode == 1, (bad_args, result)
                # Same for kv --admin.
                assert admin_status(1, "1").returncode == 0
                mismatch = admin_status(1, "3")
                assert mismatch.returncode != 0 and "names node 1, not node 3" in mismatch.stderr, mismatch

                # kv --admin over TLS: only a certificate named as an
                # administrator may change membership; status stays open to any
                # client of the cluster.
                def admin_with(args):
                    return subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "status",
                                           *tls_flags(client_identity), *args],
                                          capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)

                def admin(identity, *args):
                    return subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", *args, *tls_flags(identity)],
                                          capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)
                status = admin(client_identity, "status")
                assert status.returncode == 0 and "configuration" in status.stdout, status
                for identity in (client_identity, node_certs[2]):
                    refusal = admin(identity, "add", "4", f"127.0.0.1:{free_port()}")
                    assert refusal.returncode == 1 and "not authorized" in refusal.stderr, refusal
                    # A leadership transfer needs the same rights.
                    refusal = admin(identity, "transfer", "1")
                    assert refusal.returncode == 1 and "not authorized" in refusal.stderr, refusal
                # The gateway's member changes need the same rights: a client
                # certificate is refused (code 7); the administrator's gets as
                # far as the change itself (a voter cannot be promoted).
                def gateway_promote(identity):
                    import http.client
                    import json
                    connection = http.client.HTTPSConnection("127.0.0.1", gateway_port, timeout=30,
                                                             context=tls_client(ca.cert, identity))
                    connection.request("POST", "/v3/cluster/member/promote", body=json.dumps({"ID": "2"}),
                                       headers={"Content-Type": "application/json"})
                    response = connection.getresponse()
                    return response.status, json.loads(response.read())
                status_code, body = gateway_promote(client_identity)
                assert status_code == 403 and body["code"] == 7, (status_code, body)
                status_code, body = gateway_promote(admin_identity)
                assert body["code"] == 9 and "only promote a learner" in body["error"], (status_code, body)
                accepted = admin(admin_identity, "add", "4", f"127.0.0.1:{free_port()}")
                assert accepted.returncode == 0 and "accepted target 1 2 3 4" in accepted.stdout, accepted
                # kv --admin checks revocation too, and refuses a list it cannot use.
                assert admin_with(["--tls-crl", str(crl)]).returncode == 0
                bad_crl = admin_with(["--tls-crl", str(root / "missing.pem")])
                assert bad_crl.returncode != 0 and "revocation list" in bad_crl.stderr, bad_crl
                cn_cluster = admin_with(["--tls-expect-node", "1", "--tls-identity", "cn", "--tls-cluster-id", CLUSTER])
                assert cn_cluster.returncode == 2, cn_cluster
                # A server refuses to start when its list covers only one of its CAs.
                (root / "partial.pem").write_bytes((root / "ca-crl.pem").read_bytes())
                partial = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1",
                                          "--tls-cert", str(node_certs[1][0]), "--tls-key", str(node_certs[1][1]),
                                          "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER,
                                          "--tls-crl", str(root / "partial.pem"),
                                          "--client-listen", "127.0.0.1:1", "--client-tls-ca", str(client_ca.cert)],
                                         capture_output=True, text=True, timeout=10, preexec_fn=no_core)
                assert partial.returncode == 1 and "No revocation list" in partial.stderr, partial
                # Admin TLS options are validated, and a plaintext admin client fails.
                assert subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "status", "--tls-ca", "x"],
                                      capture_output=True, text=True, timeout=10).returncode == 2
                unencrypted = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "status"],
                                             capture_output=True, text=True, timeout=30, preexec_fn=no_core)
                assert unencrypted.returncode != 0, unencrypted

                # SIGHUP reloads node 1's certificate, key and CA files for new
                # connections, and leaves established ones alone.
                def served_fingerprint():
                    with socket.create_connection(("127.0.0.1", ports[1]), timeout=3) as raw:
                        raw.settimeout(5)
                        with client.wrap_socket(raw) as sock:
                            return hashlib.sha256(sock.getpeercert(binary_form=True)).hexdigest()

                def log_count(text):
                    log.flush()
                    return pathlib.Path(log.name).read_text().count(text)

                def reload_node1(expected):
                    before = log_count(expected)
                    children[1].send_signal(signal.SIGHUP)
                    wait_for(lambda: log_count(expected) > before, 10, f"{expected!r} in the log")

                def stranger_served():
                    return exchange(1, lambda sock: call(sock, b"colour", cookie=41),
                                    tls_client(ca.cert, stranger))[0] == 0
                assert refused(stranger_served), "a certificate from another CA was accepted before the reload"
                old_fingerprint = served_fingerprint()
                with socket.create_connection(("127.0.0.1", ports[1]), timeout=3) as raw:
                    raw.settimeout(5)
                    with client.wrap_socket(raw) as held:
                        assert call(held, b"colour", cookie=42)[0] == 0
                        # Trust the second CA too, and present a new certificate for the same node.
                        node1_ca.write_bytes(ca.cert.read_bytes() + other_ca.cert.read_bytes())
                        renewed = ca.issue("node1b", f"URI:miniraft://{CLUSTER}/node/1")
                        shutil.copy(renewed[0], node1_cert)
                        shutil.copy(renewed[1], node1_key)
                        reload_node1("TLS certificates reloaded")
                        assert served_fingerprint() != old_fingerprint, "the old certificate is still served"
                        assert not refused(stranger_served), "the new trust store was not used"
                        # The connection from before the reload still works.
                        assert call(held, b"colour", cookie=43)[0] == 0
                # A bad file is refused and the current certificates stay in use.
                renewed_fingerprint = served_fingerprint()
                node1_key.write_text("not a key\n")
                reload_node1("TLS reload failed, keeping the current certificates")
                assert served_fingerprint() == renewed_fingerprint
                assert not refused(stranger_served)
                shutil.copy(renewed[1], node1_key)
                reload_node1("TLS certificates reloaded")
                # Startup of the three nodes, and the two good reloads, each reported the expiry.
                assert log_count("expires soon") >= 5, log_count("expires soon")
                # The renewed node still takes part in the cluster.
                assert call_via(1, b"tint", b"red")
                for n in ports:
                    wait_for(replicated_key(n, b"tint", b"red"), 20, f"node {n} to replicate after the reload")

                # The client port's own files reload on SIGHUP too, apart from the
                # peer port's: a renewed frontend certificate is served on new client
                # connections, a corrupt key keeps the one in use.
                def client_port_fingerprint():
                    return raw_peer_cert(client_ports[1], app_identity)
                peer_before = served_fingerprint()
                assert client_port_fingerprint() == frontend_fingerprint
                renewed_frontend = ca.issue("frontend2", "DNS:kv.example.com")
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

                # A revoked client certificate. The nodes loaded an empty list at
                # start, so node 1 serves it until its list is replaced and it
                # reloads; node 2 never reloads, so it keeps serving it.
                revoked_client = tls_client(ca.cert, revoked_identity)

                def revoked_served(n):
                    return exchange(n, lambda sock: call(sock, b"colour", cookie=61), revoked_client)[0] == 0
                assert revoked_served(1) and revoked_served(2)
                # The lists are checked and reported like certificate expiry: these
                # last two days, inside the default warning window.
                assert log_count("needs replacing soon") >= 3, log_count("needs replacing soon")
                with socket.create_connection(("127.0.0.1", ports[1]), timeout=3) as raw:
                    raw.settimeout(5)
                    with revoked_client.wrap_socket(raw) as held_revoked:
                        assert call(held_revoked, b"colour", cookie=62)[0] == 0
                        ca.revoke(revoked_identity[0])
                        write_crls()
                        reload_node1("TLS certificates reloaded")
                        assert refused(lambda: revoked_served(1)), "a revoked certificate was accepted after the reload"
                        assert revoked_served(2), "node 2 changed its list without a reload"
                        # Others are unaffected, and a connection from before stays up.
                        assert exchange(1, lambda sock: call(sock, b"colour", cookie=63))[0] == 0
                        assert call(held_revoked, b"colour", cookie=64)[0] == 0
                # A list that cannot be read keeps the one in use.
                crl.write_text("not a list\n")
                reload_node1("TLS reload failed, keeping the current certificates")
                assert refused(lambda: revoked_served(1)), "the revocation list was dropped by a failed reload"
                write_crls()
                reload_node1("TLS certificates reloaded")
                assert refused(lambda: revoked_served(1))
                assert exchange(1, lambda sock: call(sock, b"colour", cookie=65))[0] == 0

                # The cluster still works after the refusals.
                assert replicated(3)()
                for n, child in children.items():
                    assert child.poll() is None, f"node {n} exited"
            finally:
                for child in children.values():
                    child.terminate()
                for child in children.values():
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
    print("kv mutual TLS: ok")


if __name__ == "__main__":
    main()
