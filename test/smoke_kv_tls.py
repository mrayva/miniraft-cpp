"""A three-node KV cluster over mutual TLS (kv --tls-*).

Replication and forwarding run over certificate-authenticated peer connections.
A client must present a certificate from the cluster CA. A certificate for a
node of another cluster is refused the peer protocol, and plaintext is refused.
Needs the openssl command line tool."""
import pathlib
import resource
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import time

CLUSTER = "tlscluster"
EWRITE, ESTALE, EFORWARDED = 1, 2, 8
FORWARDED_COMMAND_REQUEST, FORWARDED_COMMAND_RESPONSE = 15, 16


def no_core():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run(*args, **kwargs):
    subprocess.run(args, check=True, capture_output=True, **kwargs)


class Authority:
    def __init__(self, root, name):
        self.root, self.name = root, name
        run("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", str(root / f"{name}.key"), "-out", str(root / f"{name}.crt"), "-subj", f"/CN={name}",
            "-days", "2", "-addext", "basicConstraints=critical,CA:TRUE")
        self.cert = root / f"{name}.crt"

    def issue(self, name, alt_names):
        key, request, cert = (self.root / f"{name}.{ext}" for ext in ("key", "csr", "crt"))
        extensions = self.root / f"{name}.ext"
        extensions.write_text(f"subjectAltName={alt_names}\n" if alt_names else "basicConstraints=CA:FALSE\n")
        run("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
            "-keyout", str(key), "-out", str(request), "-subj", f"/CN=miniraft-{name}")
        run("openssl", "x509", "-req", "-in", str(request), "-CA", str(self.cert),
            "-CAkey", str(self.root / f"{self.name}.key"), "-CAcreateserial", "-out", str(cert),
            "-days", "2", "-extfile", str(extensions))
        return cert, key


def tls_client(ca, identity=None):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(str(ca))
    if identity:
        context.load_cert_chain(*map(str, identity))
    return context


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
        node_certs = {n: ca.issue(f"node{n}", f"URI:miniraft://{CLUSTER}/node/{n}") for n in (1, 2, 3)}
        # Same CA, other cluster: valid certificate, wrong cluster.
        foreign_node = ca.issue("foreign2", "URI:miniraft://elsewhere/node/2")
        # Same CA, no node identity at all: an ordinary client.
        client_identity = ca.issue("client", "DNS:client.example.com")
        stranger = other_ca.issue("stranger", "DNS:client.example.com")
        # Same CA, named as an administrator of this cluster.
        admin_identity = ca.issue("ops", f"URI:miniraft://{CLUSTER}/admin/ops")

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

        ports = {n: free_port() for n in (1, 2, 3)}
        nodes = [arg for n in ports for arg in ("--node", f"127.0.0.1:{ports[n]}:{n}")]
        children = {}
        with (root / "output.log").open("w+") as log:
            try:
                for n in ports:
                    cert, key = node_certs[n]
                    children[n] = subprocess.Popen(
                        [binary, "--server", "--id", str(n), *nodes, "--durable", "--membership-admin",
                         "--membership-admin-cert-name", "ops",
                         "--tls-cert", str(cert), "--tls-key", str(key),
                         "--tls-ca", str(ca.cert), "--tls-cluster-id", CLUSTER],
                        cwd=root, stdout=log, stderr=log, preexec_fn=no_core)
                client = tls_client(ca.cert, client_identity)

                def exchange(n, action, context=client):
                    with socket.create_connection(("127.0.0.1", ports[n]), timeout=3) as raw:
                        raw.settimeout(5)
                        with context.wrap_socket(raw) as sock:
                            return action(sock)

                # A write through any node reaches the leader over TLS peer
                # connections (followers forward it) and replicates to all.
                def write():
                    error, _ = exchange(2, lambda sock: call(sock, b"colour", b"green", cookie=31))
                    return error == 0
                wait_for(write, 40, "a committed write")

                def replicated(n):
                    def check():
                        error, data = exchange(n, lambda sock: call(sock, b"colour", cookie=32))
                        return error == 0 and data == b"green"
                    return check
                for n in ports:
                    wait_for(replicated(n), 20, f"node {n} to replicate the write")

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

                # kv --admin over TLS: only a certificate named as an
                # administrator may change membership; status stays open to any
                # client of the cluster.
                def admin(identity, *args):
                    return subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", *args, *tls_flags(identity)],
                                          capture_output=True, text=True, timeout=60, cwd=root, preexec_fn=no_core)
                status = admin(client_identity, "status")
                assert status.returncode == 0 and "configuration" in status.stdout, status
                for identity in (client_identity, node_certs[2]):
                    refusal = admin(identity, "add", "4", f"127.0.0.1:{free_port()}")
                    assert refusal.returncode == 1 and "not authorized" in refusal.stderr, refusal
                accepted = admin(admin_identity, "add", "4", f"127.0.0.1:{free_port()}")
                assert accepted.returncode == 0 and "accepted target 1 2 3 4" in accepted.stdout, accepted
                # Admin TLS options are validated, and a plaintext admin client fails.
                assert subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "status", "--tls-ca", "x"],
                                      capture_output=True, text=True, timeout=10).returncode == 2
                unencrypted = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "status"],
                                             capture_output=True, text=True, timeout=30, preexec_fn=no_core)
                assert unencrypted.returncode != 0, unencrypted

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
