"""The kv etcd gateway over TLS (kv --gateway-tls-*, docs/kv-gateway.md).

A three-node cluster whose gateways serve HTTPS and verify client
certificates against their own CA: requests on a keep-alive connection,
also after it was idle, a watch stream, https client URLs in the member list,
refusal of a client without a certificate and of plaintext, a revoked client
certificate refused after a SIGHUP reloads the revocation list, a SIGHUP reload
of the certificate (new connections get it, an open one goes on; a bad file
changes nothing), a clean stop
while a client holds a connection that never finished its handshake, and the expiry report of a short-lived gateway
certificate on a node without peer TLS: at startup, every
--tls-expiry-report-seconds and after a reload.
Needs the openssl command line tool."""
from smoke_kv_tls import Authority, tls_client
from smoke_ports import free_port
import base64
import http.client
import json
import pathlib
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time

ELECTION_MS = 1000


def b64(text):
    return base64.b64encode(text.encode()).decode()


class Server:
    def __init__(self, args, cwd):
        self.stderr_path = cwd / "stderr"
        self.process = subprocess.Popen(args, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                        stderr=self.stderr_path.open("w"))

    def stderr(self):
        return self.stderr_path.read_text(errors="replace")

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


def expiry_report(binary, root, ca):
    """A gateway certificate valid for a day, with --tls-expiry-* but no peer TLS."""
    cert, key = ca.issue("short", "IP:127.0.0.1", validity=("-days", "1"))
    cwd = root / "expiry"
    cwd.mkdir()
    port, gateway = free_port(), free_port()
    server = Server([binary, "--server", "--id", "1", "--node", f"127.0.0.1:{port}:1", "--durable", "--initialize",
                     "--gateway-listen", f"127.0.0.1:{gateway}", "--gateway-tls-cert", str(cert),
                     "--gateway-tls-key", str(key), "--tls-expiry-warn-days", "3",
                     "--tls-expiry-report-seconds", "1"], cwd)
    notice = f"Gateway TLS certificate {cert} expires soon (in "
    try:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.load_verify_locations(str(ca.cert))
        deadline = time.monotonic() + 20
        while True:
            try:
                connection = http.client.HTTPSConnection("127.0.0.1", gateway, timeout=5, context=context)
                connection.request("GET", "/health")
                if connection.getresponse().status == 200:
                    break
            except (OSError, ssl.SSLError):
                pass
            assert server.process.poll() is None, server.stderr()[-2000:]
            assert time.monotonic() < deadline, "the gateway without peer TLS did not become healthy"
            time.sleep(0.2)
        assert "TLS requires" not in server.stderr(), server.stderr()[-2000:]
        first = server.stderr().count(notice)
        assert first >= 1, server.stderr()[-2000:]
        time.sleep(2.5)
        periodic = server.stderr().count(notice)
        assert periodic >= first + 2, f"the report did not repeat ({first} then {periodic})"
        server.process.send_signal(signal.SIGHUP)
        deadline = time.monotonic() + 10
        while "Gateway TLS certificates reloaded\n" + notice not in server.stderr():  # reported after it
            assert time.monotonic() < deadline, server.stderr()[-2000:]
            time.sleep(0.1)
    finally:
        server.stop()


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-gateway-tls-"))
    servers = []
    try:
        ca = Authority(root, "gatewayca")
        server_identity = ca.issue("gateway", "IP:127.0.0.1")
        client_identity = ca.issue("client", None)
        crl = root / "gateway.crl"
        ca.write_crl(crl)
        ports = [free_port() for _ in range(3)]
        gateways = [free_port() for _ in range(3)]
        nodes = [arg for i, p in enumerate(ports, 1) for arg in ("--node", f"127.0.0.1:{p}:{i}")]
        members = [arg for i, g in enumerate(gateways, 1) for arg in ("--gateway-member", f"{i}=https://127.0.0.1:{g}")]
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            servers.append(Server([binary, "--server", "--id", str(i), *nodes, "--durable", "--initialize",
                                   "--election-timeout-ms", str(ELECTION_MS),
                                   "--gateway-listen", f"127.0.0.1:{gateways[i - 1]}", *members,
                                   "--gateway-tls-cert", str(server_identity[0]),
                                   "--gateway-tls-key", str(server_identity[1]),
                                   "--gateway-tls-ca", str(ca.cert), "--gateway-tls-crl", str(crl)], cwd))

        context = tls_client(ca.cert, client_identity)
        port = gateways[1]

        def connect():
            return http.client.HTTPSConnection("127.0.0.1", port, timeout=15, context=context)

        def call(connection, method, path, body=None):
            connection.request(method, path, body=None if body is None else json.dumps(body))
            response = connection.getresponse()
            return response.status, json.loads(response.read() or b"{}")

        deadline = time.monotonic() + 20
        while True:
            try:
                status, health = call(connect(), "GET", "/health")
                if status == 200:
                    break
            except (OSError, ssl.SSLError):
                pass
            assert time.monotonic() < deadline, "the TLS gateway did not become healthy"
            time.sleep(0.2)

        gw = connect()
        status, version = call(gw, "GET", "/version")
        assert status == 200 and version["etcdserver"] == "3.5.0", version
        for n in range(10):
            status, put = call(gw, "POST", "/v3/kv/put", {"key": b64("t/k"), "value": b64(str(n))})
            assert status == 200, put
            status, got = call(gw, "POST", "/v3/kv/range", {"key": b64("t/k"), "serializable": True})
            assert base64.b64decode(got["kvs"][0]["value"]).decode() == str(n), got
        # The same connection after it was idle.
        time.sleep(1.5)
        status, _ = call(gw, "GET", "/version")
        assert status == 200

        status, listed = call(gw, "POST", "/v3/cluster/member/list", {})
        assert sorted(m["clientURLs"][0] for m in listed["members"]) == \
            sorted(f"https://127.0.0.1:{g}" for g in gateways), listed

        # A watch over TLS.
        watcher = connect()
        watcher.request("POST", "/v3/watch", body=json.dumps({"create_request": {"key": b64("t/w")}}))
        stream = watcher.getresponse()
        assert json.loads(stream.readline())["result"].get("created") is True
        call(gw, "POST", "/v3/kv/put", {"key": b64("t/w"), "value": b64("seen")})
        event = json.loads(stream.readline())["result"]["events"][0]
        assert base64.b64decode(event["kv"]["value"]).decode() == "seen", event
        watcher.close()

        # No client certificate, and plaintext, are refused.
        try:
            bare = http.client.HTTPSConnection("127.0.0.1", port, timeout=5, context=tls_client(ca.cert))
            call(bare, "GET", "/version")
            raise AssertionError("a client without a certificate was served")
        except (ssl.SSLError, ConnectionError, http.client.HTTPException, OSError):
            pass
        try:
            plain = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            status, _ = call(plain, "GET", "/version")
            raise AssertionError(f"plaintext was served ({status})")
        except (ConnectionError, http.client.HTTPException, OSError, ValueError):
            pass

        def wait_log(text, count):
            deadline = time.monotonic() + 10
            while servers[1].stderr().count(text) < count:
                assert time.monotonic() < deadline, f"no {text!r} in the log"
                time.sleep(0.1)

        # SIGHUP reloads the revocation list: a revoked client is refused.
        revoked_identity = ca.issue("revoked", None)

        def served_to(identity):
            try:
                probe = http.client.HTTPSConnection("127.0.0.1", port, timeout=5, context=tls_client(ca.cert, identity))
                status, _ = call(probe, "GET", "/version")
                probe.close()
                return status == 200
            except (ssl.SSLError, ConnectionError, http.client.HTTPException, OSError):
                return False

        assert served_to(revoked_identity), "a client not yet revoked was refused"
        ca.revoke(revoked_identity[0])
        ca.write_crl(crl)
        servers[1].process.send_signal(signal.SIGHUP)
        wait_log("Gateway TLS certificates reloaded", 1)
        assert not served_to(revoked_identity), "a revoked client certificate was served"
        assert served_to(client_identity), "the revocation list refused a client that was not revoked"

        # SIGHUP reloads the gateway's certificate: a new one in the same files.
        def served_cert():
            probe = connect()
            call(probe, "GET", "/version")
            der = probe.sock.getpeercert(binary_form=True)
            probe.close()
            return der

        def file_cert():
            return ssl.PEM_cert_to_DER_cert(server_identity[0].read_text())

        assert served_cert() == file_cert()
        held = connect()
        assert call(held, "GET", "/version")[0] == 200
        old = file_cert()
        ca.issue("gateway", "IP:127.0.0.1")
        assert file_cert() != old
        servers[1].process.send_signal(signal.SIGHUP)
        wait_log("Gateway TLS certificates reloaded", 2)
        assert served_cert() == file_cert(), "a new connection still gets the old certificate"
        assert call(held, "GET", "/version")[0] == 200, "the open connection broke on reload"
        assert held.sock.getpeercert(binary_form=True) == old
        held.close()
        # A bad key keeps the current certificate.
        current = file_cert()
        server_identity[1].write_text("not a key\n")
        servers[1].process.send_signal(signal.SIGHUP)
        wait_log("Gateway TLS reload failed", 1)
        assert served_cert() == current
        assert servers[1].process.poll() is None

        # A connection that never sends its handshake does not hold up a stop.
        stalled = socket.create_connection(("127.0.0.1", port))
        time.sleep(0.3)
        started = time.monotonic()
        servers[1].process.terminate()
        code = servers[1].process.wait(timeout=20)
        took = time.monotonic() - started
        stalled.close()
        assert code == 0 and "Stopped" in servers[1].stderr(), (code, servers[1].stderr()[-2000:])
        assert took < 8, f"the stop took {took:.1f} s"
        expiry_report(binary, root, ca)
        print("kv gateway TLS: mutual TLS, keep-alive, watch, https members, refusals, revocation, reload, clean stop and expiry report OK")
    finally:
        for server in servers:
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
