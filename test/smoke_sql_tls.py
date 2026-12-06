"""A three-node SQL cluster over mutual TLS (sql --tls-*).

A write replicates through certificate-authenticated peer connections, and a
client needs a certificate from the cluster CA. Needs the openssl command line
tool."""
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import tempfile
sys.dont_write_bytecode = True
from smoke_kv_tls import Authority, CLUSTER, free_port, no_core, wait_for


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

        def flags(identity):
            return ["--tls-ca", str(ca.cert), "--tls-cert", str(identity[0]), "--tls-key", str(identity[1])]

        # Misconfiguration fails at startup.
        for bad in (["--tls-cert", "x"], ["--tls-cert", "x", "--tls-key", "y", "--tls-ca", "z", "--tls-cluster-id", "a/b"],
                    ["--tls-cert", "x", "--tls-cert", "y"]):
            result = subprocess.run([binary, "--server", "--id", "1", "--node", "127.0.0.1:1:1", *bad],
                                    capture_output=True, text=True, timeout=10, preexec_fn=no_core)
            assert result.returncode == 1, (bad, result)

        ports = {n: free_port() for n in (1, 2, 3)}
        nodes = [arg for n in ports for arg in ("--node", f"127.0.0.1:{ports[n]}:{n}")]
        children = {}
        with (root / "output.log").open("w+") as log:
            try:
                for n in ports:
                    children[n] = subprocess.Popen(
                        [binary, "--server", "--id", str(n), *nodes, "--durable",
                         *flags(node_certs[n]), "--tls-cluster-id", CLUSTER],
                        cwd=root, stdout=log, stderr=log, preexec_fn=no_core)

                def client(n, script, identity=client_identity, tls=True):
                    command = [binary, "--client", "--node", f"127.0.0.1:{ports[n]}:{n}"]
                    return subprocess.run(command + (flags(identity) if tls else []), input=script,
                                          capture_output=True, text=True, timeout=30, cwd=root, preexec_fn=no_core)

                def created():
                    return "commitIndex" in client(2, "create table t (a integer)\n").stdout
                wait_for(created, 40, "a committed write")
                assert "commitIndex" in client(1, "insert into t values (7)\n").stdout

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
                for n, child in children.items():
                    assert child.poll() is None, f"node {n} exited"
                # The test certificates last two days, inside the default warning window.
                log.flush()
                assert (root / "output.log").read_text().count("expires soon") == 3
                assert replicated(3)()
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
