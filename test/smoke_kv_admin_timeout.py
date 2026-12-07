"""kv --admin against a node that accepts a connection and never answers.

The whole command is bounded by --admin-timeout: a hung reply, a hung TLS
handshake and a move (which retries) all end with "timed out after N s waiting
for ...", and a refused connection still says so. Usage: smoke_kv_admin_timeout.py <kv>."""
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from smoke_kv_tls import Authority, CLUSTER, free_port, no_core


def run(kv, *args):
    started = time.monotonic()
    result = subprocess.run([kv, "--admin", *args], capture_output=True, text=True, timeout=60,
                            preexec_fn=no_core)
    return result, time.monotonic() - started


def main():
    kv = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-admin-timeout-") as directory:
        root = pathlib.Path(directory)
        # The kernel completes the handshake of a listening socket nobody accepts from.
        hung = socket.socket()
        hung.bind(("127.0.0.1", 0))
        hung.listen(8)
        server = f"127.0.0.1:{hung.getsockname()[1]}"
        try:
            for args in (["status"], ["move", "3", "127.0.0.1:9"]):
                result, took = run(kv, server, *args, "--admin-timeout", "2")
                assert result.returncode == 1 and "timed out after 2 s waiting for a reply" in result.stderr, (args, result)
                assert 1.5 <= took < 8, (args, took)

            if shutil.which("openssl"):
                ca = Authority(root, "ca")
                admin = ca.issue("ops", f"URI:miniraft://{CLUSTER}/admin/ops")
                result, took = run(kv, server, "status", "--admin-timeout", "2", "--tls-ca", str(ca.cert),
                                   "--tls-cert", str(admin[0]), "--tls-key", str(admin[1]))
                assert result.returncode == 1 and "timed out after 2 s waiting for the TLS handshake" in result.stderr, result
                assert 1.5 <= took < 8, took

            # A closed port is still reported as refused, at once.
            result, took = run(kv, f"127.0.0.1:{free_port()}", "status", "--admin-timeout", "2")
            assert result.returncode == 1 and "Connection refused" in result.stderr and took < 1.5, (result, took)
        finally:
            hung.close()
    print("kv admin timeout: ok")


if __name__ == "__main__":
    main()
