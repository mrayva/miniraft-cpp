"""kv --admin when the reply to a membership change is lost, against a real cluster.

A TCP proxy sits between the admin client and node 1. It can pass everything, forward a
change and drop its reply (the change commits, the client times out: exit 3), or drop the
change itself (nothing commits: exit 4). Usage: smoke_kv_admin_lost_reply.py <kv>."""
from smoke_storage import initialize_if_new
import os
import pathlib
import socket
import struct
import subprocess
import sys
import tempfile
import threading

from smoke_kv_tls import free_port, no_core, wait_for

MEMBERSHIP, STATUS = 16, 32


# stdbuf preloads a library, which an AddressSanitizer build must be told to allow.
NODE_ENV = dict(os.environ, ASAN_OPTIONS=":".join(filter(None, [os.environ.get("ASAN_OPTIONS"), "verify_asan_link_order=0"])))


def read(conn, size):
    data = b""
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise ConnectionError
        data += chunk
    return data


class Proxy:
    def __init__(self, target_port):
        self.mode = "pass"
        self.held = []
        self.target = ("127.0.0.1", target_port)
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                conn, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self.handle, args=(conn,), daemon=True).start()

    def handle(self, conn):
        try:
            header = read(conn, 16)
            _, length, flags, _ = struct.unpack("<4I", header)
            request = header + read(conn, length - 16)
            change = bool(flags & MEMBERSHIP) and not flags & STATUS
            if change and self.mode == "drop_request":
                self.held.append(conn)
                return
            with socket.create_connection(self.target, timeout=30) as upstream:
                upstream.sendall(request)
                prefix = read(upstream, 8)
                reply = prefix + read(upstream, struct.unpack("<2I", prefix)[1] - 8)
            if change and self.mode == "drop_reply":
                self.held.append(conn)  # The node answered; the client never hears it.
                return
            conn.sendall(reply)
            conn.close()
        except (OSError, ConnectionError):
            conn.close()


def main():
    kv = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-admin-lost-") as directory:
        root = pathlib.Path(directory)
        ports = {n: free_port() for n in (1, 2, 3)}
        children = {}
        proxy = Proxy(ports[1])

        def admin(port, *args, timeout=3):
            return subprocess.run([kv, "--admin", f"127.0.0.1:{port}", *args, "--admin-timeout", str(timeout)],
                                  capture_output=True, text=True, timeout=120, cwd=root, preexec_fn=no_core)

        def status():
            result = admin(ports[1], "status")
            return result.stdout if result.returncode == 0 else ""

        try:
            for n in (1, 2, 3):
                (root / f"node{n}").mkdir()
                log = (root / f"node{n}" / "output.log").open("a+")
                children[n] = subprocess.Popen(
                    ["stdbuf", "-oL", kv, "--server", "--id", str(n), "--durable", *initialize_if_new(root / f"node{n}", n), "--membership-admin",
                     "--membership-admin-from", "127.0.0.1",
                     *[a for m in (1, 2, 3) for a in ("--node", f"127.0.0.1:{ports[m]}:{m}")]],
                    cwd=root / f"node{n}", stdout=log, stderr=log, env=NODE_ENV, preexec_fn=no_core)
            wait_for(lambda: "configuration 0 1,2,3\n" in status() and "leader 0" not in status(), 60,
                     "a settled three-node cluster")

            # The change commits but its reply is lost: the client finds it and exits 3.
            proxy.mode = "drop_reply"
            result = admin(proxy.port, "remove", "3")
            assert result.returncode == 3, result
            assert "timed out after 3 s waiting for a reply" in result.stderr, result
            assert "the change is committed (target index" in result.stderr, result
            wait_for(lambda: "target " in status() and " 1,2\n" in status(), 30, "the removal to be visible in status")

            # The change never reaches the node: nothing commits and the client exits 4.
            before = status()
            proxy.mode = "drop_request"
            result = admin(proxy.port, "add", "3", f"127.0.0.1:{ports[3]}")
            assert result.returncode == 4, result
            assert "no such change is committed yet" in result.stderr, result
            assert status().split("target ")[1] == before.split("target ")[1], (before, status())

            # And with the proxy passing everything the same request goes through.
            proxy.mode = "pass"
            result = admin(proxy.port, "add", "3", f"127.0.0.1:{ports[3]}", timeout=60)
            assert result.returncode == 0 and "accepted target 1 2 3" in result.stdout, result
            wait_for(lambda: "configuration " in status() and " 1,2,3\n" in status(), 60, "node 3 to be a voter again")
        finally:
            for child in children.values():
                child.send_signal(15)
            for child in children.values():
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    child.kill()
    print("kv admin lost reply: ok")


if __name__ == "__main__":
    main()
