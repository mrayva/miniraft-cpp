"""A leader redials a voter whose connection silently stopped delivering.

Three servers; node 3 reaches node 1 through a proxy, the others connect
directly. Once node 3 leads and node 1 has caught up, the proxy turns the
open connection into a black hole: it closes its side towards node 1 but
keeps node 3's side open, reading and discarding what node 3 sends. That
is what a Windows port proxy did after a close was lost in a network cut:
node 3's writes succeed, node 1 hears nothing, and neither side errors.

Node 1 then cannot win an election (node 2 still hears node 3), so before
--peer-silence-ms it stayed behind until the next leader change. Now the
leader shuts the silent connection down after the peer silence timeout
(5 s here, the default) and dials again through the proxy, whose new
connections pass, and node 1 catches up.
"""
from smoke_kv_gateway import Gateway, Server, b64
from smoke_ports import free_port
import pathlib
import shutil
import socket
import sys
import tempfile
import threading
import time


class Proxy:
    """Forwards each connection both ways until blackhole() is called."""

    def __init__(self, target_port):
        self.target = ("127.0.0.1", target_port)
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        self.lock = threading.Lock()
        self.live = []          # (client, upstream, state) of passing connections
        self.swallowed = 0      # bytes discarded from black-holed connections
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            # Node 1 may not listen yet: retry rather than close node 3's
            # connection, whose failed probe would put it in legacy fallback.
            upstream = None
            for _ in range(100):
                try:
                    upstream = socket.create_connection(self.target, timeout=5)
                    upstream.settimeout(None)
                    break
                except OSError:
                    time.sleep(0.1)
            if upstream is None:
                client.close()
                continue
            state = {"hole": False}
            with self.lock:
                self.live.append((client, upstream, state))
            threading.Thread(target=self.pump, args=(client, upstream, state, True), daemon=True).start()
            threading.Thread(target=self.pump, args=(upstream, client, state, False), daemon=True).start()

    def pump(self, source, sink, state, from_client):
        while True:
            try:
                data = source.recv(65536)
            except OSError:
                data = b""
            if not data:
                if not state["hole"]:
                    for s in (source, sink):
                        try:
                            s.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                return
            if state["hole"]:
                if from_client:
                    with self.lock:
                        self.swallowed += len(data)
                continue
            try:
                sink.sendall(data)
            except OSError:
                return

    def blackhole(self):
        """Close every open connection towards the target, keep the client side open."""
        with self.lock:
            holes = list(self.live)
            self.live.clear()
        for _, upstream, state in holes:
            state["hole"] = True
            try:
                upstream.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        return len(holes)


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-silent-peer-"))
    servers = {}
    try:
        ports = {i: free_port() for i in (1, 2, 3)}
        gateways = {i: free_port() for i in (1, 2, 3)}
        proxy = Proxy(ports[1])
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            # Only node 3 reaches node 1 through the proxy.
            addresses = {j: ports[j] for j in (1, 2, 3)}
            if i == 3:
                addresses[1] = proxy.port
            servers[i] = Server([binary, "--server", "--id", str(i), "--durable", "--initialize",
                                 *[a for j in (1, 2, 3) for a in ("--node", f"127.0.0.1:{addresses[j]}:{j}")],
                                 "--election-timeout-ms", "1000", "--heartbeat-ms", "100",
                                 "--gateway-listen", f"127.0.0.1:{gateways[i]}",
                                 "--membership-admin", "--membership-admin-from", "127.0.0.1"], cwd)

        def status(i):
            try:
                code, body = Gateway(gateways[i]).post("/v3/maintenance/status", {})
            except OSError:
                return {}
            return body if code == 200 else {}

        def leader():
            for i in (1, 2, 3):
                found = int(status(i).get("leader", 0))
                if found:
                    return found
            return 0

        def put(key):
            code, body = Gateway(gateways[3]).post("/v3/kv/put", {"key": b64(key), "value": b64("v")})
            assert code == 200, (code, body)

        def index(i):
            return int(status(i).get("raftIndex", 0))

        def wait(what, predicate, seconds):
            deadline = time.monotonic() + seconds
            while not predicate():
                assert time.monotonic() < deadline, what
                time.sleep(0.1)

        wait("no leader", leader, 60)
        if leader() != 3:
            code, body = Gateway(gateways[leader()]).post("/v3/maintenance/transfer-leadership",
                                                          {"targetID": "3"})
            assert code == 200, (code, body)
        wait("node 3 did not take over", lambda: int(status(3).get("leader", 0)) == 3, 30)
        put("before")
        wait("node 1 did not catch up before the black hole", lambda: index(1) >= index(3), 30)
        # Node 3's newest connection to node 1 must have answered its probe:
        # one in legacy fallback is redialled after 5 s anyway, which would
        # hide whether the silence check did it.
        def probed():
            events = [line for line in servers[3].stdout + servers[3].stderr
                      if "probe to 1 " in line or " to 1 skips" in line or "fallback to 1 " in line]
            return bool(events) and "Capability probe to 1 answered" in events[-1]
        wait("node 3's connection to node 1 never finished its capability probe", probed, 30)

        holes = proxy.blackhole()
        assert holes >= 1, "node 3 had no connection to node 1 through the proxy"
        cut = time.monotonic()
        for n in range(20):
            put(f"during-{n}")
        target = index(3)
        time.sleep(1.5)
        assert index(1) < target, "node 1 caught up although node 3's connection to it was black-holed"

        wait("node 1 never caught up: the leader did not redial its silent connection",
             lambda: index(1) >= target, 30)
        took = time.monotonic() - cut
        # The timeout is 5 s; allow for the redial, a probe and a slow runner.
        assert took < 20, f"node 1 caught up only after {took:.1f} s"
        log = "\n".join(servers[3].stdout + servers[3].stderr)
        assert "Peer 1 answered nothing for 5000 ms or more" in log, log[-3000:]
        put("after")
        print(f"kv silent peer: node 1 caught up {took:.1f} s after its connection from node 3 "
              f"went silent ({holes} black-holed, {proxy.swallowed} bytes swallowed)")
    finally:
        for server in servers.values():
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
