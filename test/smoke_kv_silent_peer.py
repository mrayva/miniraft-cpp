"""A node redials a peer connection that silently stopped delivering.

Three servers; one connection between node 3, the leader, and node 1 goes
through a proxy, the others are direct. Once node 3 leads and node 1 has
caught up, the proxy turns that open connection into a black hole: it
closes its side towards the far node but keeps the near side open, reading
and discarding what arrives. That is what a Windows port proxy did after a
close was lost in a network cut: writes succeed, nothing arrives, and
neither side errors.

leader (the default): node 3's connection to node 1 goes silent, so node 1
hears nothing. It cannot win an election (node 2 still hears node 3), so it
stayed behind until the next leader change. Now node 3 redials it once node
1 has answered nothing for the peer silence timeout (5 s here, the default).

follower: node 1's connection to node 3 goes silent, so node 1 keeps getting
entries but its answers are lost and node 3 keeps resending from what it
last heard. Node 1 now redials once node 3 has resent from below what node 1
acknowledged for the peer silence timeout.

freeze: no black hole; node 1 is stopped for 12 s. Node 3 resets its silent
connection once, and the replacement's probe times out while node 1 is
still stopped. Node 3 must then wait the whole timeout again, in which node
1 answers that probe late, rather than reset the connection at once and
fall back to a connection without a probe.
"""
from smoke_kv_gateway import Gateway, Server, b64
from smoke_ports import free_port
import os
import pathlib
import re
import signal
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
    direction = sys.argv[2] if len(sys.argv) > 2 else "leader"
    assert direction in ("leader", "follower", "freeze"), direction
    # The node whose outbound connection goes through the proxy, and its peer.
    near, far = (1, 3) if direction == "follower" else (3, 1)
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-silent-peer-"))
    servers = {}
    stop = threading.Event()
    frozen = []
    try:
        ports = {i: free_port() for i in (1, 2, 3)}
        gateways = {i: free_port() for i in (1, 2, 3)}
        proxy = Proxy(ports[far])
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            addresses = {j: ports[j] for j in (1, 2, 3)}
            if i == near:
                addresses[far] = proxy.port
            servers[i] = Server([binary, "--server", "--id", str(i), "--durable", "--initialize",
                                 *[a for j in (1, 2, 3) for a in ("--node", f"127.0.0.1:{addresses[j]}:{j}")],
                                 "--election-timeout-ms", "1000", "--heartbeat-ms", "100",
                                 "--gateway-listen", f"127.0.0.1:{gateways[i]}",
                                 "--membership-admin", "--membership-admin-from", "127.0.0.1"], cwd)

        def log(i):
            return servers[i].stdout + servers[i].stderr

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

        def leader_match(peer):
            """Node 3's MatchIndex for peer, from its newest status line."""
            for line in reversed(log(3)):
                found = re.search(r"Leader, .*MatchIndex: (.*?) NextIndex", line)
                if found:
                    return dict(map(int, pair.split(":")) for pair in found.group(1).split()).get(peer, 0)
            return 0

        # What node 1 has from node 3's point of view: its own commit index
        # when node 1 hears nothing; node 3's MatchIndex when node 3 does not
        # hear node 1, since node 1 then still commits what it receives.
        progress = (lambda: leader_match(1)) if direction == "follower" else (lambda: index(1))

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
        wait("node 1 did not catch up before the black hole", lambda: progress() >= index(3), 30)
        # The near node's newest connection to the far one must have answered
        # its probe: one in legacy fallback is redialled after 5 s anyway,
        # which would hide whether the silence check did it.
        def probed():
            events = [line for line in log(near) if f"probe to {far} " in line or
                      f" to {far} skips" in line or f"fallback to {far} " in line]
            return bool(events) and f"Capability probe to {far} answered" in events[-1]
        wait(f"node {near}'s connection to node {far} never finished its capability probe", probed, 30)

        if direction == "freeze":
            # Long enough for node 3 to reset its silent connection to node 1
            # (5 s) and for the replacement's probe to time out (5 s more)
            # while node 1 is still stopped. The replacement then gets the
            # whole timeout again, in which node 1 answers its probe late;
            # it used to be reset at once, and the next one skipped its probe.
            before = len(log(3))
            os.kill(servers[1].process.pid, signal.SIGSTOP)
            frozen.append(1)
            time.sleep(12)
            os.kill(servers[1].process.pid, signal.SIGCONT)
            frozen.clear()
            thawed = time.monotonic()
            for n in range(5):
                put(f"after-freeze-{n}")
            target = index(3)
            wait("node 1 did not catch up after the freeze", lambda: index(1) >= target, 30)
            took = time.monotonic() - thawed
            # Room for a wrongly repeated reset and its legacy fallback.
            time.sleep(6)
            lines = log(3)[before:]
            resets = [line for line in lines if "Peer 1 answered nothing" in line]
            fallback = [line for line in lines if " to 1 skips" in line or "fallback to 1 " in line]
            assert len(resets) == 1 and not fallback, "\n".join(lines)[-4000:]
            late = any("Capability probe to 1 answered" in line for line in lines)
            assert late, "node 1 never answered the replacement connection's probe"
            print(f"kv silent peer (freeze): node 1 caught up {took:.1f} s after a 12 s freeze ended, "
                  f"with one reset, its probe answered late and no legacy fallback")
            return

        holes = proxy.blackhole()
        assert holes >= 1, f"node {near} had no connection to node {far} through the proxy"
        cut = time.monotonic()
        for n in range(20):
            put(f"during-{n}")
        target = index(3)

        # Keep writes in flight: a leader resends from what it last heard
        # only when a batch goes unanswered.
        def writer():
            n = 0
            while not stop.is_set():
                try:
                    put(f"later-{n}")
                except (AssertionError, OSError):
                    pass
                n += 1
                time.sleep(0.2)
        threading.Thread(target=writer, daemon=True).start()
        time.sleep(1.5)
        assert progress() < target, "node 1 caught up although its link was black-holed"

        wait(f"node 1 never caught up: node {near} did not redial its silent connection",
             lambda: progress() >= target, 40)
        took = time.monotonic() - cut
        # The timeout is 5 s, after the leader's 2 s RPC timeout for a
        # follower; allow for the redial, a probe and a slow runner.
        assert took < 25, f"node 1 caught up only after {took:.1f} s"
        expected = ("Peer 1 answered nothing for 5000 ms or more" if direction == "leader"
                    else "Leader 3 has missed this node's answers for 5000 ms or more")
        assert expected in "\n".join(log(near)), "\n".join(log(near))[-3000:]
        stop.set()
        put("after")
        print(f"kv silent peer ({direction}): node 1 caught up {took:.1f} s after node {near}'s "
              f"connection to node {far} went silent ({holes} black-holed, {proxy.swallowed} bytes swallowed)")
    finally:
        stop.set()
        for i in frozen:
            try:
                os.kill(servers[i].process.pid, signal.SIGCONT)
            except OSError:
                pass
        for server in servers.values():
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
