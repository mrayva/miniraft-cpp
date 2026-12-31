"""A write to a node that knows no leader fails within --leader-wait-ms.

Three servers start; the two besides a follower are frozen with SIGSTOP,
which keeps their sockets open, as a network cut that drops packets does.
The follower starts pre-votes it cannot win and knows no leader. A write
through its gateway must be answered "leader changed" after the leader
wait (twice the 1000 ms election timeout), not after the 30 s request
timeout. Once the others resume, writes through it succeed again.
"""
from smoke_kv_gateway import Gateway, Server, b64
from smoke_ports import free_port
from smoke_storage import initialize_if_new
import os
import pathlib
import shutil
import signal
import sys
import tempfile
import time


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-leader-wait-"))
    servers = {}
    frozen = []
    try:
        ports = {i: free_port() for i in (1, 2, 3)}
        gateways = {i: free_port() for i in (1, 2, 3)}
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            servers[i] = Server([binary, "--server", "--id", str(i), "--durable",
                                 *[a for j in (1, 2, 3) for a in ("--node", f"127.0.0.1:{ports[j]}:{j}")],
                                 "--election-timeout-ms", "1000", "--heartbeat-ms", "100",
                                 "--gateway-listen", f"127.0.0.1:{gateways[i]}",
                                 *initialize_if_new(cwd, i)], cwd)

        def put(i, key):
            began = time.monotonic()
            status, body = Gateway(gateways[i]).post("/v3/kv/put", {"key": b64(key), "value": b64("v")})
            return status, body, time.monotonic() - began

        # A follower that has written through its leader.
        deadline = time.monotonic() + 30
        follower = None
        while follower is None:
            assert time.monotonic() < deadline, "no leader"
            for i in (1, 2, 3):
                try:
                    status, info = Gateway(gateways[i]).post("/v3/maintenance/status", {})
                except OSError:
                    continue
                leader = int(info.get("leader", "0")) if status == 200 else 0
                if leader and leader != i and put(i, "before")[0] == 200:
                    follower = i
                    break
            else:
                time.sleep(0.2)

        for i in (1, 2, 3):
            if i != follower:
                os.kill(servers[i].process.pid, signal.SIGSTOP)
                frozen.append(i)
        # Past an election timeout or two the follower is a candidate.
        time.sleep(3)
        status, body, took = put(follower, "cut")
        assert status == 503 and "leader changed" in str(body), (status, body)
        # The leader wait is 2 s; allow for ticks and a slow runner.
        assert 1.5 <= took < 8, f"answered after {took:.1f} s"

        for i in frozen:
            os.kill(servers[i].process.pid, signal.SIGCONT)
        frozen.clear()
        deadline = time.monotonic() + 30
        while (result := put(follower, "after"))[0] != 200:
            assert time.monotonic() < deadline, f"no write after the others resumed: {result}"
            time.sleep(0.2)
        print(f"kv leader wait: a leaderless write failed after {took:.1f} s; writes resumed OK")
    finally:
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
