"""A write through a follower's kv gateway, with the library's default timing.

With a 5000 ms election timeout and 2500 ms heartbeat (the library's defaults;
kv's own are etcd's 1000/100 ms, where the wait would hide), a put sent to a
follower answers once that follower has applied it. The leader tells followers
about a new commit index as soon as it moves, so this takes about one round
trip; were it left to the next heartbeat it would take up to 2.5 s. Five puts
must each answer within a second (by chance, at a 2.5 s heartbeat, about one
run in a hundred)."""
from smoke_kv_gateway import Gateway, Server, b64, unb64
from smoke_ports import free_port
from smoke_storage import initialize_if_new
import pathlib
import shutil
import sys
import tempfile
import time

PUTS = 5
LIMIT_S = 1.0


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-gateway-latency-"))
    servers = []
    try:
        ports = [free_port() for _ in range(3)]
        gateways = [free_port() for _ in range(3)]
        nodes = [arg for i, p in enumerate(ports, 1) for arg in ("--node", f"127.0.0.1:{p}:{i}")]
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            # The library's slow defaults, so a heartbeat's wait would show.
            servers.append(Server([binary, "--server", "--id", str(i), *nodes, "--durable",
                                   "--election-timeout-ms", "5000",
                                   "--gateway-listen", f"127.0.0.1:{gateways[i - 1]}",
                                   *initialize_if_new(cwd, i)], cwd))

        def leader():
            for i, server in enumerate(servers):
                if server.alive() and any(l.startswith("Leader, Term") for l in server.stderr[-50:]):
                    return i
            return None

        deadline = time.monotonic() + 60
        while leader() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        assert leader() is not None, "no leader"
        follower = (leader() + 1) % 3

        deadline = time.monotonic() + 30
        while True:
            try:
                status, _ = Gateway(gateways[follower]).post("/v3/kv/put", {"key": b64("lat/warm"), "value": b64("")})
                if status == 200:
                    break
            except OSError:
                pass
            assert time.monotonic() < deadline, "the follower's gateway does not take writes"
            time.sleep(0.2)

        gw = Gateway(gateways[follower])
        took = []
        for n in range(PUTS):
            started = time.monotonic()
            status, body = gw.post("/v3/kv/put", {"key": b64("lat/k"), "value": b64(str(n))})
            took.append(time.monotonic() - started)
            assert status == 200, body
            # Read your write on the same follower, served locally.
            status, got = gw.post("/v3/kv/range", {"key": b64("lat/k"), "serializable": True})
            assert status == 200 and unb64(got["kvs"][0]["value"]) == str(n), got
            time.sleep(0.3)
        summary = ", ".join(f"{t * 1000:.0f}" for t in took)
        assert max(took) < LIMIT_S, f"follower puts took {summary} ms"
        print(f"kv gateway follower writes at a 2500 ms heartbeat: {summary} ms OK")
    finally:
        for server in servers:
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
