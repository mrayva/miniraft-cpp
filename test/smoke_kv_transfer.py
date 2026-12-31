"""Leadership transfer: kv --admin transfer and the gateway's MoveLeader.

Three nodes with membership admin from 127.0.0.1. A transfer asked of a node
that is neither leader nor target is forwarded, and answers once the target
leads; the status then names it. A transfer to the current leader answers at
once, and one to an id that is no voter is refused. Removing the leader then
leaves no gap in writes through a staying node longer than 0.5 s, once any
leader lease a status call issued has ended. The gateway's
/v3/maintenance/transfer-leadership does the same, and a write still works
after each move.
"""
import pathlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time

from smoke_kv_gateway import Server, Gateway, b64, port


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-transfer-"))
    servers = []
    try:
        ports = [port() for _ in range(3)]
        gateways = [port() for _ in range(3)]
        nodes = [a for i, p in enumerate(ports, 1) for a in ("--node", f"127.0.0.1:{p}:{i}")]
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            args = [binary, "--server", "--id", str(i), *nodes, "--durable", "--initialize",
                    "--gateway-listen", f"127.0.0.1:{gateways[i - 1]}"]
            args += ["--membership-admin", "--membership-admin-from", "127.0.0.1"]
            servers.append(Server(args, cwd))

        def admin(node, *command, timeout=10):
            return subprocess.run([binary, "--admin", f"127.0.0.1:{ports[node - 1]}", *command,
                                   "--admin-timeout", str(timeout)],
                                  capture_output=True, text=True, timeout=60)

        def leader():
            for g in gateways:
                try:
                    status, body = Gateway(g).post("/v3/maintenance/status", {})
                    if status == 200 and int(body.get("leader", 0)):
                        return int(body["leader"])
                except OSError:
                    pass
            return 0

        def put(key):
            status, body = Gateway(gateways[0]).post("/v3/kv/put", {"key": b64(key), "value": b64("v")})
            assert status == 200, (status, body)

        deadline = time.monotonic() + 60
        while not leader():
            assert time.monotonic() < deadline, "no leader"
            time.sleep(0.2)
        put("before")

        # Through a node that is neither the leader nor the target (forwarded),
        # when such an admin node exists; node 3 refuses admin requests.
        old = leader()
        target = next(n for n in (1, 2, 3) if n != old)
        via = next(n for n in (1, 2, 3) if n not in (old, target))
        moved = admin(via, "transfer", str(target))
        assert moved.returncode == 0 and moved.stdout == f"leader {target}\n", moved
        assert leader() == target, (leader(), target)
        status, members = Gateway(gateways[target - 1]).post("/v3/maintenance/status", {})
        assert int(members["leader"]) == target, members
        put("after-admin")

        # To the leader itself: at once.
        again = admin(via, "transfer", str(target))
        assert again.returncode == 0 and again.stdout == f"leader {target}\n", again

        # An id that is no voter, through the leader and through a follower.
        # (smoke_kv_tls.py checks that a client without admin rights is refused.)
        for node in (target, via):
            refused = admin(node, "transfer", "9")
            assert refused.returncode == 1 and "refused:" in refused.stderr and "voter" in refused.stderr, refused
        assert leader() == target

        # The gateway's MoveLeader, asked of a follower.
        next_target = next(n for n in (1, 2, 3) if n != target)
        asked = next(n for n in (1, 2, 3) if n not in (target, next_target))
        status, body = Gateway(gateways[asked - 1]).post("/v3/maintenance/transfer-leadership",
                                                         {"targetID": str(next_target)})
        assert status == 200 and "header" in body, (status, body)
        assert leader() == next_target, (leader(), next_target)
        status, body = Gateway(gateways[0]).post("/v3/maintenance/transfer-leadership", {"targetID": "9"})
        assert status != 200 and "bad leader transferee" in body["error"], (status, body)
        status, body = Gateway(gateways[0]).post("/v3/maintenance/transfer-leadership", {})
        assert status != 200 and "bad leader transferee" in body["error"], (status, body)
        put("after-gateway")

        # Removing the leader: the configuration change hands leadership to a
        # remaining voter (TimeoutNow), so writes through a staying node do not
        # wait for an election timeout.
        removed = leader()
        staying = next(n for n in (1, 2, 3) if n != removed)
        # A status answered by the leader issues a leader lease, and a handover
        # waits for it to end (docs/leader-lease.md). leader() asks node 1
        # first, so when node 1 led, the removal waited out about 0.4 s of
        # lease. Wait out the lease the leader reports, so the gap measured is
        # the removal's own.
        status, info = Gateway(gateways[removed - 1]).post("/v3/maintenance/status", {})
        assert status == 200, (status, info)
        time.sleep(int(info.get("leaderLeaseRemainingMs", "0")) / 1000 + 0.05)
        stop = threading.Event()
        times = []

        def write():
            gateway, n = Gateway(gateways[staying - 1]), 0
            while not stop.is_set():
                try:
                    status, _ = gateway.post("/v3/kv/put", {"key": b64("gap"), "value": b64(str(n))})
                    n += 1
                    if status == 200:
                        times.append(time.monotonic())
                except OSError:
                    gateway = Gateway(gateways[staying - 1])

        writer = threading.Thread(target=write)
        writer.start()
        try:
            time.sleep(0.5)
            gone = admin(staying, "remove", str(removed))
            assert gone.returncode == 0 and "accepted target" in gone.stdout, gone
            time.sleep(2)
        finally:
            stop.set()
            writer.join()
        gap = max(b - a for a, b in zip(times, times[1:]))
        new_leader = leader()
        assert new_leader not in (0, removed), new_leader
        assert gap < 0.5, f"writes stopped for {gap:.2f} s while the leader was removed"
        print(f"kv leadership transfer: {old} -> {target} by kv --admin via node {via}, "
              f"{target} -> {next_target} by node {asked}'s gateway, removing leader {removed} "
              f"(longest write gap {gap * 1000:.0f} ms): ok")
    finally:
        for server in servers:
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
