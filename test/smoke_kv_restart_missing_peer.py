"""A voter restarted with a --node list that lacks a member added later
(kv --admin add) still reaches that member.

Nodes 1-3 start with --node entries for 1-3; node 4 joins as a learner and
`kv --admin add` makes it a voter. Node 1 restarts with its original --node
list, so its recovered configuration names voter 4 without a peer entry: kv
stands in an unreachable node, and the committed membership target's
endpoint for 4 must replace it. Then `remove 3` and node 3 stops: writes go
on through node 4's gateway, and the restarted node 1 does not repeat its
registration error every tick.
"""
from smoke_kv_gateway import Gateway, Server, b64, unb64
from smoke_ports import free_port
from smoke_storage import initialize_if_new
import http.client
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-missing-peer-"))
    servers = {}
    try:
        ports = {i: free_port() for i in (1, 2, 3, 4)}
        gateways = {i: free_port() for i in (1, 2, 3, 4)}

        def node_args(ids):
            return [arg for i in ids for arg in ("--node", f"127.0.0.1:{ports[i]}:{i}")]

        def start(i, ids, *extra):
            cwd = root / f"node{i}"
            cwd.mkdir(exist_ok=True)
            servers[i] = Server([binary, "--server", "--id", str(i), *node_args(ids), "--durable",
                                 "--membership-admin", "--membership-admin-from", "127.0.0.1",
                                 "--election-timeout-ms", "1000", "--heartbeat-ms", "100",
                                 "--gateway-listen", f"127.0.0.1:{gateways[i]}",
                                 *extra, *initialize_if_new(cwd, i)], cwd)

        def admin(i, *args):
            result = subprocess.run([binary, "--admin", f"127.0.0.1:{ports[i]}", *args],
                                    capture_output=True, text=True, timeout=60)
            return result.returncode, result.stdout + result.stderr

        def put_through(i, key, value, within):
            deadline = time.monotonic() + within
            last = None
            while time.monotonic() < deadline:
                try:
                    status, body = Gateway(gateways[i]).post("/v3/kv/put", {"key": b64(key), "value": b64(value)})
                    if status == 200:
                        return
                    last = body
                except OSError as error:
                    last = error
                time.sleep(0.2)
            raise AssertionError(f"no write through node {i}'s gateway: {last!r}")

        def admin_until(i, *args):
            deadline = time.monotonic() + 30
            while True:
                code, out = admin(i, *args)
                if code == 0 and "accepted" in out:
                    return out
                assert time.monotonic() < deadline, f"admin {args}: {out}"
                time.sleep(0.5)

        def wait_settled(i, voters):
            # Accepted is not settled: remove goes through a joint
            # configuration, which also needs a majority of the old voters.
            deadline = time.monotonic() + 30
            while True:
                code, out = admin(i, "status")
                if code == 0 and any(line.split() and line.split()[0] == "configuration" and
                                     len(line.split()) == 3 and line.split()[2] == voters
                                     for line in out.splitlines()):
                    return
                assert time.monotonic() < deadline, f"voters {voters} not settled: {out}"
                time.sleep(0.5)

        for i in (1, 2, 3):
            start(i, (1, 2, 3))
        put_through(1, "m/before", "1", 30)
        start(4, (1, 2, 3, 4), "--learner", "4")
        admin_until(1, "add", "4", f"127.0.0.1:{ports[4]}")
        put_through(4, "m/added", "1", 30)

        # Node 1 restarts with its original peer list, without node 4.
        servers[1].stop()
        start(1, (1, 2, 3))
        put_through(1, "m/restarted", "1", 30)

        admin_until(1, "remove", "3")
        servers[3].stop()
        put_through(4, "m/after", "ok", 30)
        status, got = Gateway(gateways[1]).post("/v3/kv/range", {"key": b64("m/after")})
        assert status == 200 and unb64(got["kvs"][0]["value"]) == "ok", got
        # A stop of node 2 leaves 1 and 4: they must reach each other. Until
        # the stable {1, 2, 4} commits, the joint configuration also needs
        # three of the old voters 1-4, and 1 and 4 alone could never elect a
        # leader (CI, 2026-12-27 and 2026-12-29).
        wait_settled(1, "1,2,4")
        servers[2].stop()
        put_through(4, "m/pair", "ok", 30)
        errors = sum("cannot register peer" in line for line in servers[1].stderr)
        assert errors <= 1, f"node 1 logged its registration error {errors} times"
        print("kv restart with a peer list lacking an added member: endpoint replaced, writes go on OK")
    except BaseException:
        # Who led, in which term, and whether node 1 ever reached node 4.
        for i, server in sorted(servers.items()):
            print(f"--- node {i} ({'running' if server.alive() else 'stopped'})", file=sys.stderr)
            try:
                print(Gateway(gateways[i]).post("/v3/maintenance/status", {}), file=sys.stderr)
            except (OSError, http.client.HTTPException, ValueError) as error:
                print(f"status: {error!r}", file=sys.stderr)
            lines = server.stdout + server.stderr
            states = [line for line in lines if ", Term: " in line]
            # From the whole log: how each node learned of the others, node 1's
            # stand-in for node 4 above all.
            peers = [line for line in lines if any(mark in line for mark in (
                "stays unreachable", "Membership", "cannot register", "moved to", "Connecting",
                "Connected", "Reloaded"))]
            print(f"  {len(lines)} lines; peer lines:", file=sys.stderr)
            for line in peers[-60:]:
                print(f"  {line}", file=sys.stderr)
            print("  last lines:", file=sys.stderr)
            for line in states[-5:] + [line for line in lines if ", Term: " not in line and
                                       "Not connected" not in line][-80:]:
                print(line, file=sys.stderr)
        raise
    finally:
        for server in servers.values():
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
