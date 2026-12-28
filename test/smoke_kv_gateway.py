"""The etcd v3 JSON gateway on a live three-node cluster (docs/kv-gateway.md).

Puts, ranges, deletes and transactions in etcd's JSON form through a
follower's gateway, with keep-alive connections, read-your-writes on that
follower, etcd's error bodies, and a gateway that keeps answering after the
leader dies.
"""
from smoke_storage import initialize_if_new
import base64
import http.client
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from smoke_ports import free_port as port

ELECTION_MS = 1000


def b64(text):
    return base64.b64encode(text.encode()).decode()


def unb64(text):
    return base64.b64decode(text).decode()


class Server:
    def __init__(self, args, cwd):
        self.process = subprocess.Popen(args, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, text=True, bufsize=1)
        self.stdout, self.stderr = [], []
        for stream, out in ((self.process.stdout, self.stdout), (self.process.stderr, self.stderr)):
            threading.Thread(target=lambda s=stream, o=out: [o.append(l.rstrip("\n")) for l in s], daemon=True).start()

    def alive(self):
        return self.process.poll() is None

    def stop(self):
        if self.alive():
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


class Gateway:
    """One keep-alive HTTP connection to a node's gateway."""

    def __init__(self, port):
        self.connection = http.client.HTTPConnection("127.0.0.1", port, timeout=15)

    def call(self, method, path, body=None):
        payload = None if body is None else json.dumps(body)
        self.connection.request(method, path, body=payload, headers={"Content-Type": "application/json"})
        response = self.connection.getresponse()
        return response.status, json.loads(response.read() or b"{}")

    def post(self, path, body):
        return self.call("POST", path, body)


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-gateway-"))
    servers = []
    try:
        ports = [port() for _ in range(3)]
        gateways = [port() for _ in range(3)]
        nodes = [arg for i, p in enumerate(ports, 1) for arg in ("--node", f"127.0.0.1:{p}:{i}")]
        for i in (1, 2, 3):
            cwd = root / f"node{i}"
            cwd.mkdir()
            servers.append(Server([binary, "--server", "--id", str(i), *nodes, "--durable",
                                   "--election-timeout-ms", str(ELECTION_MS),
                                   "--gateway-listen", f"127.0.0.1:{gateways[i - 1]}",
                                   *[arg for j, g in enumerate(gateways, 1)
                                     for arg in ("--gateway-member", f"{j}=http://127.0.0.1:{g}")],
                                   *initialize_if_new(cwd, i)], cwd))

        def leader():
            for i, server in enumerate(servers):
                if server.alive() and any(l.startswith("Leader, Term") for l in server.stderr[-50:]):
                    return i
            return None

        deadline = time.monotonic() + 20
        while leader() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        old = leader()
        assert old is not None, "no leader"
        follower = (old + 1) % 3

        deadline = time.monotonic() + 20
        while True:
            try:
                status, version = Gateway(gateways[follower]).call("GET", "/version")
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)
        assert status == 200 and version == {"etcdserver": "3.5.0", "etcdcluster": "3.5.0"}, version

        gw = Gateway(gateways[follower])
        status, health = gw.call("GET", "/health")
        assert status == 200 and health["health"] == "true", health

        # What Patroni asks first: the members' client URLs, the status, and a
        # login that tells it authentication is off.
        status, members = gw.post("/v3/cluster/member/list", {"linearizable": True})
        assert status == 200, members
        urls = sorted(m["clientURLs"][0] for m in members["members"])
        assert urls == sorted(f"http://127.0.0.1:{g}" for g in gateways), members
        status, info = gw.post("/v3/maintenance/status", {})
        assert status == 200 and info["leader"] == str(old + 1) and int(info["raftIndex"]) > 0, info
        # Only the leader reports a lease (zero is left out, as etcd does).
        assert "leaderLeaseRemainingMs" not in info, info
        lease_ms = 0
        deadline = time.monotonic() + 10
        while lease_ms == 0 and time.monotonic() < deadline:
            status, leader_info = Gateway(gateways[old]).post("/v3/maintenance/status", {})
            assert status == 200, leader_info
            lease_ms = int(leader_info.get("leaderLeaseRemainingMs", "0"))
        assert 0 < lease_ms <= 1000, leader_info
        status, auth = gw.post("/v3/auth/authenticate", {"name": "patroni", "password": "x"})
        assert status == 400 and auth["code"] == 9, auth

        # Read-your-writes through the follower on one keep-alive connection.
        for n in range(20):
            status, put = gw.post("/v3/kv/put", {"key": b64("g/counter"), "value": b64(str(n))})
            assert status == 200, put
            status, got = gw.post("/v3/kv/range", {"key": b64("g/counter"), "serializable": True})
            assert status == 200, got
            kv = got["kvs"][0]
            assert unb64(kv["value"]) == str(n) and kv["mod_revision"] == put["header"]["revision"], (put, got)

        # Patroni's initialize: create only if absent.
        create = {"compare": [{"key": b64("g/initialize"), "target": "CREATE", "create_revision": "0"}],
                  "success": [{"request_put": {"key": b64("g/initialize"), "value": b64("sys-id")}}],
                  "failure": [{"request_range": {"key": b64("g/initialize")}}]}
        status, first = gw.post("/v3/kv/txn", create)
        assert status == 200 and first.get("succeeded") is True, first
        status, second = gw.post("/v3/kv/txn", create)
        assert status == 200 and "succeeded" not in second, second
        held = second["responses"][0]["response_range"]["kvs"][0]
        assert unb64(held["value"]) == "sys-id", second

        # Patroni's update_leader shape: the outer compare on the lease fails,
        # the nested txn moves the key if it still holds our value.
        nested = {"compare": [{"key": b64("g/initialize"), "target": "LEASE", "lease": "7"}],
                  "failure": [{"request_txn": {
                      "compare": [{"key": b64("g/initialize"), "target": "VALUE", "value": b64("sys-id")}],
                      "success": [{"request_put": {"key": b64("g/initialize"), "value": b64("moved")}}]}}]}
        status, moved = gw.post("/v3/kv/txn", nested)
        assert status == 200 and "succeeded" not in moved, moved
        assert moved["responses"][0]["response_txn"]["succeeded"] is True, moved
        status, got = gw.post("/v3/kv/range", {"key": b64("g/initialize"), "serializable": True})
        assert unb64(got["kvs"][0]["value"]) == "moved", got

        status, prefix = gw.post("/v3/kv/range", {"key": b64("g/"), "range_end": b64("g0"), "keys_only": True})
        assert [unb64(kv["key"]) for kv in prefix["kvs"]] == ["g/counter", "g/initialize"], prefix
        # Inside a txn, ranges sort and filter in the gateway as plain ones do.
        sorted_range = {"key": b64("g/"), "range_end": b64("g0"), "keys_only": True,
                        "sort_order": "DESCEND", "sort_target": "MOD"}
        status, txn = gw.post("/v3/kv/txn", {"success": [
            {"request_range": sorted_range},
            {"request_range": dict(sorted_range, limit=1)},
            {"request_txn": {"success": [{"request_range": dict(sorted_range, sort_order="ASCEND")}]}}]})
        ranges = [r["response_range"] for r in txn["responses"][:2]]
        ranges.append(txn["responses"][2]["response_txn"]["responses"][0]["response_range"])
        assert status == 200 and [[unb64(kv["key"]) for kv in r["kvs"]] for r in ranges] == [
            ["g/initialize", "g/counter"], ["g/initialize"], ["g/counter", "g/initialize"]], txn
        assert ranges[1]["more"] and ranges[1]["count"] == "2", txn

        status, removed = gw.post("/v3/kv/deleterange", {"key": b64("g/counter"), "prev_kv": True})
        assert status == 200 and removed["deleted"] == "1", removed
        assert unb64(removed["prev_kvs"][0]["value"]) == "19", removed

        status, error = gw.post("/v3/kv/put", {"key": b64("g/x"), "value": "", "lease": "12345"})
        assert status == 404 and error["code"] == 5, error
        assert error["error"] == "etcdserver: requested lease not found", error
        status, error = gw.post("/v3/kv/range", {"key": b64("g/x"), "revision": "999999"})
        assert status == 400 and error["code"] == 11, error

        # An idle keep-alive connection stays usable.
        time.sleep(1.5)
        status, _ = gw.call("GET", "/version")
        assert status == 200

        # A watch on the follower: a chunked stream of etcd lines.
        watcher = http.client.HTTPConnection("127.0.0.1", gateways[follower], timeout=15)
        watcher.request("POST", "/v3/watch", body=json.dumps(
            {"create_request": {"key": b64("w/"), "range_end": b64("w0"), "prev_kv": True}}))
        stream = watcher.getresponse()
        assert stream.status == 200 and stream.getheader("Transfer-Encoding") == "chunked"
        created = json.loads(stream.readline())
        assert created["result"].get("created") is True, created
        gw.post("/v3/kv/put", {"key": b64("w/a"), "value": b64("1")})
        gw.post("/v3/kv/put", {"key": b64("w/a"), "value": b64("2")})
        gw.post("/v3/kv/deleterange", {"key": b64("w/a")})
        seen = []
        while len(seen) < 3:
            line = json.loads(stream.readline())
            for event in line["result"].get("events", []):
                seen.append((event.get("type", "PUT"), unb64(event["kv"].get("value", "")),
                             unb64(event.get("prev_kv", {}).get("value", ""))))
        assert seen == [("PUT", "1", ""), ("PUT", "2", "1"), ("DELETE", "", "2")], seen
        watcher.close()
        # A watch from a past revision catches up.
        catchup = http.client.HTTPConnection("127.0.0.1", gateways[follower], timeout=15)
        catchup.request("POST", "/v3/watch", body=json.dumps(
            {"create_request": {"key": b64("w/a"), "start_revision": created["result"]["header"]["revision"]}}))
        past = catchup.getresponse()
        lines = [json.loads(past.readline()) for _ in range(4)]
        kinds = [e.get("type", "PUT") for line in lines for e in line["result"].get("events", [])]
        assert kinds == ["PUT", "PUT", "DELETE"], lines
        catchup.close()

        # Leases through the follower: keep-alive and time to live are
        # forwarded to the leader, whose clock decides expiry.
        status, grant = gw.post("/v3/lease/grant", {"TTL": "30"})
        assert status == 200 and grant["TTL"] == "30", grant
        lease = grant["ID"]
        status, put = gw.post("/v3/kv/put", {"key": b64("g/leased"), "value": b64("x"), "lease": lease})
        assert status == 200, put
        gw.connection.request("POST", "/v3/lease/keepalive", body=json.dumps({"ID": lease}))
        response = gw.connection.getresponse()
        line = json.loads(response.read())
        assert response.status == 200 and line["result"]["TTL"] == "30", line
        status, ttl = gw.post("/v3/lease/timetolive", {"ID": lease, "keys": True})
        assert status == 200 and [unb64(k) for k in ttl["keys"]] == ["g/leased"], ttl
        assert 0 < int(ttl["TTL"]) <= 30 and ttl["grantedTTL"] == "30", ttl
        status, leases = gw.post("/v3/lease/leases", {})
        assert {"ID": lease} in leases["leases"], leases
        status, _ = gw.post("/v3/lease/revoke", {"ID": lease})
        assert status == 200
        status, gone = gw.post("/v3/kv/range", {"key": b64("g/leased"), "serializable": True})
        assert "kvs" not in gone, gone
        # A lease nobody keeps alive expires and takes its key.
        status, short = gw.post("/v3/lease/grant", {"TTL": 1})
        gw.post("/v3/kv/put", {"key": b64("g/short"), "value": b64("x"), "lease": short["ID"]})
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            status, got = gw.post("/v3/kv/range", {"key": b64("g/short")})
            if "kvs" not in got:
                break
            time.sleep(0.2)
        assert "kvs" not in got, "the short lease did not expire"

        # Compaction keeps nothing it could drop: any revision up to the
        # current one is accepted and changes nothing; a future one is refused.
        status, now = gw.post("/v3/kv/range", {"key": b64("g/none")})
        current = int(now["header"]["revision"])
        for revision in (0, 1, current):
            status, body = gw.post("/v3/kv/compaction", {"revision": str(revision), "physical": True})
            assert status == 200 and int(body["header"]["revision"]) == current, (revision, status, body)
        status, body = Gateway(gateways[1]).post("/v3/kv/compaction", {"revision": current})
        assert status == 200 and int(body["header"]["revision"]) == current, (status, body)
        status, body = gw.post("/v3/kv/compaction", {"revision": current + 1})
        assert status == 400 and body["code"] == 11 and "future revision" in body["error"], (status, body)
        status, again = gw.post("/v3/kv/range", {"key": b64("g/none")})
        assert int(again["header"]["revision"]) == current, again

        # The header revision is the last change's index: it stays put
        # across a leader change, whose own log entry changes no key.
        status, before = gw.post("/v3/kv/range", {"key": b64("g/none")})
        assert status == 200, before
        revision = int(before["header"]["revision"])

        # The leader dies; the follower's gateway answers once a new one is up.
        servers[old].process.kill()
        servers[old].process.wait()
        deadline = time.monotonic() + 20
        after = None
        while after is None and time.monotonic() < deadline:
            try:
                status, body = Gateway(gateways[follower]).post("/v3/kv/range", {"key": b64("g/none")})
                after = body if status == 200 else None
            except OSError:
                pass
            time.sleep(0.2)
        assert after, "no linearizable read after failover"
        assert int(after["header"]["revision"]) == revision, (revision, after["header"])
        deadline = time.monotonic() + 20
        done = None
        while done is None and time.monotonic() < deadline:
            try:
                status, body = Gateway(gateways[follower]).post("/v3/kv/put", {"key": b64("g/after"),
                                                                             "value": b64("ok")})
                done = body if status == 200 else None
            except OSError:
                pass
            time.sleep(0.2)
        assert done, "no write through the gateway after failover"
        status, got = Gateway(gateways[follower]).post("/v3/kv/range", {"key": b64("g/after")})
        assert status == 200 and unb64(got["kvs"][0]["value"]) == "ok", got

        # HashKV: the surviving replicas agree once they reach the same
        # revision, a write changes the hash, and only the current revision
        # (or 0) can be asked for.
        live = [g for g, s in zip(gateways, servers) if s.alive()]

        def hashes():
            out = {}
            for g in live:
                status, body = Gateway(g).post("/v3/maintenance/hashkv", {})
                assert status == 200, body
                out[g] = (int(body["hash_revision"]), int(body["hash"]))
            return out

        def agreed():
            deadline = time.monotonic() + 10
            while True:
                seen = hashes()
                if len(set(seen.values())) == 1:
                    return next(iter(seen.values()))
                assert time.monotonic() < deadline, seen
                time.sleep(0.1)
        hashed_at, first = agreed()
        Gateway(gateways[follower]).post("/v3/kv/put", {"key": b64("g/hash"), "value": b64("1")})
        rehashed_at, second = agreed()
        assert rehashed_at > hashed_at and second != first, (hashed_at, first, rehashed_at, second)
        gw_live = Gateway(live[0])
        status, body = gw_live.post("/v3/maintenance/hashkv", {"revision": str(rehashed_at)})
        assert status == 200 and int(body["hash"]) == second, body
        for revision, reason in ((rehashed_at - 1, "compacted"), (rehashed_at + 1, "future revision")):
            status, body = gw_live.post("/v3/maintenance/hashkv", {"revision": revision})
            assert status == 400 and body["code"] == 11 and reason in body["error"], (revision, body)
        # etcd health tooling: no alarms, and defragmenting succeeds.
        status, body = gw_live.post("/v3/maintenance/alarm", {"action": "GET"})
        assert status == 200 and "alarms" not in body and "header" in body, body
        status, body = gw_live.post("/v3/maintenance/defragment", {})
        assert status == 200 and "header" in body, body
        # The older whole-store hash equals HashKV's at the same revision.
        status, body = gw_live.post("/v3/maintenance/hash", {})
        assert status == 200 and int(body["hash"]) == second, (second, body)
        print("kv gateway: etcd JSON put/range/txn/nested txn/delete, leases, watches, members, status, auth, errors, read-your-writes, failover, hash, hashkv, alarm and defragment OK")
    finally:
        for server in servers:
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
