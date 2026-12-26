"""Backup and restore: the gateway's /v3/maintenance/snapshot and kv --admin load-image.

A three-node cluster holds keys (one binary, one leased, one deleted). The
snapshot of a follower's gateway arrives as {"result":...} lines with
remaining_bytes counting down to 0; their blobs are the image and its SHA-256.
load-image replays it into a fresh single node: the same keys and values, new
revisions, no leases. A second load into the now non-empty node is refused, as
is a file whose checksum fails.
"""
import base64
import hashlib
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

from smoke_kv_gateway import Server, Gateway, b64, port


def start_cluster(binary, root, name, count):
    ports = [port() for _ in range(count)]
    gateways = [port() for _ in range(count)]
    nodes = [a for i, p in enumerate(ports, 1) for a in ("--node", f"127.0.0.1:{p}:{i}")]
    servers = []
    for i in range(1, count + 1):
        cwd = root / f"{name}{i}"
        cwd.mkdir()
        servers.append(Server([binary, "--server", "--id", str(i), *nodes, "--durable", "--initialize",
                               "--gateway-listen", f"127.0.0.1:{gateways[i - 1]}"], cwd))
    return ports, gateways, servers


def wait_for_leader(gateways):
    deadline = time.monotonic() + 60
    while True:
        for g in gateways:
            try:
                status, body = Gateway(g).post("/v3/maintenance/status", {})
                if status == 200 and int(body.get("leader", 0)):
                    return int(body["leader"])
            except OSError:
                pass
        assert time.monotonic() < deadline, "no leader"
        time.sleep(0.2)


def everything(gateway):
    status, body = Gateway(gateway).post("/v3/kv/range", {"key": b64("\0"), "range_end": b64("\0")})
    assert status == 200, body
    return {base64.b64decode(kv["key"]): (base64.b64decode(kv.get("value", "")), int(kv.get("lease", 0)))
            for kv in body.get("kvs", [])}


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-snapshot-"))
    servers = []
    try:
        _, gateways, cluster = start_cluster(binary, root, "a", 3)
        servers += cluster
        leader = wait_for_leader(gateways)
        gw = Gateway(gateways[0])
        status, lease = gw.post("/v3/lease/grant", {"TTL": 600})
        assert status == 200, lease
        binary_key = bytes(range(1, 40))
        puts = [{"key": b64(f"k/{i:03}"), "value": b64(f"value {i}" * (i % 7 + 1))} for i in range(300)]
        puts += [{"key": base64.b64encode(binary_key).decode(), "value": base64.b64encode(bytes(range(256))).decode()},
                 {"key": b64("leased"), "value": b64("l"), "lease": lease["ID"]},
                 {"key": b64("gone"), "value": b64("x")}]
        # Large enough for the snapshot to arrive in several 64 KiB pieces.
        puts += [{"key": b64(f"big/{i}"), "value": b64(chr(65 + i) * 20000)} for i in range(5)]
        for put in puts:
            status, body = gw.post("/v3/kv/put", put)
            assert status == 200, body
        status, body = gw.post("/v3/kv/deleterange", {"key": b64("gone")})
        assert status == 200 and int(body["deleted"]) == 1, body
        before = everything(gateways[0])
        assert len(before) == 307 and b"gone" not in before and before[b"leased"][1] != 0

        # The snapshot from a follower's gateway.
        follower = next(i for i in (1, 2, 3) if i != leader)
        expected_revision = int(Gateway(gateways[follower - 1]).post(
            "/v3/kv/range", {"key": b64("k/000"), "serializable": True})[1]["header"]["revision"])
        gwf = Gateway(gateways[follower - 1])
        gwf.connection.request("POST", "/v3/maintenance/snapshot", body="{}")
        response = gwf.connection.getresponse()
        assert response.status == 200, response.status
        lines = [json.loads(line) for line in response.read().decode().splitlines() if line]
        blob = b""
        remaining = None
        for line in lines:
            result = line["result"]
            piece = base64.b64decode(result["blob"])
            blob += piece
            if remaining is not None:
                # Zero fields are left out, as in etcd's gateway.
                assert int(result.get("remaining_bytes", 0)) == remaining - len(piece), (remaining, result)
            remaining = int(result.get("remaining_bytes", 0))
            assert int(result["header"]["revision"]) == expected_revision, result["header"]
        assert remaining == 0 and len(lines) >= 2, (remaining, len(lines))
        image, digest = blob[:-32], blob[-32:]
        assert hashlib.sha256(image).digest() == digest
        assert image[:4] == b"MRKV", image[:8]
        backup = root / "backup.db"
        backup.write_bytes(blob)

        # Restore into a fresh single node.
        b_ports, b_gateways, fresh = start_cluster(binary, root, "b", 1)
        servers += fresh
        wait_for_leader(b_gateways)

        def load(path):
            return subprocess.run([binary, "--admin", f"127.0.0.1:{b_ports[0]}", "load-image", str(path),
                                   "--admin-timeout", "30"], capture_output=True, text=True, timeout=120)
        corrupt = root / "corrupt.db"
        corrupt.write_bytes(blob[:100] + bytes([blob[100] ^ 1]) + blob[101:])
        refused = load(corrupt)
        assert refused.returncode == 1 and "SHA-256" in refused.stderr, refused
        loaded = load(backup)
        assert loaded.returncode == 0 and loaded.stdout.startswith("loaded 307 keys in 3 transactions"), loaded
        after = everything(b_gateways[0])
        assert {k: v for k, (v, _) in after.items()} == {k: v for k, (v, _) in before.items()}
        assert all(lease_id == 0 for _, lease_id in after.values()), "a lease was restored"
        again = load(backup)
        assert again.returncode == 1 and "already has keys" in again.stderr, again
        print(f"kv snapshot: {len(image)}-byte image in {len(lines)} pieces from node {follower}, "
              f"307 keys restored into a fresh node: ok")
    finally:
        for server in servers:
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
