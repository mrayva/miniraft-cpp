"""Membership changes through the kv gateway: etcd's member add, promote,
update and remove.

Three voters with membership admin from 127.0.0.1. Through the gateways:
member/add gives a new voter the next free id (4), which then starts and
catches up; member/add with isLearner gives a learner (5), which member/promote
makes a voter; member/update moves it to a new address, where it catches up
after a restart; member/remove takes it out for good. A client from 127.0.0.2,
not in --membership-admin-from, is refused (code 7), and so are promoting a
voter and removing an unknown member.
"""
import http.client
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

from smoke_kv_gateway import Server, Gateway, b64, unb64, port


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-gateway-members-"))
    servers = {}
    try:
        ports = {i: port() for i in range(1, 6)}
        gateways = {i: port() for i in range(1, 6)}
        admin_args = ["--membership-admin", "--membership-admin-from", "127.0.0.1"]

        def start(i, *placement):
            cwd = root / f"node{i}"
            cwd.mkdir(exist_ok=True)
            initialize = [] if (cwd / f"state.durable.{i}").exists() else ["--initialize"]
            servers[i] = Server([binary, "--server", "--id", str(i), *placement, "--durable", *initialize,
                                 "--gateway-listen", f"127.0.0.1:{gateways[i]}", *admin_args], cwd)

        voters = [a for i in (1, 2, 3) for a in ("--node", f"127.0.0.1:{ports[i]}:{i}")]
        for i in (1, 2, 3):
            start(i, *voters)

        def joining(i):
            # A new node bootstraps as the cluster did, voters 1,2,3, with
            # itself as a learner until the log says otherwise; it learns
            # other members' addresses from the committed targets.
            config = root / f"node{i}.conf"
            config.write_text("".join(f"voter 127.0.0.1:{ports[n]}:{n}\n" for n in (1, 2, 3)) +
                              f"learner 127.0.0.1:{ports[i]}:{i}\n")
            start(i, "--peer-config", str(config))

        def wait_for(check, timeout, what):
            deadline = time.monotonic() + timeout
            last = None
            while time.monotonic() < deadline:
                try:
                    last = check()
                    if last:
                        return last
                except (OSError, http.client.HTTPException, ValueError, KeyError) as error:
                    last = error
                time.sleep(0.2)
            raise AssertionError(f"timed out waiting for {what}: {last}")

        def admin_status():
            return subprocess.run([binary, "--admin", f"127.0.0.1:{ports[1]}", "status"],
                                  capture_output=True, text=True, timeout=30).stdout

        def settled(voter_list):
            text = admin_status()
            return re.search(rf"(?m)^configuration \d+ {voter_list}$", text) is not None

        def call(node, path, body):
            return Gateway(gateways[node]).post(path, body)

        def put(key, value):
            status, body = call(1, "/v3/kv/put", {"key": b64(key), "value": b64(value)})
            return status == 200

        def has(node, key, value):
            status, body = call(node, "/v3/kv/range", {"key": b64(key), "serializable": True})
            return status == 200 and any(unb64(kv.get("value", "")) == value for kv in body.get("kvs", []))

        wait_for(lambda: put("before", "one"), 60, "a first write")

        # A client that is not an admin.
        outsider = http.client.HTTPConnection("127.0.0.1", gateways[1], timeout=15,
                                              source_address=("127.0.0.2", 0))
        outsider.request("POST", "/v3/cluster/member/remove", body=json.dumps({"ID": "3"}),
                         headers={"Content-Type": "application/json"})
        response = outsider.getresponse()
        refused = json.loads(response.read())
        assert response.status == 403 and refused["code"] == 7, (response.status, refused)

        # Add a voter: the next free id, which the new node is started with.
        status, added = call(2, "/v3/cluster/member/add", {"peerURLs": [f"http://127.0.0.1:{ports[4]}"]})
        assert status == 200 and added["member"]["ID"] == "4", (status, added)
        assert added["member"]["peerURLs"] == [f"http://127.0.0.1:{ports[4]}"], added
        assert not added["member"].get("isLearner"), added
        assert sorted(int(m["ID"]) for m in added["members"]) == [1, 2, 3, 4], added
        joining(4)
        wait_for(lambda: settled("1,2,3,4"), 60, "voters 1,2,3,4")

        def peer_url(node, member):
            status, listed = call(node, "/v3/cluster/member/list", {})
            return next((m.get("peerURLs") for m in listed["members"] if m["ID"] == str(member)), None)
        # Every node lists the new member with its address from the target.
        for node in (1, 2, 3, 4):
            wait_for(lambda node=node: peer_url(node, 4) == [f"http://127.0.0.1:{ports[4]}"], 30,
                     f"node {node} to list member 4's address")
        wait_for(lambda: put("after-add", "two") and has(4, "after-add", "two"), 30, "node 4 to follow")

        # Add a learner, then promote it.
        status, learner = call(1, "/v3/cluster/member/add",
                               {"peerURLs": [f"http://127.0.0.1:{ports[5]}"], "isLearner": True})
        assert status == 200 and learner["member"]["ID"] == "5" and learner["member"]["isLearner"], learner
        joining(5)
        wait_for(lambda: put("learner", "three") and has(5, "learner", "three"), 60, "learner 5 to follow")
        status, members = call(1, "/v3/cluster/member/list", {})
        assert {m["ID"]: bool(m.get("isLearner")) for m in members["members"]}.get("5") is True, members
        assert settled("1,2,3,4"), admin_status()
        status, body = call(1, "/v3/cluster/member/promote", {"ID": "2"})
        assert status != 200 and body["code"] == 9 and "learner" in body["error"], (status, body)
        status, promoted = call(3, "/v3/cluster/member/promote", {"ID": "5"})
        assert status == 200, (status, promoted)
        assert {m["ID"]: bool(m.get("isLearner")) for m in promoted["members"]}["5"] is False, promoted
        wait_for(lambda: settled("1,2,3,4,5"), 60, "voters 1,2,3,4,5")

        # Move node 5 to a new address; restarted there, it catches up.
        new_port = port()
        status, updated = call(1, "/v3/cluster/member/update",
                               {"ID": "5", "peerURLs": [f"http://127.0.0.1:{new_port}"]})
        assert status == 200, (status, updated)
        url = next(m["peerURLs"] for m in updated["members"] if m["ID"] == "5")
        assert url == [f"http://127.0.0.1:{new_port}"], updated
        wait_for(lambda: peer_url(3, 5) == [f"http://127.0.0.1:{new_port}"], 30, "the new address in the list")
        servers[5].stop()
        ports[5] = new_port
        joining(5)
        wait_for(lambda: put("after-move", "four") and has(5, "after-move", "four"), 60,
                 "node 5 to follow at its new address")

        # Remove it for good, and an unknown member.
        status, body = call(1, "/v3/cluster/member/remove", {"ID": "9"})
        assert status == 404 and body["code"] == 5, (status, body)
        status, removed = call(2, "/v3/cluster/member/remove", {"ID": "5"})
        assert status == 200 and "5" not in [m["ID"] for m in removed["members"]], (status, removed)
        wait_for(lambda: settled("1,2,3,4"), 60, "voters 1,2,3,4 after the removal")
        wait_for(lambda: put("after-remove", "five") and has(4, "after-remove", "five"), 30, "a write after")
        print("kv gateway members: add voter 4, add learner 5, promote, update, remove, "
              "and refusals: ok")
    except BaseException:
        for i, server in sorted(servers.items()):
            print(f"--- node {i}", file=sys.stderr)
            try:
                print(Gateway(gateways[i]).post("/v3/maintenance/status", {}), file=sys.stderr)
            except (OSError, http.client.HTTPException) as error:
                print(f"status: {error}", file=sys.stderr)
            for line in [l for l in server.stdout + server.stderr if ", Term: " not in l][-200:]:
                print(line, file=sys.stderr)
        raise
    finally:
        for server in servers.values():
            server.stop()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
