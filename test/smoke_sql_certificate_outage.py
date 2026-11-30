"""Five durable SQL nodes lose their leader and one follower; the new leader
still compacts because every voter was certified while it was up
(docs/compaction-certificate-design.md). The three survivors are then
restarted from disk without the other two, and the next leader compacts on
the certificate it recovered. Here a carried-forward copy is always back in
the log by the time a node stops; the narrower case where only the snapshot
boundary (MRFTD009) holds it, and other fault schedules, live in C++ tests."""
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time
sys.dont_write_bytecode = True
from smoke_kv_checkpoints import no_core, port, snapshot_boundary

BLOCKED = "Compaction requires every active voter"
STATE = re.compile(r"^(Leader|Follower|Candidate), Term: (\d+)", re.M)


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    ports = {i: port() for i in range(1, 6)}
    nodes = sum((["--node", f"127.0.0.1:{p}:{i}"] for i, p in ports.items()), [])
    with tempfile.TemporaryDirectory(prefix="miniraft-sql-certificate-cli-") as temporary:
        root = pathlib.Path(temporary)
        procs, logs = {}, {}

        def directory(i):
            return root / f"n{i}"

        def start(i):
            directory(i).mkdir(exist_ok=True)
            if i in logs:
                logs[i].close()
            logs[i] = (directory(i) / "server.log").open("a")
            # Line-buffered, so state changes reach the log as they happen.
            # stdbuf preloads a library, which sanitizer builds must allow.
            env = dict(os.environ)
            env["ASAN_OPTIONS"] = ":".join(filter(None, [env.get("ASAN_OPTIONS"), "verify_asan_link_order=0"]))
            procs[i] = subprocess.Popen(["stdbuf", "-oL", "-eL", binary, "--server", "--id", str(i), *nodes,
                "--durable", "--snapshots", "20"], cwd=directory(i), stdout=logs[i], stderr=logs[i],
                env=env, preexec_fn=no_core)

        def stop(i):
            procs[i].terminate()
            procs[i].wait(timeout=10)
            del procs[i]

        def log(i):
            logs[i].flush()
            return (directory(i) / "server.log").read_text(errors="replace")

        def boundary(i):
            path = directory(i) / f"sql_state.durable.{i}"
            return snapshot_boundary(path) if path.exists() else 0

        def blocked(i, since=0):
            return BLOCKED in log(i)[since:]

        def leader(after_term=0):
            for i in procs:
                states = STATE.findall(log(i))
                if states and states[-1][0] == "Leader" and int(states[-1][1]) > after_term:
                    return i, int(states[-1][1])
            return None

        def wait(what, condition, seconds):
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                for i, child in procs.items():
                    assert child.poll() is None, f"SQL node {i} exited while waiting for {what}"
                value = condition()
                if value:
                    return value
                time.sleep(0.1)
            raise AssertionError(f"timed out waiting for {what}")

        def commit(node, statements):
            # Retried until the batch commits; a node that is not leader refuses.
            def attempt():
                result = subprocess.run([binary, "--client", "--node", f"127.0.0.1:{ports[node]}:{node}"],
                    input="\n".join(statements) + "\n", text=True, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, timeout=30, preexec_fn=no_core)
                indexes = [int(m) for m in re.findall(r"commitIndex: (\d+)", result.stdout)]
                return max(indexes) if len(indexes) == len(statements) else None
            return wait(f"a commit through node {node}", attempt, 40)

        def insert(node, first, count):
            last = 0
            for chunk in range(first, first + count, 10):
                keys = range(chunk, min(chunk + 10, first + count))
                last = commit(node, [f"insert into t values ({k}, {k})" for k in keys])
            return last

        try:
            for i in ports:
                start(i)
            first_leader, first_term = wait("a leader", leader, 30)
            commit(first_leader, ["create table if not exists t (k integer primary key, v integer)"])
            written = insert(first_leader, 1, 60)
            # Every node compacts while all five are up.
            wait("every node to compact", lambda: all(boundary(i) > 0 for i in procs), 20)

            follower = next(i for i in procs if i != first_leader)
            stop(follower)
            stop(first_leader)
            new_leader, new_term = wait("a new leader", lambda: leader(first_term), 40)
            before = boundary(new_leader)
            written = insert(new_leader, 1000, 60)
            # Two voters are down and have not answered in this term; only the
            # certificate lets the new leader compact.
            wait("the new leader to compact past the new writes",
                lambda: boundary(new_leader) > before and boundary(new_leader) >= written - 20, 20)
            assert not blocked(new_leader), log(new_leader)
            phase_one = f"leader {new_leader} compacted {before} -> {boundary(new_leader)}"

            # Restart the three survivors from disk; the two stopped voters stay
            # down, so they never answer in the new term either.
            survivors = sorted(procs)
            for i in survivors:
                stop(i)
            offsets = {i: len(log(i)) for i in survivors}
            for i in survivors:
                start(i)
            restarted_leader, _ = wait("a leader after the restart", lambda: leader(new_term), 40)
            before = boundary(restarted_leader)
            written = insert(restarted_leader, 2000, 60)
            wait("the restarted leader to compact past the new writes",
                lambda: boundary(restarted_leader) > before and boundary(restarted_leader) >= written - 20, 20)
            assert not blocked(restarted_leader, offsets[restarted_leader]), log(restarted_leader)

            output = "".join(log(i) for i in logs)
            assert "ERROR: AddressSanitizer" not in output and "runtime error:" not in output, output
            print(f"SQL certificate CLI: with voters {follower} and {first_leader} down, {phase_one}; "
                  f"after restarting {survivors}, leader {restarted_leader} compacted {before} -> "
                  f"{boundary(restarted_leader)}")
        except Exception:
            for i in logs:
                print(f"--- node {i} ---\n{log(i)}", file=sys.stderr)
            raise
        finally:
            for i in list(procs):
                procs[i].kill()
                procs[i].wait(timeout=5)
            for handle in logs.values():
                handle.close()


if __name__ == "__main__":
    main()
