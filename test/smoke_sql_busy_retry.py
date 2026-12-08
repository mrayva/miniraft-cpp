"""A durable SQL server whose database is locked by another connection keeps
running: the committed write is reported once and retried until the lock is
released, then it applies and reads back without a restart
(docs/application-payloads.md). Fault schedules live in C++ tests."""
from smoke_storage import initialize_if_new
import pathlib
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
sys.dont_write_bytecode = True
from smoke_kv_checkpoints import no_core, port

RETRYING = re.compile(r"Application write at index (\d+) failed: .*database is locked.*; retrying")


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-sql-busy-cli-") as temporary:
        root = pathlib.Path(temporary)
        endpoint = port()
        node = f"127.0.0.1:{endpoint}:1"
        log_path = root / "server.log"
        server = None
        writer = None
        with log_path.open("w+") as log:
            def output():
                log.flush()
                return log_path.read_text(errors="replace")

            def wait(what, condition, seconds):
                deadline = time.monotonic() + seconds
                while time.monotonic() < deadline:
                    assert server.poll() is None, f"SQL server exited while waiting for {what}"
                    value = condition()
                    if value:
                        return value
                    time.sleep(0.05)
                raise AssertionError(f"timed out waiting for {what}")

            def client():
                return subprocess.Popen([binary, "--client", "--node", node], cwd=root,
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    text=True, preexec_fn=no_core)

            def run(statements):
                child = client()
                out, _ = child.communicate("\n".join(statements) + "\n", timeout=30)
                return out

            def listening():
                try:
                    with socket.create_connection(("127.0.0.1", endpoint), timeout=0.1):
                        return True
                except OSError:
                    return False

            try:
                server = subprocess.Popen([binary, "--server", "--id", "1", "--node", node, "--durable",
                                           *initialize_if_new(root, 1, "sql_state")],
                    cwd=root, stdout=log, stderr=log, preexec_fn=no_core)
                wait("the server to listen", listening, 10)
                wait("the table to be created",
                     lambda: "commitIndex" in run(["CREATE TABLE IF NOT EXISTS t (value TEXT)"]), 30)

                # Another connection takes the database's write lock.
                database = root / "sql_file.db.1"
                assert database.exists(), sorted(p.name for p in root.iterdir())
                lock = sqlite3.connect(database, timeout=0, isolation_level=None)
                lock.execute("BEGIN IMMEDIATE")

                writer = client()
                writer.stdin.write("INSERT INTO t VALUES ('after the lock')\n")
                writer.stdin.close()
                failed = wait("the write to be reported", lambda: RETRYING.search(output()), 20)
                index = int(failed.group(1))
                time.sleep(1)  # Ten or more ticks retry it while it stays locked.
                assert server.poll() is None, "SQL server exited on a locked database"
                assert writer.poll() is None, "the write was answered while the database was locked"
                reports = len(RETRYING.findall(output()))
                assert reports == 1, f"reported {reports} times"

                lock.rollback()
                lock.close()
                answer = writer.stdout.read()
                writer.wait(timeout=30)
                assert f"commitIndex: {index}" in answer, answer
                result = run(["select value from t"])
                assert "after the lock" in result, result
                assert server.poll() is None, "SQL server exited"

                text = output()
                assert "ERROR: AddressSanitizer" not in text and "runtime error:" not in text, text
                print(f"SQL busy CLI: write at index {index} reported once while locked, "
                      "then applied and read back without a restart")
            except Exception:
                print(output(), file=sys.stderr)
                raise
            finally:
                for child in (writer, server):
                    if child is not None and child.poll() is None:
                        child.kill()
                        child.wait(timeout=5)


if __name__ == "__main__":
    main()
