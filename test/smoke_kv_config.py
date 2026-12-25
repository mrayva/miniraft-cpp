"""kv --config and --data-dir: a server configured from a file, and bad files refused with a clear message."""
import pathlib
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from smoke_ports import free_port as port

READY_SECONDS = 20


def receive(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        assert chunk, "server closed the connection"
        data.extend(chunk)
    return bytes(data)


def write(address, key, value):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(address, timeout=5) as sock:
                sock.sendall(struct.pack("<IIIIHH", 8, 24 + len(key) + len(value), 1, 17, len(key), len(value))
                             + key + value + bytes(4))
                kind, length = struct.unpack("<II", receive(sock, 8))
                assert kind == 9 and 24 <= length <= 16 * 1024 * 1024
                _, cookie, error = struct.unpack("<QII", receive(sock, length - 8)[:16])
                if cookie == 17 and error == 0:
                    return
        except (OSError, AssertionError):
            pass
        time.sleep(0.2)
    raise AssertionError("the write was not accepted")


def serve(binary, cwd, args, port_number, log):
    """Start a server, wait for its ready line, write a key, stop it with SIGTERM."""
    with open(log, "w") as errors:
        process = subprocess.Popen([binary, *args], cwd=cwd, stdout=subprocess.PIPE, stderr=errors, text=True)
        try:
            line = process.stdout.readline()  # Logs go to stderr: the ready line comes first.
            assert line == f"ready node 1 listening on 127.0.0.1:{port_number}\n", (line, log.read_text())
            write(("127.0.0.1", port_number), b"key", b"value")
            process.send_signal(signal.SIGTERM)
            assert process.wait(timeout=10) == 0, log.read_text()
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()


def refused(binary, cwd, args, expected):
    result = subprocess.run([binary, *args], cwd=cwd, capture_output=True, text=True, timeout=10)
    assert result.returncode == 1 and expected in result.stderr, (args, expected, result)


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-config-"))
    try:
        run, data, other = root / "run", root / "data", root / "other"
        for directory in (run, data, other):
            directory.mkdir()
        port_number = port()
        config = root / "node.conf"
        # Every accepted form: bare switches, "name value", "name=value",
        # "name = value", a leading "--", comments and blank lines.
        config.write_text(f"""# kv node 1
server
id 1

  node 127.0.0.1:{port_number}:1
--durable
data-dir = {data}
snapshots=5
""")
        serve(binary, run, ["--config", str(config), "--initialize"], port_number, root / "first.log")
        assert (data / "state.durable.1").exists(), sorted(p.name for p in data.iterdir())
        assert not any(p.name.startswith("state") for p in run.iterdir()), sorted(p.name for p in run.iterdir())
        # The storage is found again from the file alone.
        serve(binary, run, ["--config", str(config)], port_number, root / "second.log")
        # An option after --config overrides the file's.
        serve(binary, run, ["--config", str(config), "--data-dir", str(other), "--initialize"], port_number,
              root / "third.log")
        assert (other / "state.durable.1").exists(), sorted(p.name for p in other.iterdir())

        bad = root / "bad.conf"
        refused(binary, run, ["--config", str(root / "missing.conf")],
                f"Cannot read config file {root / 'missing.conf'}: No such file or directory")
        for text, expected in [
            ("server\nid 1\nbogus 3\n", f"Unknown argument: --bogus\n  (from config file {bad} line 3)"),
            ("server\nid\n", f"--id requires a positive node ID\n  (from config file {bad} line 2)"),
            ("id =\n", f"config file {bad} line 1: id has an empty value"),
            ("config other.conf\n", f"config file {bad} line 1: --config cannot be nested"),
        ]:
            bad.write_text(text)
            refused(binary, run, ["--config", str(bad)], expected)
        refused(binary, run, ["--config", str(config), "--config", str(config)], "--config may be given only once")
        refused(binary, run, ["--config", str(config), "--data-dir", str(root / "none")],
                f"--data-dir {root / 'none'} is not an existing directory")
        refused(binary, run, ["--data-dir", str(data)], "--data-dir requires --server")
    finally:
        shutil.rmtree(root, ignore_errors=True)
    print("kv config smoke passed")


if __name__ == "__main__":
    main()
