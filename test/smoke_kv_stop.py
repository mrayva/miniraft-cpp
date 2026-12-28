"""kv --server under a supervisor: a ready line on stdout, then a clean exit on SIGTERM or SIGINT."""
from smoke_storage import initialize_if_new
import pathlib
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from smoke_ports import free_port as port

READY_SECONDS = 20
STOP_SECONDS = 5


def receive(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        assert chunk, "server closed the connection"
        data.extend(chunk)
    return bytes(data)


def request(address, key, value=None):
    """One write (or read when value is None); returns (error, data)."""
    with socket.create_connection(address, timeout=5) as sock:
        if value is None:
            frame = struct.pack("<IIIIH", 8, 24 + len(key), 4, 17, len(key)) + key + bytes(6)
        else:
            frame = struct.pack("<IIIIHH", 8, 24 + len(key) + len(value), 1, 17, len(key), len(value)) \
                + key + value + bytes(4)
        sock.sendall(frame)
        kind, length = struct.unpack("<II", receive(sock, 8))
        assert kind == 9 and 24 <= length <= 16 * 1024 * 1024
        body = receive(sock, length - 8)
        _, cookie, error = struct.unpack("<QII", body[:16])
        assert cookie == 17, cookie
        return error, body[16:]


class Server:
    """A kv server whose stdout and stderr are read continuously, so its logs never fill a pipe."""

    def __init__(self, binary, root, node_id, nodes):
        cwd = root / f"node{node_id}"
        cwd.mkdir(exist_ok=True)
        # --snapshots runs the checkpoint loop, which a stop must wait for.
        args = [binary, "--server", "--id", str(node_id), *nodes, "--durable", "--snapshots", "2",
                *initialize_if_new(cwd, node_id)]
        self.process = subprocess.Popen(args, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.stdout, self.stderr = [], []
        self.readers = [threading.Thread(target=self.collect, args=(stream, lines), daemon=True)
                        for stream, lines in ((self.process.stdout, self.stdout), (self.process.stderr, self.stderr))]
        for reader in self.readers:
            reader.start()

    @staticmethod
    def collect(stream, lines):
        for line in stream:
            lines.append(line)

    def poll(self):
        return self.process.poll()

    def kill(self):
        self.process.kill()
        self.process.wait()


def wait_ready(server, node_id, port_number):
    # Logs go to stderr, so the ready line is the first and only line on stdout.
    expected = f"ready node {node_id} listening on 127.0.0.1:{port_number}\n"
    deadline = time.monotonic() + READY_SECONDS
    while time.monotonic() < deadline:
        if server.stdout:
            assert server.stdout == [expected], server.stdout
            # The listener accepts connections once the line is out.
            socket.create_connection(("127.0.0.1", port_number), timeout=2).close()
            return
        assert server.poll() is None, (server.poll(), "".join(server.stderr)[-2000:])
        time.sleep(0.05)
    raise AssertionError(f"node {node_id} printed no ready line within {READY_SECONDS} s")


def stop(server, signum, expected_name):
    began = time.monotonic()
    server.process.send_signal(signum)
    try:
        server.process.wait(timeout=STOP_SECONDS)
    except subprocess.TimeoutExpired:
        server.kill()
        raise AssertionError(f"no exit within {STOP_SECONDS} s of {expected_name}: {''.join(server.stderr)[-2000:]}")
    for reader in server.readers:
        reader.join(timeout=5)
    assert len(server.stdout) == 1, server.stdout
    err = "".join(server.stderr)
    assert server.process.returncode == 0, (server.process.returncode, err[-2000:])
    assert f"Received {expected_name}, stopping\n" in err and err.endswith("Stopped\n"), err[-2000:]
    return time.monotonic() - began


def write_somewhere(addresses, key, value):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        for address in addresses:
            try:
                if request(address, key, value)[0] == 0:
                    return
            except (OSError, AssertionError):
                pass
        time.sleep(0.2)
    raise AssertionError("no node accepted the write")


def read_somewhere(addresses, key):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        for address in addresses:
            try:
                error, data = request(address, key)
                if error == 0 and data:
                    return data
            except (OSError, AssertionError):
                pass
        time.sleep(0.2)
    raise AssertionError("no node answered the read")


def main():
    binary = sys.argv[1]
    root = pathlib.Path(tempfile.mkdtemp(prefix="miniraft-kv-stop-"))
    processes = []
    try:
        ports = [port() for _ in range(3)]
        nodes = [arg for i, p in enumerate(ports, 1) for arg in ("--node", f"127.0.0.1:{p}:{i}")]
        addresses = [("127.0.0.1", p) for p in ports]

        processes = [Server(binary, root, i, nodes) for i in (1, 2, 3)]
        for i, process in enumerate(processes, 1):
            wait_ready(process, i, ports[i - 1])
        for n in range(6):
            write_somewhere(addresses, b"key%d" % n, b"value%d" % n)
        write_somewhere(addresses, b"stop-key", b"before-stop")

        # SIGHUP with nothing to reload (no peer config, no TLS) must not end
        # a server, as its default action would: supervisors send it on reload.
        for process in processes:
            process.process.send_signal(signal.SIGHUP)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and \
                not all("SIGHUP: nothing to reload\n" in "".join(p.stderr) for p in processes):
            time.sleep(0.1)
        for process in processes:
            assert process.poll() is None, ("SIGHUP ended a server", "".join(process.stderr)[-2000:])
            assert "SIGHUP: nothing to reload\n" in "".join(process.stderr), "".join(process.stderr)[-2000:]
        write_somewhere(addresses, b"after-hup", b"still-serving")
        assert read_somewhere(addresses, b"after-hup") == b"still-serving"

        # An idle client connection must not hold the stop up.
        idle = socket.create_connection(addresses[0], timeout=5)
        try:
            took = [stop(processes[0], signal.SIGTERM, "SIGTERM"),
                    stop(processes[1], signal.SIGINT, "SIGINT"),
                    stop(processes[2], signal.SIGTERM, "SIGTERM")]
        finally:
            idle.close()
        print("stop times", ", ".join(f"{t:.2f}s" for t in took))

        # Everything acknowledged before the stop is there after a restart.
        processes = [Server(binary, root, i, nodes) for i in (1, 2, 3)]
        for i, process in enumerate(processes, 1):
            wait_ready(process, i, ports[i - 1])
        assert read_somewhere(addresses, b"stop-key") == b"before-stop"
        for process in processes:
            stop(process, signal.SIGTERM, "SIGTERM")
        processes = []
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
        shutil.rmtree(root, ignore_errors=True)
    print("kv stop smoke passed")


if __name__ == "__main__":
    main()
