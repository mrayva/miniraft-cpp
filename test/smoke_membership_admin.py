"""Membership admin requests are refused unless the server authorizes the
client (kv --membership-admin-from); status requests stay open."""
import pathlib
import resource
import socket
import struct
import subprocess
import sys
import tempfile
import time
import zlib

EMEMBERSHIP, EMEMBERSHIP_STATUS = 16, 32
UNSUPPORTED = 5


def no_core():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def receive(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        assert chunk, "server closed the connection"
        data.extend(chunk)
    return bytes(data)


def encode_target(voters):
    """TMembershipTarget's wire format (miniraft/membership_target.cpp)."""
    body = struct.pack("<II", 1, len(voters)) + b"".join(struct.pack("<I", v) for v in voters)
    body += struct.pack("<II", 0, 0)  # No endpoints, nothing retired.
    return body + struct.pack("<I", zlib.crc32(body))


def request(sock, flags, data, cookie):
    sock.sendall(struct.pack("<IIII", 8, 16 + len(data), flags, cookie) + data)
    kind, length = struct.unpack("<II", receive(sock, 8))
    assert kind == 9 and 24 <= length <= 16 * 1024 * 1024
    body = receive(sock, length - 8)
    index, got, error = struct.unpack("<QII", body[:16])
    assert got == cookie, (got, cookie)
    return index, error, body[16:].decode(errors="replace")


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-membership-admin-") as directory:
        root = pathlib.Path(directory)
        with (root / "output.log").open("w+") as log:
            def run(extra):
                endpoint = port()
                child = subprocess.Popen(
                    [binary, "--server", "--id", "1", "--node", f"127.0.0.1:{endpoint}:1", "--durable",
                     "--membership-admin", *extra], cwd=root, stdout=log, stderr=log, preexec_fn=no_core)
                end = time.monotonic() + 8
                while True:
                    assert child.poll() is None, "server exited during startup"
                    try:
                        sock = socket.create_connection(("127.0.0.1", endpoint), timeout=2)
                        sock.settimeout(10)
                        return child, sock
                    except ConnectionRefusedError:
                        assert time.monotonic() < end, "server did not listen"
                        time.sleep(0.02)

            def stop(child, sock):
                sock.close()
                child.terminate()
                child.wait(timeout=5)

            # No authorizer: refused, with the reason. Status is answered.
            child, sock = run([])
            try:
                _, error, reason = request(sock, EMEMBERSHIP, encode_target([1]), 1)
                assert error == UNSUPPORTED and "not authorized" in reason, (error, reason)
                _, error, report = request(sock, EMEMBERSHIP_STATUS, b"", 2)
                assert error == 0 and "configuration" in report, (error, report)
            finally:
                stop(child, sock)

            # Another address allowed: still refused for this client.
            child, sock = run(["--membership-admin-from", "10.9.9.9"])
            try:
                _, error, reason = request(sock, EMEMBERSHIP, encode_target([1]), 3)
                assert error == UNSUPPORTED and "not authorized" in reason, (error, reason)
            finally:
                stop(child, sock)

            # This client's address allowed: accepted once committed.
            child, sock = run(["--membership-admin-from", "127.0.0.1"])
            try:
                index, error, reason = request(sock, EMEMBERSHIP, encode_target([1]), 4)
                assert error == 0 and index > 0, (index, error, reason)
                _, error, report = request(sock, EMEMBERSHIP_STATUS, b"", 5)
                assert error == 0 and f"target {index} 1\n" in report, (error, report)
            finally:
                stop(child, sock)
            log.seek(0)
    print("membership admin authorization: ok")


if __name__ == "__main__":
    main()
