"""Membership admin requests are refused unless the server authorizes the
client (kv --membership-admin-from); status requests stay open."""
from smoke_storage import initialize_if_new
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
EFORWARDED = 8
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


def forwarded_membership(sock, kind, data, cookie):
    """Send an extended-forwarding envelope carrying a membership request.
    Returns True when the server answered it, False when it closed the
    connection instead."""
    flags = EMEMBERSHIP | EFORWARDED
    if kind == 15:  # TForwardedCommandRequest: ForwardCookie, Flags, ClientCookie
        body = struct.pack("<QII", (1 << 32) + cookie, flags, cookie) + data
    else:  # 19, TSessionForwardedCommandRequest: SessionId, ForwardCookie, Flags, ClientCookie
        body = struct.pack("<QQII", 1, cookie, flags, cookie) + data
    sock.sendall(struct.pack("<II", kind, 8 + len(body)) + body)
    try:
        return bool(sock.recv(8))
    except (ConnectionResetError, socket.timeout):
        return False


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-membership-admin-") as directory:
        root = pathlib.Path(directory)
        with (root / "output.log").open("w+") as log:
            def run(extra):
                endpoint = port()
                child = subprocess.Popen(
                    [binary, "--server", "--id", "1", "--node", f"127.0.0.1:{endpoint}:1", "--durable",
                     *initialize_if_new(root, 1), "--membership-admin", *extra], cwd=root, stdout=log, stderr=log, preexec_fn=no_core)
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
                # A client cannot claim to be a forwarding peer: EForwarded is
                # a field of the message, so it must not skip the authorizer.
                _, error, reason = request(sock, EMEMBERSHIP | EFORWARDED, encode_target([1]), 8)
                assert error == UNSUPPORTED and "not authorized" in reason, (error, reason)
            finally:
                stop(child, sock)

            # The extended forwarding envelopes carry the same flags, so a
            # client must not reach the leader's membership path through them.
            for kind in (15, 19):
                child, sock = run([])
                try:
                    assert not forwarded_membership(sock, kind, encode_target([1]), 20 + kind), \
                        f"unauthorized client's forwarded membership request (type {kind}) was answered"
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

                # The admin client: status, add and remove, each sent with the
                # committed configuration's index as a compare-and-set.
                server = f"127.0.0.1:{sock.getpeername()[1]}"
                def admin(*args):
                    return subprocess.run([binary, "--admin", server, *args], cwd=root, capture_output=True,
                                          text=True, timeout=30, preexec_fn=no_core)
                status = admin("status")
                assert status.returncode == 0 and "configuration 0 1\n" in status.stdout, status
                added = admin("add", "2", f"127.0.0.1:{port()}")
                assert added.returncode == 0 and "accepted target 1 2 at index" in added.stdout, added
                _, error, report = request(sock, EMEMBERSHIP_STATUS, b"", 6)
                assert error == 0 and " 1,2\n" in report, (error, report)
                # Node 2 does not exist, so that change stays in flight; only
                # --force replaces it.
                removed = admin("remove", "2", "--force")
                assert removed.returncode == 0 and "accepted target 1 at index" in removed.stdout, removed
                _, error, report = request(sock, EMEMBERSHIP_STATUS, b"", 7)
                assert error == 0 and report.rstrip().endswith(" 1"), (error, report)
                usage = admin("add", "2")
                assert usage.returncode == 2 and "usage" in usage.stderr, usage
            finally:
                stop(child, sock)
            log.seek(0)
    print("membership admin authorization: ok")


if __name__ == "__main__":
    main()
