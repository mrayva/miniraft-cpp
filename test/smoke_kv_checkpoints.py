"""Real CLI restart smoke test; deterministic fault schedules live in test_snapshots."""
from smoke_storage import initialize_if_new
import pathlib
import resource
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
from smoke_ports import free_port as port, log_tail


def no_core():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def receive(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        assert chunk, "server closed the connection"
        data.extend(chunk)
    return bytes(data)


def request(sock, key, value=None, flags=None):
    if value is None:
        frame = struct.pack("<IIIIH", 8, 24 + len(key), 4 if flags is None else flags, 17, len(key)) + key + bytes(6)
    else:
        frame = struct.pack("<IIIIHH", 8, 24 + len(key) + len(value), 1, 17, len(key), len(value)) + key + value + bytes(4)
    sock.sendall(frame)
    kind, length = struct.unpack("<II", receive(sock, 8))
    assert kind == 9 and 24 <= length <= 16 * 1024 * 1024
    body = receive(sock, length - 8)
    index, cookie, error = struct.unpack("<QII", body[:16])
    assert cookie == 17 and error == 0, (cookie, error)
    return index, body[16:]


def snapshot_boundary(path):
    data = path.read_bytes()
    if data[:8] == b"MRFTD002":
        length_offset = 40
    elif data[:8] == b"MRFTD003":
        voters = struct.unpack("<I", data[40:44])[0]
        assert 0 < voters <= 4096
        length_offset = 44 + 4 * voters
    elif data[:8] == b"MRFTD004":
        voters = struct.unpack("<I", data[48:52])[0]
        assert voters <= 4096
        length_offset = 52 + 4 * voters
    elif data[:8] in (b"MRFTD005", b"MRFTD006", b"MRFTD007", b"MRFTD008", b"MRFTD009", b"MRFTD010"):
        voters = struct.unpack("<I", data[48:52])[0]
        assert voters <= 4096
        snapshot_offset = 52 + 4 * voters
        return struct.unpack("<Q", data[snapshot_offset:snapshot_offset + 8])[0]
    else:
        return 0
    length = struct.unpack("<Q", data[length_offset:length_offset + 8])[0]
    if not length:
        return 0
    return struct.unpack("<Q", data[length_offset + 16:length_offset + 24])[0]


def checkpoint_ahead_of_durable_state(binary):
    """A checkpoint is exported before durable storage switches to it in the
    background, so after a crash the store can be ahead of the commit index
    durable storage recovers. Roll durable state back behind a newer store:
    startup must skip the checkpoint and serve durable state."""
    with tempfile.TemporaryDirectory(prefix="miniraft-checkpoint-ahead-") as directory:
        root = pathlib.Path(directory)
        endpoint = port()
        args = [binary, "--server", "--id", "1", "--node", f"127.0.0.1:{endpoint}:1", "--durable"]
        process = None
        with (root / "output.log").open("w+") as log:
            def run(extra):
                child = subprocess.Popen(args + initialize_if_new(root, 1) + extra, cwd=root, stdout=log, stderr=log,
                                         preexec_fn=no_core)
                end = time.monotonic() + 8
                while time.monotonic() < end:
                    assert child.poll() is None, "server exited during startup:\n" + log_tail(log)
                    try:
                        sock = socket.create_connection(("127.0.0.1", endpoint), timeout=2)
                        sock.settimeout(5)
                        return child, sock
                    except ConnectionRefusedError:
                        time.sleep(0.02)
                raise AssertionError("server did not listen")

            def stop(child, sock):
                sock.close()
                child.terminate()
                child.wait(timeout=5)

            try:
                process, sock = run([])
                for key in range(5):
                    request(sock, b"early%d" % key, b"durable")
                stop(process, sock)
                saved = root / "saved"
                saved.mkdir()
                for path in root.glob("state.durable.1*"):
                    shutil.copy2(path, saved / path.name)
                process, sock = run(["--snapshots", "1"])
                for key in range(30):
                    index, _ = request(sock, b"late%d" % key, b"checkpointed")
                image = root / "state.snapshot.1"
                end = time.monotonic() + 8
                while time.monotonic() < end and not (
                        image.exists() and struct.unpack("<Q", image.read_bytes()[8:16])[0] >= index):
                    time.sleep(0.02)
                exported = struct.unpack("<Q", image.read_bytes()[8:16])[0]
                assert exported >= index, "checkpoint was not exported"
                stop(process, sock)
                for path in root.glob("state.durable.1*"):
                    path.unlink()
                for path in saved.iterdir():
                    shutil.copy2(path, root / path.name)
                process, sock = run(["--snapshots", "1"])
                _, value = request(sock, b"early0")
                assert value == b"durable", value
                stop(process, sock)
                log.flush()
                log.seek(0)
                output = log.read()
                assert f"Checkpoint {exported} is ahead of the recovered commit index" in output, output
                assert "ERROR: AddressSanitizer" not in output and "runtime error:" not in output, output
                print("KV checkpoint CLI: a checkpoint ahead of durable state is skipped at startup")
            except Exception:
                log.flush()
                log.seek(0)
                print(log.read(), file=sys.stderr)
                raise
            finally:
                if process is not None and process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)


def main():
    binary = str(pathlib.Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory(prefix="miniraft-checkpoint-cli-") as directory:
        root = pathlib.Path(directory)
        process = None
        with (root / "output.log").open("w+") as log:
            def launch(extra=(), periodic=True):
                endpoint = port()
                args = [binary, "--server", "--id", "1", "--node", f"127.0.0.1:{endpoint}:1", "--durable", *initialize_if_new(root, 1), *(["--snapshots", "1"] if periodic else []), *extra]
                child = subprocess.Popen(args, cwd=root, stdout=log, stderr=log, preexec_fn=no_core)
                return child, endpoint

            def connect(child, endpoint):
                end = time.monotonic() + 8
                while time.monotonic() < end:
                    assert child.poll() is None, "server exited during startup:\n" + log_tail(log)
                    try:
                        sock = socket.create_connection(("127.0.0.1", endpoint), timeout=2)
                        sock.settimeout(5)
                        return sock
                    except ConnectionRefusedError:
                        time.sleep(0.02)
                raise AssertionError("server did not listen")

            def stop(child):
                child.terminate()
                child.wait(timeout=5)

            try:
                for args in (["--snapshots", "1"], ["--server", "--durable", "--snapshots", "0"],
                             ["--learner", "3"], ["--server", "--learner", "3"],
                             ["--server", "--durable", "--learner", "0"],
                             ["--server", "--durable", "--learner", "3junk"],
                             ["--server", "--durable", "--membership-file"],
                             ["--server", "--membership-file", "members"],
                             ["--membership-file", "members"]):
                    rejected = subprocess.run([binary, *args], cwd=root, stdout=log, stderr=log, timeout=5)
                    assert rejected.returncode != 0
                # A misspelled option must not start a node without it.
                typo = subprocess.run([binary, "--server", "--id", "1", "--node", f"127.0.0.1:{port()}:1",
                                       "--durble"], cwd=root, capture_output=True, text=True,
                                      timeout=5, preexec_fn=no_core)
                assert typo.returncode == 1 and "Unknown argument: --durble" in typo.stderr, typo
                node = ["--server", "--id", "1", "--node", f"127.0.0.1:{port()}:1"]
                for options, diagnostic in (
                        (["--election-timeout-ms", "0"], "--election-timeout-ms requires"),
                        (["--heartbeat-ms", "5junk"], "--heartbeat-ms requires"),
                        (["--rpc-timeout-ms"], "--rpc-timeout-ms requires"),
                        (["--election-timeout-ms", "300", "--heartbeat-ms", "300"],
                         "Heartbeat interval must be shorter than the election timeout"),
                        (["--compaction-certificate-max-term-age"], "--compaction-certificate-max-term-age requires"),
                        (["--compaction-certificate-max-term-age", "-1"], "--compaction-certificate-max-term-age requires"),
                        (["--compaction-certificate-max-term-age", "8x"], "--compaction-certificate-max-term-age requires"),
                        (["--compaction-certificate-max-term-age", "1", "--compaction-certificate-max-term-age", "2"],
                         "--compaction-certificate-max-term-age requires")):
                    result = subprocess.run([binary, *node, *options], cwd=root, capture_output=True,
                                            text=True, timeout=5, preexec_fn=no_core)
                    assert result.returncode == 1 and diagnostic in result.stderr, (options, result)
                client = subprocess.run([binary, "--node", f"127.0.0.1:{port()}:1",
                                         "--compaction-certificate-max-term-age", "0"], cwd=root,
                                        capture_output=True, text=True, timeout=5, preexec_fn=no_core)
                assert client.returncode == 1 and \
                    "--compaction-certificate-max-term-age requires --server" in client.stderr, client
                # A short election timeout alone derives the related settings; a
                # certificate age is accepted alongside it.
                process, endpoint = launch(["--election-timeout-ms", "200",
                                            "--compaction-certificate-max-term-age", "0"], periodic=False)
                with connect(process, endpoint) as sock:
                    request(sock, b"timing", b"configured")
                stop(process)
                for leftover in root.glob("state.*"):
                    leftover.unlink()
                process, endpoint = launch()
                with connect(process, endpoint) as sock:
                    index, _ = request(sock, b"a", b"persisted")
                image = root / "state.snapshot.1"
                end = time.monotonic() + 8
                while time.monotonic() < end:
                    if image.exists() and struct.unpack("<Q", image.read_bytes()[8:16])[0] >= index:
                        break
                    time.sleep(0.02)
                else:
                    raise AssertionError("checkpoint was not published")
                # Checkpoints publish in the background by default: the store
                # switches to the compaction a moment after the export.
                end = time.monotonic() + 8
                while time.monotonic() < end and snapshot_boundary(root / "state.durable.1") < index:
                    time.sleep(0.02)
                assert snapshot_boundary(root / "state.durable.1") >= index, "compacted durable image was not published"
                stop(process)
                process, endpoint = launch(periodic=False)
                with connect(process, endpoint) as sock:
                    _, value = request(sock, b"a")
                    assert value == b"persisted", value
                stop(process)
                process, _ = launch(["--node", f"127.0.0.1:{port()}:2"])
                assert process.wait(timeout=5) != 0, "changed membership must reject checkpoint"
                before = (root / "state.durable.1").read_bytes()
                damaged = bytearray(image.read_bytes())
                damaged[-1] ^= 1
                image.write_bytes(damaged)
                process, _ = launch()
                # It fails cleanly: status 1 and the reason, not an abort.
                assert process.wait(timeout=5) == 1, "corrupt checkpoint must fail startup"
                assert (root / "state.durable.1").read_bytes() == before
                log.flush()
                log.seek(0)
                output = log.read()
                assert "Cannot open checkpoint export: Snapshot checksum mismatch" in output, output
                assert "ERROR: AddressSanitizer" not in output and "runtime error:" not in output, output
                print("KV checkpoint CLI: save, restart/read, configuration and corruption rejection passed")
            except Exception:
                log.flush()
                log.seek(0)
                print(log.read(), file=sys.stderr)
                raise
            finally:
                if process is not None and process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
    checkpoint_ahead_of_durable_state(binary)


if __name__ == "__main__":
    main()
