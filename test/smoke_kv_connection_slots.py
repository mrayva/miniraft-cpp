"""Silent connections that hold every slot must not lock out peers and clients.

A server accepts at most 1024 connections. Before eviction, an attacker that
kept all of them taken on two of three kv nodes (reopening any that closed, and
never sending a byte) made those nodes refuse every client, stopped a restarted
node from forwarding writes, and delayed electing a new leader after the old one
died from under 15 s to 30-45 s. Now a full table closes the connection that has
gone longest without a complete message. Usage: smoke_kv_connection_slots.py <kv>."""
import collections
import os
import pathlib
import re
import resource
import socket
import subprocess
import sys
import tempfile
import threading
import time

from smoke_kv_tls import call, free_port, no_core, wait_for

# stdbuf preloads a library, which an ASan build refuses unless told otherwise.
NODE_ENV = dict(os.environ, ASAN_OPTIONS=":".join(filter(None, [os.environ.get("ASAN_OPTIONS"), "verify_asan_link_order=0"])))
PER_NODE = 1100  # above the 1024 connections a server accepts
HELD = 2 * PER_NODE + 400  # live sockets are never let go, so this may be exceeded


def raise_descriptor_limit(wanted):
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard != resource.RLIM_INFINITY and hard < wanted:
        print(f"connection slots: skipped, descriptor limit {hard} is below {wanted}")
        sys.exit(77)
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, wanted), hard))


def node_preexec():
    no_core()
    raise_descriptor_limit(4096)


def main():
    kv = str(pathlib.Path(sys.argv[1]).resolve())
    raise_descriptor_limit(4 * HELD)
    with tempfile.TemporaryDirectory(prefix="miniraft-connection-slots-") as directory:
        directory = pathlib.Path(directory)
        ports = {n: free_port() for n in (1, 2, 3)}
        logs = {n: open(directory / f"{n}.log", "a") for n in ports}

        def start(n):
            return subprocess.Popen(
                ["stdbuf", "-oL", kv, "--server", "--id", str(n),
                 *[a for m in ports for a in ("--node", f"127.0.0.1:{ports[m]}:{m}")]],
                cwd=directory, stdout=logs[n], stderr=logs[n], env=NODE_ENV, preexec_fn=node_preexec)

        children = {n: start(n) for n in ports}
        held = collections.deque()
        stop = threading.Event()

        def put(n, key, value, cookie):
            try:
                with socket.create_connection(("127.0.0.1", ports[n]), timeout=3) as sock:
                    sock.settimeout(5)
                    return call(sock, key, value, cookie=cookie)[0] == 0
            except OSError:
                return False

        def role(n):
            found = re.findall(r"(\w+), Term: \d+", (directory / f"{n}.log").read_text(errors="replace"))
            return found[-1] if found else None

        try:
            wait_for(lambda: put(1, b"before", b"one", 1), 40, "a committed write")
            leader = wait_for(lambda: next((n for n in ports if role(n) == "Leader"), None), 20, "a leader")
            restarted = next(n for n in ports if n != leader)
            flooded = [n for n in ports if n != restarted]

            def closed_by_server(sock):
                try:
                    return sock.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT) == b""
                except BlockingIOError:
                    return False
                except OSError:
                    return True

            def keep_filling():
                # Take every slot that frees up, as an attacker would. Only
                # sockets the server already closed are let go: closing a live
                # one would hand its slot back.
                while not stop.is_set():
                    for n in flooded:
                        try:
                            sock = socket.create_connection(("127.0.0.1", ports[n]), timeout=1)
                        except OSError:
                            continue
                        # Non-blocking, so the check below cannot wait on a live socket.
                        sock.setblocking(False)
                        held.append(sock)
                    if len(held) > HELD:
                        alive = collections.deque()
                        for sock in held:
                            if closed_by_server(sock):
                                sock.close()
                            else:
                                alive.append(sock)
                        held.clear()
                        held.extend(alive)
                    time.sleep(0.002)

            filler = threading.Thread(target=keep_filling, daemon=True)
            filler.start()
            # Every slot of both nodes is taken once each has had more attempts than slots.
            wait_for(lambda: len(held) >= len(flooded) * PER_NODE, 60, "the connection tables to fill")
            time.sleep(1)
            children[restarted].kill()
            children[restarted].wait()
            children[restarted] = start(restarted)
            # Clients of the flooded nodes, and writes the restarted node forwards.
            cookie = 100
            for n in (*flooded, restarted):
                cookie += 1
                wait_for(lambda: put(n, b"during", str(cookie).encode(), cookie), 20,
                         f"a write through node {n} while slots are held")
            # Failover: the remaining nodes must still reach each other.
            children[leader].kill()
            children[leader].wait()
            cookie += 1
            # Committing it needs a new leader, elected over the flooded node's slots.
            wait_for(lambda: put(restarted, b"after", b"two", cookie), 25,
                     "a write after the leader died")
        finally:
            stop.set()
            time.sleep(0.05)
            for sock in list(held):
                sock.close()
            for child in children.values():
                child.kill()
                child.wait()
            for log in logs.values():
                log.close()
    print("connection slots: ok")


if __name__ == "__main__":
    main()
