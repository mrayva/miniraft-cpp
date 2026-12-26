#!/usr/bin/env python3
"""Patroni's own etcd3 client against the kv etcd gateway (docs/kv-gateway.md).

    patroni_kv_gateway.py KV_BINARY

Run it with a Python that has Patroni and psycopg installed, for example
PATRONI_PYTHON=venv/bin/python with ctest. Without Patroni it exits 77, which
ctest reports as skipped.

Starts a three-node kv cluster with --gateway-listen and --gateway-member,
makes every call of Patroni's etcd3 client through a follower's gateway
(the steps of pgraft's test/etcd/patroni_calls.py), then kills that follower
and checks that Patroni goes on through another member.
"""
import json
import logging
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

try:
    from patroni.dcs import get_dcs
    from patroni.dcs.etcd3 import base64_decode
except ImportError as error:
    print('skipped: Patroni is not installed for %s (%s)' % (sys.executable, error))
    sys.exit(77)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from smoke_ports import free_port  # noqa: E402

TTL = 20
ELECTION_MS = 1000
failures = 0


def check(name, code):
    """Run one step, which returns whether it did what it should."""
    global failures
    try:
        result = code()
        reason = 'returned %r' % (result,)
    except Exception as e:
        result, reason = False, repr(e)
    if result:
        print('ok ' + name, flush=True)
    else:
        failures += 1
        print('not ok %s: %s' % (name, reason), flush=True)


def wait_for(code, seconds=15):
    deadline = time.time() + seconds
    while time.time() < deadline:
        try:
            if code():
                return True
        except Exception:
            pass
        time.sleep(0.1)
    return False


def connect(name, host):
    return get_dcs({'scope': 'demo', 'namespace': '/service/', 'name': name, 'ttl': TTL,
                    'loop_wait': 5, 'retry_timeout': 5, 'etcd3': {'host': host}})


def calls(host, kill):
    # The constructor asks for the version and the members, logs in, starts
    # the watch and grants a lease.
    a, b = connect('a', host), connect('b', host)
    client = a._client

    check('/version', lambda: client._cluster_version >= (3, 4))
    check('/cluster/member/list', lambda: client.machines_cache)
    check('/auth/authenticate is off', lambda: client._token is None)
    check('/lease/grant', lambda: a._lease and b._lease and a._lease != b._lease)
    check('/lease/keepalive', lambda: int(client.lease_keepalive(a._lease)) == TTL)
    check('/lease/keepalive of no lease', lambda: client.lease_keepalive('1') is None)

    def cluster(dcs):
        return dcs.get_cluster()

    check('/kv/range of a cluster that does not exist', lambda: cluster(a).leader is None)
    check('initialize, a txn that creates a key', lambda: a.initialize(True, '1'))
    check('initialize by another node', lambda: not b.initialize(True, '2'))
    check('initialize again, a plain put', lambda: a.initialize(False, '3'))
    check('touch_member, a put with a lease', lambda: a.touch_member({'conn_url': 'a', 'state': 'running'})
          and b.touch_member({'conn_url': 'b', 'state': 'running'}))
    check('both members are seen', lambda: wait_for(lambda: len(cluster(a).members) == 2))
    check('attempt_to_acquire_leader', lambda: a.attempt_to_acquire_leader())
    check('attempt_to_acquire_leader by another node', lambda: not b.attempt_to_acquire_leader())
    check('the watch shows the leader', lambda: wait_for(
        lambda: cluster(b).leader and cluster(b).leader.name == 'a'))

    check('update_leader, a keepalive', lambda: a.update_leader(cluster(a), 100))
    check('the status is seen', lambda: wait_for(lambda: cluster(b).status.last_lsn == 100))

    def new_lease():
        # The leader key has the old lease, so the nested txn is used.
        a._lease = client.lease_grant(TTL)
        return a.update_leader(cluster(a), 200) and wait_for(
            lambda: str(cluster(b).leader.session) == str(a._lease))
    check('update_leader with a new lease', new_lease)

    def lost_key():
        # The first compare fails and the nested txn creates the key.
        leader = cluster(a)
        client.deleterange(a.leader_path)
        a._lease = client.lease_grant(TTL)
        return a.update_leader(leader, 300)
    check('update_leader after the key was lost', lost_key)
    check('the leader is back', lambda: wait_for(lambda: cluster(b).leader and cluster(b).leader.name == 'a'))

    check('take_leader', lambda: a.take_leader())
    check('set_config_value', lambda: a.set_config_value(json.dumps({'ttl': TTL})))
    check('the config is seen', lambda: wait_for(lambda: cluster(b).config))
    check('set_config_value with a revision that is current', lambda: a.set_config_value(
        '{}', cluster(b).config.modify_version if hasattr(cluster(b).config, 'modify_version')
        else cluster(b).config.version))
    check('set_config_value with an old revision', lambda: not a.set_config_value('{"x": 1}', '1'))
    check('set_failover_value', lambda: a.set_failover_value('{"member": "b"}'))
    check('the failover key is seen', lambda: wait_for(lambda: cluster(b).failover))
    check('set_history_value', lambda: a.set_history_value('[]'))

    sync = []

    def set_sync():
        sync.append(a.set_sync_state_value('{"leader": "a"}'))
        return int(sync[0]) > 0
    check('set_sync_state_value', set_sync)
    check('delete_sync_state with an old revision', lambda: not a.delete_sync_state('1'))
    check('delete_sync_state', lambda: a.delete_sync_state(sync[0]))

    def woken():
        b.event.clear()
        a.delete_leader(cluster(a).leader)
        return b.event.wait(5)
    check('delete_leader wakes the other node', woken)
    check('the leader is gone', lambda: wait_for(lambda: cluster(b).leader is None))

    def expired():
        lease = client.lease_grant(2)
        client.put(a.client_path('short'), 'x', lease)
        gone = lambda: not client.range(a.client_path('short'), serializable=False).get('kvs')
        return not gone() and wait_for(gone)
    check('a key goes away with its lease', expired)

    def no_lease():
        try:
            client.put(a.client_path('short'), 'x', '1')
        except Exception as e:
            return type(e).__name__ == 'LeaseNotFound'
        return False
    check('put with a lease that is gone', no_lease)
    check('linearizable range of a prefix', lambda: {base64_decode(kv['key']) for kv in client.prefix(
        a.members_path, serializable=False)['kvs']} == {a.member_path, b.member_path})

    # The node Patroni talks to dies: its client moves to another member from
    # the member list's clientURLs.
    kill()
    check('touch_member after its node died', lambda: wait_for(
        lambda: a.touch_member({'conn_url': 'a', 'state': 'running'}), 30))
    check('the cluster is read through another member', lambda: wait_for(
        lambda: cluster(b).members and any(m.name == 'a' for m in cluster(b).members), 30))

    check('cancel_initialization', lambda: a.cancel_initialization())
    check('delete_cluster', lambda: a.delete_cluster())
    check('nothing is left', lambda: not client.prefix(a.client_path(''), serializable=False).get('kvs'))


def leader_of(servers):
    for i, (process, stderr) in enumerate(servers):
        if process.poll() is None and stderr.exists() and \
                any(line.startswith('Leader, Term') for line in stderr.read_text(errors='replace').splitlines()[-50:]):
            return i
    return None


def main():
    binary = os.path.abspath(sys.argv[1])
    root = pathlib.Path(tempfile.mkdtemp(prefix='miniraft-patroni-'))
    servers = []
    try:
        ports = [free_port() for _ in range(3)]
        gateways = [free_port() for _ in range(3)]
        nodes = [arg for i, p in enumerate(ports, 1) for arg in ('--node', '127.0.0.1:%d:%d' % (p, i))]
        members = [arg for i, g in enumerate(gateways, 1)
                   for arg in ('--gateway-member', '%d=http://127.0.0.1:%d' % (i, g))]
        for i in (1, 2, 3):
            cwd = root / ('node%d' % i)
            cwd.mkdir()
            stderr = cwd / 'stderr'
            process = subprocess.Popen(
                [binary, '--server', '--id', str(i), *nodes, '--durable', '--initialize',
                 '--election-timeout-ms', str(ELECTION_MS), '--gateway-listen', '127.0.0.1:%d' % gateways[i - 1],
                 *members],
                cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stderr.open('w'))
            servers.append((process, stderr))
        deadline = time.time() + 20
        while leader_of(servers) is None and time.time() < deadline:
            time.sleep(0.1)
        leader = leader_of(servers)
        assert leader is not None, 'no leader'
        follower = (leader + 1) % 3
        host = '127.0.0.1:%d' % gateways[follower]
        assert wait_for(lambda: subprocess.run(
            ['curl', '-sf', 'http://%s/version' % host], capture_output=True).returncode == 0
            if shutil.which('curl') else True, 20)

        def kill():
            servers[follower][0].kill()
            servers[follower][0].wait()
        calls(host, kill)
    finally:
        # Patroni's watch threads log every failed retry once the cluster stops.
        logging.disable(logging.CRITICAL)
        for process, _ in servers:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        shutil.rmtree(root, ignore_errors=True)
    print('%d failed' % failures if failures else 'Patroni etcd3 client against the kv gateway OK', flush=True)


main()
sys.stdout.flush()
# Patroni's watch threads would keep the process alive.
os._exit(1 if failures else 0)
