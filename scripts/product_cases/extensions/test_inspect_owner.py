"""Observe inspect when the real acceptor exits but its connection stays open."""
from contextlib import ExitStack, contextmanager
from copy import deepcopy
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, evidence, profiles
from scripts.product_cases.extensions import test_inspect_retry as retry
from cli_config import encode, fingerprint
from cli_list import classify, file_state, transition
from oracle import isolated_env

STEPS = ('live', 'exited', 'retry', 'recover')
# Keep the listener open in the harness to detect any extra dials. The PID in
# paseo.pid accepts each connection itself and passes the open socket back.
ACCEPTOR = """
import socket, sys
with socket.socket(fileno=0) as control, socket.socket(fileno=int(sys.argv[1])) as listener:
    while (command := control.recv(1)) == b'A':
        with listener.accept()[0] as conn:
            socket.send_fds(control, [b'A'], [conn.fileno()])
    sys.exit(0 if command == b'Q' else 1)
"""


@contextmanager
def acceptor(listener, settings):
    local, remote = socket.socketpair()
    fd = listener.fileno()
    with local, remote, subprocess.Popen(
            [sys.executable, '-I', '-B', '-c', ACCEPTOR, str(fd)], pass_fds=(fd,), stdin=remote,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **settings) as owner:
        remote.close()
        local.settimeout(15)
        try:
            yield owner, local
        finally:
            if owner.poll() is None:
                owner.kill()
                owner.wait(timeout=3)


def reap(owner, control):
    control.sendall(b'Q')
    if owner.wait(timeout=3) != 0 or Path(f'/proc/{owner.pid}').exists():
        raise ValueError('inspect acceptor did not exit cleanly')


def accepted(control):
    control.sendall(b'A')
    tag, fds, flags, _ = socket.recv_fds(control, 1, 1)
    if tag != b'A' or flags & socket.MSG_CTRUNC or len(fds) != 1:
        for fd in fds:
            os.close(fd)
        raise ValueError('missing inspect connection')
    return socket.socket(fileno=fds[0])


def respond(conn, stream, key):
    result = 'fetch_agent_response'
    peer.reply(conn, result, requestId=key, agent=peer.AGENT, error=None)
    if stream.read(1) not in (b'', b'\x88'):
        raise ValueError('extra inspect query')
    return result


def republish(listener, proc, pid, record, replacement, request):
    # Hold the old reply (or observe client EOF) across the first 40/80 ms
    # discovery delays. A dial queued under the dead PID is not recovery.
    if (select.select([listener], [], [], 0.15)[0] or file_state(pid) != record
            or proc.poll() is not None or replacement.poll() is not None):
        raise ValueError('unexpected dial, exit or instance change before recovery')
    current = retry.publish(pid, retry.address(listener), owner_pid=replacement.pid)
    before, after = json.loads(record.data), json.loads(current.data)
    if after['pid'] != replacement.pid or current.mode != record.mode or replacement.poll() is not None:
        raise ValueError('invalid owner publication during inspect')
    return current, dict(after=request or 'eof', in_flight=proc.poll() is None, instance=transition(record, current),
                         changed=evidence.delta(before, after), reconnect=None)


def reconnect(listener, control, proc, version, side, client, identity, info, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not select.select([listener], [], [], remaining)[0] or proc.poll() is not None:
        raise ValueError('inspect did not reconnect within discovery window')
    with accepted(control) as conn, conn.makefile('rb') as stream:
        hello, current = retry.handshake(conn, stream, proc.pid, version, side, client)
        if current != identity:
            raise ValueError('new client identity during inspect recovery')
        key, request = retry.read_lookup(conn, stream, proc.pid, side, info)
        return dict(hello=hello, request=request, result=respond(conn, stream, key))


def invoke(program, settings, version, side, step, listener, owner, control):
    home = settings['cwd'] / 'home'
    pid, client = home / 'paseo.pid', home / 'cli-client-id'
    record, initial = file_state(pid), file_state(client)
    if json.loads(record.data)['pid'] != owner.pid or owner.poll() is not None:
        raise ValueError('wrong initial inspect owner')
    info = dict(status='server_info', protocolVersion=1, serverId=retry.SERVER, version=version)
    recovery = {}
    with ExitStack() as stack, subprocess.Popen(
            [*program, *retry.ARGS], stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, **settings) as proc:
        try:
            with accepted(control) as conn, conn.makefile('rb') as stream:
                hello, identity = retry.handshake(conn, stream, proc.pid, version, side, client)
                if owner.poll() is not None or file_state(pid) != record:
                    raise ValueError('inspect owner changed before hello')
                if step in ('exited', 'recover'):
                    reap(owner, control)
                conn.setblocking(False)
                if stream.peek(1) or select.select([conn], [], [], 0)[0] or file_state(pid) != record:
                    raise ValueError('early inspect data or changed instance before server_info')
                conn.settimeout(8)
                reaped = owner.poll() == 0
                deadline = time.monotonic() + 5
                key, request = retry.read_lookup(conn, stream, proc.pid, side, info, allow_eof=reaped)
                # A silent old connection must not count as time spent rediscovering.
                eof_at = time.monotonic() if key is None and step == 'exited' else None
                if step == 'recover':
                    replacement, channel = stack.enter_context(acceptor(listener, settings))
                    record, recovery = republish(listener, proc, pid, record, replacement, request)
                    if key is None:
                        recovery['reconnect'] = reconnect(
                            listener, channel, proc, version, side, client, identity, info, deadline)
                result = 'eof' if key is None else respond(conn, stream, key)
            out, err = proc.communicate(timeout=8)
            if step == 'recover':
                reap(replacement, channel)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    waited = None if eof_at is None else 4.5 <= time.monotonic() - eof_at <= 8
    if (select.select([listener], [], [], 0)[0] or file_state(pid) != record or file_state(client) != identity
            or owner.poll() != (0 if reaped else None)):
        raise ValueError('unexpected dial, owner or file change during inspect')
    row = dict(hello=hello, reaped_before_status=reaped, request=request, result=result,
               exit=proc.returncode, stdout=fingerprint(out), stderr=fingerprint(err),
               client=classify(identity), change=transition(initial, identity),
               waited_for_discovery=waited)
    if recovery:
        row['recovery'] = recovery
    return row, record


def observe(program, version, side):
    with tempfile.TemporaryDirectory(prefix='rp13l-owner-') as tmp, socket.create_server(('127.0.0.1', 0)) as listener:
        root = Path(tmp)
        home, user = root / 'home', root / 'user'
        for folder in (home, user):
            folder.mkdir(mode=0o700)
        env = dict(isolated_env(user), PASEO_HOME=str(user / 'fallback'), PATH='/usr/bin:/bin')
        settings = dict(cwd=root, env=env, start_new_session=True, umask=0o077)
        pid, config, client = (home / name for name in ('paseo.pid', 'config.json', 'cli-client-id'))
        address = retry.address(listener)
        config.write_bytes(encode(peer.initial(address)))
        config.chmod(0o600)
        before = file_state(config)
        rows = []
        previous = None
        for steps in (STEPS[:2], STEPS[2:]):
            with acceptor(listener, settings) as (owner, control):
                record = retry.publish(pid, address, owner_pid=owner.pid)
                if previous and evidence.delta(json.loads(previous.data), json.loads(record.data)) != ['pid']:
                    raise ValueError('inspect retry must change only the owner')
                for step in steps:
                    row, final = invoke(program, settings, version, side, step, listener, owner, control)
                    rows.append(dict(row, instance=transition(previous, record)))
                    previous = record = final
                    if (file_state(config) != before or file_state(pid) != record
                            or home.is_symlink() or user.is_symlink() or any(user.iterdir())
                            or set(root.iterdir()) != {home, user} or set(home.iterdir()) - {client, pid, config}):
                        raise ValueError('unexpected inspect owner disk effects')
                if owner.poll() is None:
                    reap(owner, control)
        return rows


def expected(version, side, step):
    node = side == 'node'
    exited = step in ('exited', 'recover')
    stale = step == 'exited' and not node
    if stale:
        code, out = 1, b''
        message = 'Daemon discovery metadata changed or no longer identifies a live daemon'
        err = encode(dict(error=dict(code='DAEMON_STALE_SELECTION', message=message)))
    else:
        code, out, err = retry.streams('direct', node)
    hello = profiles.catalog.digest(peer.hello(version, side))
    query = dict(hello=hello, request='fetch_agent_request', result='fetch_agent_response')
    first = dict(hello=hello, request=None, result='eof') if exited and not node else query
    row = dict(first, reaped_before_status=exited, exit=code, stdout=fingerprint(out), stderr=fingerprint(err),
               client='private' if node else 'absent', change='created' if node and step == 'live' else 'same',
               waited_for_discovery=True if stale else None,
               instance={'live': 'created', 'exited': 'same', 'retry': 'replaced', 'recover': 'same'}[step])
    if step == 'recover':
        row['recovery'] = dict(after='fetch_agent_request' if node else 'eof', in_flight=True,
                               instance='replaced', changed=['pid'], reconnect=None if node else query)
    return row


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    for step, row in zip(STEPS, rows, strict=True):
        case_id = f'rp13l.extensions.cli.inspect.owner-{step}.{tag}.r1'
        node, rust = (expected(version, side, step) for side in ('node', 'rust'))
        wanted = dict(case_id=case_id, args=['--home', './home', 'inspect', peer.AGENT['id'], '--json'],
                      node=node, rust=rust, differences=evidence.delta(node, rust))
        if changed := evidence.delta(wanted, row):
            raise ValueError(f'wrong inspect owner evidence {case_id} {changed}')


def outcome(row):
    recovery = row.get('recovery')
    if not recovery:
        return row['result']
    follow = recovery['reconnect']
    return recovery['after'] + ' -> publish -> ' + (
        'reconnect/' + follow['result'] if follow else 'original/' + row['result'])


def mutations(rows):
    live, exited, _, recovered = rows
    node, rust = (recovered[side]['recovery'] for side in ('node', 'rust'))
    reconnect = rust['reconnect']
    for name, index, side, patch in (
        ('early-exit', 0, 'node', dict(reaped_before_status=True)),
        ('missing-reap', 1, 'rust', dict(reaped_before_status=False)),
        ('reap-type', 1, 'node', dict(reaped_before_status=1)),
        ('rewritten-record', 1, 'rust', dict(instance='replaced')),
        ('missing-node-query', 1, 'node', dict(request=None, result='eof')),
        ('old-rust-query', 1, 'rust', dict(request=live['rust']['request'])),
        ('early-rejection', 1, 'rust', dict(waited_for_discovery=False)),
        ('lost-instead-of-stale', 1, 'rust', dict(stderr=fingerprint(retry.streams('exhausted', False)[2]))),
        ('false-success', 1, 'rust', dict(exit=0, stdout=live['rust']['stdout'])),
        ('new-client-on-retry', 2, 'node', dict(change='created')),
        ('old-owner-on-retry', 2, 'rust', dict(instance='same')),
        ('retry-still-stale', 2, 'rust', exited['rust']),
        ('old-query-before-reconnect', 3, 'rust', dict(request='fetch_agent_request')),
        ('node-extra-query', 3, 'node', dict(recovery=dict(node, reconnect=reconnect))),
        ('early-publication', 3, 'node', dict(recovery=dict(node, after='hello'))),
        ('early-reconnect', 3, 'rust', dict(recovery=dict(rust, after='reconnect'))),
        ('after-exit', 3, 'rust', dict(recovery=dict(rust, in_flight=False))),
        ('in-flight-type', 3, 'node', dict(recovery=dict(node, in_flight=1))),
        ('same-pid', 3, 'rust', dict(recovery=dict(rust, changed=[]))),
        ('port-changed', 3, 'node', dict(recovery=dict(node, changed=['listen', 'pid']))),
        ('no-reconnect', 3, 'rust', dict(recovery=dict(rust, reconnect=None))),
        ('missing-hello', 3, 'rust', dict(recovery=dict(rust, reconnect=dict(reconnect, hello=None)))),
        ('wrong-query', 3, 'rust', dict(recovery=dict(rust, reconnect=dict(reconnect, request='list')))),
        ('recovery-still-stale', 3, 'rust', exited['rust']),
    ):
        altered = deepcopy(rows)
        row = altered[index]
        row[side].update(patch)
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield name, altered


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class InspectOwner(unittest.TestCase):
    def test_owner_exit_between_hello_and_server_info(self):
        plans, _ = profiles.profiles()
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in (profiles.VERSION, profiles.LEGACY_VERSION):
                node, base = plans[version]['oracle']
                left = observe([node, base / 'cli/bin/paseo'], version, 'node')
                right = observe([cli.path], version, 'rust')
                rows = []
                for step, a, b in zip(STEPS, left, right, strict=True):
                    cid = evidence.case_id(version, 'cli.inspect.owner-' + step)
                    rows.append(dict(case_id=cid, args=retry.ARGS, node=a, rust=b, differences=evidence.delta(a, b)))
                    print(cid, 'node', outcome(a), a['exit'], 'rust', outcome(b), b['exit'], flush=True)
                check(version, rows)
                # Same terminal bytes and exit codes, different connection history.
                manual, recovered = rows[-2:]
                for side in ('node', 'rust'):
                    for key in ('exit', 'stdout', 'stderr'):
                        self.assertEqual(manual[side][key], recovered[side][key])
                with self.assertRaisesRegex(ValueError, 'wrong inspect owner evidence'):
                    check(version, [*rows[:-1], dict(manual, case_id=recovered['case_id'])])
                for name, altered in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(
                            ValueError, 'wrong inspect owner evidence'):
                        check(version, altered)
                for altered in (rows[:-1], rows[::-1], [*rows[:-1], rows[0]]):
                    with self.subTest(version=version), self.assertRaises(ValueError):
                        check(version, altered)
