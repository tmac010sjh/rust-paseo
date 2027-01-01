"""Compare local inspect recovery during upgrade, after hello and after a query."""
from contextlib import contextmanager
from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import tempfile
import termios
import time
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, evidence, profiles
from cli_config import encode, fingerprint
from cli_list import classify, file_state, transition
from extension_lists import check_request
from oracle import isolated_env

RESETS = ('reset-same', 'reset-rotate')
UPGRADE_FAILURES = ('upgrade-eof', 'upgrade-invalid')
HELLO_CHANGES = ('hello-republish', 'hello-heartbeat')
SCENARIOS = ('direct', 'refused', 'refresh', 'exhausted', *RESETS, 'upgrade-rotate', *UPGRADE_FAILURES,
             *HELLO_CHANGES)
ARGS = ['--home', './home', 'inspect', peer.AGENT['id'], '--json']
LOOKUP = dict(type='fetch_agent_request', agentId=peer.AGENT['id'])
REFUSAL = dict(requestType=LOOKUP['type'], code='DAEMON_CONNECTION_LOST', error='Fixture refused')
SERVER = 'rp13l-inspect'


def address(listener):
    port = listener.getsockname()[1]
    if port == 6767:
        raise ValueError('reserved inspect port')
    return f'127.0.0.1:{port}'


def publish(path, listen, *, server_id=SERVER, owner_pid=None):
    record = dict(pid=os.getpid() if owner_pid is None else owner_pid, uid=os.getuid(),
                  serverId=server_id, listen=listen,
                  bootId=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                  startedAt='2026-01-01T00:00:00Z', hostname='test-host')
    return replace_record(path, encode(record))


def replace_record(path, data):
    stage = path.with_suffix('.next')
    stage.write_bytes(data)
    stage.chmod(0o600)
    stage.replace(path)
    return file_state(path)


def republish_after_hello(conn, stream, pid, owner, scenario):
    # Keep the first connection writable. Only the CLI can initiate a reconnect.
    conn.setblocking(False)
    if stream.peek(1) or select.select([conn], [], [], 0)[0]:
        raise ValueError('unexpected inspect traffic before republishing')
    conn.settimeout(8)
    before = json.loads(owner.data)
    if 'heartbeat' in before or file_state(pid) != owner:
        raise ValueError('unexpected initial inspect record')
    data = encode(dict(before, heartbeat=True)) if scenario == 'hello-heartbeat' else owner.data
    current = replace_record(pid, data)
    if current.data != data or current.mode != owner.mode:
        raise ValueError('unexpected republished inspect record')
    after = json.loads(current.data)
    return current, {k: after[k] for k in evidence.delta(before, after)}


@contextmanager
def reset_before_query(proc, conn, stream, info):
    """Pause only this child. Drain server_info into its TCP stack before RST."""
    handle = os.pidfd_open(proc.pid)
    try:
        signal.pidfd_send_signal(handle, signal.SIGSTOP)
        deadline = time.monotonic() + 3
        while not os.waitid(os.P_PIDFD, handle, os.WSTOPPED | os.WNOHANG):
            if time.monotonic() >= deadline:
                raise ValueError('inspect did not stop after hello')
            time.sleep(0.005)
        conn.setblocking(False)
        if stream.peek(1) or select.select([conn], [], [], 0)[0]:
            raise ValueError('unexpected inspect traffic before server_info')
        conn.settimeout(3)
        peer.reply(conn, 'status', **info)
        while fcntl.ioctl(conn, termios.TIOCOUTQ, bytes(4)) != bytes(4):
            if time.monotonic() >= deadline:
                raise ValueError('inspect server_info was not acknowledged')
            time.sleep(0.005)
        conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        stream.close()
        conn.close()
        yield
    finally:
        try:
            signal.pidfd_send_signal(handle, signal.SIGCONT)
        finally:
            os.close(handle)


def rotate_upgrade(conn, stream, pid, owner, listen, scenario):
    """Publish after parsing the HTTP request, before any response or FIN."""
    class Switch:
        def sendall(self, response):
            if file_state(pid) != owner:
                raise ValueError('inspect changed discovery before upgrade')
            conn.setblocking(False)
            if stream.peek(1) or select.select([conn], [], [], 0)[0]:
                raise ValueError('unexpected inspect traffic before upgrade')
            conn.settimeout(8)
            self.published = publish(pid, listen)
            if scenario == 'upgrade-rotate':
                conn.sendall(response)
                return
            if scenario == 'upgrade-invalid':
                conn.sendall(b'HTTP/1.1 invalid\r\n\r\n')
            elif scenario != 'upgrade-eof':
                raise ValueError('unknown inspect upgrade fault')
            conn.shutdown(socket.SHUT_WR)
            if stream.read(1):
                raise ValueError('inspect sent data without a successful upgrade')

    switch = Switch()
    conn.settimeout(8)
    peer.upgrade(stream, switch)
    return switch.published


def handshake(conn, stream, pid, version, side, client, *, upgraded=False):
    if not upgraded:
        conn.settimeout(8)
        peer.upgrade(stream, conn)
    hello, identity = peer.read_hello(stream, pid, version, side, client)
    if side == 'rust' and identity is not None:
        raise ValueError('unexpected Rust inspect client file')
    return profiles.catalog.digest(hello), identity


def read_lookup(conn, stream, pid, side, info, *, request=LOOKUP, allow_eof=False):
    peer.reply(conn, 'status', **info)
    if allow_eof and not stream.peek(1):
        return None, None
    frame = peer.receive(stream)
    key = frame['message']['requestId']
    # Rust starts its request counter at one on each new Client.
    valid = peer.UUID.fullmatch(key) if side == 'node' else key == f'cli-{pid}-1'
    if not valid:
        raise ValueError('invalid inspect request ID')
    check_request(frame, request, key, None)
    return key, frame['message']['type']


def bind_upgrade_home(err, home):
    # Node names this home in both the error message and the suggested command.
    path = os.fsencode(home)
    if b'$home' in err or err.count(path) != 2:
        raise ValueError('unbound inspect upgrade home')
    return err.replace(path, b'$home')


def observe(program, version, side, scenario):
    with tempfile.TemporaryDirectory(prefix='rp13l-inspect-') as tmp, socket.create_server(
            ('127.0.0.1', 0)) as old, socket.create_server(('127.0.0.1', 0)) as new:
        root = Path(tmp)
        home, user = root / 'home', root / 'user'
        for folder in (home, user):
            folder.mkdir(mode=0o700)
        pid, config, client = (home / name for name in ('paseo.pid', 'config.json', 'cli-client-id'))
        first, replacement = address(old), address(new)
        owner = publish(pid, first)
        config.write_bytes(encode(peer.initial(first)))
        config.chmod(0o600)
        before = file_state(config)
        env = dict(isolated_env(user), PASEO_HOME=str(user / 'fallback'), PATH='/usr/bin:/bin')
        trace, identity = [], None
        info = dict(status='server_info', protocolVersion=1, serverId=SERVER, version=version)
        follow = old if scenario in ('reset-same', *HELLO_CHANGES) else new
        attempts = [old, follow, follow] if scenario in RESETS else [old, follow]
        with subprocess.Popen([*program, *ARGS], cwd=root, env=env, start_new_session=True,
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              umask=0o077) as proc:
            try:
                for step, listener in enumerate(attempts):
                    if not peer.connected(listener, proc):
                        break
                    conn, _ = listener.accept()
                    with conn, conn.makefile('rb') as stream:
                        entry = dict(endpoint='old' if listener is old else 'new')
                        trace.append(entry)
                        rotated = step == 0 and scenario in ('upgrade-rotate', *UPGRADE_FAILURES)
                        if rotated:
                            previous = owner
                            owner = rotate_upgrade(conn, stream, pid, owner, replacement, scenario)
                            if scenario in UPGRADE_FAILURES:
                                identity = file_state(client)
                                entry.update(discovery=transition(previous, owner), hello=None, request=None,
                                             result='http-eof' if scenario == 'upgrade-eof' else 'invalid-status')
                                continue
                            entry['before_101'] = transition(previous, owner)
                            if not stream.peek(1):  # Blocking read. EOF proves no hello on this connection.
                                entry.update(hello=None, request=None, result='eof')
                                continue
                        entry['hello'], identity = handshake(conn, stream, proc.pid, version, side, client,
                                                              upgraded=rotated)
                        if file_state(pid) != owner or file_state(config) != before:
                            raise ValueError('inspect changed discovery during handshake')
                        if scenario in RESETS and step == 0:
                            with reset_before_query(proc, conn, stream, info):
                                previous = owner
                                if scenario == 'reset-rotate':
                                    owner = publish(pid, replacement)
                                entry.update(request=None, result='reset', discovery=transition(previous, file_state(pid)))
                            continue
                        republished = step == 0 and scenario in HELLO_CHANGES
                        if republished:
                            previous = owner
                            owner, entry['changed'] = republish_after_hello(conn, stream, pid, previous, scenario)
                            entry['after_hello'] = transition(previous, owner)
                        key, entry['request'] = read_lookup(conn, stream, proc.pid, side, info, allow_eof=republished)
                        if key is None:
                            entry['result'] = 'eof'
                            continue
                        if scenario in RESETS and step == 1:
                            entry['result'] = 'disconnect'
                            continue
                        if listener is old and scenario in ('refresh', 'exhausted'):
                            if file_state(pid) != owner or file_state(config) != before:
                                raise ValueError('inspect changed discovery before disconnect')
                            owner = publish(pid, replacement)
                            entry['result'] = 'republish-disconnect'
                            continue
                        if scenario == 'exhausted':
                            entry['result'] = 'disconnect'
                            break
                        kind, payload = ('rpc_error', REFUSAL) if scenario == 'refused' else (
                            'fetch_agent_response', dict(agent=peer.AGENT, error=None))
                        peer.reply(conn, kind, requestId=key, **payload)
                        entry['result'] = kind
                        if stream.read(1) not in (b'', b'\x88'):
                            raise ValueError('extra inspect RPC')
                        break
                out, err = proc.communicate(timeout=8)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
        if (not trace or select.select([old, new], [], [], 0)[0] or proc.returncode < 0
                or home.is_symlink() or user.is_symlink() or any(user.iterdir())
                or set(root.iterdir()) != {home, user} or set(home.iterdir()) - {client, config, pid}
                or file_state(pid) != owner or file_state(config) != before or file_state(client) != identity):
            raise ValueError('unexpected inspect connection, exit or disk effects')
        if scenario == 'refused':
            # A literal placeholder cannot stand in for the request we just received.
            out, err = peer.bind_streams(out, err, [key])
        if scenario in UPGRADE_FAILURES and side == 'node':
            err = bind_upgrade_home(err, home)
        return dict(trace=trace, exit=proc.returncode, stdout=fingerprint(out), stderr=fingerprint(err),
                    client=classify(identity), change=transition(None, identity))


def collect(version, oracle, cli):
    node, base = oracle
    rows = []
    for scenario in SCENARIOS:
        left = observe([node, base / 'cli/bin/paseo'], version, 'node', scenario)
        right = observe([cli], version, 'rust', scenario)
        rows.append(dict(case_id=evidence.case_id(version, 'cli.inspect.' + scenario),
                         node=left, rust=right, differences=evidence.delta(left, right)))
    return rows


def streams(scenario, node, *, server_id=SERVER):
    if scenario in ('direct', 'upgrade-rotate', *HELLO_CHANGES) or (
            not node and scenario in ('refresh', 'reset-rotate', 'upgrade-eof')):
        data = dict(Id=peer.AGENT['id'], Name='甲', Provider='pi', Model='-', Thinking='auto',
                    Status='running', Archived=False, ArchivedAt=None, Mode='default', Cwd='/fixture',
                    CreatedAt=peer.AGENT['createdAt'], UpdatedAt=peer.AGENT['updatedAt'], LastUsage=None,
                    Capabilities=dict(Streaming=False, Persistence=False, DynamicModes=False, McpServers=False),
                    AvailableModes=[], PendingPermissions=[], Worktree=None, ParentAgentId=None)
        return 0, encode(data), b''
    code = 'DAEMON_CONNECTION_LOST'
    if scenario in UPGRADE_FAILURES:
        if node:
            reason = 'socket hang up' if scenario == 'upgrade-eof' else 'Parse Error: Invalid status code'
            error = dict(code='DAEMON_UNREACHABLE', message='Cannot connect to daemon at home $home: ' + reason,
                         details='Start with: paseo daemon start --home "$home"')
        else:
            error = dict(code='PROTOCOL_ERROR', message='Invalid daemon WebSocket response')
    elif scenario == 'refused':
        error = dict(code=code, message='Fixture refused')
        if node:
            error = dict(name='DaemonRpcError', requestId='$request-1', requestType='fetch_agent_request',
                         code=code, serverId=server_id, userMessage='Fixture refused',
                         message='Fixture refused requestType=fetch_agent_request code=' + code)
    elif node:
        error = dict(code=code, serverId=server_id, outcome='unknown', name='DaemonConnectionError',
                     message='Transport closed (code 1006)')
    else:
        error = dict(code=code, message='Daemon connection closed; mutation outcome may be unknown')
    return 1, b'', encode(dict(error=error))


def expected_trace(version, side, scenario):
    hello = profiles.catalog.digest(peer.hello(version, side))
    query = dict(hello=hello, request='fetch_agent_request')
    if scenario in HELLO_CHANGES:
        changed = {'heartbeat': True} if scenario == 'hello-heartbeat' else {}
        first = dict(endpoint='old', hello=hello, after_hello='replaced', changed=changed)
        if side == 'rust' and changed:
            return [dict(first, request=None, result='eof'),
                    dict(query, endpoint='old', result='fetch_agent_response')]
        return [dict(first, request='fetch_agent_request', result='fetch_agent_response')]
    if scenario in UPGRADE_FAILURES:
        failure = {'upgrade-eof': 'http-eof', 'upgrade-invalid': 'invalid-status'}[scenario]
        trace = [dict(endpoint='old', discovery='replaced', hello=None, request=None, result=failure)]
        if side == 'rust' and scenario == 'upgrade-eof':
            trace.append(dict(query, endpoint='new', result='fetch_agent_response'))
        return trace
    if scenario == 'upgrade-rotate':
        if side == 'node':
            return [dict(query, endpoint='old', before_101='replaced', result='fetch_agent_response')]
        return [dict(endpoint='old', before_101='replaced', hello=None, request=None, result='eof'),
                dict(query, endpoint='new', result='fetch_agent_response')]
    if scenario in RESETS:
        rotated = scenario == 'reset-rotate'
        trace = [dict(hello=hello, endpoint='old', request=None, result='reset',
                      discovery='replaced' if rotated else 'same')]
        if side == 'rust':
            trace.append(dict(query, endpoint='new' if rotated else 'old', result='disconnect'))
            if rotated:
                trace.append(dict(query, endpoint='new', result='fetch_agent_response'))
        return trace
    first = {'direct': 'fetch_agent_response', 'refused': 'rpc_error'}.get(scenario, 'republish-disconnect')
    trace = [dict(query, endpoint='old', result=first)]
    if side == 'rust' and scenario in ('refresh', 'exhausted'):
        result = 'disconnect' if scenario == 'exhausted' else 'fetch_agent_response'
        trace.append(dict(query, endpoint='new', result=result))
    return trace


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    for scenario, row in zip(SCENARIOS, rows, strict=True):
        if (set(row) != {'case_id', 'node', 'rust', 'differences'}
                or row['case_id'] != f'rp13l.extensions.cli.inspect.{scenario}.{tag}.r1'
                or row['differences'] != evidence.delta(row['node'], row['rust'])):
            raise ValueError('incorrect inspect comparison')
        for side in ('node', 'rust'):
            node = side == 'node'
            code, out, err = streams(scenario, node)
            trace = expected_trace(version, side, scenario)
            expected = dict(trace=trace, exit=code, stdout=fingerprint(out), stderr=fingerprint(err),
                            client='private' if node else 'absent', change='created' if node else 'same')
            if fields := evidence.delta(expected, row[side]):
                raise ValueError(f"wrong inspect evidence {row['case_id']} {side} {fields}")


def outcome(observation):
    endpoints = ','.join(f"{entry['endpoint']}/{entry['result']}" for entry in observation['trace'])
    return f"{endpoints} exit={observation['exit']}"


def mutations(rows):
    direct, refused, refresh, exhausted, same, rotate, upgrade, eof, invalid, _, heartbeat = rows
    first, second = refresh['rust']['trace']
    reset, lost, retry = rotate['rust']['trace']
    closed, selected = upgrade['rust']['trace']
    original, = upgrade['node']['trace']
    dropped, recovered = eof['rust']['trace']
    rejected, = invalid['rust']['trace']
    stale, current = heartbeat['rust']['trace']
    kept, = heartbeat['node']['trace']
    for name, index, side, field, change in (
        ('ready-only', 2, 'rust', 'trace', direct['rust']['trace']),
        ('missing-retry', 2, 'rust', 'trace', [first]),
        ('old-port', 2, 'rust', 'trace', [first, dict(second, endpoint='old')]),
        ('third-query', 3, 'rust', 'trace', [*exhausted['rust']['trace'], second]),
        ('mutation', 2, 'rust', 'trace', [first, dict(second, request='cancel_agent_request')]),
        ('changed-hello', 2, 'rust', 'trace', [first, dict(second, hello='0' * 64)]),
        ('retry-refusal', 1, 'rust', 'trace', [*refused['rust']['trace'], second]),
        ('node-retry', 2, 'node', 'trace', [*refresh['node']['trace'], second]),
        ('boolean-exit', 2, 'rust', 'exit', False),
        ('client-created', 2, 'rust', 'client', 'private'),
        ('wrong-failure', 1, 'node', 'stderr', refresh['node']['stderr']),
        ('wrong-receipt', 3, 'rust', 'stderr', refused['rust']['stderr']),
        ('late-reset', 5, 'rust', 'trace', [dict(reset, request=first['request']), lost, retry]),
        ('no-publication', 5, 'rust', 'trace', [dict(reset, discovery='same'), lost, retry]),
        ('stale-after-reset', 5, 'rust', 'trace', [reset, dict(lost, endpoint='old'), retry]),
        ('missing-disconnect', 5, 'rust', 'trace', [reset, retry]),
        ('extra-replay', 4, 'rust', 'trace', [*same['rust']['trace'], dict(retry, endpoint='old')]),
        ('node-reset-swapped', 4, 'node', 'trace', rotate['node']['trace']),
        ('misreported-exit', 5, 'rust', 'exit', same['rust']['exit']),
        ('old-hello', 6, 'rust', 'trace', [dict(closed, hello=selected['hello']), selected]),
        ('never-rotated', 6, 'rust', 'trace', direct['rust']['trace']),
        ('replayed-query', 6, 'rust', 'trace', refresh['rust']['trace']),
        ('upgrade-no-publication', 6, 'node', 'trace', direct['node']['trace']),
        ('new-address', 6, 'node', 'trace', [dict(original, endpoint='new')]),
        ('eof-after-101', 7, 'rust', 'trace', upgrade['rust']['trace']),
        ('eof-no-reconnect', 7, 'rust', 'trace', [dropped]),
        ('eof-stale-reconnect', 7, 'rust', 'trace', [dropped, dict(recovered, endpoint='old')]),
        ('eof-node-parser-error', 7, 'node', 'stderr', invalid['node']['stderr']),
        ('eof-early-hello', 7, 'node', 'trace', [dict(dropped, hello=original['hello'])]),
        ('invalid-retry', 8, 'rust', 'trace', [rejected, recovered]),
        ('invalid-as-disconnect', 8, 'rust', 'stderr', exhausted['rust']['stderr']),
        ('invalid-as-eof', 8, 'node', 'trace', eof['node']['trace']),
        ('invalid-lost-client', 8, 'node', 'client', 'absent'),
        ('identical-republish-reconnect', 9, 'rust', 'trace', [dict(stale, changed={}), current]),
        ('missing-republication', 9, 'node', 'trace', direct['node']['trace']),
        ('ignored-heartbeat', 10, 'rust', 'trace', [dict(kept, hello=stale['hello'])]),
        ('heartbeat-type', 10, 'rust', 'trace', [dict(stale, changed={'heartbeat': 1}), current]),
        ('stale-query', 10, 'rust', 'trace', [dict(stale, request=current['request']), current]),
        ('missing-reconnect', 10, 'rust', 'trace', [stale]),
        ('changed-port', 10, 'rust', 'trace', [stale, dict(current, endpoint='new')]),
        ('node-heartbeat-omitted', 10, 'node', 'trace', [dict(kept, changed={})]),
    ):
        altered = deepcopy(rows)
        row = altered[index]
        row[side][field] = change
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield name, altered


class UpgradeDiagnostics(unittest.TestCase):
    def test_both_error_paths_must_name_this_home(self):
        home = Path('/tmp/rp13l-inspect-fixture/home')
        for scenario in UPGRADE_FAILURES:
            template = streams(scenario, True)[2]
            raw = template.replace(b'$home', os.fsencode(home))
            self.assertEqual(bind_upgrade_home(raw, home), template)
            for name, changed in (
                ('literal', template),
                ('mixed', template.replace(b'$home', os.fsencode(home), 1)),
                ('other-home', raw.replace(os.fsencode(home), b'/tmp/other/home', 1)),
            ):
                with self.subTest(scenario=scenario, change=name), self.assertRaisesRegex(ValueError, 'unbound'):
                    bind_upgrade_home(changed, home)


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class InspectRetry(unittest.TestCase):
    def test_read_only_replay_across_endpoint_changes(self):
        plans, _ = profiles.profiles()
        self.assertEqual(tuple(plans), (profiles.VERSION, profiles.LEGACY_VERSION))
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                rows = collect(version, profile['oracle'], cli.path)
                check(version, rows)
                # Identical terminal results and even the same list of Node/Rust
                # differences do not show which connection carried the lookup.
                republish, heartbeat = rows[-2:]
                self.assertEqual(republish['differences'], heartbeat['differences'])
                for side in ('node', 'rust'):
                    self.assertEqual(evidence.delta(republish[side], heartbeat[side]), ['trace'])
                for row in rows:
                    print(row['case_id'], 'node', outcome(row['node']), 'rust', outcome(row['rust']),
                          'different', row['differences'], flush=True)
                for name, altered in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(
                            ValueError, 'wrong inspect evidence'):
                        check(version, altered)
