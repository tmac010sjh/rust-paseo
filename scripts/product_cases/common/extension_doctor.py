"""Isolated Rust doctor against a silent or scripted local status endpoint."""
import json
from pathlib import Path
import re
import select
import socket
import subprocess
import sys
import tempfile
import time

from cli_list import file_state
from extensions import digest, doctor_format, doctor_output, sha
from oracle import CATALOG, isolated_env

sys.path.insert(0, str(CATALOG.parents[1]))
try:
    from cli_outcomes.peer import receive, reply, upgrade
finally:
    sys.path.pop(0)


NAMES = ('protocol', 'no-capability', 'disabled', 'connected', 'disconnected', 'unknown',
         'rpc-error', 'wrong-id-timeout', 'hello-timeout', 'recovered')
RELAYS = {
    'disabled': (False, False, 'ok', 'Relay is disabled in daemon configuration.'),
    'connected': (True, True, 'ok', 'Relay is configured and connected.'),
    'disconnected': (True, False, 'warning', 'Relay is enabled but not currently connected.'),
    'unknown': (None, None, 'skipped', 'Daemon did not provide a recognizable relay state.'),
    'recovered': (True, True, 'ok', 'Relay is configured and connected.'),
}
ARGS = ['doctor', '--json']
EMPTY = sha(b'')


def expectations(name):
    def daemon(status, message, **details):
        return dict(name='daemon', status=status, message=message, **details)

    def skipped(message):
        return dict(name='relay', status='skipped', message=message)

    if name == 'hello-timeout':
        return [daemon('warning', 'Daemon probe exceeded the 2-second time limit.'),
                skipped('Relay state is unavailable without a daemon status response.')]
    if name == 'protocol':
        return [daemon('error', 'Daemon protocol version is incompatible (reported Some(2), expected 1).'),
                skipped('Relay state was skipped because the daemon protocol is incompatible.')]
    if name == 'no-capability':
        return [daemon('warning', 'Daemon is reachable with protocol 1 (version unknown), but status RPC is unavailable.',
                       details=dict(protocolVersion=1, version='unknown', statusRpc=False)),
                skipped('This daemon does not expose relay status.')]
    if name in ('rpc-error', 'wrong-id-timeout'):
        return [daemon('warning', 'Daemon handshake succeeded, but status RPC failed or timed out.'),
                skipped('Relay state is unavailable because daemon status could not be read.')]
    enabled, connected, status, message = RELAYS[name]
    return [daemon('ok', 'Daemon is reachable; protocol 1 and status RPC are available (version 0.21.0).',
                   details=dict(protocolVersion=1, version='0.21.0', statusRpc=True)),
            dict(name='relay', status=status, message=message, details=dict(enabled=enabled, connected=connected))]


def contract(name, *, remote=False):
    if name == 'hello-timeout':
        return ['hello'] if remote else ['hello', 'hello']
    labels = ['hello', 'status']
    if name not in ('protocol', 'no-capability'):
        response = {'rpc-error': 'rpc_error', 'wrong-id-timeout': 'unrelated'}.get(name, 'daemon.get_status.response')
        labels.extend(['daemon.get_status.request', response])
    return labels


def identity(name):
    return dict(domain='extensions', behavior_id='rust:cli:doctor', journey='doctor-peer',
                step=NAMES.index(name) + 1, scenario=name, args=ARGS,
                kind='rejection' if name == 'protocol' else 'positive',
                case_id=f'rp13b.extensions.cli.doctor.peer-{name}.r1',
                case_sha256=digest([name, ARGS, contract(name), expectations(name)]))


def read_cli_hello(stream, conn, pid):
    upgrade(stream, conn)
    hello = dict(type='hello', clientId=f'rust-cli-{pid}', clientType='cli', protocolVersion=1,
                 capabilities=dict(selective_agent_timeline=True, owned_subscriptions=True,
                                   agent_active_turn_behaviors=True))
    if digest(receive(stream)) != digest(hello):
        raise ValueError('unexpected Rust CLI hello')


def exchange(listener, pid, name, *, remote=False):
    trace = []
    for _ in range(2 if name == 'hello-timeout' and not remote else 1):
        conn, _ = listener.accept()
        with conn, conn.makefile('rb') as stream:
            conn.settimeout(6)
            read_cli_hello(stream, conn, pid)
            trace.append('hello')
            if name != 'hello-timeout':
                reply(conn, 'status', status='server_info', protocolVersion=2 if name == 'protocol' else 1,
                      version='private-marker' if name == 'no-capability' else '0.21.0',
                      features={} if name == 'no-capability' else {'daemonStatusRpc': True})
                trace.append('status')
            if name not in ('protocol', 'hello-timeout', 'no-capability'):
                request_id = f'cli-{pid}-1'
                request = dict(type='daemon.get_status.request', includeProviders=False, requestId=request_id)
                if digest(receive(stream)) != digest(dict(type='session', message=request)):
                    raise ValueError('unexpected doctor status request')
                trace.append(request['type'])
                if name == 'rpc-error':
                    reply(conn, 'rpc_error', requestId=request_id, requestType=request['type'],
                          error='private-marker', code='unavailable')
                    trace.append('rpc_error')
                elif name == 'wrong-id-timeout':
                    reply(conn, 'daemon.get_status.response', requestId='unrelated', relay={'enabled': False})
                    trace.append('unrelated')
                else:
                    enabled, connected, _, _ = RELAYS[name]
                    relay = dict(enabled=enabled, connected=connected, endpoint='private-marker')
                    if name == 'unknown':
                        relay.update(enabled='yes', connected=1)
                    reply(conn, 'daemon.get_status.response', requestId=request_id, relay=relay)
                    trace.append('daemon.get_status.response')
            if stream.read(1) not in (b'', b'\x88'):
                raise ValueError('extra doctor request')
    return trace


def normalized(name, label):
    if label == 'other':
        return None
    return sha(doctor_output('$HOME', '$AVAILABLE', '$TOTAL', label == 'json-low', 'json',
                             peer=expectations(name)))


def valid(row, name):
    return (row['exit_code'] == int(name == 'protocol') and row['stderr_sha256'] == EMPTY
            and row['stdout_sha256'] != EMPTY and row['trace'] == contract(name) and row['unchanged']
            and row['observation'] in ('json-ok', 'json-low') and row['deadline_ok']
            and row['normalized_sha256'] == normalized(name, row['observation']))


def probe(binary, name):
    with tempfile.TemporaryDirectory(prefix='rp13b-doctor-') as tmp, socket.socket() as listener:
        root = Path(tmp)
        home = root / 'home'
        home.mkdir(mode=0o700)
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        if port == 6767:
            raise RuntimeError('reserved doctor port')
        listener.listen(1)
        listener.settimeout(6)
        pid = home / 'paseo.pid'
        pid.write_text(json.dumps({'listen': f'127.0.0.1:{port}'}))
        pid.chmod(0o600)
        before = file_state(pid)
        env = dict(isolated_env(home), PATH=str(root / 'empty'))
        start = time.monotonic()
        with subprocess.Popen([binary, '--home', home, *ARGS], cwd=root, env=env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True) as proc:
            try:
                trace = exchange(listener, proc.pid, name)
                out, err = proc.communicate(timeout=5)
            except (OSError, ValueError, AssertionError, KeyError, TypeError, AttributeError):
                raise RuntimeError('doctor peer exchange failed: ' + name) from None
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
        elapsed = time.monotonic() - start
        if select.select([listener], [], [], 0)[0]:
            raise RuntimeError('extra doctor connection')
        unchanged = (list(root.iterdir()) == [home] and not home.is_symlink() and list(home.iterdir()) == [pid]
                     and file_state(pid) == before)
        label = doctor_format(out, home, 'json', peer=expectations(name))
        row = dict(identity(name), exit_code=proc.returncode, stdout_sha256=sha(out), stderr_sha256=sha(err),
                   observation=label, normalized_sha256=normalized(name, label), trace=trace, unchanged=unchanged,
                   deadline_ok=not name.endswith('-timeout') or 1.9 <= elapsed < 6)
        row['assertion_ok'] = valid(row, name)
        row['evidence_sha256'] = digest(row)
        return row


def check_doctor(rows):
    if len(rows) != len(NAMES):
        raise ValueError('missing or extra doctor peer result')
    fields = {'exit_code', 'stdout_sha256', 'stderr_sha256', 'observation', 'normalized_sha256',
              'trace', 'unchanged', 'deadline_ok', 'assertion_ok', 'evidence_sha256'}
    for name, row in zip(NAMES, rows, strict=True):
        case = identity(name)
        if (not isinstance(row, dict) or row.keys() != case.keys() | fields
                or digest({k: row[k] for k in case}) != digest(case)
                or type(row['exit_code']) is not int or type(row['unchanged']) is not bool
                or type(row['deadline_ok']) is not bool or row['trace'] != contract(name)
                or row['observation'] not in ('json-ok', 'json-low', 'other')
                or row['normalized_sha256'] != normalized(name, row['observation'])
                or any(not isinstance(row[k], str) or not re.fullmatch('[0-9a-f]{64}', row[k])
                       for k in ('stdout_sha256', 'stderr_sha256'))
                or row['assertion_ok'] is not valid(row, name)
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})):
            raise ValueError('inconsistent doctor peer evidence: ' + name)
