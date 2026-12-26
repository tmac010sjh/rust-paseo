"""Rust doctor target selection with a single private endpoint and no production state."""
import json
from pathlib import Path
import re
import select
import socket
import subprocess
import tempfile
import time

from cli_list import file_state
from extension_doctor import contract, exchange, expectations
from extensions import digest, doctor_output, sha
from oracle import isolated_env

# All addresses below expand to the same listener. The conflict deliberately
# uses two different strings for that one endpoint, never a second host.
REMOTE = {
    'offline': ['--host', 'tcp://$ADDR', 'doctor', '--offline', '--json'],
    'offline-table': ['doctor', '--offline', '--host=ws://$ADDR/ws'],
    'blank': ['doctor', '--host', ' ', '--json'],
    'mixed-home': ['--home', '.paseo', 'doctor', '--host', '$ADDR', '--json'],
    'mixed-hosts': ['--host', '$ADDR', 'doctor', '--host', 'tcp://$ADDR', '--json'],
    'mixed-env': ['doctor', '--json'],
    'protocol': ['doctor', '--host', 'ws://$ADDR/ws', '--json'],
    'no-capability': ['--host', '$ADDR', 'doctor', '--json'],
    'disabled': ['--host', '$ADDR', 'doctor', '--host=$ADDR', '--json'],
    'connected': ['doctor', '--json'],  # PASEO_HOST without PASEO_HOME
    'disconnected': ['doctor', '--host', 'tcp://$ADDR'],
    'unknown': ['doctor', '--host', '$ADDR', '--json'],
    'rpc-error': ['doctor', '--json', '--host=ws://$ADDR/ws'],
    'wrong-id-timeout': ['--json', 'doctor', '--host', '$ADDR'],
    'hello-timeout': ['--host', 'tcp://$ADDR', 'doctor', '--json'],
    'recovered': ['doctor', '--host', 'ws://$ADDR/ws', '--json'],
}
ERRORS = {
    'blank': ('TARGET_INVALID', 'Target requires a non-empty value'),
    'mixed-home': ('TARGET_AMBIGUOUS', 'Choose either --home or --host, not both.'),
    'mixed-hosts': ('TARGET_AMBIGUOUS', 'Conflicting duplicate --host selectors.'),
    'mixed-env': ('TARGET_AMBIGUOUS', 'PASEO_HOME and PASEO_HOST are both set. Choose --home or --host explicitly.'),
}
HOST_ENV = {'connected': 'tcp://$ADDR', 'mixed-env': '$ADDR', 'recovered': 'ws://$ADDR/unused'}


def expected(name):
    if name in ERRORS:
        code, message = ERRORS[name]
        data = json.dumps(dict(error=dict(code=code, message=message)), indent=2) + '\n'
        return 1, sha(b''), sha(data.encode()), []
    fmt = 'json' if '--json' in REMOTE[name] else 'table'
    offline = '--offline' in REMOTE[name]
    peer = None if offline else expectations(name)
    out = doctor_output(None, None, None, False, fmt, peer=peer, remote=True)
    return int(name == 'protocol'), sha(out), sha(b''), [] if offline else contract(name, remote=True)


def identity(name):
    args = REMOTE[name]
    return dict(domain='extensions', behavior_id='rust:cli:doctor', journey='doctor-remote',
                step=list(REMOTE).index(name) + 1, scenario=name, args=args,
                kind='rejection' if expected(name)[0] else 'positive',
                case_id=f'rp13b.extensions.cli.doctor.remote-{name}.r1',
                case_sha256=digest([name, args, HOST_ENV.get(name), name != 'connected', expected(name)]))


def valid(row, name):
    observed = tuple(row[k] for k in ('exit_code', 'stdout_sha256', 'stderr_sha256', 'trace'))
    return observed == expected(name) and row['unchanged'] and row['deadline_ok']


def probe_remote(binary, name):
    with tempfile.TemporaryDirectory(prefix='rp13b-remote-') as tmp, socket.socket() as listener:
        root = Path(tmp)
        home = root / '.paseo'
        home.mkdir(mode=0o700)
        # A local doctor would report an error on this malformed configuration.
        sentinel = home / 'config.json'
        sentinel.write_bytes(b'{"fixture":')
        sentinel.chmod(0o600)
        before = file_state(sentinel)
        initial = (root.stat().st_ctime_ns, home.stat().st_ctime_ns)
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        if port == 6767:
            raise RuntimeError('reserved doctor port')
        listener.listen(1)
        listener.settimeout(6)
        address = f'127.0.0.1:{port}'
        args = [arg.replace('$ADDR', address) for arg in REMOTE[name]]
        env = dict(isolated_env(root), PATH=str(root / 'empty'), TMPDIR=tmp, PASEO_HOME=str(home))
        if name in HOST_ENV:
            env['PASEO_HOST'] = HOST_ENV[name].replace('$ADDR', address)
        if name == 'connected':
            del env['PASEO_HOME']
        start = time.monotonic()
        with subprocess.Popen([binary, *args], cwd=root, env=env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True) as proc:
            try:
                trace = exchange(listener, proc.pid, name, remote=True) if expected(name)[3] else []
                out, err = proc.communicate(timeout=6)
            except (OSError, ValueError, AssertionError, KeyError, TypeError, AttributeError, subprocess.TimeoutExpired):
                raise RuntimeError('remote doctor exchange failed: ' + name) from None
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
        elapsed = time.monotonic() - start
        if select.select([listener], [], [], 0)[0]:
            raise RuntimeError('unexpected remote doctor connection: ' + name)
        unchanged = (list(root.iterdir()) == [home] and not home.is_symlink()
                     and list(home.iterdir()) == [sentinel] and file_state(sentinel) == before
                     and initial == (root.stat().st_ctime_ns, home.stat().st_ctime_ns))
        row = dict(identity(name), exit_code=proc.returncode, stdout_sha256=sha(out), stderr_sha256=sha(err),
                   trace=trace, unchanged=unchanged, deadline_ok=not name.endswith('-timeout') or 1.9 <= elapsed < 6)
        row['assertion_ok'] = valid(row, name)
        row['evidence_sha256'] = digest(row)
        return row


def check_remote(rows):
    if len(rows) != len(REMOTE):
        raise ValueError('missing or extra remote doctor evidence')
    fields = {'exit_code', 'stdout_sha256', 'stderr_sha256', 'trace', 'unchanged',
              'deadline_ok', 'assertion_ok', 'evidence_sha256'}
    for name, row in zip(REMOTE, rows, strict=True):
        case = identity(name)
        if (not isinstance(row, dict) or row.keys() != case.keys() | fields
                or digest({k: row[k] for k in case}) != digest(case)
                or type(row['exit_code']) is not int or type(row['unchanged']) is not bool
                or type(row['deadline_ok']) is not bool or row['trace'] != expected(name)[3]
                or any(not isinstance(row[k], str) or not re.fullmatch('[0-9a-f]{64}', row[k])
                       for k in ('stdout_sha256', 'stderr_sha256'))
                or row['assertion_ok'] is not valid(row, name)
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})):
            raise ValueError('inconsistent remote doctor evidence: ' + name)
