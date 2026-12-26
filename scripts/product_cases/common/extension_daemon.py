"""Local-only CLI output on an idle home and an already running private worker."""
from contextlib import contextmanager
import json
from pathlib import Path
import re
import subprocess
import tempfile

from cli_list import CONFIG, check_peer, file_state, transition
from extension_actions import display
from extension_lists import FLAGS, STEPS, read_terminal, terminal
from extension_worker import locked, ready, snapshot
from extensions import digest, sha
from oracle import isolated_env

OPERATIONS = {'status': [], 'stop': [], 'set-password': ['--remove'],
              'start': ['--foreground', '--listen', '127.0.0.1:0', '--timeout', '5']}
COVERED = {f'daemon.{op}:{flag}' for op in OPERATIONS for flag in FLAGS} | {
    'daemon.start:--host', 'daemon.start:--json', 'daemon.set-password:--host'}
LOCAL_ONLY = ('start', 'set-password')
COUNT = len(OPERATIONS) * len(STEPS) + len(LOCAL_ONLY)
SEED = dict(version=1, daemon=dict(auth={}, relay=dict(enabled=False)), custom='retained')
SAVED = dict(version=1, daemon=dict(relay=dict(enabled=False)), custom='retained')


def pretty(value):
    return (json.dumps(value, indent=2) + '\n').encode()


def expected(op, fmt, home='$HOME', pid='$PID', listen='$LISTEN'):
    if fmt == 'remote':
        error = dict(code='LOCAL_OPERATION', message='This is a local operation; use --home.')
        return 1, b'', pretty(dict(error=error))
    if fmt == 'error':
        if op == 'stop':
            error = dict(code='TERMINALS_KEEP_UNSUPPORTED', message='This daemon cannot preserve terminals across shutdown')
        elif op == 'status':
            error = dict(code='TARGET_AMBIGUOUS', message='Conflicting duplicate --home selectors.')
        else:
            error = dict(code='TARGET_AMBIGUOUS', message='Choose either --home or --host, not both.')
        return 1, b'', pretty(dict(error=error))
    if op == 'status':
        data = dict(home=home, pid=None, startedAt=None, listen=None, hostname=None, configuredListen='127.0.0.1:0',
                    localDaemon='stopped', desktopManaged=False, logPath=home + '/daemon.log', connectedDaemon='not_probed')
    elif op == 'stop':
        data = dict(action='not_running', pid=None, forced=False, usedLifecycleRpc=False)
    elif op == 'set-password':
        data = dict(action='password_removed', appliedLive=False, passwordConfigured=False, disconnectedSessionCount=0,
                    configPath=home + '/config.json', restartRequired=False,
                    message='Password configuration saved; the configured localCredential admission mode does not use passwords.')
    elif op == 'start':
        data = dict(action='already_running', home=home, pid=pid, listen=listen, logPath=home + '/daemon.log')
    else:
        raise ValueError('unexpected daemon operation')
    out = display('daemon.' + op, data, 'daemon', fmt, '')
    return 0, (out + '\n').encode(), b''


def cases():
    for op, extra in OPERATIONS.items():
        remote = [('remote', ['--host', 'unix:./unused.sock', '--json'], 'remote')] if op in LOCAL_ONLY else []
        for step, (name, flags, fmt) in enumerate([*STEPS[:-1], *remote, STEPS[-1]], 1):
            if fmt == 'error':
                conflict = {'stop': ['--keep-terminals'], 'status': ['--home', './other']}
                flags = [*flags, *conflict.get(op, ['--host', 'unix:./unused.sock'])]
            args = ['daemon', op, *extra, *flags]
            row = dict(case_id=f'rp13b.extensions.cli.daemon.{op}.local-{name}.r1', domain='extensions',
                       behavior_id='rust:cli:daemon.' + op, journey='local-daemon-' + op, scenario=name,
                       step=step, tty=name == 'no-color', args=args, explicit_home=fmt != 'remote',
                       kind='rejection' if fmt in ('error', 'remote') else 'positive')
            code, out, err = expected(op, fmt)
            change = 'replaced' if op == 'set-password' and not code else 'same'
            seed = [SEED, SAVED] if op == 'set-password' else sha(CONFIG)
            row['case_sha256'] = digest([row, code, sha(out), sha(err), change, seed])
            yield row, fmt, (code, sha(out), sha(err), change)


@contextmanager
def live(binary, home, options):
    proc = subprocess.Popen([binary, '--home', home, 'daemon-serve', '--listen', '127.0.0.1:0'],
                            **options, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        publication, _, listen = ready(home, proc)
        if not locked(home):
            raise RuntimeError('missing private daemon lock')
        yield proc, publication, listen
    finally:
        if proc.poll() is None:
            proc.terminate()
        try:
            streams = proc.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise RuntimeError('private daemon shutdown timeout') from None
    if proc.returncode or any(streams) or file_state(home / 'paseo.pid') or locked(home):
        raise RuntimeError('private daemon shutdown failed')


def valid(row, contract):
    code, out, err, change = contract
    return (row['exit_code'] == code and row['normalized_sha256'] == out and row['stderr_sha256'] == err
            and row['config_change'] == change and row['disk_ok'] and row['owner_ok'])


def probe(binary, home, options, case, worker=None):
    meta, fmt, contract = case
    op = meta['args'][1]
    config = home / 'config.json'
    if worker:
        proc, publication, listen = worker
        check_peer(proc, home, listen)
        if file_state(home / 'paseo.pid') != publication or not locked(home):
            raise RuntimeError('lost private daemon ownership')
    elif set(home.iterdir()) != {config}:
        raise RuntimeError('unexpected local daemon state')
    before = snapshot(home)
    prior = file_state(config)
    with terminal(meta['tty']) as (master, stream):
        selector = ['--home', home] if meta['explicit_home'] else []
        command = [binary, *selector, *meta['args']]
        result = subprocess.run(command, **options, stdout=stream, stderr=subprocess.PIPE, timeout=15)
        stdout = read_terminal(master) if master is not None else result.stdout
    after = snapshot(home)
    current = file_state(config)
    change = transition(prior, current)
    disk = prior == current
    if contract[-1] == 'replaced':
        before.pop('config.json', None)
        after.pop('config.json', None)
        disk = bool(current and current.mode == 0o600 and current.data == pretty(SAVED))
    disk = disk and before == after and set(home.parent.iterdir()) == {home}
    if worker:
        check_peer(proc, home, listen)
        owner = locked(home) and file_state(home / 'paseo.pid') == publication
        dynamic = (proc.pid, listen)
    else:
        owner = not file_state(home / 'paseo.pid') and not (home / 'paseo.pid.lock').exists()
        dynamic = ()
    # Never replace strings in arbitrary output. Require the complete stream with
    # the private values to match before publishing a portable symbolic digest.
    exact = stdout == expected(op, fmt, str(home), *dynamic)[1]
    row = dict(meta, exit_code=result.returncode, normalized_sha256=contract[1] if exact else None,
               stderr_sha256=sha(result.stderr), disk_ok=disk, owner_ok=owner, config_change=change)
    row['assertion_ok'] = valid(row, contract)
    row['evidence_sha256'] = digest(row)
    return row


def run(binary):
    rows = []
    for op in OPERATIONS:
        group = [case for case in cases() if case[0]['args'][1] == op]
        with tempfile.TemporaryDirectory(prefix='rp13b-daemon-') as tmp:
            root = Path(tmp).resolve()
            home = root / 'home'
            home.mkdir(mode=0o700)
            config = home / 'config.json'
            config.write_bytes(pretty(SEED) if op == 'set-password' else CONFIG)
            config.chmod(0o600)
            env = dict(isolated_env(home), PATH=str(root / 'empty'), TERM='xterm-256color')
            del env['NO_COLOR']
            options = dict(cwd=root, env=env, stdin=subprocess.DEVNULL, start_new_session=True, umask=0o077)
            if op == 'start':
                with live(binary, home, options) as worker:
                    rows.extend(probe(binary, home, options, case, worker) for case in group)
            else:
                rows.extend(probe(binary, home, options, case) for case in group)
    return rows


def check(rows):
    fields = {'exit_code', 'normalized_sha256', 'stderr_sha256', 'config_change', 'disk_ok', 'owner_ok',
              'assertion_ok', 'evidence_sha256'}
    for row, (meta, _, contract) in zip(rows, cases(), strict=True):
        if (not isinstance(row, dict) or row.keys() != meta.keys() | fields
                or digest({k: row[k] for k in meta}) != digest(meta) or type(row['exit_code']) is not int
                or any(type(row[k]) is not bool for k in ('owner_ok', 'disk_ok', 'assertion_ok'))
                or row['config_change'] not in ('replaced', 'modified', 'same', 'created', 'removed')
                or row['normalized_sha256'] not in (None, contract[1])
                or not isinstance(row['stderr_sha256'], str) or not re.fullmatch('[0-9a-f]{64}', row['stderr_sha256'])
                or row['assertion_ok'] != valid(row, contract)
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})):
            raise ValueError('invalid local daemon observation: ' + meta['case_id'])
