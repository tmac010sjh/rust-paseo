"""Rust-only single-binary worker and local doctor on a private home."""
import fcntl
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import time
from uuid import UUID

from cli_list import CONFIG, check_peer, file_state
from extensions import digest, doctor_format, doctor_output, sha
from oracle import isolated_env


SERVE = ['daemon-serve', '--listen', '127.0.0.1:0']
DOCTOR = ['doctor', '--json']
RETRY = ['daemon-serve', '--listen', '$ADDRESS']
BUSY = json.dumps({'error': {
    'code': 'DAEMON_SERVE_FAILED',
    'message': "Daemon lifecycle failed; inspect the selected home's daemon.log",
}}, indent=2).encode() + b'\n'
EMPTY = sha(b'')
JOURNAL = 'daemon-execution.json'
# One lifecycle row covers both publishing readiness and clean shutdown. The
# enclosed observations run in order while that precise worker owns the lock.
STEPS = [
    ('before', 0, DOCTOR, 'absent'),
    ('explicit-listen', 1, SERVE, 'served'),
    ('ready', 1, DOCTOR, 'live'),
    ('contender', 1, [*SERVE, '--json'], 'busy'),
    ('after-contender', 1, DOCTOR, 'live'),
    ('stopped', 1, DOCTOR, 'absent'),
    ('default-listen', 2, ['daemon-serve'], 'served'),
    ('restarted', 2, DOCTOR, 'live'),
    ('stopped-again', 2, DOCTOR, 'absent'),
    ('address-in-use', 3, [*RETRY, '--json'], 'occupied'),
    ('after-bind-error', 3, DOCTOR, 'absent'),
    ('bind-retry', 4, RETRY, 'served'),
    ('after-bind-retry', 4, DOCTOR, 'live'),
    ('retry-stopped', 4, DOCTOR, 'absent'),
]


def worker_cases():
    for step, (name, boot, args, expected) in enumerate(STEPS, 1):
        yield {'case_id': f'rp13b.extensions.cli.{args[0]}.worker-{name}.r1',
               'behavior_id': 'rust:cli:' + args[0], 'domain': 'extensions',
               'journey': 'worker-doctor', 'step': step, 'boot': boot, 'args': args,
               'kind': 'rejection' if expected in ('busy', 'occupied') else 'positive', 'expect': expected,
               'case_sha256': digest([name, boot, args, expected])}


def ready(home, child):
    deadline = time.monotonic() + 20
    while child.poll() is None and time.monotonic() < deadline:
        if home.is_symlink() or not home.is_dir():
            raise RuntimeError('unsafe worker home')
        state = file_state(home / 'paseo.pid')
        record = json.loads(state.data) if state else {}
        if not isinstance(record, dict):
            raise RuntimeError('invalid worker record')
        listen = record.get('listen')
        if listen is not None:
            break
        time.sleep(0.02)
    else:
        raise RuntimeError('worker did not publish a private listener')
    match = re.fullmatch(r'127\.0\.0\.1:([1-9][0-9]{0,4})', str(listen))
    ticks = Path(f'/proc/{child.pid}/stat').read_text().rsplit(') ', 1)[1].split()[19]
    if (not match or int(match[1]) > 65535 or int(match[1]) == 6767 or state.mode != 0o600
            or record.get('uid') != os.getuid() or record.get('processStartTicks') != ticks
            or record.get('bootId') != Path('/proc/sys/kernel/random/boot_id').read_text().strip()
            or not isinstance(record.get('serverId'), str) or not record['serverId']):
        raise RuntimeError('unsafe worker identity or endpoint')
    check_peer(child, home, listen)
    return state, record['serverId'], listen


def locked(home):
    with (home / 'paseo.pid.lock').open('rb') as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


def process_identity(pid):
    ticks = Path(f'/proc/{pid}/stat').read_text().rsplit(') ', 1)[1].split()[19]
    return dict(pid=pid, uid=os.getuid(), processGroup=pid, startTicks=ticks,
                bootId=Path('/proc/sys/kernel/random/boot_id').read_text().strip())


def journal_update(previous, current, server, process):
    if not current or current.mode != 0o600 or previous and previous.identity == current.identity:
        return 'other'
    record = json.loads(current.data)
    execution = record.get('executionId') if isinstance(record, dict) else None
    if (not isinstance(execution, str) or UUID(execution).version != 4
            or previous and execution == json.loads(previous.data)['executionId']
            or digest(record) != digest(dict(schemaVersion=1, serverId=server, executionId=execution,
                                             process=process))):
        return 'other'
    return 'replaced' if previous else 'created'


def snapshot(home):
    # Do not read credentials or logs. Unexpected client files, core file edits
    # and key replacements are observable even when the response looks correct.
    if home.is_symlink() or not home.is_dir():
        raise RuntimeError('unsafe doctor home')
    return {p.name: (s.st_dev, s.st_ino, s.st_mode, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
            for p in home.iterdir() if p.name != 'daemon.log' for s in [p.lstat()]}


def normalized(online, label):
    return sha(doctor_output('$HOME', '$AVAILABLE', '$TOTAL', label == 'json-low', 'json', online=online))


def valid(row, version):
    expected = row['expect']
    journal = ('created' if row['step'] == 2 else 'replaced'
               if expected in ('served', 'occupied') else 'same')
    rejected = expected in ('busy', 'occupied')
    if (row['journal'] != journal or not row['unchanged'] or row['exit_code'] != int(rejected)
            or row['stderr_sha256'] != (sha(BUSY) if rejected else EMPTY)):
        return False
    if expected == 'served' or rejected:
        return (row['stdout_sha256'] == EMPTY and row['normalized_sha256'] is None
                and row['observation'] == expected)
    online = version if expected == 'live' else 'absent'
    return (row['stdout_sha256'] != EMPTY and row['observation'] in ('json-ok', 'json-low')
            and row['normalized_sha256'] == normalized(online, row['observation']))


def observe(case, code, out, err, home, version, unchanged, journal):
    label, checksum = case['expect'], None
    if label in ('live', 'absent'):
        online = version if label == 'live' else 'absent'
        label = doctor_format(out, home, 'json', online=online)
        if label != 'other':
            checksum = normalized(online, label)
    row = dict(case, exit_code=code, stdout_sha256=sha(out), stderr_sha256=sha(err),
               unchanged=unchanged, observation=label, normalized_sha256=checksum, journal=journal)
    row['assertion_ok'] = valid(row, version)
    row['evidence_sha256'] = digest(row)
    return row


def run_worker(binary, version):
    with tempfile.TemporaryDirectory(prefix='rp13b-worker-') as tmp, socket.socket() as relay:
        root = Path(tmp)
        home = root / 'home'
        home.mkdir(mode=0o700)
        config = home / 'config.json'
        seed = json.loads(CONFIG)
        # The status handler includes relay details only when endpoint is set.
        relay.bind(('127.0.0.1', 0))  # Reserved, never listening. Relay stays disabled.
        port = relay.getsockname()[1]
        if port == 6767:
            raise RuntimeError('reserved relay port not allowed')
        seed['daemon']['relay']['endpoint'] = f'127.0.0.1:{port}'
        config.write_text(json.dumps(seed))
        config.chmod(0o600)
        initial = file_state(config)
        env = dict(isolated_env(root), PASEO_HOME=str(home), TMPDIR=tmp, PATH=str(root / 'empty'))
        command = [binary, '--home', home]
        options = dict(cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                       stderr=subprocess.PIPE, start_new_session=True, umask=0o077)
        cases = list(worker_cases())
        pid, lock = home / 'paseo.pid', home / 'paseo.pid.lock'
        journal = home / JOURNAL
        owner = guard = retry_address = None

        def arguments(case):
            return [retry_address if a == '$ADDRESS' else a for a in case['args']]

        def probe(case, worker=None, publication=None, listen=None):
            def confirm():
                if home.is_symlink() or not home.is_dir() or file_state(pid) != publication:
                    raise RuntimeError('worker publication changed')
                if worker is not None:
                    check_peer(worker, home, listen)
                if file_state(lock) != guard or (guard and locked(home) != (worker is not None)):
                    raise RuntimeError('unexpected worker lock state')

            confirm()
            before = snapshot(home)
            prior = file_state(journal)
            with subprocess.Popen([*command, *arguments(case)], **options) as proc:
                try:
                    if case['expect'] == 'occupied':
                        process = process_identity(proc.pid)
                    out, err = proc.communicate(timeout=10)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.communicate()
            confirm()
            after = snapshot(home)
            current = file_state(journal)
            if case['expect'] == 'occupied':
                change = journal_update(prior, current, owner, process)
                before.pop(JOURNAL, None)
                after.pop(JOURNAL, None)
            else:
                change = 'same' if prior == current else 'other'
            return observe(case, proc.returncode, out, err, home, version,
                           before == after and file_state(config) == initial, change)

        rows = [probe(cases[0])]
        for boot in (1, 2, 3, 4):
            group = [c for c in cases if c['boot'] == boot]
            if boot == 3:
                # The stable guard is unlocked. Keep this port reserved until
                # the failed worker exits and doctor confirms no publication.
                with socket.socket() as occupied:
                    occupied.bind(('127.0.0.1', 0))
                    if occupied.getsockname()[1] == 6767:
                        raise RuntimeError('reserved worker port not allowed')
                    occupied.listen(1)
                    retry_address = '127.0.0.1:' + str(occupied.getsockname()[1])
                    rows.extend(probe(case) for case in group)
                continue
            serve, *inside, stopped = group
            prior = file_state(journal)
            worker = subprocess.Popen([*command, *arguments(serve)], **options)
            try:
                publication, identity, listen = ready(home, worker)
                if boot == 4 and listen != retry_address:
                    raise RuntimeError('worker retry did not bind the released address')
                current = file_state(lock)
                if not current or current.mode != 0o600 or not locked(home):
                    raise RuntimeError('no exclusive worker lock')
                if boot == 1:
                    owner, guard = identity, current
                if (identity, current) != (owner, guard):
                    raise RuntimeError('server identity or stable lock changed on restart')
                published = file_state(journal)
                change = journal_update(prior, published, owner, process_identity(worker.pid))
                checks = [probe(case, worker, publication, listen) for case in inside]
            finally:
                if worker.poll() is None:
                    worker.terminate()
                try:
                    out, err = worker.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.communicate()
                    raise RuntimeError('private worker failed to shut down') from None
            rows.append(observe(serve, worker.returncode, out, err, home, version,
                                file_state(config) == initial and file_state(lock) == guard
                                and file_state(journal) == published, change))
            rows.extend(checks)
            rows.append(probe(stopped))
        return rows


def check_worker(rows, version):
    if len(rows) != len(STEPS):
        raise ValueError('missing or extra worker case')
    fields = {'unchanged', 'journal', 'observation', 'normalized_sha256', 'exit_code', 'stdout_sha256',
              'stderr_sha256', 'assertion_ok', 'evidence_sha256'}
    for case, row in zip(worker_cases(), rows):
        if (not isinstance(row, dict) or row.keys() != case.keys() | fields
                or digest({k: row[k] for k in case}) != digest(case)
                or type(row['exit_code']) is not int or type(row['unchanged']) is not bool
                or row['journal'] not in ('same', 'created', 'replaced', 'other')
                or row['observation'] not in ('json-ok', 'json-low', 'busy', 'occupied', 'served', 'other')
                or any(not isinstance(row[k], str) or not re.fullmatch('[0-9a-f]{64}', row[k])
                       for k in ('stdout_sha256', 'stderr_sha256'))
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})
                or row['assertion_ok'] is not valid(row, version)):
            raise ValueError('invalid worker evidence: ' + case['case_id'])
