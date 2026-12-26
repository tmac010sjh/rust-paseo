"""Exercise restart in a dedicated Linux subreaper with a private candidate and home."""
import ctypes
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time

from cli_list import CONFIG, file_state
from extension_actions import display
from extension_daemon import pretty
from extension_lists import FLAGS, STEPS, read_terminal, terminal
from extension_worker import JOURNAL, journal_update, locked, process_identity, ready, snapshot
from extensions import digest, sha
from oracle import isolated_env

COVERED = {'daemon.restart:' + flag for flag in FLAGS}
ERRORS = {'overflow': ('INVALID_TIMEOUT', 'Invalid lifecycle timeout'),
          'paused': ('STOP_NOT_CONFIRMED', 'Timed out waiting for daemon shutdown')}
STAGES = [*STEPS[:10], ('overflow', ['--json', '--force', '--kill-timeout', '1e30'], 'error'),
          ('paused', ['--json'], 'error'), ('forced', ['--json', '--force', '--kill-timeout', '2.5'], 'json'),
          STEPS[-1]]
COUNT = len(STAGES)


def output(fmt, home='$HOME', pid='$PID', listen='$LISTEN'):
    if fmt == 'error':
        return b''
    data = dict(action='started', home=home, pid=pid, listen=listen, logPath=home + '/daemon.log')
    return (display('daemon.restart', data, 'daemon', fmt, '') + '\n').encode()


def cases():
    for step, (name, flags, fmt) in enumerate(STAGES, 1):
        timeout = {'paused': '0.25', 'forced': '2'}.get(name, '8')
        args = ['daemon', 'restart', '--listen', '127.0.0.1:0', '--timeout', timeout, *flags]
        meta = dict(case_id=f'rp13b.extensions.cli.daemon.restart.local-{name}.r1', domain='extensions',
                    behavior_id='rust:cli:daemon.restart', journey='daemon-restart', scenario=name,
                    step=step, tty=name == 'no-color', args=args, kind='rejection' if name in ERRORS else 'positive')
        error = b''
        if name in ERRORS:
            code, message = ERRORS[name]
            error = pretty(dict(error=dict(code=code, message=message)))
        previous = {'default': 'absent', 'overflow': 'live', 'paused': 'paused', 'forced': 'killed'}.get(name, 'clean')
        expected = dict(previous=previous, journal='created' if step == 1 else 'same' if error else 'replaced',
                        exit_code=int(bool(error)), normalized_sha256=sha(output(fmt)), stderr_sha256=sha(error),
                        disk_ok=True, owner_ok=True, elapsed_ok=True)
        meta['case_sha256'] = digest([meta, expected, sha(CONFIG)])
        yield meta, fmt, expected


def check(rows):
    for row, (meta, _, expected) in zip(rows, cases(), strict=True):
        if (not isinstance(row, dict) or row.keys() != meta.keys() | expected.keys() | {'assertion_ok', 'evidence_sha256'}
                or digest({k: row[k] for k in meta}) != digest(meta)
                or any(type(row[k]) is not bool for k in ('owner_ok', 'disk_ok', 'elapsed_ok'))
                or type(row['exit_code']) is not int or row['previous'] not in ('absent', 'live', 'clean', 'paused', 'killed')
                or row['journal'] not in ('created', 'replaced', 'same', 'other')
                or row['normalized_sha256'] not in (None, expected['normalized_sha256'])
                or not isinstance(row['stderr_sha256'], str) or not re.fullmatch('[0-9a-f]{64}', row['stderr_sha256'])
                or row['assertion_ok'] is not all(row[k] == v for k, v in expected.items())
                or row['evidence_sha256'] != digest({k: v for k, v in row.items() if k != 'evidence_sha256'})):
            raise ValueError('invalid private restart evidence: ' + meta['case_id'])


def children():
    # This helper is single threaded. Only adopted, unreaped children of this
    # process can be signalled. No PID from CLI output or a file is used here.
    return [int(n) for n in Path('/proc/thread-self/children').read_text().split()]


def reap(pid, timeout, *, stop=False):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        child, status = os.waitpid(pid, os.WNOHANG | (os.WUNTRACED if stop else 0))
        if child:
            if stop and os.WIFSTOPPED(status) and os.WSTOPSIG(status) == signal.SIGSTOP:
                return None
            return os.waitstatus_to_exitcode(status)
        time.sleep(.01)
    raise RuntimeError('private worker did not transition in time')


def cleanup():
    while pending := children():
        for pid in pending:
            if os.waitpid(pid, os.WNOHANG)[0] == 0:
                os.kill(pid, signal.SIGKILL)
                reap(pid, 5)


class Adopted:
    def __init__(self, binary):
        owned = children()
        if len(owned) != 1 or not Path(f'/proc/{owned[0]}/exe').samefile(binary):
            raise RuntimeError('expected one private candidate worker')
        self.pid = owned[0]

    def poll(self):
        if os.waitpid(self.pid, os.WNOHANG)[0]:
            raise RuntimeError('private worker exited unexpectedly')
        return None


def exercise(binary, root):
    home = root / 'home'
    home.mkdir(mode=0o700)
    config, lock, journal = home / 'config.json', home / 'paseo.pid.lock', home / JOURNAL
    config.write_bytes(CONFIG)
    config.chmod(0o600)
    seed = file_state(config)
    env = dict(isolated_env(home), PATH=str(root / 'empty'), TERM='xterm-256color')
    del env['NO_COLOR']
    rows = []
    worker = server = guard = publication = execution = None
    for meta, fmt, expected in cases():
        name = meta['scenario']
        if worker:
            if (children() != [worker.pid] or ready(home, worker)[0] != publication
                    or file_state(journal) != execution or file_state(lock) != guard or not locked(home)):
                raise RuntimeError('lost private restart owner')
        if name == 'paused':
            os.kill(worker.pid, signal.SIGSTOP)
            if reap(worker.pid, 5, stop=True) is not None:
                raise RuntimeError('cannot pause private worker')
        before = snapshot(home)
        with terminal(meta['tty']) as (master, stream):
            started = time.monotonic()
            proc = subprocess.run([binary, '--home', home, *meta['args']], cwd=root, env=env, umask=0o077,
                                  stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.PIPE,
                                  start_new_session=True, timeout=25)
            elapsed = time.monotonic() - started
            out = proc.stdout if master is None else read_terminal(master)
        if name in ERRORS:
            if children() != [worker.pid] or ready(home, worker)[0] != publication:
                raise RuntimeError('failed restart replaced the owner')
            state = Path(f'/proc/{worker.pid}/stat').read_text().rsplit(') ', 1)[1].split()[0]
            previous = 'paused' if state == 'T' else 'live'
            change = 'same' if file_state(journal) == execution else 'other'
            disk = before == snapshot(home)
        else:
            previous = 'absent'
            if worker:
                status = reap(worker.pid, 5)
                if status not in (0, -signal.SIGKILL):
                    raise RuntimeError('unexpected private restart exit')
                previous = 'clean' if status == 0 else 'killed'
            worker = Adopted(binary)
            publication, current, listen = ready(home, worker)
            if server is None:
                server, guard = current, file_state(lock)
            if current != server or not guard or guard.mode != 0o600:
                raise RuntimeError('restart changed server or lock identity')
            new = file_state(journal)
            change = journal_update(execution, new, server, process_identity(worker.pid))
            execution = new
            disk = True
        disk = disk and file_state(config) == seed and list(root.iterdir()) == [home]
        exact = out == output(fmt, str(home), worker.pid, listen)
        observed = dict(previous=previous, journal=change, exit_code=proc.returncode,
                        normalized_sha256=expected['normalized_sha256'] if exact else None,
                        stderr_sha256=sha(proc.stderr), owner_ok=file_state(lock) == guard and locked(home),
                        disk_ok=disk, elapsed_ok=elapsed >= {'paused': .25, 'forced': 2}.get(name, 0))
        row = dict(meta, **observed, assertion_ok=observed == expected)
        row['evidence_sha256'] = digest(row)
        rows.append(row)
    worker.poll()
    os.kill(worker.pid, signal.SIGTERM)
    if (reap(worker.pid, 15) != 0 or children() or file_state(home / 'paseo.pid') or locked(home)
            or file_state(config) != seed or file_state(lock) != guard or file_state(journal) != execution):
        raise RuntimeError('private restart shutdown failed')
    return rows


def run(binary):
    result = subprocess.run([sys.executable, '-B', __file__, binary], stdin=subprocess.DEVNULL, capture_output=True)
    if result.returncode:
        raise RuntimeError('private restart helper failed')
    rows = json.loads(result.stdout)
    check(rows)
    return rows


if __name__ == '__main__':
    # PR_SET_CHILD_SUBREAPER is local to this short-lived helper process.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) or children():
        raise RuntimeError('private subreaper unavailable')
    with tempfile.TemporaryDirectory(prefix='rp13b-restart-') as tmp:
        try:
            print(json.dumps(exercise(Path(sys.argv[1]).resolve(), Path(tmp).resolve())))
        finally:
            cleanup()
