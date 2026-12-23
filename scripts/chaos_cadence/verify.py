#!/usr/bin/env python3
"""Verify accounting, not soak health: isolated real worker pause/resume plus offline traces."""
from __future__ import annotations

from contextlib import closing, contextmanager
import ctypes
import hashlib
import json
import os
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from chaos_cadence.audit import audit
from chaos_cadence.checks import SECOND, compare, offline, reject
from chaos_cadence.metrics import Timing, require
from chaos_resume.checkpoint import encode
from chaos_resume.run import sha256
from soak_audit import audit as soak

HERE = Path(__file__).resolve().parent
PERIOD = SECOND // 2
BUDGET = SECOND


def children(pid):
    return Path(f'/proc/{pid}/task/{pid}/children').read_text().split()


def reap_adopted():
    # Only after waiting for the worker. No other jobs run in this subreaper.
    deadline = time.monotonic() + 5
    leaked = False
    while time.monotonic() < deadline:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            require(not leaked, 'worker_leaked_descendants')
            return
        leaked = True
        if not pid:
            for child in map(int, children(os.getpid())):
                # An unreaped direct child cannot have its PID recycled.
                if not os.waitpid(child, os.WNOHANG)[0]:
                    os.kill(child, signal.SIGKILL)
            time.sleep(0.025)
    raise RuntimeError('cleanup_timeout')


@contextmanager
def worker(root, resume):
    require(not children(os.getpid()), 'expected_dedicated_verifier')
    command = [sys.executable, '-B', str(HERE / 'run.py'), '--binary', str(root / 'rust-paseo'),
               '--checkpoint', str(root / 'campaign'), '--iterations', '3',
               '--period-ms', str(PERIOD // 10**6), '--timeout-ms', str(BUDGET // 10**6)]
    command += ['--resume'] if resume else ['--take', '2', '--gate-after-first']
    env = dict(PATH=os.defpath, HOME=str(root), TMPDIR=str(root), LANG='C.UTF-8')
    with subprocess.Popen(command, cwd=root, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, bufsize=0, start_new_session=True) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.send_signal(signal.SIGCONT)
                child.terminate()
                try:
                    child.communicate(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)
            reap_adopted()


def barrier(child):
    deadline = time.monotonic() + 60
    data = bytearray()
    while len(data) < 4096:
        left = deadline - time.monotonic()
        require(left > 0 and select.select([child.stdout], [], [], left)[0], 'commit_timeout')
        chunk = os.read(child.stdout.fileno(), 4096)
        require(chunk, 'worker_exited_before_pause')
        data.extend(chunk)
        if data.endswith(b'\n'):
            event = json.loads(data)
            require(event['event'] == 'committed' and event['timing']['number'] == 1
                    and not children(child.pid), 'unsafe_pause')
            return event
    raise RuntimeError('event_overflow')


def pause(child):
    child.send_signal(signal.SIGSTOP)
    try:
        deadline = time.monotonic() + 3
        while not (state := os.waitid(os.P_PID, child.pid, os.WSTOPPED | os.WNOHANG)):
            require(child.poll() is None and time.monotonic() < deadline, 'stop_not_confirmed')
            time.sleep(0.01)
        require(state.si_status == signal.SIGSTOP and not children(child.pid), 'wrong_stop')
        stopped = time.monotonic_ns()
        # Queue release while the worker is stopped. It could proceed immediately
        # were it not for SIGSTOP; the gate itself does not simulate the outage.
        require(child.stdin.write(b'+') == 1, 'gate_not_released')
        time.sleep(4 * PERIOD / SECOND)
        require(child.poll() is None and not select.select([child.stdout], [], [], 0)[0]
                and not children(child.pid), 'progress_while_stopped')
        return stopped, time.monotonic_ns()
    finally:
        child.send_signal(signal.SIGCONT)


def snapshot(directory, build, count):
    path = directory / 'state.sqlite3'
    require(directory.stat().st_mode & 0o777 == 0o700 and path.stat().st_mode & 0o777 == 0o600,
            'checkpoint_permissions')
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        raw, run_id, saved, checksum = db.execute('SELECT * FROM campaign').fetchone()
        records = list(db.execute('SELECT number, report FROM rounds ORDER BY number'))
    plan = json.loads(raw)
    require(plan['binary_sha256'] == build and plan['period_ns'] == PERIOD and plan['timeout_ns'] == BUDGET
            and plan['iterations'] == 3 and saved == len(records) == count, 'wrong_plan_or_count')
    digest = hashlib.sha256(encode([run_id, plan]).encode())
    events = []
    rows = []
    for index, (number, text) in enumerate(records, 1):
        row = json.loads(text)
        require(number == row['round'] == index, 'round_sequence')
        digest.update(text.encode())
        events.append(dict(event='committed', timing=row['cadence'], digest=digest.hexdigest()))
        rows.append(row)
        # Never signal a PID from a checkpoint. Inspect only the owned short run.
        restart = row['scenarios'][2]['restart']
        require(all(not Path(f'/proc/{restart[key]}').exists() for key in ('old_pid', 'new_pid')),
                'daemon_left')
    require(digest.hexdigest() == checksum, 'wrong_digest')
    return run_id, rows, events


def exercise(root, build, prior, resume):
    directory = root / 'campaign'
    begin = time.monotonic_ns()
    events = []
    window = None
    with worker(root, resume) as child:
        if not resume:
            events.append(barrier(child))
            _, _, committed = snapshot(directory, build, 1)
            require(committed == events, 'uncommitted_pause')
            window = pause(child)
        out, err = child.communicate(timeout=60)
        require(child.returncode == 0 and not err, 'worker_failed')
        events.extend(json.loads(line) for line in out.splitlines())
    finish = time.monotonic_ns()
    count = 3 if resume else 2
    run_id, rows, committed = snapshot(directory, build, count)
    require(committed == prior + events[:-1] and events[-1] == dict(
        event='batch_end', run_id=run_id, count=count, complete=resume, scenarios_ok=True),
        'events_differ_from_ledger')
    segment = [Timing(**r['cadence']) for r in rows[len(prior):]]
    require(len(segment) == count - len(prior) and all(
        t.batch == len(prior) + 1 and begin <= t.origin_ns <= t.start_ns < t.end_ns <= finish
        for t in segment), 'outside_supervisor_window')
    return segment, window, rows, committed


def negative_checks(directory):
    # Only damage a private disposable copy. Recompute the outer checksum so that
    # missing timing/workload fields exercise semantic validation, not just SHA.
    damaged = directory.parent / 'damaged'
    damaged.mkdir(mode=0o700)
    path = damaged / 'state.sqlite3'
    shutil.copy2(directory / path.name, path)
    with closing(sqlite3.connect(path)) as db:
        config, run_id = db.execute('SELECT config,run_id FROM campaign').fetchone()
        raw = [r for r, in db.execute('SELECT report FROM rounds ORDER BY number')]
        base = hashlib.sha256(encode([run_id, json.loads(config)]).encode())
        for edit in (lambda r: r.pop('cadence'), lambda r: r['cadence'].pop('wall_ns'),
                     lambda r: r['cadence'].update(batch=0), lambda r: r['cadence'].update(due_ns=0),
                     lambda r: r['resources'].pop('offline_peers'), lambda r: r['scenarios'].pop()):
            row = json.loads(raw[0])
            edit(row)
            text = encode(row)
            digest = base.copy()
            digest.update((text + ''.join(raw[1:])).encode())
            with db:
                db.execute('UPDATE rounds SET report=? WHERE number=1', (text,))
                db.execute('UPDATE campaign SET digest=?', (digest.hexdigest(),))
            reject(lambda: audit(damaged))
        with db:
            db.execute('UPDATE rounds SET report=? WHERE number=1', (raw[0],))
        reject(lambda: audit(damaged))  # stale checksum


def live(binary, root):
    require(binary.is_file() and os.access(binary, os.X_OK), 'invalid_binary')
    cli = root / 'rust-paseo'
    build = sha256(binary)
    shutil.copyfile(binary, cli)
    cli.chmod(0o500)
    require(sha256(cli) == build, 'build_changed_during_copy')
    directory = root / 'campaign'
    first, (stopped, resumed), _, prefix = exercise(root, build, [], False)
    require(not (directory / 'report.json').exists(), 'early_export')
    reject(lambda: audit(directory))
    second, _, rows, _ = exercise(root, build, prefix, True)
    require(first[0].end_ns <= stopped < resumed <= first[1].start_ns, 'pause_outside_gap')
    paused_misses = sum(stopped <= tick < resumed and tick + PERIOD <= first[1].start_ns
                        for tick in range(first[0].origin_ns, resumed, PERIOD))
    require(paused_misses >= 3, 'insufficient_pause')
    parts = []
    result = audit(directory, parts.append)
    compare([first, second], PERIOD, BUDGET, parts, result)
    require(not result['ok'] and not result['cadence_ok'] and result['scenarios_ok']
            and parts[0]['missed_idle'] >= paused_misses
            and result['missed_busy'] > 0 and result['overlaps'] == 0
            and result['timeouts'] == result['overruns'] == 3, 'wrong_fault_verdict')
    report = directory / 'report.json'
    doc = soak.read_checkpoint(report)
    require(doc['run_id'] == result['run_id'] and doc['reports'] == rows and soak.summary_matches(doc)
            and soak.audit([report], expect_rounds=3)['ok'], 'export_mismatch')
    negative_checks(directory)
    return {'scope': 'short_injected_pause', 'pause_ns': resumed - stopped,
            'missed_due_while_stopped': paused_misses, 'batches': parts,
            'offline_peers': [r['resources']['offline_peers'] for r in rows],
            'descendants_after': [r['resources']['descendants_after'] for r in rows],
            'audit': result}


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    if len(sys.argv) != 2:
        raise SystemExit('usage: verify.py /path/to/rust-paseo')
    os.umask(0o077)
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGALRM):
        signal.signal(sig, terminate)
    signal.alarm(180)
    require(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, 'subreaper_unavailable')
    with tempfile.TemporaryDirectory(prefix='rp8l-', dir='/tmp') as temp:
        short = live(Path(sys.argv[1]), Path(temp))
    result = dict(ok=True, scope='accounting_only', real=short, offline=offline())
    signal.alarm(0)
    print(encode(result))


if __name__ == '__main__':
    main()
