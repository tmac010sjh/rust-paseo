"""Enumerate reviewed matrices without running their test cases."""
from collections import Counter
import re
import stat
import subprocess
import tempfile

import provider_evidence
from ledger import Evidence
from runtime import PY, SmokeError, bundle, check, decode

IO = 'scripts/io_recovery/verify.py'
ASYNC = 'scripts/async_lifetime/verify.py'
PEER = 'scripts/peer_turns/verify.py'
RECOVERY = 'scripts/upgrade_recovery/verify.py'
SOURCES = [*provider_evidence.SOURCES, ASYNC, PEER, RECOVERY, 'scripts/upgrade_recovery/fixtures.py', 'scripts/upgrade_recovery/interrupt.py',
           *('scripts/io_recovery/' + name + '.py' for name in ('archive', 'matrix', 'oracle', 'probe'))]
ENUMERATE = '''
import json, runpy, sys
from pathlib import Path
root = Path(sys.argv[1]) / 'scripts'
sys.path.insert(0, str(root / 'io_recovery'))
import archive, matrix
sys.path.insert(0, str(root / 'async_lifetime'))
import verify
faults = [f'{op}/{fault.site}/{fault.mode}' for op, fault in (*matrix.basic_cases(), *archive.cases())]
schedules = [f'{name} seed={seed} order={order}' for seed, (name, order, _) in verify.CASES.items()]
sys.path.insert(0, str(root / 'peer_turns'))
peers = runpy.run_path(str(root / 'peer_turns/verify.py'))['CASES']
sys.path.insert(0, str(root / 'upgrade_recovery'))
recovery = runpy.run_path(str(root / 'upgrade_recovery/verify.py'))
points = [f'{op}/{row[0]}' for op in recovery['BASELINES'] for row in recovery['checkpoints'](op)]
print(json.dumps([faults, schedules, [f'{phase}/{finish}' for phase, finish in peers], points]))
'''


def source_digest(root, path):
    source = root / path
    try:
        info = source.lstat()
    except OSError as error:
        raise SmokeError('matrix_source_drift') from error
    check(stat.S_ISREG(info.st_mode), 'matrix_source_drift')
    try:
        return bundle.sha256(source)
    except OSError as error:
        raise SmokeError('matrix_source_drift') from error


def declared(root, sources):
    actual = {path: source_digest(root, path) for path in SOURCES}
    check(actual == sources, 'matrix_source_drift')
    with tempfile.TemporaryDirectory(dir=root / 'scripts/qualification/full') as tmp:
        result = subprocess.run([*PY, '-I', '-S', '-c', ENUMERATE, root], cwd=tmp, timeout=15,
                                env=dict(HOME=tmp, PASEO_HOME=tmp + '/home', TMPDIR=tmp, PATH='/usr/bin:/bin'),
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    check(not result.returncode, 'matrix_discovery_failed')
    faults, schedules, peers, points = decode(result.stdout)
    return {IO: faults, ASYNC: schedules, PEER: peers, RECOVERY: points,
            **{path: provider_evidence.ids(path) for path in provider_evidence.TURNS}}


def peer_evidence(code, text):
    rows = re.findall(r'^peer-turn (\S+) (passed|failed)$', text, re.M)
    if code:
        return Evidence(code, len(rows), rows, 'scenario_exit')
    lines = text.splitlines()
    summary = re.fullmatch(r'PASS rp-6h-peer-turns seed=6106 cases=(\d+) reaped=(\d+) '
                           r'replies=(\d+) settled=(\d+) deltas=(\d+)', lines[-1] if lines else '')
    count = len(rows)
    valid = False
    if summary:
        count, reaped, replies, settled, deltas = map(int, summary.groups())
        # A rejected reopen is followed by a second, fresh peer in the same case.
        expected = sum(2 if name == 'emitting/reject' else 1 for name, _ in rows)
        valid = (count == len(rows) == len(lines) - 1 and reaped == expected
                 and min(replies, settled, deltas) > 0)
    return Evidence(code, count, rows, pass_rejection='' if valid else 'matrix_summary_mismatch')


# Only the second half of each line is emitted after the child was reaped
# and recovery, retry and filesystem assertions completed. The prefix alone
# is flushed before the crash and must never be credited.
RECOVERY_ROW = re.compile(
    r'([a-z]+) +([a-z]+\.[a-z_-]+) +[ABC-]{2} versions=[ABC-]+ '
    r'log=[a-z_]+ phase=[a-z-]+ \| recovered=[ABC-]{2} (.+) unowned=[01]')
RETRIES = {
    'first': r'install=A-\((?:verified|unchanged)\) pruned=-',
    'upgrade': r'install=CB\((?:verified|unchanged)\) pruned=A new-rollback=BC',
    'rollback': r'pruned=A rollback=BC\((?:verified|rollback_confirmed)\) new-rollback=CB',
    'prune': r'pruned=[A-] install=AC\(verified\) pruned=B',
}


def recovery_evidence(code, text):
    lines = text.splitlines()
    rows, counts = [], Counter()
    for line in lines:
        if match := RECOVERY_ROW.fullmatch(line):
            operation, point, retry = match.groups()
            if operation in RETRIES and re.fullmatch(RETRIES[operation], retry):
                rows.append((operation + '/' + point, 'passed'))
                counts[operation] += 1
    if code:
        return Evidence(code, len(rows), rows, 'scenario_exit')
    summary = f'PASS: {len(rows)} confirmed child SIGKILLs {dict(counts)}; service=None'
    valid = (len(lines) == len(rows) + 2 and lines[-1] == summary and
             lines[0] == 'SIGKILL | pair=current/previous, -=absent | locked recovery and retry')
    return Evidence(code, len(rows), rows, pass_rejection='' if valid else 'matrix_summary_mismatch')


def observed(path, code, output, sha, digest=None):
    text = output.decode(errors='replace')
    if path == RECOVERY:
        return recovery_evidence(code, text)
    if path == PEER:
        return peer_evidence(code, text)
    if path == ASYNC:
        names = re.findall(r'^test (\S+) \.\.\. (seed=\d+ order=\S+)$', text, re.M)
        rows = [(name + ' ' + schedule, 'passed') for name, schedule in names]
        summary = re.findall(r'^PASS: (\d+) required schedules; 5 checker negative controls$', text, re.M)
        valid = len(summary) == 1 and text.startswith(f'RP-12b SHA={sha}\n')
        count = int(summary[0]) if valid else len(rows)
    else:
        check(path == IO, 'unknown_matrix')
        rows = [(name, 'passed') for name in re.findall(r'^PASS (\S+)$', text, re.M)]
        count, valid = len(rows), False
        try:
            data = decode(text.splitlines()[-1])
            counts = data['counts']
            if isinstance(counts, dict) and all(type(n) is int and n > 0 for n in counts.values()):
                count = sum(counts.values())
                valid = (data['source'] == sha and data['binary'] == digest and digest is not None
                         and data['rejected'] == ['lost event', 'duplicate event', 'false success']
                         and counts == Counter(name.split('/')[0] for name, _ in rows)
                         and data['processes'] >= count > 0 and data['sigkill'] > 0)
        except (KeyError, TypeError, IndexError, ValueError):
            pass
    error = 'scenario_exit' if code else '' if valid else 'matrix_summary_mismatch'
    return Evidence(code, count, rows, error)
