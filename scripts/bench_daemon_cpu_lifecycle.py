#!/usr/bin/env python3
"""Offline synthetic lifecycle validation; never attaches to a PID or daemon.

PRD: docs/prd/rp-4g-daemon-cpu.md §7. Each fixed smoke case uses a fresh helper,
isolated HOME, and only synthetic Python descendants. No network or models.
"""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from bench_daemon_cpu import MAX_CANDIDATE_LINE, emit, load_json
from benchlib.cpu_lifecycle import account_lifecycle, run_owned_tree
from benchlib.process import isolated_env

# Record only owned numeric identities, with one append write per process. The
# file is confined to the smoke's temporary root and removed when it completes.
IDENTIFY = """
import os, pathlib, sys, time
fields=pathlib.Path('/proc/self/stat').read_text().rsplit(')',1)[1].split()
fd=os.open('owned-identities', os.O_WRONLY|os.O_CREAT|os.O_APPEND, 0o600)
os.write(fd, ('%d %s\\n' % (os.getpid(), fields[19])).encode())
os.close(fd)
"""


def burn(seconds):
    return f"\nend=time.process_time()+{seconds}\nx=0\nwhile time.process_time()<end: x+=1\n"


def launch(code, wait=False, detached=False):
    return ("\nimport subprocess\nchild=subprocess.Popen([sys.executable,'-B','-c',"
            + repr(code) + "],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,"
            + f"start_new_session={detached})\n" + ("child.wait()\n" if wait else ""))


SCENARIOS = {
    'short-lived': {
        'code': IDENTIFY + burn(0.04) + "print('offline-ok',flush=True)\n",
        'identities': 1, 'reaps': 1, 'min_cpu': 0.04, 'stdout': b'offline-ok\n'},
    'orphan': {
        'code': IDENTIFY + launch(IDENTIFY + burn(0.12)) + burn(0.02),
        'identities': 2, 'reaps': 2, 'min_cpu': 0.14, 'stdout': b''},
    'nested-waited': {
        'code': IDENTIFY + launch(IDENTIFY + launch(IDENTIFY + burn(0.06), wait=True)
                                  + burn(0.03), wait=True) + burn(0.02),
        'identities': 3, 'reaps': 1, 'min_cpu': 0.11, 'stdout': b''},
    'mixed-waited-orphan': {
        'code': IDENTIFY + launch(IDENTIFY + burn(0.20))
                + "orphan=child\n" + launch(IDENTIFY + burn(0.05), wait=True) + burn(0.01),
        'identities': 3, 'reaps': 2, 'min_cpu': 0.26, 'stdout': b''},
    'double-fork-detached': {
        'code': IDENTIFY + """
if os.fork()==0:
    os.setsid()
""" + ''.join('    ' + line + '\n' for line in IDENTIFY.strip().splitlines()) + """
    if os.fork()==0:
""" + ''.join('        ' + line + '\n' for line in (IDENTIFY + burn(0.08)).strip().splitlines()) + """
        os._exit(0)
    os._exit(0)
os._exit(0)
""",
        'identities': 3, 'reaps': 3, 'min_cpu': 0.08, 'stdout': b''},
    'nonzero-exit': {
        'code': IDENTIFY + 'sys.exit(7)\n', 'identities': 1, 'reaps': 1,
        'min_cpu': 0, 'stdout': b'', 'exit_code': 7, 'workload_successful': False},
    'timeout-detached-child': {
        'code': IDENTIFY + 'import signal\nsignal.signal(signal.SIGTERM,signal.SIG_IGN)\n'
                + launch(IDENTIFY + 'import signal\nsignal.signal(signal.SIGTERM,signal.SIG_IGN)\ntime.sleep(30)\n', detached=True)
                + "print('ready',flush=True)\ntime.sleep(30)\n",
        'identities': 2, 'reaps': 2, 'min_cpu': 0, 'stdout': b'ready\n',
        'exit_code': -9, 'timeout': 0.7, 'timed_out': True, 'workload_successful': False},
    'bounded-output': {
        'code': IDENTIFY + "sys.stdout.buffer.write(b'x'*262144)\n",
        'identities': 1, 'reaps': 1, 'min_cpu': 0, 'stdout': b'x' * 64,
        'max_output_bytes': 64, 'stdout_truncated': True, 'workload_successful': False},
}


def smoke_worker(case):
    """Called only in a dedicated helper; return numeric/safe fields only."""
    scenario = SCENARIOS[case]
    result = run_owned_tree([sys.executable, '-B', '-c', scenario['code']],
                            isolated_helper=True, cwd=Path.cwd(), env=os.environ.copy(),
                            timeout_seconds=scenario.get('timeout', 10.0),
                            max_output_bytes=scenario.get('max_output_bytes', 1024 * 1024))
    identities = [tuple(map(int, line.split())) for line in
                  Path('owned-identities').read_text().splitlines()]
    gone = []
    for pid, start in identities:
        try:
            fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
            gone.append(int(fields[19]) != start)
        except FileNotFoundError:
            gone.append(True)
    report = result.report
    checks = {
        'accounting_complete': report['complete'],
        'kernel_usage_matches': report['kernel_usage_matches'],
        'identity_count': len(identities) == scenario['identities'],
        'all_owned_identities_gone': all(gone),
        'all_children_reaped': result.trace['all_children_reaped'],
        'reaped_disjoint_subtrees': report['total']['reaped_subtrees'] == scenario['reaps'],
        'cpu_not_lost': report['total']['observed_cpu_seconds'] >= scenario['min_cpu'],
        'stdout_matches': result.stdout == scenario['stdout'],
        'root_exit_matches': report['root_exit_code'] == scenario.get('exit_code', 0),
        'timeout_matches': report['timed_out'] == scenario.get('timed_out', False),
        'truncation_matches': report['stdout_truncated'] == scenario.get('stdout_truncated', False),
        'workload_success_matches': report['workload_successful'] == scenario.get('workload_successful', True),
    }
    return {'case': case, 'passed': all(checks.values()), 'checks': checks,
            'started_identity_count': len(identities), 'stdout_bytes_retained': len(result.stdout),
            'trace': result.trace, 'report': report}


def run_smoke_case(case):
    with tempfile.TemporaryDirectory(prefix='rp-4g-exit-cpu-') as directory:
        root = Path(directory)
        env = isolated_env(root)
        result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()),
                                 '_smoke-worker', '--case', case], cwd=root, env=env,
                                capture_output=True, text=True, timeout=25, check=True)
        report = json.loads(result.stdout)
    report['temporary_root_removed'] = not root.exists()
    report['passed'] = report['passed'] and report['temporary_root_removed']
    return report


def candidate():
    while True:
        line = sys.stdin.buffer.readline(MAX_CANDIDATE_LINE + 1)
        if not line:
            break
        if len(line) > MAX_CANDIDATE_LINE:
            raise ValueError('lifecycle_line_too_large')
        row = json.loads(line)
        if not isinstance(row.get('id'), str) or not 1 <= len(row['id']) <= 80:
            raise ValueError('invalid_lifecycle_case_id')
        report = account_lifecycle(row['trace'])
        print(json.dumps({'id': row['id'], 'report': report}, allow_nan=False), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    replay = commands.add_parser('replay')
    replay.add_argument('--input', type=Path, required=True)
    replay.add_argument('--output', type=Path)
    commands.add_parser('candidate')
    smoke = commands.add_parser('smoke')
    smoke.add_argument('--case', choices=SCENARIOS)
    smoke.add_argument('--output', type=Path)
    worker = commands.add_parser('_smoke-worker', help=argparse.SUPPRESS)
    worker.add_argument('--case', choices=SCENARIOS, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == 'candidate':
            candidate()
        elif args.command == 'replay':
            emit(account_lifecycle(load_json(args.input)), args.output)
        elif args.command == '_smoke-worker':
            emit(smoke_worker(args.case))
        else:
            results = [run_smoke_case(case) for case in ([args.case] if args.case else SCENARIOS)]
            passed = all(row['passed'] for row in results)
            emit({'schema_version': 1, 'measurement_kind': 'synthetic_lifecycle_smoke',
                  'passed': passed, 'cases': len(results), 'results': results,
                  'perf_gain': None, 'mem_reduction': None,
                  'acceptance': {'eligible': False, 'passed': False}}, args.output)
            return 0 if passed else 1
        return 0
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError,
            OverflowError, RuntimeError, subprocess.SubprocessError):
        print(json.dumps({'error': 'invalid_lifecycle_input_or_io'}), file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
