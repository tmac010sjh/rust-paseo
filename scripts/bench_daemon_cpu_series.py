#!/usr/bin/env python3
"""Run rp-4g's fixed, serial baseline/candidate/Node comparison, never a profile."""

import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import statistics
import subprocess
import sys

from bench_daemon_cpu_evidence import evidence
from bench_high_concurrency import save
from benchlib.model import BenchConfig
from benchlib.real import NODE_WORKER, UPSTREAM_CLI, UPSTREAM_ROOT
from benchlib.release import PEER

HERE = Path(__file__).resolve().parent
ROLES = ('base', 'candidate', 'node')
METRICS = {'daemon_cpu_pct': ('daemon_load', 'cpu_mean_pct'),
           'inherited_tree_cpu_pct': ('daemon_tree_clock', 'cpu_mean_pct'),
           'idle_peak_mib': ('daemon_idle', 'rss_max_mib'),
           'load_peak_mib': ('daemon_load', 'rss_max_mib')}


def plan(quick):
    return [(i + 1, role) for i in range(1 if quick else 3)
            for role in ROLES[i:] + ROLES[:i]]


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def fingerprints(roots):
    files = [HERE / 'bench_high_concurrency.py', HERE / 'bench_daemon_rss.py',
             HERE / 'bench_daemon_cpu_evidence.py', Path(__file__).resolve(), NODE_WORKER,
             *sorted((HERE / 'benchlib').glob('*.py'))]
    manifest = {str(path.relative_to(HERE)): digest(path) for path in files}
    roles = {role: {name: digest(root / 'release' / name)
                    for name in ('paseo-daemon', 'rust-paseo')} for role, root in roots.items()}
    if roles['base']['paseo-daemon'] == roles['candidate']['paseo-daemon']:
        raise ValueError('identical_daemons')
    server = UPSTREAM_ROOT / 'node_modules/@getpaseo/server'
    if any(json.loads((root / 'package.json').read_text())['version'] != '0.18.2'
           for root in (server, UPSTREAM_ROOT)):
        raise ValueError('unexpected_node_reference')
    return {'rust': roles, 'peer': digest(PEER), 'harness': manifest,
            'node': {'version': '0.18.2', 'cli': digest(UPSTREAM_CLI),
                     'runtime': digest(Path(shutil.which('node'))),
                     'daemon_entry': digest(server / 'dist/server/server/test-utils/paseo-daemon.js')}}


def matches(doc, role, ids, quick):
    target, host = doc['target'], doc['environment']
    return (doc['backend'] == ('node' if role == 'node' else 'rust')
            and doc.get('config') == (BenchConfig.quick() if quick else BenchConfig()).to_dict()
            and 'profile' not in doc and doc.get('complete') is True
            and target.get('release_artifacts_sha256') == ids['rust'].get(role, {})
            and target.get('release_artifacts_unchanged') is True
            and target.get('peer_sha256') == ids['peer']
            and target.get('provider_driver') == 'same_offline_rpc_subprocess'
            and target.get('direct_timeline_injection') is False
            and target.get('rust_tokio_workers') == (None if role == 'node' else 4)
            and target.get('cli_version') == ('0.18.2' if role == 'node' else 'rust-paseo release')
            and host.get('machine') == platform.machine() and host.get('kernel') == platform.release()
            and host.get('logical_cpus') == os.cpu_count() and host.get('sample_interval_seconds') == .05)


def summarize(runs, quick):
    complete = ([(r['round'], r['role']) for r in runs] == plan(quick)
                and all(r['verified'] and r['cleaned'] for r in runs)
                and len({r['sha256'] for r in runs}) == len(runs))
    ready = (complete and not quick and all(r['exit'] == 0 and r['evidence']['comparison_ready']
                                          for r in runs if r['role'] != 'node'))
    node_intact = (complete and not quick and all(
        all(ok for name, ok in r['evidence']['checks'].items() if name != 'thresholds_passed')
        for r in runs if r['role'] == 'node'))
    comparison = None
    if ready:
        comparison = {}
        for name, (scope, field) in METRICS.items():
            base, candidate = (statistics.median(r['evidence']['scopes'][scope][field]
                                                 for r in runs if r['role'] == role)
                               for role in ('base', 'candidate'))
            comparison[name] = {'base': base, 'candidate': candidate,
                                'reduction_pct': 100 * (base - candidate) / base if base else None}
    return {'series_complete': complete, 'rust_comparison_ready': ready,
            'node_traffic_intact': node_intact, 'rust_medians': comparison}


async def trial(directory, roots, ids, quick, index, role):
    path = directory / f'{index}-{role}.json'
    env = dict(os.environ, TMPDIR='/tmp')  # The isolated Node worker checks its temporary parent.
    if role != 'node':
        env['CARGO_TARGET_DIR'] = str(roots[role])
    argv = [sys.executable, '-B', str(HERE / 'bench_high_concurrency.py'), '--verify-stream-tail',
            '--backend', 'node' if role == 'node' else 'rust', '--output', str(path)]
    if quick:
        argv.append('--quick')
    child = await asyncio.create_subprocess_exec(*argv, env=env, stdout=subprocess.DEVNULL)
    try:
        status = await child.wait()
    finally:
        if child.returncode is None:
            child.terminate()  # The benchmark handles TERM by awaiting owned-process cleanup.
            await child.wait()
    result = {'round': index, 'role': role, 'exit': status, 'verified': False, 'cleaned': False,
              'sha256': digest(path) if path.exists() else None}
    if status in (0, 1) and path.exists():
        doc = json.loads(path.read_bytes())
        if doc.get('complete') is True and not doc.get('error'):
            view = evidence(doc)
            result.update(evidence=view, cleaned=all(view['lifecycle'].values()),
                          verified=matches(doc, role, ids, quick) and fingerprints(roots) == ids)
    return result


async def run(args):
    roots = {'base': args.base.resolve(), 'candidate': args.candidate.resolve()}
    ids = fingerprints(roots)
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    runs = []
    report = {'schema_version': 1, 'quick': args.quick, 'fingerprints': ids, 'runs': runs,
              'kernel': platform.release(), 'machine': platform.machine(), 'cpus': os.cpu_count(),
              'python': platform.python_version(), 'node': subprocess.check_output(
                  ['node', '--version'], text=True).strip()}
    output = args.output / 'series.json'
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    try:
        for index, role in plan(args.quick):
            report.update(summarize(runs, args.quick), active={'round': index, 'role': role})
            save(output, report)
            if fingerprints(roots) != ids:
                raise ValueError('changed_inputs')
            row = await trial(args.output, roots, ids, args.quick, index, role)
            runs.append(row)
            if not row['verified'] or not row['cleaned']:
                break
        summary = summarize(runs, args.quick)
        report.update(summary, active=None)
        save(output, report)
        print(json.dumps(summary, allow_nan=False))
        if args.quick:
            return 0 if summary['series_complete'] and all(r['exit'] == 0 for r in runs) else 1
        return 0 if summary['rust_comparison_ready'] and summary['node_traffic_intact'] else 1
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('--base', '--candidate', '--output'):
        parser.add_argument(option, type=Path, required=True)
    parser.add_argument('--quick', action='store_true', help='one smoke triplet, never eligible')
    try:
        raise SystemExit(asyncio.run(run(parser.parse_args())))
    except (KeyboardInterrupt, asyncio.CancelledError):
        raise SystemExit(130)
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError):
        print(json.dumps({'error': 'series_failed'}))
        raise SystemExit(2)
