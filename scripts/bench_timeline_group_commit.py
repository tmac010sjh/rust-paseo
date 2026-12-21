#!/usr/bin/env python3
"""P2 paired release CLI logs benchmark with isolated offline streaming agents.

Reuses the W4.2 owned-process driver, content checks and resource accounting.
No production home, external model, credential output or timeline injection.
Build both revisions before invocation; binaries are hashed before/after runs.
"""
import argparse
import asyncio
import json
import os
from pathlib import Path
import statistics

from benchlib.load import run_benchmark
from benchlib.model import BenchConfig
from benchlib.release import ReleaseTarget


class Target(ReleaseTarget):
    def __init__(self, directory):
        super().__init__('rust')
        self.directory = directory

    def rust_binary(self, name):
        binary = self.directory / name
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise RuntimeError('required_release_binary_missing')
        return binary.resolve()


def compact(report):
    # Retain integrity checks, P99, hashes and resources without raw wire data
    # or thousands of individual timing samples.
    for request in report['requests'].values():
        request.pop('latency_samples_ms', None)
        request.pop('service_samples_ms', None)
    return report


def save(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def summarize(rows):
    def median(values):
        # One missing round remains unknown instead of dropping the slow/failing
        # target from the paired comparison or crashing statistics.median.
        return None if any(value is None for value in values) else statistics.median(values)

    return {
        'cli_logs_p99_ms': median([row['requests']['cli.logs']['latency']['p99_ms'] for row in rows]),
        'persistent_logs_p99_ms': median([row['requests']['persistent.logs']['latency']['p99_ms'] for row in rows]),
        'idle_rss_mib': median([row['resources']['daemon_idle']['rss_max_mib'] for row in rows]),
        'load_rss_mib': median([row['resources']['daemon_load']['rss_max_mib'] for row in rows]),
        'integrity_passed': all(row['self_test_passed'] for row in rows),
    }


async def measure(args):
    config = BenchConfig(duration=args.duration)
    report = {
        'schema_version': 1,
        'prd': 'docs/prd/perf-2-timeline-group-commit.md',
        'baseline_revision': args.baseline_revision,
        'candidate_revision': args.candidate_revision,
        'scope': 'real release CLI logs --tail 20 with 50 WS clients, 10 offline Pi streaming processes; serial pairs; scheduled-arrival latency',
        'results': [],
        'complete': False,
    }
    targets = {'baseline': args.baseline_dir.resolve(strict=True),
               'candidate': args.candidate_dir.resolve(strict=True)}
    for round_id in range(args.rounds):
        order = ('baseline', 'candidate') if round_id % 2 == 0 else ('candidate', 'baseline')
        for label in order:
            print(json.dumps({'event': 'start', 'case': label, 'round': round_id + 1}), flush=True)
            target = Target(targets[label])
            try:
                result = compact(await run_benchmark(target, config))
            except Exception as error:
                # Exception messages may contain arbitrary subprocess output.
                # Persist only a failure category and keep completed pairs.
                report['failure'] = {'case': label, 'round': round_id + 1,
                                     'error_type': type(error).__name__}
                save(args.output, report)
                raise
            report['results'].append({'case': label, 'round': round_id + 1, 'report': result})
            save(args.output, report)
            print(json.dumps({'event': 'complete', 'case': label, 'round': round_id + 1,
                              'integrity_passed': result['self_test_passed'],
                              'cli_logs': result['requests']['cli.logs']['latency']}), flush=True)
    summaries = {}
    for label in targets:
        rows = [row['report'] for row in report['results'] if row['case'] == label]
        summaries[label] = summarize(rows)
    report['summary'] = summaries
    report['complete'] = True
    report['metrics_note'] = 'Medians of serial paired rounds on this host. Short windows describe observed workload only; formal W4.2 acceptance requires >=300s and >=3 pairs. RSS is daemon-only. Inspect all integrity checks before interpreting gains.'
    save(args.output, report)
    if not all(row['integrity_passed'] for row in summaries.values()):
        raise RuntimeError('benchmark_integrity_failed')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline-dir', type=Path, required=True, help='directory containing paseo-daemon and rust-paseo release binaries')
    parser.add_argument('--candidate-dir', type=Path, required=True)
    parser.add_argument('--baseline-revision', required=True)
    parser.add_argument('--candidate-revision', required=True)
    parser.add_argument('--duration', type=float, default=30)
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 10 <= args.duration <= 300 or not 1 <= args.rounds <= 3:
        parser.error('duration must be 10..300 seconds; rounds 1..3')
    asyncio.run(measure(args))


if __name__ == '__main__':
    main()
