#!/usr/bin/env python3
"""W4.2 isolated high-concurrency load and release Node/Rust comparison.

The default --quick is a fixture self-test. --backend rust|node uses real
Provider subprocesses; compare runs serial Node/Rust pairs (default 3 rounds).
Short windows and fixtures never qualify for formal performance acceptance.
PRD: docs/prd/rp-4b-high-concurrency-bench.md.
"""

import argparse
import asyncio
from dataclasses import replace
import json
import math
from pathlib import Path
import signal
import statistics
import sys

from benchlib.load import run_benchmark
from benchlib.model import BenchConfig, OPERATIONS
from benchlib.release import ReleaseTarget
from benchlib.rss import analyze_series
from bench_daemon_rss import read_jsonl
from benchlib.target import FixtureTarget
from benchlib.tree_clock import verified_clock


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument('--quick', action='store_true', help='2s smoke only, never formal acceptance')
    result.add_argument('--backend', choices=('fixture', 'rust', 'node', 'compare'), default='fixture')
    result.add_argument('--duration', type=float, help='measurement seconds; default 300, quick 2')
    result.add_argument('--rounds', type=int, help='serial repetitions; compare default 3, others 1')
    result.add_argument('--output', type=Path, help='save complete JSON, checkpoint after every target')
    result.add_argument('--rust-binary', type=Path, help='explicit single-file release CLI/daemon')
    result.add_argument('--rss-series', type=Path, help='write owned-daemon idle/load/cooldown samples as JSONL')
    result.add_argument('--idle-seconds', type=float, help='pre-load idle observation window')
    result.add_argument('--cooldown-seconds', type=float, default=120.0,
                        help='post-load drain and resident-daemon recovery window')
    result.add_argument('--wire-output', type=Path, help='capture at most 200 post-auth frames per target for Node Oracle')
    result.add_argument('--verify-stream-tail', action='store_true',
                        help='after timing, stop providers, drain subscriptions and check history')
    return result


def save(path, report):
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + '.tmp')
        temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + '\n')
        temporary.replace(path)


def rss_series_path_for_round(path, round_index, rounds):
    if rounds == 1:
        return path
    return path.with_name(f'{path.stem}-round-{round_index + 1}{path.suffix}')


def compare_reports(results):
    """Each target contributes equally; never pool fast RPCs over slow commands."""
    groups = {kind: [r for r in results if r['backend'] == kind] for kind in ('node', 'rust')}
    if not all(groups.values()) or len(groups['node']) != len(groups['rust']):
        raise ValueError('unpaired_comparison')
    def median(rows, path):
        values = []
        for row in rows:
            value = row
            for key in path:
                value = value.get(key) if isinstance(value, dict) else None
            if value is None:
                return None  # An unobserved metric cannot become zero or disappear.
            values.append(value)
        return statistics.median(values)

    summaries = {}
    def optional_median(rows, path):
        try:
            return median(rows, path)
        except (KeyError, TypeError):
            return None

    for kind, rows in groups.items():
        summary = {
            'rounds': len(rows),
            'completed_rounds': sum(not r.get('error') for r in rows),
            'idle_rss_mib': median(rows, ('resources', 'daemon_idle', 'rss_max_mib')),
            'load_rss_mib': median(rows, ('resources', 'daemon_load', 'rss_max_mib')),
            'load_vmhwm_mib': median(rows, ('resources', 'daemon_load', 'vmhwm_mib')),
            'daemon_cpu_pct': median(rows, ('resources', 'daemon_load', 'cpu_mean_pct')),
            'daemon_tree_cpu_pct': optional_median(rows, ('resources', 'daemon_tree', 'cpu_mean_pct')),
            'full_daemon_tree_cpu_pct': median(
                [verified_clock(row['resources'].get('daemon_tree_clock')) for row in rows],
                ('cpu_mean_pct',)),
            'provider_cpu_pct': optional_median(rows, ('resources', 'provider_load', 'cpu_mean_pct')),
            'driver_cpu_pct': optional_median(rows, ('resources', 'driver_load', 'cpu_mean_pct')),
            'cli_cpu_pct': optional_median(rows, ('resources', 'cli_children', 'cpu_mean_pct')),
            'kernel_cpu_pct': optional_median(rows, ('resources', 'kernel_load', 'cpu_mean_pct')),
            'cli_collector_cpu_pct': optional_median(rows, ('resources', 'cli_collector', 'cpu_mean_pct')),
            'throughput_rps': median(rows, ('throughput_rps',)),
            'all_integrity_checks_passed': all(r['self_test_passed'] for r in rows),
        }
        for bucket, label in (('persistent', 'persistent'), ('cli', 'cli'), ('cold_start', 'cold')):
            for percentile in ('p50', 'p99'):
                summary[f'{label}_{percentile}_ms'] = median(
                    rows, ('requests', bucket, 'latency', f'{percentile}_ms'))
        summary['by_operation'] = {
            bucket: {f'{percentile}_ms': median(rows, ('requests', bucket, 'latency', f'{percentile}_ms'))
                     for percentile in ('p50', 'p99')}
            for family in ('persistent', 'cli') for op in OPERATIONS
            for bucket in (f'{family}.{op}',)
        }
        summaries[kind] = summary
    node, rust = summaries['node'], summaries['rust']
    valid = all(r['self_test_passed'] for r in results)
    eligible = len(groups['rust']) >= 3 and all(r['acceptance']['eligible'] for r in results)
    passed = eligible and valid and all(r['acceptance']['passed'] for r in groups['rust'])
    return {'summary': summaries,
            'acceptance': {'eligible': eligible, 'passed': passed},
            'perf_gain': (f"persistent P99 {node['persistent_p99_ms'] / rust['persistent_p99_ms']:.2f}x "
                          f"({node['persistent_p99_ms']:.3f} vs {rust['persistent_p99_ms']:.3f} ms)"
                          if valid else None),
            'mem_reduction': (f"idle RSS {(1 - rust['idle_rss_mib'] / node['idle_rss_mib']) * 100:.1f}% "
                              f"({rust['idle_rss_mib']:.2f} vs {node['idle_rss_mib']:.2f} MiB)"
                              if valid else None),
            'metrics_note': 'Medians of serial paired rounds; gains require all integrity checks. '
                            'Same workload, peer, host, timeout and daemon-only CPU/RSS scope. '
                            'Formal acceptance requires >=3 pairs of >=300s and all Rust thresholds; '
                            'short runs only describe their observed window.'}


def progress(event, backend, round_index, stage, seconds):
    """Only fixed benchmark state goes to stderr; never wire/home/exception data."""
    print(json.dumps({'event': event, 'backend': backend, 'round': round_index + 1,
                      'stage': stage, 'elapsed_seconds': round(seconds, 1)}),
          file=sys.stderr, flush=True)


async def run_with_progress(target, config, backend, round_index):
    loop = asyncio.get_running_loop()
    started = loop.time()

    async def heartbeat():
        while True:
            await asyncio.sleep(30)
            progress('benchmark_progress', backend, round_index,
                     getattr(target, 'stage', 'fixture'), loop.time() - started)

    progress('benchmark_start', backend, round_index, 'not_started', 0)
    ticker = asyncio.create_task(heartbeat())
    try:
        result = await run_benchmark(target, config)
        progress('benchmark_complete', backend, round_index, 'stopped', loop.time() - started)
        return result
    finally:
        ticker.cancel()
        await asyncio.gather(ticker, return_exceptions=True)


async def execute(config, backend='fixture', rounds=1, output=None, wire_output=None,
                  rust_executable=None, rss_series=None, cooldown_seconds=120.0,
                  verify_stream_tail=False):
    if verify_stream_tail and (backend == 'fixture' or rss_series is not None):
        raise ValueError('tail_verification_requires_release_without_rss')
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    results = []
    report = {'schema_version': 1, 'backend': backend, 'complete': False, 'results': results}
    try:
        for round_index in range(rounds):
            for kind in (('node', 'rust') if backend == 'compare' else (backend,)):
                target = (FixtureTarget() if kind == 'fixture' else
                          ReleaseTarget(kind, bool(wire_output), rust_executable if kind == 'rust' else None))
                if verify_stream_tail:
                    target.verify_stream_tail = True
                if kind == 'rust' and rss_series:
                    if backend != 'rust':
                        raise ValueError('rss_series_requires_rust_backend')
                    target.rss_series_path = rss_series_path_for_round(
                        rss_series, round_index, rounds)
                    target.cooldown_seconds = cooldown_seconds
                try:
                    result = await run_with_progress(target, config, kind, round_index)
                    if getattr(target, 'rss_series_path', None) and 'rss_series' in result:
                        analysis = analyze_series(read_jsonl(target.rss_series_path))
                        result['rss_series']['analysis'] = analysis
                        if result['acceptance']['eligible']:
                            passed = analysis['assessment']['passed']
                            result['acceptance']['checks']['rss_diagnostics_passed'] = passed
                            result['self_test_passed'] = result['self_test_passed'] and passed
                            result['acceptance']['passed'] = (
                                result['self_test_passed']
                                and all(result['acceptance']['threshold_checks'].values()))
                except (RuntimeError, OSError, ValueError, EOFError, TypeError, KeyError, asyncio.TimeoutError):
                    report.update(error='benchmark_failed', failed_backend=kind,
                                  failed_stage=getattr(target, 'stage', 'fixture'), round=round_index + 1,
                                  stream_diagnostics=getattr(target, 'diagnostics', {}))
                    save(output, report)
                    if backend != 'compare' or not getattr(target, 'cleanup_completed', False):
                        raise
                    result = {
                        'schema_version': 1, 'backend': kind,
                        'measurement_kind': target.measurement_kind,
                        'config': config.to_dict(), 'error': 'benchmark_failed',
                        'failed_stage': report['failed_stage'],
                        'stream_diagnostics': report['stream_diagnostics'],
                        'lifecycle': target.lifecycle,
                        'elapsed_seconds': None, 'throughput_rps': None,
                        'requests': {}, 'resources': {}, 'self_test_passed': False,
                        'acceptance': {'eligible': False, 'passed': False,
                                       'checks': {'benchmark_completed': False},
                                       'threshold_checks': {}, 'reasons': ['benchmark_failed']},
                        'perf_gain': None, 'mem_reduction': None,
                    }
                    progress('benchmark_failed', kind, round_index, report['failed_stage'],
                             target.lifecycle['total_wall_seconds'])
                result['round'] = round_index + 1
                results.append(result)
                if wire_output and kind != 'fixture':
                    wire_path = wire_output.with_name(f'{wire_output.stem}-{kind}-{round_index + 1}.jsonl')
                    wire_path.parent.mkdir(parents=True, exist_ok=True)
                    wire_path.write_text(''.join(json.dumps({'id': str(i), 'wire': text}) + '\n'
                                                 for i, text in enumerate(target.captured)))
                save(output, report)
        if backend == 'compare':
            report.update(compare_reports(results))
        elif rounds == 1:
            report = results[0]
        report['complete'] = True
        save(output, report)
        return report
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


def main():
    args = parser().parse_args()
    rounds = args.rounds if args.rounds is not None else (3 if args.backend == 'compare' else 1)
    try:
        if not 1 <= rounds <= 20:
            raise ValueError('invalid_rounds')
        config = BenchConfig.quick() if args.quick else BenchConfig()
        if args.duration is not None:
            config = replace(config, duration=args.duration)
        if args.rust_binary and args.backend not in ('rust', 'compare'):
            raise ValueError('rust_binary_requires_rust_backend')
        if args.rss_series and args.backend != 'rust':
            raise ValueError('rss_series_requires_rust_backend')
        if args.cooldown_seconds <= 0 or not math.isfinite(args.cooldown_seconds):
            raise ValueError('invalid_cooldown_seconds')
        if args.idle_seconds is not None:
            if args.idle_seconds <= 0 or not math.isfinite(args.idle_seconds):
                raise ValueError('invalid_idle_seconds')
            config = replace(config, idle_seconds=args.idle_seconds)
        report = asyncio.run(execute(config, args.backend, rounds, args.output, args.wire_output,
                                     args.rust_binary, args.rss_series, args.cooldown_seconds,
                                     args.verify_stream_tail))
    except (KeyboardInterrupt, asyncio.CancelledError):
        print(json.dumps({'schema_version': 1, 'error': 'interrupted'}))
        return 130
    except (RuntimeError, OSError, ValueError, EOFError, TypeError, KeyError, asyncio.TimeoutError):
        print(json.dumps({'schema_version': 1, 'error': 'benchmark_failed'}))
        return 1
    print(json.dumps(report, indent=2, allow_nan=False))
    if args.backend == 'compare':
        return 0 if (all(r['self_test_passed'] for r in report['results']) and
                     (not report['acceptance']['eligible'] or report['acceptance']['passed'])) else 1
    rows = report.get('results', [report])
    return 0 if all(r['self_test_passed'] and (not r['acceptance']['eligible'] or
                                            r['acceptance']['passed']) for r in rows) else 1


if __name__ == '__main__':
    sys.exit(main())
