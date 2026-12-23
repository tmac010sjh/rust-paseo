#!/usr/bin/env python3
"""Audit a saved Rust benchlib report and its rp-4f daemon RSS series offline."""

import argparse
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from rss_evidence.series import Invalid, POLICY, count, decode, identity, number, replay, require
from rss_evidence.workload import all_true, check_workload


MAX_REPORT = 128 * 1024 * 1024
ANALYSIS_CHECKS = {
    'identity_known', 'sampling_complete', 'idle_window_complete', 'load_window_complete',
    'cooldown_window_complete', 'steady_trend_observed', 'no_sustained_growth',
    'initial_idle_lt_limit', 'post_load_idle_lt_limit',
}


@contextmanager
def collect(errors):
    """Keep failure categories, never input values, paths or exception text."""
    try:
        yield
    except Invalid as exc:
        errors.append(str(exc))
    except OSError:
        errors.append('unreadable_file')
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError, RecursionError):
        errors.append('invalid_data')


def same(actual, expected):
    # bool == 1 in Python, but an evidence flag must never stand for a count.
    if isinstance(expected, dict):
        return (isinstance(actual, dict) and actual.keys() == expected.keys()
                and all(same(actual[k], v) for k, v in expected.items()))
    if isinstance(expected, list):
        return (isinstance(actual, list) and len(actual) == len(expected)
                and all(same(a, b) for a, b in zip(actual, expected)))
    if type(expected) in (int, float):
        return type(actual) in (int, float) and actual == expected
    return type(actual) is type(expected) and actual == expected


def sha256(path):
    require(path is not None and path.is_file(), 'missing_build_reference')
    with path.open('rb') as stream:
        require(path.stat().st_size > 0, 'empty_build_reference')
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def check_build(row, baseline, anchors):
    target = row['target']
    env = row['environment']
    require(env['platform'] == 'Linux' and count(env['logical_cpus']) and env['logical_cpus'] > 0
            and all(isinstance(env[k], str) and env[k] for k in ('machine', 'python')),
            'unknown_environment')
    require(same(env, baseline['environment']) and same(row['config'], baseline['config']),
            'environment_or_config_changed')
    artifacts = target['release_artifacts_sha256']
    require(artifacts.keys() == {'paseo-daemon', 'rust-paseo'}
            and target['release_artifacts_unchanged'] is True, 'release_changed')
    hashes = (artifacts['paseo-daemon'], artifacts['rust-paseo'], target['peer_sha256'])
    layout = target['binary_layout']
    require(layout in ('single_file', 'separate_release_roles')
            and (layout != 'single_file' or hashes[0] == hashes[1])
            and all(re.fullmatch('[0-9a-f]{64}', h) for h in hashes), 'build_fingerprint')
    require(all(target[k] == baseline['target'][k] for k in
                ('release_artifacts_sha256', 'peer_sha256', 'binary_layout', 'rust_tokio_workers'))
            and (anchors is None or hashes == anchors), 'build_mismatch')


def check_series(row, observed):
    series = row['rss_series']
    analysis = series['analysis']
    require(all(obj.get('rss_unit', 'MiB') == 'MiB' for obj in
                (row, row['resources'], series, analysis)), 'rss_unit')
    require(count(series['sample_count']) and series['sample_count'] == observed['samples'],
            'sample_count')
    require(count(series['missing_samples']) and series['missing_samples'] == 0
            and series['sampler_error'] is None and series['phase_samples_complete'] is True
            and number(series['sampling_interval_seconds'])
            and 0 < series['sampling_interval_seconds'] <= POLICY['max_gap_seconds'], 'sampler_failed')
    require(count(series['health_samples']) and count(series['health_failures'])
            and series['health_samples'] + series['health_failures'] <= observed['samples'],
            'health_counts')
    phases = observed['phases']
    require(phases['load']['span_seconds'] + POLICY['max_gap_seconds'] >= row['elapsed_seconds'],
            'inconsistent_wall_time')
    recovery = observed['recovery']
    require(recovery['initial_idle_max_mib'] < POLICY['idle_limit_mib'], 'idle_limit')
    require(recovery['cooldown_tail_max_mib'] < POLICY['idle_limit_mib'], 'cooldown_limit')
    require(observed['steady_load']['status'] == 'within_budget', 'sustained_growth')
    require(all(same(analysis.get(k), v) for k, v in observed.items()), 'analysis_mismatch')
    assessment = analysis['assessment']
    require(assessment['complete'] is True and assessment['passed'] is True
            and all_true(assessment['checks'], ANALYSIS_CHECKS), 'analysis_failed')
    # These two are NOT the benchmark gates: the producer explicitly keeps
    # isolated sampling and offline diagnostics ineligible for workload claims.
    for gate in (series['assessment'], analysis['acceptance']):
        require(gate['eligible'] is False and gate['passed'] is False, 'offline_gate_promoted')


def inspect_rounds(report, base, anchors, result):
    errors = result['errors']
    require(same(report['schema_version'], 1) and report['backend'] == 'rust', 'report_kind')
    if report.get('complete') is not True or 'error' in report or 'failed_stage' in report:
        errors.append('incomplete_report')
    # execute() flattens a single finished run but checkpoints always have results.
    single = 'results' not in report
    rows = [report] if single else report['results']
    require(isinstance(rows, list) and len(rows) <= 20, 'invalid_rounds')
    if len(rows) < 3:
        errors.append('insufficient_rounds')
    previous_ticks = None
    for index, row in enumerate(rows, 1):
        failures = []
        summary = {'round': index, 'errors': failures}
        result['rounds'].append(summary)
        with collect(failures):
            require(count(row['round']) and row['round'] == index, 'round_order')
            require(same(row['schema_version'], 1) and row['backend'] == 'rust'
                    and row['measurement_kind'] == 'paseo_release_benchmark'
                    and 'error' not in row and 'failed_stage' not in row, 'not_release_result')
            check_build(row, rows[0], anchors)
        with collect(failures):
            process = identity(row['rss_series'])
            require(previous_ticks is None or process[1] > previous_ticks, 'process_reused_or_reordered')
            previous_ticks = process[1]
            path = base if single else base.with_name(f'{base.stem}-round-{index}{base.suffix}')
            observed = replay(path, process, row['lifecycle']['total_wall_seconds'])
            trend = observed['steady_load']
            summary.update(samples=observed['samples'], phases=observed['phases'],
                           recovery=observed['recovery'], slope_mib_per_min=trend['slope_mib_per_min'],
                           drift_mib=trend['drift_mib'])
            check_series(row, observed)
            summary['health_failures'] = row['rss_series']['health_failures']
        with collect(failures):
            check_workload(row)


def audit(report_path, base, daemon=None, cli=None, peer=None):
    result = {'schema_version': 1, 'measurement_kind': 'rp_4f_rss_evidence_audit',
              'errors': [], 'rounds': [], 'rss_evidence_passed': False,
              'acceptance': {'eligible': False, 'passed': False},
              'perf_gain': None, 'mem_reduction': None}
    anchors = None
    with collect(result['errors']):
        anchors = tuple(sha256(p) for p in (daemon, cli, peer))
    with collect(result['errors']):
        require(report_path.is_file(), 'unreadable_file')
        with report_path.open('rb') as stream:
            data = stream.read(MAX_REPORT + 1)
        require(len(data) <= MAX_REPORT, 'report_limit')
        report = decode(data)
        del data
        inspect_rounds(report, base, anchors, result)
    result['rss_evidence_passed'] = (not result['errors'] and len(result['rounds']) >= 3
                                     and not any(row['errors'] for row in result['rounds']))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--rss-series', required=True, type=Path, help='original --rss-series base path')
    for name in ('daemon', 'cli', 'peer'):
        parser.add_argument('--' + name, type=Path, help='independently saved file; required to pass')
    args = parser.parse_args()
    result = audit(args.report, args.rss_series, args.daemon, args.cli, args.peer)
    print(json.dumps(result, allow_nan=False))
    return 0 if result['rss_evidence_passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
