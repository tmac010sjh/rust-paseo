#!/usr/bin/env python3
"""Qualify downloaded Linux archives; never substitute a local build."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts' / 'release'))
import pipeline

# Measure before the expensive regression build fills the runner's disk cache.
SUITES = ('smoke', 'load', 'full')


def archive(arch: str) -> Path:
    return ROOT / 'dist' / f'rust-paseo-linux-{arch}.tar.gz'


def identity(arch: str) -> dict:
    return {
        'sha': os.environ['GITHUB_SHA'],
        'target': pipeline.TARGETS[arch]['triple'],
        'archive_sha256': pipeline.sha256(archive(arch)),
        'run_id': os.environ['GITHUB_RUN_ID'],
        'run_attempt': os.environ['GITHUB_RUN_ATTEMPT'],
    }


SMOKE_STEPS = ('identity', 'archive_digest', 'install_audit', 'sdk_dependency', 'official_sdk',
               'first_ready_status', 'official_connection', 'project_add_list', 'offline_agent',
               'send_live_delta', 'terminal_and_history', 'cli_inspect_logs', 'stop_running_turn',
               'first_shutdown', 'same_home_restart', 'restored_lists_history', 'archive_and_lists',
               'final_shutdown', 'driver_resources', 'cleanup', 'report')
LOAD_CHECKS = ('benchmark_exit_zero', 'single_complete_round', 'offline_pi', 'duration',
               'request_samples', 'resource_samples', 'cleanup', 'rss_stable', 'stream_integrity',
               'integrity', 'threshold:persistent_each_operation_p99_lt_50ms',
               'threshold:idle_rss_lt_35mib', 'threshold:cli_cold_p99_lt_15ms', 'measured_thresholds',
               'self_test', 'eligible', 'acceptance_passed', 'gate_set', 'owned_exe')
FULL_FAMILIES = ('infrastructure', 'discovery', 'rust', 'sdk', 'product', 'python', 'node', 'scenario')
FULL_REASONS = ('run_incomplete', 'dirty_tree', 'node_version', 'npm_ci_failed', 'tool_install_failed',
                'fixture_version', 'chromium_unavailable', 'unreviewed_rust_sources', 'unreviewed_extensions',
                'cargo_test_failed', 'cargo_build_failed', 'missing_report', 'missing_extensions',
                'open_obligations', 'product_audit_rejected', 'missing_registration', 'timeout',
                'missing_queue_fixture', 'missing_preview_fixture')


def read_evidence(path: Path) -> dict:
    def unique(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError('duplicate evidence field')
        return obj

    def number(value):
        result = float(value)
        if not math.isfinite(result):
            raise ValueError('non-finite evidence number')
        return result

    if path.is_symlink() or not path.is_file():
        raise ValueError('missing evidence file')
    result = json.loads(path.read_bytes(), object_pairs_hook=unique, parse_constant=number, parse_float=number)
    if not isinstance(result, dict):
        raise ValueError('invalid evidence document')
    return result


def validate_summary(report: dict, suite: str, expected: dict) -> dict:
    if not isinstance(report, dict):
        raise ValueError('invalid suite document')
    for key, value in {**expected, 'suite': suite}.items():
        actual = report.get(key)
        # The load runner emits a numeric attempt. Other identity fields are strings.
        if key == 'run_attempt' and type(actual) is int:
            actual = str(actual)
        if actual != value:
            raise ValueError(f'{suite}: wrong {key}')
    counts = {key: report.get(key) for key in ('total', 'passed', 'failed', 'skipped')}
    if (any(type(n) is not int or not 0 <= n < 2**31 for n in counts.values())
            or counts['total'] != counts['passed'] + counts['failed'] + counts['skipped']):
        raise ValueError(f'{suite}: invalid counts')
    return counts


def failure_summary(report: dict, suite: str, counts: dict) -> str:
    # Only render names from the source-controlled vocabulary. Never log free
    # text from a child, even if it looks like an identifier.
    labels = []
    if suite == 'smoke':
        checks = report.get('checks')
        if isinstance(checks, list):
            labels = [name for name in SMOKE_STEPS if any(
                isinstance(row, dict) and row.get('status') == 'failed' and row.get('name') == name
                for row in checks)]
    elif suite == 'load':
        checks = report.get('qualification_checks')
        if isinstance(checks, dict):
            labels = [name for name in LOAD_CHECKS if checks.get(name) is False]
    elif suite == 'full':
        failure = report.get('first_failure')
        if isinstance(failure, dict):
            shard = failure.get('shard')
            if isinstance(shard, str):
                labels.extend(name for name in FULL_FAMILIES if shard.partition(':')[0] == name)
            labels.extend(name for name in FULL_REASONS if failure.get('reason') == name)
    return ' '.join(f'{key}={n}' for key, n in counts.items()) + ' checks=' + (','.join(labels) or 'unknown')


def check_result(report: dict, suite: str, expected: dict) -> dict:
    counts = validate_summary(report, suite, expected)
    if (report.get('ok') is not True or report.get('complete', True) is not True
            or counts['total'] <= 0 or counts['total'] != counts['passed']
            or counts['failed'] != 0 or counts['skipped'] != 0):
        raise ValueError(f'{suite}: incomplete or failed results')
    # Do not upload raw test output, environment or payloads.
    return {**expected, 'suite': suite, **counts, 'ok': True}


def check_runner(report: dict, suite: str, expected: dict, exit_code: int) -> dict:
    if exit_code != 0:
        raise ValueError('runner failed')
    summary = check_result(report, suite, expected)
    if suite == 'smoke':
        checks = [dict(name=name, status='passed') for name in SMOKE_STEPS]
        if (report.get('source') != 'archive' or report.get('sandbox_removed') is not True
                or report.get('checks') != checks or summary['total'] != len(checks) or 'error' in report):
            raise ValueError('incomplete smoke evidence')
    elif suite == 'load':
        checks = report.get('qualification_checks')
        if (report.get('complete') is not True or report.get('origin') != 'github'
                or not isinstance(checks, dict) or len(checks) != summary['total']
                or not set(LOAD_CHECKS).issubset(checks) or not all(v is True for v in checks.values())
                or type(report.get('benchmark_exit_code')) is not int
                or report['benchmark_exit_code'] != 0 or 'error' in report):
            raise ValueError('incomplete load evidence')
    elif suite == 'full':
        if (report.get('scope') != 'ci' or report.get('complete') is not True
                or report.get('errors') != [] or report.get('first_failure') is not None
                or type(report.get('executed')) is not int or report['executed'] != summary['total']):
            raise ValueError('incomplete full evidence')
    else:
        raise ValueError('unknown suite')
    return summary


def preflight(arch: str, expected: dict) -> None:
    if arch != platform.machine():
        raise ValueError('runner architecture mismatch')
    path = archive(arch)
    pipeline.validate_artifact({'source_commit': expected['sha']}, {
        'target': arch, 'triple': expected['target'], 'path': path,
        'sha256': expected['archive_sha256'],
    })
    with tempfile.TemporaryDirectory() as home, tarfile.open(path, 'r:gz') as bundle:
        exe = Path(home) / 'rust-paseo'
        with bundle.extractfile('rust-paseo') as src:
            exe.write_bytes(src.read())
        exe.chmod(0o700)
        for arg, marker in [('--version', b'rust-paseo '), ('--help', b'Usage:')]:
            out = subprocess.check_output([exe, arg], cwd=home, timeout=20,
                                          env={'HOME': home, 'PATH': os.defpath})
            if marker not in out:
                raise ValueError(f'bad packaged CLI response: {arg}')
    print(f'Native package preflight passed: {arch} {expected["archive_sha256"]}', flush=True)


def qualify(arch: str) -> None:
    expected = identity(arch)
    preflight(arch, expected)
    results = {}
    for suite in SUITES:
        runner = ROOT / 'scripts' / 'qualification' / suite / 'run.py'
        if not runner.is_file():
            print(f'::error::Required suite unavailable: {suite}', flush=True)
            continue
        with tempfile.TemporaryDirectory() as temp:
            out = Path(temp) / 'result.json'
            print(f'Running {suite} on {arch}', flush=True)
            result = subprocess.run(
                [sys.executable, '-B', runner, '--archive', archive(arch),
                 '--sha', expected['sha'], '--target', expected['target'], '--out', out],
                cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if identity(arch) != expected:
                raise ValueError(f'{suite}: archive changed during verification')
            detail = 'invalid evidence'
            try:
                report = read_evidence(out)
                counts = validate_summary(report, suite, expected)
                detail = failure_summary(report, suite, counts)
                results[suite] = check_runner(report, suite, expected, result.returncode)
            except (ValueError, OSError, RecursionError):
                # A red gate must block admission but should not hide failures
                # in other suites. Never send child output to the workflow log.
                print(f'::error::{suite} failed on {arch} (exit {result.returncode}) {detail}', flush=True)
                continue
            print(f"{suite}: {results[suite]['passed']} checks passed", flush=True)
    if set(results) != set(SUITES):
        raise ValueError('missing mandatory qualification evidence; release blocked')
    Path(f'checks-{arch}.json').write_text(json.dumps(results, sort_keys=True) + '\n')


def admit() -> None:
    dist = ROOT / 'dist'
    paths = {arch: archive(arch) for arch in pipeline.REQUIRED_TARGETS}
    manifest = dist / 'release-manifest.json'
    pipeline.make_manifest(os.environ['GITHUB_SHA'], paths, manifest)
    for arch in sorted(paths):
        expected = identity(arch)
        results = read_evidence(dist / f'checks-{arch}.json')
        if set(results) != set(SUITES):
            raise ValueError(f'{arch}: incorrect suite list')
        for suite in SUITES:
            if check_result(results[suite], suite, expected) != results[suite]:
                raise ValueError(f'{suite}: unexpected summary fields or types')
    pipeline.write_report(dist / 'BUILD_REPORT.json', pipeline.build_tracking_report(manifest))
    with (dist / 'SHA256SUMS').open('w') as sums:
        for path in sorted(paths.values()):
            sums.write(f'{pipeline.sha256(path)}  {path.name}\n')
    print('Both candidate archives match the evidence for all mandatory suites.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--verify', choices=sorted(pipeline.REQUIRED_TARGETS))
    action.add_argument('--admit', action='store_true')
    args = parser.parse_args()
    if args.verify:
        qualify(args.verify)
    else:
        admit()
