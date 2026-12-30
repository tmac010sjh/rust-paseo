#!/usr/bin/env python3
"""Qualify downloaded Linux archives; never substitute a local build."""
from __future__ import annotations

import argparse
import json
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


def check_result(report: dict, suite: str, expected: dict) -> dict:
    for key, value in {**expected, 'suite': suite}.items():
        if str(report.get(key)) != value:
            raise ValueError(f'{suite}: wrong {key}')
    counts = {key: report.get(key) for key in ('total', 'passed', 'failed', 'skipped')}
    if (report.get('ok') is not True or any(type(n) is not int for n in counts.values())
            or counts['total'] <= 0 or counts['total'] != counts['passed']
            or counts['failed'] != 0 or counts['skipped'] != 0):
        raise ValueError(f'{suite}: incomplete or failed results')
    # Do not upload raw test output, environment or payloads.
    return {**expected, 'suite': suite, **counts, 'ok': True}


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
            try:
                report = json.loads(out.read_text())
                if not isinstance(report, dict) or result.returncode != 0:
                    raise ValueError('runner failed')
                results[suite] = check_result(report, suite, expected)
            except (ValueError, OSError):
                # A red gate must block admission but should not hide failures
                # in other suites. Never send child output to the workflow log.
                print(f'::error::{suite} failed on {arch} (exit {result.returncode})', flush=True)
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
        results = json.loads((dist / f'checks-{arch}.json').read_text())
        if set(results) != set(SUITES):
            raise ValueError(f'{arch}: incorrect suite list')
        for suite in SUITES:
            check_result(results[suite], suite, expected)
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
