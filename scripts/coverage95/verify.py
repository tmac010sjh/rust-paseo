#!/usr/bin/env python3
"""Measure production coverage at a single Git revision. No precomputed inputs."""

import argparse
from decimal import Decimal, InvalidOperation
from pathlib import Path
import shutil
import subprocess
import sys
import threading

from build import build, cargo_env, inventory, queue, release_harnesses
from common import (FLAGS, PACKAGES, SDK, Invalid, Tools, gate, require, run,
                    workspace, write_json)
from execute import sdk_fixture, test_package
from measure import rel, summarize
from probe import probe


def percent(text):
    try:
        value = Decimal(text)
    except InvalidOperation:
        value = None
    if value is None or not value.is_finite() or not 0 <= value <= 100:
        raise argparse.ArgumentTypeError('expected a percentage between 0 and 100')
    return str(value)


def options(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='mode', required=True)
    commands.add_parser('baseline', help='measure all packages; no minimum percentage')
    check = commands.add_parser('check', help='require each selected package to meet both limits')
    check.add_argument('--crate', choices=PACKAGES, action='append')
    for metric in ('c0', 'c1'):
        check.add_argument('--min-' + metric, type=percent, default='95')
    return parser.parse_args(argv)


def revision():
    sha = run('git', 'rev-parse', 'HEAD')
    require(not run('git', 'status', '--porcelain', '--untracked-files=all'),
            'commit changes before measurement: clean SHA required')
    return sha


def short(result, metric):
    data = result[metric]
    return f"{metric.upper()} {data['covered']}/{data['total']}"


def verify(args, tmp, report, path):
    selected = [name for name in PACKAGES if not getattr(args, 'crate', None) or name in args.crate]
    limits = {'c0': args.min_c0, 'c1': args.min_c1} if args.mode == 'check' else None
    sha = revision()
    tools = Tools()
    env = cargo_env(tmp, tools)
    report.update(sha=sha, selected=selected, limits=limits, tools=tools.versions,
                  flags=FLAGS, command=['python3', '-B', 'scripts/coverage95/verify.py', *sys.argv[1:]],
                  packages={}, stage='probe')
    report['probe'] = probe(tools, tmp)
    report['stage'] = 'metadata'
    tools.versions['cargo'] = run(queue(), '--version', env=env)
    metadata = inventory(env)
    report['inventory'] = {k: rel(Path(v['manifest_path'])) for k, v in metadata.items()}
    for name in selected:
        directory = tmp / name
        directory.mkdir()
        def progress(stage):
            report['stage'] = name + ':' + stage
            write_json(path, report)
            print(report['stage'], flush=True)

        progress('build')
        artifacts = build(metadata[name], directory, env)
        fixture = None
        if name == SDK:
            progress('build:fixtures')
            fixture = sdk_fixture(env, directory)
        print(f'{name}: running {len(artifacts.tests)} test targets', flush=True)
        tests, profile = test_package(tools, artifacts, directory, progress, fixture)
        progress('export')
        result = summarize(tools, artifacts, directory, profile)
        result.update(tests=tests, cargo=[*artifacts.command[:-1], rel(artifacts.manifest),
                                         '--offline', '--locked', '--target-dir', '<fresh>/cargo',
                                         '--message-format=json-render-diagnostics'])
        report['packages'][name] = result
        gate([name], {name: result}, None)
        print(name, short(result, 'c0'), short(result, 'c1'), flush=True)
        require(revision() == sha, 'source revision changed')
        shutil.rmtree(directory)
        result['retired_harness_bytes'] = release_harnesses(artifacts.tests, tmp)
    report['stage'] = 'gate'
    gate(selected, report['packages'], limits)
    report.update(ok=True, stage='complete')


def main():
    args = options(sys.argv[1:])
    with workspace() as tmp:
        path = tmp.parent / 'reports' / (args.mode + '-' + tmp.name + '.json')
        print('report:', path, flush=True)
        report = {'ok': False, 'stage': 'preflight'}
        finished = threading.Event()

        def heartbeat():
            while not finished.wait(60):
                print('coverage in progress:', report['stage'], flush=True)

        threading.Thread(target=heartbeat, daemon=True).start()
        try:
            verify(args, tmp, report, path)
        except Exception as exc:
            reason = str(exc) if isinstance(exc, Invalid) else type(exc).__name__
            report['error'] = reason
            raise Invalid(report['stage'] + ': ' + reason) from None
        finally:
            finished.set()
            write_json(path, report)


if __name__ == '__main__':
    try:
        main()
    except (Invalid, OSError, subprocess.TimeoutExpired) as exc:
        print('coverage failed:', exc, file=sys.stderr)
        sys.exit(1)
