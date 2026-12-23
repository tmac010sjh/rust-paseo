#!/usr/bin/env python3
"""Native smoke gate. With no arguments, build HEAD via the queue and run negatives too."""
from __future__ import annotations

import argparse
import io
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sys
import tarfile
import tempfile
import uuid

import bundle
from bundle import BINARY, SmokeError, check
from supervise import children, descriptors, invoke

HERE = Path(__file__).resolve().parent
SDK = '0.21.0'
STEPS = ('official_sdk', 'first_ready_status', 'official_connection', 'project_add_list',
         'offline_agent', 'send_live_delta', 'terminal_and_history', 'cli_inspect_logs',
         'stop_running_turn', 'first_shutdown', 'same_home_restart', 'restored_lists_history',
         'archive_and_lists', 'final_shutdown')
NEGATIVES = ('missing_archive', 'bad_digest', 'missing_build', 'missing_executable', 'duplicate',
             'extra', 'bad_commit', 'bad_triple', 'wrong_elf', 'not_elf', 'symlink', 'bad_mode',
             'early_exit', 'startup_timeout')


def official_client(root, local):
    cached = os.environ.get('PASEO_QUALIFICATION_NODE_MODULES')
    if not cached and local:
        latest = bundle.checkout() / 'target/upstream-ref/latest/node_modules'
        if latest.is_dir():
            cached = latest
    if cached:
        modules = Path(cached).resolve()
    else:
        npm = shutil.which('npm')
        check(npm, 'npm_unavailable')
        prefix = root / 'sdk'
        prefix.mkdir()
        env = {'HOME': str(prefix), 'PATH': os.environ['PATH'], 'TMPDIR': str(prefix),
               'npm_config_update_notifier': 'false'}
        result = invoke([npm, 'install', '--prefix', str(prefix), '--no-save', '--ignore-scripts',
                         '--no-audit', '--no-fund', '--fetch-retries=1', f'@getpaseo/client@{SDK}'],
                        cwd=prefix, env=env, timeout=90)
        check(result.returncode == 0, 'official_client_install_failed')
        modules = prefix / 'node_modules'
    pkg = modules / '@getpaseo/client/package.json'
    check(pkg.is_file() and json.loads(pkg.read_bytes()).get('version') == SDK, 'official_sdk_missing')
    return modules


def drive(root, modules, mode):
    node = shutil.which('node')
    check(node, 'node_unavailable')
    for name in ('bin', 'work', 'user', 'paseo', 'config', 'cache', 'data', 'state', 'tmp'):
        (root / name).mkdir(mode=0o700)
    # Deliberately put a failing decoy on the *only* PATH. The driver and daemon
    # supervisor must use the installed ELF, and pi can only be the offline peer.
    bin_dir = root / 'bin'
    shadow = bin_dir / BINARY
    shadow.write_text('#!/bin/sh\n: > "$HOME/path-used"\nexit 99\n')
    shadow.chmod(0o700)
    shutil.copyfile(HERE / 'peer.py', bin_dir / 'pi')
    (bin_dir / 'pi').chmod(0o700)
    (bin_dir / 'git').symlink_to('/usr/bin/git')
    env = {'PATH': str(bin_dir), 'HOME': str(root / 'user'), 'TMPDIR': str(root / 'tmp'),
           'LANG': 'C.UTF-8', 'TZ': 'UTC', 'NO_COLOR': '1', 'TERM': 'dumb',
           'GIT_CONFIG_NOSYSTEM': '1', 'GIT_TERMINAL_PROMPT': '0'}
    for key in ('config', 'cache', 'data', 'state'):
        env[f'XDG_{key.upper()}_HOME'] = str(root / key)
    result = invoke([node, str(HERE / 'driver.mjs'), str(root), str(modules), mode],
                    cwd=root / 'work', env=env, timeout=120 if mode in ('verify', 'run') else 20)
    check(not (root / 'user/path-used').exists(), 'path_binary_used')
    check(not (root / 'paseo/paseo.pid').exists(), 'pid_file_left')
    check(not any((root / 'tmp').iterdir()), 'temp_residue')
    check(result.returncode in (0, 1) and result.stdout, 'driver_exit')
    report = json.loads(result.stdout)
    passed, failure = report['success'], report.get('failure')
    check(isinstance(passed, list) and result.returncode == int(bool(failure)), 'driver_report_invalid')
    return passed, failure


def reject(code, operation):
    try:
        operation()
    except SmokeError as error:
        check(str(error) == code, 'wrong_rejection')
    else:
        raise SmokeError('invalid_input_accepted')


def mutate(source, dest, case, triple):
    other = next(t for t in bundle.TRIPLES if t != triple)
    with tarfile.open(source, 'r:gz') as src, tarfile.open(dest, 'w:gz') as out:
        for item in src:
            data = src.extractfile(item).read()
            if item.name == 'BUILD.txt':
                if case == 'missing_build':
                    continue
                if case == 'bad_triple':
                    data = data.replace(triple.encode(), other.encode())
                if case == 'bad_commit':
                    old = data.splitlines()[0].split()[-1]
                    data = data.replace(old, b'0' * 40 if old != b'0' * 40 else b'1' * 40)
            if item.name == BINARY:
                if case == 'missing_executable':
                    continue
                if case == 'not_elf':
                    data = b'#!/bin/sh\nexit 0\n'
                if case == 'wrong_elf':
                    machine = bundle.pipeline.TARGETS[bundle.TRIPLES[other]]['machine']
                    data = data[:18] + machine.to_bytes(2, 'little') + data[20:]
                if case == 'bad_mode':
                    item.mode = 0o644
            if item.name == 'NOTICE' and case == 'symlink':
                data = b''
                item.type = tarfile.SYMTYPE
                item.linkname = 'LICENSE'
            item.size = len(data)
            out.addfile(item, io.BytesIO(data))
        if case in ('duplicate', 'extra'):
            item = tarfile.TarInfo('LICENSE' if case == 'duplicate' else 'unexpected')
            item.size = 1
            out.addfile(item, io.BytesIO(b'x'))


def negatives(root, modules, sha, triple, passed):
    # Use a small native ELF for destructive package mutations; zero chance of
    # accidentally starting a real daemon in the cannot-start test.
    source = root / 'false.tar.gz'
    bundle.package(Path('/bin/false'), source, sha, triple)
    for case in NEGATIVES:
        trial = root / case
        trial.mkdir()
        archive = trial / 'package.tar.gz'
        dest = trial / 'install'
        if case == 'missing_archive':
            reject('archive_unavailable', lambda: bundle.snapshot(archive, trial / 'copy'))
        elif case == 'bad_digest':
            reject('archive_sha256_mismatch', lambda: bundle.snapshot(source, archive, '0' * 64))
        elif case in ('early_exit', 'startup_timeout'):
            if case == 'early_exit':
                bundle.install(source, bundle.sha256(source), sha, triple, dest)
                mode, expected = 'exit', 'startup_exited'
            else:
                # Exercise the readiness deadline separately from the ELF gate.
                dest.mkdir()
                (dest / BINARY).write_text('#!/bin/sh\nexec /bin/sleep 40\n')
                (dest / BINARY).chmod(0o500)
                mode, expected = 'stall', 'ready_timeout'
            stages, failure = drive(trial, modules, mode)
            check(stages == ['official_sdk'] and failure == expected, 'wrong_startup_rejection')
        else:
            mutate(source, archive, case, triple)
            reject('archive_audit_failed', lambda: bundle.install(archive, bundle.sha256(archive), sha, triple, dest))
        passed.append('reject_' + case)


def write_report(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, mode='w', delete=False) as stream:
        temp = Path(stream.name)
        try:
            json.dump(report, stream, sort_keys=True)
            stream.write('\n')
            stream.close()
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


def run_archive(archive, sha, target, out, expected_digest=None):
    local = archive is None
    driver_plan = [*STEPS, *(['reject_wrong_home'] if local else []), 'driver_resources']
    plan = ['identity', *(['queued_candidate'] if local else []), 'archive_digest', 'install_audit',
            'sdk_dependency', *driver_plan, *(['reject_' + name for name in NEGATIVES] if local else []),
            'cleanup', 'report']
    passed = []
    report = dict(suite='smoke', sha='', target='', archive_sha256='', run_id='local-' + uuid.uuid4().hex,
                  run_attempt='1', source='local-candidate' if local else 'archive', sdk=SDK)
    root = None
    try:
        before = descriptors()
        check(not children(), 'existing_children')
        if local:
            sha, target = bundle.git('rev-parse', 'HEAD'), bundle.native()
        if sha and re.fullmatch('[0-9a-f]{40}', sha):
            report['sha'] = sha
        if target in bundle.TRIPLES:
            report['target'] = target
        if not local and (os.environ.get('GITHUB_ACTIONS') == 'true' or
                          'GITHUB_RUN_ID' in os.environ or 'GITHUB_RUN_ATTEMPT' in os.environ):
            for key in ('run_id', 'run_attempt'):
                value = os.environ.get('GITHUB_' + key.upper(), '')
                check(re.fullmatch('[1-9][0-9]*', value), 'invalid_actions_identity')
                report[key] = value
        check(report['sha'] and report['target'], 'invalid_identity')
        passed.append('identity')
        with tempfile.TemporaryDirectory(prefix='rp13d-') as raw:
            root = Path(raw).resolve()
            if local:
                binary = bundle.build_candidate(root, sha)
                archive = root / 'candidate.tar.gz'
                bundle.package(binary, archive, sha, target)
                expected_digest = bundle.sha256(archive)
                passed.append('queued_candidate')
            copy = root / 'snapshot.tar.gz'
            digest = bundle.snapshot(archive, copy)
            report['archive_sha256'] = digest
            check(expected_digest is None or expected_digest == digest, 'archive_sha256_mismatch')
            passed.append('archive_digest')
            report['binary_sha256'] = bundle.install(copy, digest, sha, target, root / 'install')
            passed.append('install_audit')
            modules = official_client(root, local)
            passed.append('sdk_dependency')
            stages, failure = drive(root, modules, 'verify' if local else 'run')
            check(stages == driver_plan[:len(stages)], 'unexpected_driver_stages')
            passed.extend(stages)
            if failure:
                check(re.fullmatch('[a-z_]{1,48}', failure), 'driver_error')
                raise SmokeError(failure)
            check(stages == driver_plan, 'incomplete_driver')
            if local:
                negatives(root, modules, sha, target, passed)
        check(not root.exists() and not children() and descriptors() == before, 'cleanup_failed')
        passed.append('cleanup')
        check(passed == plan[:-1], 'incomplete_plan')
        passed.append('report')
    except Exception as error:
        report['error'] = str(error) if isinstance(error, SmokeError) else type(error).__name__
    if root is not None:
        report['sandbox_removed'] = not root.exists()

    def summarize():
        checks = [{'name': name, 'status': 'passed' if i < len(passed) else
                   'failed' if i == len(passed) else 'skipped'} for i, name in enumerate(plan)]
        ok = bool(plan) and passed == plan and 'error' not in report
        report.update(checks=checks, total=len(plan), passed=len(passed), failed=int(not ok),
                      skipped=len(plan) - len(passed) - int(not ok), ok=ok)

    summarize()
    if out is not None:
        try:
            check(local or archive.resolve() != out.resolve(), 'output_is_archive')
            write_report(out, report)
        except Exception:
            if report['ok']:
                passed.pop()
            report['error'] = 'report_write_failed'
            summarize()
    return report


def main(*, require_archive=False):
    parser = argparse.ArgumentParser(description=(
        'Execute the supplied release archive on a matching native Linux runner.'
        if require_archive else __doc__), allow_abbrev=False)
    parser.add_argument('--archive', type=Path, required=require_archive)
    parser.add_argument('--sha', required=require_archive, help='40 hex source commit, not the archive digest')
    parser.add_argument('--target', required=require_archive, help='Rust Linux GNU target triple')
    parser.add_argument('--archive-sha256', help='optional independent SHA-256 pin')
    parser.add_argument('--out', type=Path, required=require_archive)
    args = parser.parse_args()
    if args.archive is None and any(v is not None for v in (args.sha, args.target, args.archive_sha256)):
        parser.error('archive arguments require --archive')

    def interrupt(*_):
        raise SmokeError('interrupted')

    signal.signal(signal.SIGTERM, interrupt)
    report = run_archive(args.archive, args.sha, args.target, args.out, args.archive_sha256)
    print(json.dumps(report, sort_keys=True))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    sys.exit(main())
