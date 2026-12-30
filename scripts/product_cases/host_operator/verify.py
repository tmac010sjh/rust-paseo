#!/usr/bin/env python3
"""Queued builds, targeted Rust regressions and isolated real SDK/CLI probes."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

CASES = Path(__file__).resolve().parent
ROOT = CASES.parents[2]
MAIN = Path('/home/ubuntu/ws/project/rust-paseo')
TARGET = MAIN / 'target/shared-dev'
QUEUE = MAIN / 'scripts/cargo-queued'
LEGACY_REV = '7ea22726059aa1a92b0b6fb568f4db939a1e82ca'
BINS = {'paseo-daemon', 'rust-paseo'}
SUITES = {'paseo_protocol', 'paseo_storage', 'paseo_daemon', 'host_operator', 'live', 'cli_rpcs'}


def collect(command, source, tmp, bins, suites=()):
    # Both integration-test packages build their real binaries. Capture only
    # artifacts Cargo actually selected from this worktree, never a glob of
    # another branch's shared-dev executables or a stale debug/<name>.
    env = dict(os.environ, CARGO_TARGET_DIR=str(TARGET), CARGO_INCREMENTAL='1',
               RUST_PASEO_ISOLATE_HEAVY_WORKTREES='0')
    copied = set()
    with subprocess.Popen(command, cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE) as cargo:
        for line in cargo.stdout:
            if not line.startswith('{'):
                continue
            msg = json.loads(line)
            if msg['reason'] != 'compiler-artifact' or not msg.get('executable'):
                continue
            name = msg['target']['name']
            if name not in (suites if msg['profile']['test'] else bins):
                continue
            if not Path(msg['manifest_path']).resolve().is_relative_to(source / 'crates'):
                raise RuntimeError('Foreign Cargo manifest')
            # Shared test executables can be rewritten in place by the next
            # queued build. A hard link would follow the same inode.
            shutil.copy2(msg['executable'], tmp / name)
            copied.add(name)
        if cargo.wait():
            raise SystemExit(cargo.returncode)
    if missing := bins.union(suites) - copied:
        raise RuntimeError(f'Missing Cargo artifacts: {sorted(missing)}')


def build(tmp):
    # Authentication runs inside a 5s transport deadline. Keep the real
    # password cost and timeout, even when running unoptimized workspace tests.
    command = [QUEUE, 'test', '--target-dir', TARGET, '--no-run',
               '--config', 'profile.test.package.bcrypt.opt-level=2',
               '--config', 'profile.test.package.blowfish.opt-level=2',
               '--message-format=json-render-diagnostics', '-p', 'paseo-protocol',
               '-p', 'paseo-storage', '-p', 'paseo-daemon', '-p', 'paseo-cli', '--lib', '--test',
               'host_operator', '--test', 'live', '--test', 'cli_rpcs']
    collect(command, ROOT, tmp, BINS, SUITES)


def build_legacy_destination(tmp):
    # Keep the old source separate from the checkout and pin the selected
    # executable before another task can replace shared-dev/debug/paseo-daemon.
    source = tmp / 'legacy-source'
    binary_dir = tmp / 'legacy-bin'
    source.mkdir()
    binary_dir.mkdir()
    with tempfile.TemporaryFile(dir=tmp) as archive:
        subprocess.run(['git', 'archive', '--format=tar', LEGACY_REV, 'Cargo.toml',
                        'Cargo.lock', 'crates', 'vendor'], cwd=ROOT, check=True, stdout=archive)
        archive.seek(0)
        with tarfile.open(fileobj=archive, mode='r:') as bundle:
            bundle.extractall(source, filter='data')
    command = [QUEUE, 'build', '--locked', '--manifest-path', source / 'Cargo.toml',
               '--target-dir', TARGET, '--message-format=json-render-diagnostics',
               '-p', 'paseo-daemon', '--bin', 'paseo-daemon']
    collect(command, source, binary_dir, {'paseo-daemon'})
    return binary_dir


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--with-legacy', action='store_true',
                      help='also rebuild the routable pre-provenance daemon from local Git history')
    mode.add_argument('--partial', action='store_true',
                      help='expect missing provenance to fail closed (not acceptance)')
    options = parser.parse_args()
    subprocess.run(['node', CASES / 'delivery.mjs'], cwd=ROOT, check=True)
    (ROOT / 'target').mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=ROOT / 'target', prefix='host-operator-') as folder:
        tmp = Path(folder)
        build(tmp)
        test_env = dict(os.environ, RUST_PASEO_PINNED_TEST_BINARIES='1')
        for suite in sorted(SUITES):
            package = {'paseo_protocol': 'protocol', 'paseo_storage': 'storage', 'paseo_daemon': 'daemon',
                       'cli_rpcs': 'daemon'}.get(suite, 'cli')
            # Verify native prompt identity and the writer's admission guards
            # alongside the storage projection and rewind regressions.
            filters = ['host_operator', 'prompt_identity_tests', '--show-output'] if suite == 'paseo_daemon' else []
            subprocess.run([tmp / suite, '--test-threads=2', *filters], check=True,
                           env=test_env, cwd=ROOT / 'crates' / f'paseo-{package}')
        # Independent homes. An early refusal at a Rust destination must not
        # hide a direct CLI handshake regression or skip manager recovery.
        base = ['--partial'] if options.partial else []
        probes = [base, [*base, '--restart-only'], [*base, '--routed-restart'],
                  ['--manager-restart'], ['--lookup-only'], ['--ownership-only'],
                  ['--release-only'], ['--scope-only']]
        if not options.partial:
            probes.append(['--direct-behaviors'])
            probes.append(['--receipts-only'])
        if options.with_legacy:
            probes.append(['--legacy-provenance', str(build_legacy_destination(tmp))])
        failed = []
        for flags in probes:
            label = ' '.join(flags) or 'default'
            print(f'Running host operator probe {label}', flush=True)
            result = subprocess.run(['node', CASES / 'probe.mjs', tmp, *flags], cwd=ROOT)
            if result.returncode:
                failed.append(label)
        if failed:
            raise SystemExit('Failed host operator probes: ' + ', '.join(failed))
    if options.partial:
        print('Partial checks only: full provenance delivery is NOT verified.')


if __name__ == '__main__':
    main()
