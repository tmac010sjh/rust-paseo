#!/usr/bin/env python3
"""Build and validate one immutable P3 snapshot through PATH's queued Cargo.

PRD: docs/prd/perf-3-release-profile-allocator.md. Run once per profile/allocator;
repeating the same command reuses only a fully validated, matching snapshot.
All compilation stays in the supplied disk target. No production daemon is run.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import time


BINARIES = ('rust-paseo', 'paseo-daemon')
DAEMON_TESTS = ('lifecycle_pid', 'lifecycle_service', 'local_transport', 'transport_limits')


def save(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def artifacts(directory):
    result = {}
    for name in BINARIES:
        binary = directory / 'release' / name
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise ValueError('release_binary_missing')
        result[name] = {'bytes': binary.stat().st_size,
                        'sha256': hashlib.sha256(binary.read_bytes()).hexdigest()}
    return result


def reusable(directory, context):
    try:
        manifest = json.loads((directory / 'build.json').read_text())
        return (isinstance(manifest, dict) and manifest.get('context') == context and
                manifest.get('validation') == 'passed' and
                manifest['artifacts'] == artifacts(directory))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def commands(allocator):
    feature = ['--features', 'paseo-cli/mimalloc'] if allocator == 'mimalloc' else []
    return [
        ['build', '--release', '--workspace', '--locked', *feature, '-j', '2'],
        ['test', '--release', '-p', 'paseo-cli', '--locked', *feature, '-j', '2'],
        ['test', '--release', '-p', 'paseo-daemon', '--locked',
         *(['--features', 'mimalloc'] if allocator == 'mimalloc' else []),
         *[arg for name in DAEMON_TESTS for arg in ('--test', name)], '-j', '2'],
    ]


def build(repo, target, output, profile, allocator, revision='HEAD', cargo='cargo'):
    # Keep feature/profile changes and snapshots under one owner even when two
    # supervisors attempt to resume. Cargo's global lock alone cannot protect
    # the copy between two separate Cargo invocations.
    target.mkdir(parents=True, exist_ok=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    with (target / '.p3-build.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('p3_build_already_running') from None
        env = dict(os.environ, CARGO_INCREMENTAL='0', CARGO_TARGET_DIR=str(target),
                   CARGO_BUILD_JOBS='2')
        # Nested queue markers must not let a resumed process bypass the queue.
        for key in list(env):
            if key.startswith('CARGO_PROFILE_RELEASE_') or key in (
                    'RUST_PASEO_QUEUE_ACTIVE', 'RUST_PASEO_QUEUE_BYPASS'):
                env.pop(key)
        settings = {'opt_level': 3, 'lto': 'thin' if profile == 'thin' else 'false',
                    'codegen_units': 1 if profile == 'thin' else 16,
                    'strip': 'symbols' if profile == 'thin' else 'none', 'debug': 'false'}
        env.update({f'CARGO_PROFILE_RELEASE_{key.upper()}': str(value)
                    for key, value in settings.items()})
        source = subprocess.check_output(['git', 'rev-parse', '--verify', f'{revision}^{{commit}}'],
                                         cwd=repo, text=True).strip()
        plan = commands(allocator)
        context = {
            'schema_version': 1, 'source': source, 'profile': settings, 'allocator': allocator,
            'commands': plan,
            'cargo_version': subprocess.check_output([cargo, '--version'], env=env, text=True).strip(),
            'rustc_version': subprocess.check_output(['rustc', '-vV'], env=env, text=True).strip(),
            'build_environment': {key: env.get(key) for key in (
                'RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS', 'RUSTUP_TOOLCHAIN', 'RUSTC',
                'RUSTC_WRAPPER', 'RUSTC_WORKSPACE_WRAPPER', 'CARGO_BUILD_TARGET', 'CC', 'CFLAGS')},
        }
        if reusable(output, context):
            return {'reused': True, 'source': source, 'validation': 'passed'}
        state_path = output.parent / (output.name + '-build-state.json')
        try:
            state = json.loads(state_path.read_text())
            if state['context'] != context:
                state = {'context': context, 'attempts': []}
        except (OSError, ValueError, KeyError, TypeError):
            state = {'context': context, 'attempts': []}
        # A killed runner cannot update its own status. Preserve its stages,
        # classify the interrupted attempt when the next owner acquires the lock.
        for prior in state['attempts']:
            if prior['status'] == 'running':
                prior['status'] = 'interrupted'
        attempt = {'status': 'running', 'stages': [], 'started_unix': time.time()}
        state['attempts'].append(attempt)
        save(state_path, state)
        try:
            with tempfile.TemporaryDirectory(prefix='p3-source-', dir=target) as tmp:
                root = Path(tmp)
                archive = root / 'source.tar'
                subprocess.run(['git', 'archive', '--format=tar', '--output', str(archive), source],
                               cwd=repo, check=True)
                checkout = root / 'source'
                checkout.mkdir()
                with tarfile.open(archive) as bundle:
                    bundle.extractall(checkout, filter='data')
                for index, command in enumerate(plan):
                    log = output.parent / f'{output.name}-attempt-{len(state["attempts"])}-{index}.log'
                    stage = {'args': command, 'log': log.name, 'exit_code': None,
                             'queue_status': 'not_reported'}
                    attempt['stages'].append(stage)
                    save(state_path, state)
                    with log.open('w') as stream:
                        process = subprocess.Popen(
                            [cargo, *command], cwd=checkout, env=env,
                            stdin=subprocess.DEVNULL, stdout=stream,
                            stderr=subprocess.STDOUT, pass_fds=(lock.fileno(),))
                        offset = 0
                        while True:
                            with log.open('r', encoding='utf-8', errors='replace') as progress:
                                progress.seek(offset)
                                chunk = progress.read()
                                offset = progress.tell()
                            for marker, status in (
                                    ('[compile-queue] 等待编译槽位', 'waiting'),
                                    ('[compile-queue] 已获得编译槽位', 'acquired')):
                                if marker in chunk and stage['queue_status'] != status:
                                    stage['queue_status'] = status
                                    save(state_path, state)
                            if process.poll() is not None:
                                break
                            time.sleep(0.1)
                        result = process.wait()
                        with log.open('r', encoding='utf-8', errors='replace') as progress:
                            progress.seek(offset)
                            chunk = progress.read()
                        for marker, status in (
                                ('[compile-queue] 等待编译槽位', 'waiting'),
                                ('[compile-queue] 已获得编译槽位', 'acquired')):
                            if marker in chunk and stage['queue_status'] != status:
                                stage['queue_status'] = status
                                save(state_path, state)
                    stage['exit_code'] = result
                    save(state_path, state)
                    if result:
                        raise ValueError('p3_build_validation_failed')
                # Publish only after ALL checks pass. A failed rebuild keeps any
                # previous snapshot intact and cannot inherit its test evidence.
                hashes = artifacts(target)
                (output / 'release').mkdir(parents=True, exist_ok=True)
                for name in BINARIES:
                    staged = output / 'release' / (name + '.tmp')
                    shutil.copy2(target / 'release' / name, staged)
                    staged.replace(output / 'release' / name)
                save(output / 'build.json', {
                    'source': source, 'profile': settings, 'allocator': allocator,
                    'context': context, 'validation': 'passed', 'artifacts': hashes})
            attempt['status'] = 'passed'
            save(state_path, state)
            return {'reused': False, 'source': source, 'validation': 'passed'}
        except BaseException:
            attempt['status'] = 'failed'
            save(state_path, state)
            raise


def disk_path(value):
    path = Path(value).expanduser().resolve()
    if path == Path('/dev/shm') or Path('/dev/shm') in path.parents:
        raise argparse.ArgumentTypeError('P3 output must stay on disk')
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--revision', default='HEAD', help='committed source only; ignores working edits')
    parser.add_argument('--profile', choices=('default', 'thin'), default='thin')
    parser.add_argument('--allocator', choices=('system', 'mimalloc'), default='system')
    parser.add_argument('--target-dir', type=disk_path, required=True)
    parser.add_argument('--output', type=disk_path, required=True)
    args = parser.parse_args()
    cargo = shutil.which('cargo')
    if cargo is None:
        parser.error('queued Cargo must be available on PATH')
    try:
        result = build(Path(__file__).resolve().parents[1], args.target_dir, args.output,
                       args.profile, args.allocator, args.revision, cargo)
    except (OSError, ValueError, subprocess.SubprocessError):
        print(json.dumps({'error': 'p3_build_failed', 'validation': 'not_passed'}))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
