"""Three queued Cargo jobs: clean, independent single-site packages, restored."""

import json
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory

from panel import CASES
from runner import (FEATURE, SHARED, SUITES, Failure, check, digest, execute,
                    inputs, space)


def package(case, variant=False):
    suffix = '-rp12j-' + case.key.lower() if variant else ''
    return 'paseo-' + case.package + suffix


def relative(case, variant=False):
    return Path('crates') / package(case, variant)


def test_file(case, variant=False):
    return relative(case, variant) / 'tests' / (case.target + '.rs')


def changed_file(case):
    return relative(case, True) / 'src' / (case.module + '.rs')


def copies(source, clean):
    """Clone packages (not dependencies). No mutant depends on another mutant."""
    root = source / 'Cargo.toml'
    lock = source / 'Cargo.lock'
    blocks = lock.read_text().split('[[package]]\n')
    members = []
    extra = []
    for case in CASES:
        src, dst = relative(case), relative(case, True)
        shutil.copytree(source / src, source / dst)
        members.append(f'    "{dst}",\n')
        old, new = f'name = "{package(case)}"', f'name = "{package(case, True)}"'
        matches = [b for b in blocks if b.startswith(old + '\n')]
        check(len(matches) == 1, 'ambiguous lockfile block')
        extra.append('[[package]]\n' + matches[0].replace(old, new, 1))
        manifest = source / dst / 'Cargo.toml'
        text = manifest.read_text()
        check(text.count(old) == 1, 'ambiguous package name')
        manifest.write_text(text.replace(old, new, 1) + f'\n[lib]\nname = "paseo_{case.package}"\n')
    text = root.read_text()
    check(text.count('members = [\n') == 1, 'workspace members changed')
    root.write_text(text.replace('members = [\n', 'members = [\n' + ''.join(members)))
    with lock.open('a') as stream:
        stream.write('\n' + ''.join(extra))
    baseline = inputs(source)
    for case in CASES:
        src, dst = str(relative(case)) + '/', str(relative(case, True)) + '/'
        # Compare every file except the manifest, including tests and fixtures.
        def tree(files, prefix):
            return {p[len(prefix):]: h for p, h in files.items()
                    if p.startswith(prefix) and p != prefix + 'Cargo.toml'}
        check(tree(clean, src) == tree(baseline, dst), f'{case.key}: clone drift')
    return baseline


def command(phase):
    variants = phase == 'mutants'
    cases = CASES if variants else SUITES.values()
    args = ['cargo', 'test', '--offline', '--locked', '--no-run', '--no-fail-fast',
            '--target-dir', str(SHARED), '--message-format=json', '--features', FEATURE]
    for case in cases:
        args.extend(['-p', package(case, variants)])
    for case in SUITES.values():
        args.extend(['--test', case.target])
    if phase == 'before':
        args.extend(['--test', 'rp12j_meter'])
    return args


def compile_batch(work, phase, stats):
    space()
    source = work / 'source'
    args = command(phase)
    stats['command'] = ['$SHARED_DEV' if a == str(SHARED) else a for a in args]
    if phase != 'mutants':
        # Rebuild both original libraries even after another scratch run or
        # when only the separately named variants have changed.
        for case in SUITES.values():
            (source / relative(case) / 'src/lib.rs').touch()
            (source / case.test_path).touch()
    else:
        for case in CASES:
            (source / test_file(case, True)).touch()
    print(phase + ': queued', flush=True)
    with TemporaryDirectory(dir=work) as home:
        env = dict(os.environ, HOME=home, PASEO_HOME=home, TMPDIR=home,
                   CARGO_HOME=os.environ.get('CARGO_HOME', str(Path.home() / '.cargo')),
                   RUSTUP_HOME=os.environ.get('RUSTUP_HOME', str(Path.home() / '.rustup')),
                   CARGO_TARGET_DIR=str(SHARED), CARGO_INCREMENTAL='1', CARGO_BUILD_JOBS='3')
        log = execute(args, source, env, 1200, home, stats, queue_seconds=1800)
    messages = [json.loads(line) for line in log.splitlines() if line.startswith('{')]
    errors = [m for m in messages if m.get('reason') == 'compiler-message'
              and m['message']['level'] == 'error']
    if not errors and stats['exit']:
        # Preserve enough of the failing layer to distinguish a queue exception
        # from missing tools or a bad invocation, without logging raw stderr.
        hints = ('lock file', 'lockfile', 'no test target', 'failed to load manifest',
                 'multiple workspace', 'duplicate', 'not found', 'No space left', 'offline',
                 'unexpected argument', 'unexpected value', 'could not execute', 'rustup',
                 'permission denied', 'No such file or directory', 'ambiguous specification',
                 'failed to select', 'requires a value', 'cannot be used with', 'Traceback')
        signals = [word for word in hints if word in log]
        signals += re.findall(r'^([A-Za-z]+Error)(?=:)', log, re.M)
        signals += re.findall(r'File "[^"]*/(cargo_\w+\.py", line \d+)', log)
        hint = ', '.join(signals) or 'no rustc diagnostic'
        raise Failure('environment', f'cargo exit {stats["exit"]}: {hint}')
    check([m['success'] for m in messages if m.get('reason') == 'build-finished']
          == [stats['exit'] == 0], 'missing or inconsistent build-finished')
    return messages


def artifact(work, phase, case, stats, messages):
    variant = phase == 'mutants'
    source = work / 'source'
    folder = source / relative(case, variant)
    local = [m for m in messages if m.get('manifest_path') == str(folder / 'Cargo.toml')]
    errors = [m['message'] for m in local if m.get('reason') == 'compiler-message'
              and m['message']['level'] == 'error']
    if errors:
        stats['exit'] = 101
        raise Failure('compile_error', ','.join((e.get('code') or {}).get('code', 'rustc')
                                               for e in errors))
    artifacts = [m for m in local if m.get('reason') == 'compiler-artifact'
                 and FEATURE in m['features']]
    libs = [m for m in artifacts if m['target']['kind'] == ['lib']
            and m['target']['src_path'] == str(folder / 'src/lib.rs')]
    tests = [m for m in artifacts if m['target']['name'] == case.target
             and m['target']['src_path'] == str(source / test_file(case, variant))
             and m['profile']['test']]
    check(len(libs) == len(tests) == 1 and not libs[0]['fresh'] and not tests[0]['fresh'],
          f'{package(case, variant)}: missing, ambiguous or stale artifact')
    if phase == 'before' and case.package == 'providers':
        meters = [m['executable'] for m in artifacts if m['target']['name'] == 'rp12j_meter']
        check(len(meters) == 1, 'missing meter')
        shutil.copy(meters[0], work / 'meter')
    exe = Path(tests[0]['executable'])
    check(exe.resolve().is_relative_to(SHARED), 'unexpected artifact location')
    binary = work / (case.key if variant else f'{phase}-{case.package}')
    shutil.copy(exe, binary)
    stats.update(binary=digest(binary), package=package(case, variant), exit=0)
    return binary
