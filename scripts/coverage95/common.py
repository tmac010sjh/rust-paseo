"""Pinned tools, exclusive disk workspace, and fail-closed coverage gates."""

from contextlib import contextmanager
from fractions import Fraction
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
ROOT_PACKAGES = tuple('paseo-' + p for p in (
    'protocol', 'relay', 'storage', 'git', 'pty', 'providers', 'daemon', 'cli'))
SDK = 'paseo-client'
PACKAGES = (*ROOT_PACKAGES, SDK)
RUST_COMMIT = '20ddd01716a87c0fcf06ae4752d85a4abc15bcdf'
LLVM = '23.1.5-rust-1.100.1-stable'
# Relocate counters for continuous updates, including before tests lower
# RLIMIT_FSIZE or terminate disposable children without running exit handlers.
FLAGS = ['-Cinstrument-coverage', '-Zcoverage-options=branch',
         '-Cllvm-args=-runtime-counter-relocation', '-Ccodegen-units=16']
PROFILE_PATTERN = '%c%p-%m.profraw'


class Invalid(RuntimeError):
    pass


def require(condition, reason):
    if not condition:
        raise Invalid(reason)


def run(*args, cwd=ROOT, env=None, timeout=120, strict=False, stdin=None):
    p = subprocess.run(args, cwd=cwd, env=env, input=stdin, capture_output=True,
                       timeout=timeout, text=True)
    # Never echo arbitrary build, daemon or test output into reports.
    require(not p.returncode, f'{Path(args[0]).name} exited {p.returncode}')
    if strict:
        require(not p.stderr.strip(), f'{Path(args[0]).name}: unexpected diagnostics (stale or incompatible data?)')
    return p.stdout.strip('\n')


def disk(path, gib):
    require(shutil.disk_usage(path).free >= gib * 2**30, f'need {gib} GiB available on coverage disk')


@contextmanager
def workspace():
    common = Path(run('git', 'rev-parse', '--path-format=absolute', '--git-common-dir'))
    disk_root = common.parent / 'target' / 'wt-rp-12a-cov-meter'
    require(disk_root.resolve() == disk_root and not disk_root.is_relative_to('/dev/shm'),
            'invalid coverage disk path')
    disk_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (disk_root / 'coverage.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Invalid('coverage busy in another worktree; retry outside the compilation queue') from None
        disk(disk_root, 1)
        with tempfile.TemporaryDirectory(prefix='run-', dir=disk_root) as tmp:
            yield Path(tmp)


class Tools:
    def __init__(self):
        rust = run('rustc', '-vV')
        require(f'commit-hash: {RUST_COMMIT}' in rust and 'LLVM version: 23.1.5' in rust,
                f'need rustc commit {RUST_COMMIT} and llvm-tools, not a floating compiler')
        host = next(line.split(': ')[1] for line in rust.splitlines() if line.startswith('host:'))
        sysroot = Path(run('rustc', '--print', 'sysroot')).resolve()
        self.rustc = sysroot / 'bin/rustc'
        tools = sysroot / 'lib/rustlib' / host / 'bin'
        self.cov = tools / 'llvm-cov'
        self.prof = tools / 'llvm-profdata'
        self.versions = {'rustc': rust.splitlines()[0], 'commit': RUST_COMMIT, 'host': host}
        for tool in (self.cov, self.prof):
            require(f'LLVM version {LLVM}' in run(tool, '--version'), f'wrong version: {tool.name}')
            self.versions[tool.name] = LLVM

    def merge(self, profiles, output):
        require(profiles and not output.exists(), 'empty input or reused profile output')
        require(all(p.is_file() and p.stat().st_size > 0 for p in profiles), 'empty or missing profile')
        run(self.prof, 'merge', '--failure-mode=any', '-sparse', '--num-threads=2',
            *profiles, '-o', output, strict=True)
        require(output.stat().st_size > 0, 'empty merged profile')


def counts(covered, total):
    return {'covered': covered, 'total': total}


def gate(expected, results, limits):
    require(expected and set(expected) == set(results), 'missing or unexpected package')
    below = []
    for name, result in results.items():
        for metric in ('c0', 'c1'):
            value = result.get(metric, {})
            hit, total = value.get('covered'), value.get('total')
            require(type(hit) is int and type(total) is int and 0 <= hit <= total and total > 0,
                    f'{name}: invalid or unavailable {metric} counts')
            if limits and Fraction(hit * 100, total) < Fraction(limits[metric]):
                below.append(f'{name}:{metric}')
    require(not below, 'below threshold: ' + ', '.join(below))


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile('w', dir=path.parent, delete=False) as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write('\n')
    os.replace(f.name, path)
