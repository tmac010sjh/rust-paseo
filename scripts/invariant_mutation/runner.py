"""Offline, serial, Linux queued builds and short-lived libtest processes."""

import hashlib
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import time

from panel import CASES

ROOT = Path(__file__).resolve().parents[2]
SHARED = Path('/home/ubuntu/ws/project/rust-paseo/target/shared-dev')
QUEUE = Path('/home/ubuntu/.local/opt/rust-paseo/build-queue/cargo')
FEATURE = 'rp12j-isolated'
SUITES = {case.package: case for case in CASES}
HARNESS = ['--color=never', '--test-threads=1']


class Failure(Exception):
    def __init__(self, kind, detail):
        self.kind = kind
        super().__init__(detail)


def check(condition, detail):
    if not condition:
        raise Failure('environment', detail)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def space(gib=5):
    for path in (ROOT, SHARED):
        check(shutil.disk_usage(path).free >= gib * 1024**3, f'less than {gib} GiB free')


def inputs(root):
    files = [root / 'Cargo.toml', root / 'Cargo.lock']
    for directory in ('crates', 'vendor'):
        files.extend(p for p in (root / directory).rglob('*') if p.is_file())
    return {str(path.relative_to(root)): digest(path) for path in sorted(files)}


def prepare(work):
    check(shutil.which('cargo') == str(QUEUE), 'queued cargo not first on PATH')
    space(12)
    source = work / 'source'
    source.mkdir()
    for directory in ('crates', 'vendor'):
        shutil.copytree(ROOT / directory, source / directory)
    for file in ('Cargo.toml', 'Cargo.lock'):
        shutil.copyfile(ROOT / file, source / file)
    before = inputs(ROOT)
    check(inputs(source) == before, 'copy differs from original')
    # A private empty feature namespaces the two libraries in shared-dev. Same
    # manifests for clean, mutated and restored builds. No cfg in Rust uses it.
    for package in SUITES:
        manifest = source / f'crates/paseo-{package}/Cargo.toml'
        with manifest.open('a') as stream:
            stream.write(f'\n[features]\n{FEATURE} = []\n')
    provider = source / 'crates/paseo-providers'
    shutil.copyfile(Path(__file__).with_name('meter.rs'), provider / 'meter.rs')
    with (provider / 'Cargo.toml').open('a') as stream:
        stream.write('\n[[test]]\nname="rp12j_meter"\npath="meter.rs"\nharness=false\n')
    return before, inputs(source)


def elapsed(start):
    return round((time.monotonic() - start) * 1000, 3)


def wait_for_cargo(proc, start, budget, stats):
    """Only inspect this invocation's queue shim; never read shared slot files."""
    children = Path(f'/proc/{proc.pid}/task/{proc.pid}/children')
    while proc.poll() is None:
        left = start + budget - time.monotonic()
        if left <= 0:
            raise Failure('timeout', f'queue deadline {budget}s')
        try:
            # The shim may run short-lived git commands before spawning Cargo.
            for pid in children.read_text().split():
                if Path(f'/proc/{pid}/comm').read_text().strip() == 'cargo':
                    stats['queue_ms'] = elapsed(start)
                    return
        except (FileNotFoundError, ProcessLookupError):
            pass  # Child already exited. The wrapper may also have finished.
        try:
            proc.wait(timeout=min(left, 0.5))
        except subprocess.TimeoutExpired:
            continue


def execute(cmd, cwd, env, seconds, scratch, stats, *, queue_seconds=None):
    start = time.monotonic()
    with tempfile.TemporaryFile(dir=scratch) as output:
        proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=output, stderr=subprocess.STDOUT,
                                stdin=subprocess.DEVNULL, start_new_session=True)
        try:
            if queue_seconds is not None:
                wait_for_cargo(proc, start, queue_seconds, stats)
            proc.wait(timeout=seconds)
        except subprocess.TimeoutExpired:
            raise Failure('timeout', f'deadline {seconds}s') from None
        finally:
            if proc.returncode is None:
                # Let the queue forward TERM to cargo's separate process group
                # and release its slot before resorting to a hard stop.
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
            stats.update(ms=elapsed(start), exit=proc.returncode)
        output.seek(0)
        return output.read().decode('utf-8', errors='replace')


def test(binary, stats, case=None):
    with tempfile.TemporaryDirectory(dir=binary.parent) as home:
        env = dict(HOME=home, PASEO_HOME=home, TMPDIR=home, PATH='/usr/bin:/bin',
                   RUST_BACKTRACE='0', LC_ALL='C', PYTHONDONTWRITEBYTECODE='1')
        args = ['--exact', case.test] if case else []
        log = execute([binary.parent / 'meter', binary, *HARNESS, *args], home, env, 30, home, stats)
    measured = re.search(r'^RP12J (\d+) (\d+) (\d+)\n\Z', log, re.M)
    check(measured and int(measured[1]) == stats['exit'], 'missing test measurement')
    stats.update(ms=int(measured[2]) / 1000, rss_kib=int(measured[3]))
    check(stats['ms'] > 0 and stats['rss_kib'] > 0, 'empty test measurement')
    log = log[:measured.start()]
    if 'peer did not finish' in log or re.search(r'Err.*\bTimeout\b', log):
        raise Failure('timeout', 'RPC deadline')
    return log
