#!/usr/bin/env python3
"""Run the supervisor's workspace gate in the caller's worktree (parallel PRD §16)."""

import os
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager, suppress
from pathlib import Path


BUILD_SECONDS = 2400
# The queued Cargo wrapper's wall time includes shared-queue wait as well as tests.
TEST_SECONDS = int(os.environ.get('VERIFY_TEST_SECONDS', '2400'))
COMMAND = ['cargo', 'test', '--locked', '--workspace', '-j', '1']


@contextmanager
def active_target(target):
    # Cargo drops its build locks while test binaries run. The disk guardian
    # checks open directory references before pruning artifacts used by rustdoc.
    target.mkdir(parents=True, exist_ok=True)
    fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY)
    try:
        yield
    finally:
        os.close(fd)


def run_phase(command, env, seconds):
    # Cargo, rustc and test binaries must all stop before we release the temporary HOME.
    with subprocess.Popen(command, env=env, start_new_session=True) as proc:
        try:
            return proc.wait(timeout=seconds), False
        except subprocess.TimeoutExpired:
            return 124, True
        finally:
            if proc.returncode is None:
                with suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()


def main():
    target = Path(os.environ.get('CARGO_TARGET_DIR', ''))
    if not target.is_absolute() or target.resolve().is_relative_to('/dev/shm'):
        raise SystemExit('Set CARGO_TARGET_DIR to the task’s absolute on-disk target path')

    incremental = os.environ.get('VERIFY_INCREMENTAL', '0').strip() or '0'
    jobs = os.environ.get('VERIFY_JOBS', '1').strip() or '1'
    base_cmd = ['cargo', 'test', '--locked', '--workspace', '-j', jobs]
    phases = [('build', BUILD_SECONDS, [*base_cmd, '--no-run']), ('test', TEST_SECONDS, base_cmd)]
    results = []
    with active_target(target), tempfile.TemporaryDirectory(prefix='paseo-verify-') as home:
        env = os.environ.copy()
        env.setdefault('CARGO_HOME', str(Path.home() / '.cargo'))
        env.setdefault('RUSTUP_HOME', str(Path.home() / '.rustup'))
        # Verification must not wait behind ordinary build traffic when the
        # host's Cargo shim implements the shared compile queue.
        env.setdefault('CARGO_QUEUE_PRIORITY', 'verify')
        env.update(HOME=home, PASEO_HOME=f'{home}/.paseo', CARGO_INCREMENTAL=incremental, RUST_TEST_THREADS='1')
        for name, seconds, command in phases:
            print(f'[verify] {name} limit={seconds}s {" ".join(command)}', flush=True)
            start = time.monotonic()
            code, timed_out = run_phase(command, env, seconds)
            elapsed = time.monotonic() - start
            results.append(f'{name} elapsed={elapsed:.2f}s exit={code}' + (' timeout' if timed_out else ''))
            # The supervisor retains only the output tail. Include both timings there.
            print('[verify] ' + ' | '.join(results), flush=True)
            if code:
                return code if code > 0 else 128 - code
    return 0


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, terminate)
    raise SystemExit(main())
