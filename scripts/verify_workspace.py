#!/usr/bin/env python3
"""Run the supervisor's workspace gate in the caller's worktree (parallel PRD §§16, 29)."""

import os
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager, suppress
from pathlib import Path


BUILD_SECONDS = int(os.environ.get('VERIFY_BUILD_SECONDS', '2400'))
# The queued Cargo wrapper's wall time includes shared-queue wait as well as tests.
TEST_SECONDS = int(os.environ.get('VERIFY_TEST_SECONDS', '2400'))


class PhaseTimeout(BaseException):
    """Interrupt a blocking build/test without being swallowed by an OSError handler."""


def run_single_pass(base_cmd, env):
    # Host installations inject their queue beside this verifier. Public
    # offline checks use the reviewed driver with a private queue directory.
    if Path(__file__).with_name('cargo_queue.py').is_file():
        from importlib import import_module
        driver = import_module('.cargo_queue', __package__) if __package__ else import_module('cargo_queue')
        run_queued_cargo = driver.run_queued_cargo
    else:
        from qualification.support.cargo_queue import run_queued_cargo

    phase = 'build'
    start = time.monotonic()
    results = []

    def deadline(_signum, _frame):
        raise PhaseTimeout

    def report(code, timed_out=False):
        elapsed = time.monotonic() - start
        results.append(f'{phase} elapsed={elapsed:.2f}s exit={code}' + (' timeout' if timed_out else ''))
        print('[verify] ' + ' | '.join(results), flush=True)

    def begin_tests():
        nonlocal phase, start
        signal.setitimer(signal.ITIMER_REAL, 0)
        report(0)
        phase = 'test'
        start = time.monotonic()
        print(f'[verify] test limit={TEST_SECONDS}s (doctests + compiled tests)', flush=True)
        signal.setitimer(signal.ITIMER_REAL, TEST_SECONDS)

    if min(BUILD_SECONDS, TEST_SECONDS) <= 0:
        raise SystemExit('Verification timeouts must be positive')
    prev_alarm = signal.signal(signal.SIGALRM, deadline)
    try:
        print(f'[verify] build limit={BUILD_SECONDS}s {" ".join(base_cmd)} --no-run', flush=True)
        signal.setitimer(signal.ITIMER_REAL, BUILD_SECONDS)
        code = run_queued_cargo(base_cmd[1:], env=env, on_tests=begin_tests)
        signal.setitimer(signal.ITIMER_REAL, 0)
        if code == 0 and phase != 'test':
            code = 101
        code = code if code >= 0 else 128 - code
        report(code)
        return code
    except PhaseTimeout:
        report(124, timed_out=True)
        return 124
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, prev_alarm)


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
        split = env.get('RUST_PASEO_SPLIT_TEST', '1').strip().lower() not in ('0', 'false', 'no')
        if split and (Path(__file__).with_name('cargo_queue.py').is_file() or
                      env.get('RUST_PASEO_OFFLINE_QUEUE') == '1'):
            # The queue prunes after rustdoc, before launching the collected
            # test binaries. Keep them all available for this invocation.
            env['RUST_PASEO_POST_BUILD_PRUNE'] = '0'
            return run_single_pass(base_cmd, env)
        # Portable checkout without the local queue, or an explicit split opt-out.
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
