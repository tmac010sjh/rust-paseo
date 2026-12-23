#!/usr/bin/env python3
"""RP-12b: fail closed on incomplete real libtest runs, including detached panics."""
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
CARGO = 'scripts/cargo-queued' if (ROOT / 'scripts/cargo-queued').is_file() else 'cargo'
COMMAND = [CARGO, 'test', '--offline', '--locked', '--no-fail-fast', '-p', 'paseo-daemon',
           '-p', 'paseo-providers', '--lib', 'async_lifetime', '--', '--test-threads=1', '--nocapture']
P = 'session::async_lifetime::'
D = 'provider_runs::tests::async_lifetime::'
# Independent manifest: both orders are mandatory even if one regresses to #[ignore].
# Each daemon observation describes a *cumulative* count of reaped processes.
CASES = {
    1: (P + 'exit_before_wait', 'exit>wait>reap>send>drain', 'reaped exit=23 status=Failed'),
    2: (P + 'wait_before_exit', 'wait>exit>reap>send>drain', 'reaped exit=23 status=Failed'),
    3: (D + 'cancel_before_finish', 'cancel>finish>replace>stale>reuse', [('canceled', 2), ('completed', 3)]),
    4: (D + 'finish_before_cancel', 'finish>cancel>replace>stale>reuse', [('completed', 2), ('completed', 3)]),
    5: (D + 'cancel_before_retry', 'claim>abort-rpc>cancel>retry>promote>stale>reuse', [('canceled', 1), ('completed', 2)]),
    6: (D + 'retry_before_cancel', 'claim>abort-rpc>retry>cancel>promote>stale>reuse', [('canceled', 1), ('completed', 2)]),
    7: (P + 'dropped_codec_close_is_retryable', 'spawn>close-pending>drop-wait>rejoin>reap', 'rejoined exit=137 pending=0'),
    8: (D + 'dropped_start_after_begin', 'begin>prompt>abort-rpc>cancel>reuse', [('canceled', 1), ('completed', 2)]),
    9: ('durable_queue::tests::async_lifetime_queue_sequence_exhaustion', 'reopen>enqueue>reject', 'reject code=INTERNAL_ERROR'),
    10: (D + 'shutdown_before_late_registration', 'begin>prompt>shutdown>ready>reject', [('canceled', 1)]),
    11: (D + 'idle_timeout_before_late_callback', 'idle-timeout>replace>stale>reuse', [('failed', 1), ('completed', 2)]),
    12: ('manager_cancel_tests::async_lifetime_simultaneous_cancel_finish', 'barrier(cancel,finish)>replace>stale', None),
    13: ('durable_queue::tests::async_lifetime_abandoned_queue_commit', 'claim>drop-writer-reply>unblock-disk>observe', 'queue state=dispatching seq=3'),
}


def check(log):
    if re.search(r'panicked at|^error:|^FAILED|^test result: FAILED', log, re.M):
        raise ValueError('panic or failed run')
    for seed, (name, order, observation) in CASES.items():
        context = f'seed={seed} order={order}'
        header = f'test {name} ... {context}\n'
        if log.count(header) != 1:
            raise ValueError(f'{context}: missing or duplicate {name}')
        data, sep, _ = log.split(header, 1)[1].partition('\nok\n')
        if not sep:
            raise ValueError(f'{context}: no pass')
        if isinstance(observation, list):
            expected = '\n'.join(
                f'settled terminal=turn_{terminal} admitted={n} queued=0 inflight=0 permits=1 startup=1 reaped={reaped}'
                for n, (terminal, reaped) in enumerate(observation, 1))
        elif observation is None:
            wins = re.fullmatch(r'wins cancel=(\d+) finish=(\d+)', data)
            if not wins or sum(map(int, wins.groups())) != 16:
                raise ValueError(f'{context}: manager rounds missing')
            continue
        else:
            expected = observation
        if data != expected:
            raise ValueError(f'{context}: unexpected observations: {data[:500]}')
    counts = re.findall(r'^test result: ok\. (\d+) passed; 0 failed; 0 ignored;', log, re.M)
    if sorted(map(int, counts)) != [3, len(CASES)-3]:
        raise ValueError(f'expected two complete libtest runs, saw {counts}')


def replay(env):
    # Include global queue wait in the outer watchdog. Rust bounds each individual
    # schedule separately. Kill only the new launcher group on a stuck build/test.
    # Use a file, not a pipe: a stuck grandchild retaining stdout must not keep
    # communicate() blocked. Let the queue forward TERM to its separate groups.
    with tempfile.TemporaryFile(mode='w+', encoding='utf-8', errors='replace') as output, \
            subprocess.Popen(COMMAND, cwd=ROOT, env=env, stdout=output,
                             stderr=subprocess.STDOUT, start_new_session=True) as task:
        try:
            task.wait(timeout=1200)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            task.terminate()
            try:
                task.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(task.pid, signal.SIGKILL)
            output.seek(0)
            print(output.read()[-4000:], file=sys.stderr)
            raise SystemExit('FAIL: watchdog expired or interrupted')
        output.seek(0)
        log = output.read()
    # Keep compiler/queue chatter out of stored evidence. Fixtures are offline;
    # only emit their fixed identifiers and numeric observations on success.
    if task.returncode:
        print(log[-5000:], file=sys.stderr)
        raise SystemExit(f'FAIL: queued cargo exit {task.returncode}')
    return log


def main():
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    print(f'RP-12b SHA={sha}\n$ {" ".join(COMMAND)}', flush=True)
    with tempfile.TemporaryDirectory(prefix='rp12b-', dir='/tmp') as root:
        # Every dispatcher and provider gets its own TempDir below this root.
        # Preserve the queued Cargo toolchain's HOME, never infer a daemon home.
        env = dict(os.environ, TMPDIR=root, PASEO_HOME=root, CARGO_INCREMENTAL='1',
                   CARGO_TARGET_DIR='/home/ubuntu/ws/project/rust-paseo/target/shared-dev',
                   RUST_PASEO_ISOLATE_HEAVY_WORKTREES='0', CARGO_BUILD_JOBS='3',
                   CARGO_TERM_COLOR='never', RUST_BACKTRACE='0', PYTHONDONTWRITEBYTECODE='1')
        log = replay(env)
    check(log)
    # Negative controls are mutations of this run's observations, not substitute tests.
    for before, after in [('seed=2 ', 'seed=1 '), ('permits=1', 'permits=0'),
                          ('reaped=3', 'reaped=2'), ('pending=0', 'pending=1'),
                          ('\nok\n', '\nFAILED\n')]:
        try:
            check(log.replace(before, after, 1))
        except ValueError:
            continue
        raise SystemExit(f'FAIL: checker missed corrupted observation {before!r}')
    for line in log.splitlines():
        if line.startswith(('test ', 'settled ', 'wins ', 'reaped ', 'rejoined ', 'reject ', 'queue ')):
            print(line)
    print(f'PASS: {len(CASES)} required schedules; 5 checker negative controls')


if __name__ == '__main__':
    main()
