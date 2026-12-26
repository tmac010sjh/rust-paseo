#!/usr/bin/env python3
"""One isolated Rust profile. Not a benchmark acceptance or an arbitrary-PID tool."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile

from bench_high_concurrency import run_with_progress, save
from benchlib.daemon_profile import DaemonProfile
from benchlib.model import BenchConfig
from benchlib.release import ReleaseTarget


class ReportWriteError(RuntimeError):
    pass


# Never include exception text, executable arguments or the temporary home.
_FAILURES = {
    ReportWriteError: 'report_write', asyncio.CancelledError: 'cancelled',
    subprocess.TimeoutExpired: 'subprocess_timeout', subprocess.SubprocessError: 'subprocess',
    TimeoutError: 'timeout', OSError: 'io', EOFError: 'eof', RuntimeError: 'runtime',
    ValueError: 'value', TypeError: 'type', KeyError: 'key',
}


def failure_kind(error):
    return next(kind for cls, kind in _FAILURES.items() if isinstance(error, cls))


def checkpoint(output, report):
    try:
        save(output, report)
    except (OSError, TypeError, ValueError) as error:
        raise ReportWriteError from error


async def diagnose(duration, output):
    if not 1 <= duration <= 300 or not os.environ.get('CARGO_TARGET_DIR'):
        raise ValueError('explicit_release_target_and_duration_required')
    target = ReleaseTarget('rust')
    target.verify_stream_tail = True
    config = BenchConfig(duration=duration)
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    sigterm = False

    def terminate():
        nonlocal sigterm
        if not sigterm:
            sigterm = True
            task.cancel()

    loop.add_signal_handler(signal.SIGTERM, terminate)
    try:
        output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=output.parent, prefix='rp4g-prof-') as directory:
            window = None
            try:
                target.stage = 'prepare_profile'
                window = target.profile_window = DaemonProfile(target, Path(directory).resolve())
                report = await run_with_progress(target, config, 'rust', 0)
            except tuple(_FAILURES) as error:
                checkpoint(output, {
                    'schema_version': 1, 'complete': False, 'error': 'diagnostic_failed',
                    'failed_stage': target.stage, 'failure_kind': failure_kind(error),
                    'sigterm_received': sigterm, 'profile': window.result if window else None,
                    'stream_diagnostics': target.diagnostics,
                    'cleanup_completed': getattr(target, 'cleanup_completed', False),
                })
                raise
            report.update(complete=True, profile=window.result)
            checkpoint(output, report)  # Keep traffic even if the decoder is interrupted.
            try:
                report['profile'] = window.summarize()
            except tuple(_FAILURES) as error:
                report.update(error='diagnostic_failed', failed_stage='decode_profile',
                              failure_kind=failure_kind(error), sigterm_received=sigterm)
                report['profile']['profile_usable'] = False
                checkpoint(output, report)
                raise
            checkpoint(output, report)
            return report
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--duration', type=float, default=300.0)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        report = asyncio.run(diagnose(args.duration, args.output))
    except tuple(_FAILURES) as error:
        print(json.dumps({'error': 'diagnostic_failed', 'failure_kind': failure_kind(error)}))
        return 2
    usable = report['profile']['profile_usable']
    print(json.dumps({'profile_usable': usable, 'self_test_passed': report['self_test_passed'],
                      'eligible': False}))
    return 0 if usable and report['self_test_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
