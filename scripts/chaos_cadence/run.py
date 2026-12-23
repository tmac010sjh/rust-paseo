#!/usr/bin/env python3
"""Run one isolated batch of fixed-rate inspections, optionally resuming a prior batch."""
from __future__ import annotations

import argparse
import ctypes
from dataclasses import asdict
import os
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import sys
import tempfile
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from chaos import harness
from chaos_resume.checkpoint import CheckpointError, locked_directory, open_campaign
from chaos_resume.run import emit, run_round, sha256
from chaos_cadence.metrics import Invalid, Timing, natural, require


def execute(args):
    period = args.period_ms * 1_000_000
    timeout = args.timeout_ms * 1_000_000
    require(all(natural(n) and n for n in (period, timeout, args.iterations, args.take)), 'bad_plan')
    require(args.binary.is_file() and os.access(args.binary, os.X_OK), 'invalid_binary')
    plan = dict(version=1, binary_sha256=sha256(args.binary), harness_sha256=sha256(Path(harness.__file__)),
                peer_sha256=sha256(harness.PI_PEER), seed=8108, burst_size=2, iterations=args.iterations,
                duration_hours=0.0, cadence_version=1, period_ns=period, timeout_ns=timeout)
    stop = 0

    def interrupt(signum, _frame):
        nonlocal stop
        stop = signum

    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    # Dedicated worker: run_round reaps even the detached daemon and offline peers.
    require(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, 'subreaper_unavailable')
    os.umask(0o077)
    with locked_directory(args.checkpoint, args.resume) as directory, \
            open_campaign(directory, plan, args.resume) as campaign, \
            tempfile.TemporaryDirectory(dir=directory, prefix='w-') as scratch:
        os.environ.clear()
        os.environ.update(HOME=scratch, TMPDIR=scratch, PATH=os.defpath, LANG='C.UTF-8')
        tempfile.tempdir = scratch
        binary = Path(scratch) / 'rust-paseo'
        if not campaign.complete:
            shutil.copyfile(args.binary, binary)
            require(sha256(binary) == plan['binary_sha256'], 'build_changed')
            binary.chmod(0o500)
        batch = campaign.count + 1
        origin = next_due = time.monotonic_ns()
        for number in range(batch, min(args.iterations + 1, batch + args.take)):
            while not stop and (remaining := next_due - time.monotonic_ns()) > 0:
                time.sleep(min(remaining / 1e9, 0.1))
            if stop:
                return 128 + stop
            start = time.monotonic_ns()
            wall = time.time_ns()
            # Drop expired slots, not the grid: never replay a burst after a pause.
            due = origin + (start - origin) // period * period
            report = run_round(binary, plan, number)
            timing = Timing(number, batch, origin, due, start, time.monotonic_ns(), wall)
            report['cadence'] = asdict(timing)
            campaign.commit(report)
            emit('committed', timing=report['cadence'], digest=campaign.digest.hexdigest())
            next_due = due + period
            if args.gate_after_first and number == batch:
                # Test-only boundary: the previous run and reaping are complete.
                require(select.select([sys.stdin], [], [], 15)[0] and os.read(0, 1) == b'+',
                        'gate_not_released')
        if campaign.complete:
            campaign.publish(directory)
        emit('batch_end', run_id=campaign.run_id, count=campaign.count,
             complete=campaign.complete, scenarios_ok=campaign.passed)
        return 0 if campaign.passed else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--checkpoint', type=Path, required=True)
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--iterations', type=int, required=True, help='total committed rounds')
    parser.add_argument('--take', type=int, help='cap this batch; default: all remaining rounds')
    parser.add_argument('--period-ms', type=int, required=True)
    parser.add_argument('--timeout-ms', type=int, required=True, help='elapsed budget, not a kill timer')
    parser.add_argument('--gate-after-first', action='store_true', help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.take is None:
        args.take = args.iterations
    try:
        return execute(args)
    except (Invalid, CheckpointError) as exc:
        emit('error', code=str(exc))
    except (harness.ChaosError, OSError, sqlite3.Error, ValueError, TypeError, KeyError, OverflowError) as exc:
        emit('error', code=type(exc).__name__)
    return 2


if __name__ == '__main__':
    raise SystemExit(main())
