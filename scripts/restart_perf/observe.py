"""Passive scheduling check only. Never build, run or certify a benchmark."""
from datetime import datetime, timezone
import json
import sys
import time

from build import revision
from fixture import Failure
from verify import (HEAVY_JOBS, HEAVY_PATTERN, check_heavy_count, compiler_count, cpu_ticks,
                    eligible, idle_fraction, process_count)


def emit(**fields):
    print(json.dumps(fields, separators=(",", ":")), flush=True)


def record_boundary(at, ticks, idle, jobs, cargo, rustc):
    # Do not lose the conflicting observation, even on the first boundary.
    emit(at=at, ticks=ticks, idle=idle, **jobs, cargo=cargo, rustc=rustc)
    check_heavy_count(sum(jobs[name] for name in HEAVY_JOBS))


def main():
    if len(sys.argv) != 1:
        sys.exit("usage: python3 -B scripts/restart_perf/observe.py")
    try:
        emit(scope="host-only", head=revision(), interval_s=5)
        idle, builds = [], []
        previous = None
        for _ in range(37):
            if previous is not None:
                time.sleep(max(0, sampled_at + 5 - time.monotonic()))
            ticks = cpu_ticks()
            sampled_at = time.monotonic()
            at = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
            jobs = {name: process_count("-f", HEAVY_PATTERN.format(name)) for name in HEAVY_JOBS}
            cargo, rustc = compiler_count("cargo"), compiler_count("rustc")
            fraction = idle_fraction(previous, ticks) if previous is not None else None
            record_boundary(at, ticks, fraction, jobs, cargo, rustc)
            builds.append(cargo + rustc)
            if previous is not None:
                idle.append(fraction)
            if eligible(idle, builds):
                emit(eligible=True)
                return 0
            previous = ticks
        emit(eligible=False, reason="no quiet window")
    except (Exception, KeyboardInterrupt) as error:
        emit(eligible=False, reason=str(error) if isinstance(error, Failure) else type(error).__name__)
    return 1


if __name__ == "__main__":
    sys.exit(main())
