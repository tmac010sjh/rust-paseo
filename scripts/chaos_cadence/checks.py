"""Short grid oracle, fault cases and a generated long trace. No daemon results simulated."""
from dataclasses import replace
from itertools import groupby
import tracemalloc

if __package__:
    from .metrics import Invalid, Timing, measure, require
else:
    from metrics import Invalid, Timing, measure, require

SECOND = 1_000_000_000


def reference(rows, period, timeout):
    """Deliberately enumerate every tick and interval, only on tiny test segments."""
    first = rows[0]
    end = max(r.end_ns for r in rows)
    grid = range(first.origin_ns, end, period)
    require(len(grid) <= 100_000, 'short_grid_too_large')
    empty = []
    pending = peak = wait = busy = 0
    for tick in grid:
        pending += 1
        peak = max(peak, pending)
        start = min((r.start_ns for r in rows if r.start_ns >= tick), default=end)
        wait = max(wait, start - tick)
        hits = [r for r in rows if tick <= r.start_ns < tick + period]
        require(all(r.due_ns == tick for r in hits), 'wrong_dispatch_tick')
        empty.append(not hits)
        if hits:
            pending = 0
        elif any(r.start_ns <= tick < r.end_ns for r in rows):
            busy += 1
    covered = empty.count(False)
    return dict(batch=first.number, last_round=rows[-1].number, origin_ns=first.origin_ns,
                end_ns=end, unknown_before=first.number > 1, observed_ns=end - first.origin_ns,
                started=len(rows), planned=len(grid), covered=covered, missed=sum(empty),
                missed_busy=busy, missed_idle=sum(empty) - busy, extra_starts=len(rows) - covered,
                overlaps=sum(any(x.end_ns > r.start_ns for x in rows[:i]) for i, r in enumerate(rows)),
                overruns=sum(r.end_ns > r.due_ns + period for r in rows),
                timeouts=sum(r.end_ns - r.start_ns > timeout for r in rows),
                wall_rollbacks=sum(y.wall_ns < x.wall_ns for x, y in zip(rows, rows[1:])),
                max_missed_streak=max((sum(g) for v, g in groupby(empty) if v), default=0),
                max_pending=peak, max_wait_ns=wait,
                max_duration_ns=max(r.end_ns - r.start_ns for r in rows))


def compare(segments, period, timeout, parts, result):
    actual = [reference(rows, period, timeout) for rows in segments]
    require(actual == parts, 'batch_accounting')
    for key in actual[0].keys() - {'batch', 'last_round', 'origin_ns', 'end_ns', 'unknown_before'}:
        reduce = max if key.startswith('max_') else sum
        require(result[key] == reduce(part[key] for part in actual), 'total_' + key)
    require(result['batches'] == len(segments) and result['unknown_gaps'] == len(segments) - 1,
            'restart_accounting')


def reject(action):
    try:
        action()
    except Invalid:
        return
    raise RuntimeError('invalid_evidence_accepted')


def boundaries():
    a = Timing(1, 1, 100, 100, 100, 110, 500)
    b = Timing(2, 1, 100, 110, 110, 120, 400)
    ok = measure([a, b], 2, 10, 10)
    require(ok['cadence_ok'] and ok['wall_rollbacks'] == 1, 'touching_intervals')
    c = Timing(3, 3, 0, 0, 0, 10, 900)
    gap = measure([a, b, c], 3, 10, 10)
    require(not gap['cadence_ok'] and gap['unknown_gaps'] == 1 and gap['observed_ns'] == 30
            and gap['missed'] == gap['overlaps'] == 0, 'unknown_is_not_clean')
    for rows in ([], [a], [a, a], [b, a], [a, replace(b, batch=0)], [a, replace(b, origin_ns=101)],
                 [a, replace(b, due_ns=109)], [a, replace(b, start_ns=99)],
                 [a, replace(b, end_ns=110)], [a, replace(b, wall_ns=None)],
                 [a, replace(b, start_ns=True)], [a, replace(b, end_ns=2**63)]):
        reject(lambda: measure(rows, 2, 10, 10))
    reject(lambda: measure([a], 1, 0, 10))
    reject(lambda: measure([a], 1, 10, -1))
    # Leading and trailing holes, same-slot duplicate and overlapping nested work.
    nested = [Timing(1, 1, 0, 20, 22, 71, 1), Timing(2, 1, 0, 20, 23, 24, 2),
              Timing(3, 1, 0, 40, 40, 41, 3)]
    parts = []
    result = measure(nested, 3, 10, 10, parts.append)
    compare([nested], 10, 10, parts, result)
    require(result['overlaps'] == 2 and result['missed'] == 6 and not result['cadence_ok'],
            'nested_intervals')
    large = measure([replace(a, end_ns=100 + 10**18)], 1, 10, 10)
    require(large['missed'] == 10**17 - 1 and large['max_pending'] == large['missed'], 'huge_gap')


DAY_SLOTS = 86400 // 5
PERIOD = 5 * SECOND
DAYS = 10


def trace():
    # Two five-day batches, each with its own monotonic origin. Each day has
    # three holes, one extra start, two overlaps, two overruns and one wall jump.
    number = 0
    for origin in (99 * SECOND, 0):
        batch = number + 1
        for k in range(DAY_SLOTS * (DAYS // 2)):
            within = k % DAY_SLOTS
            if 100 <= within <= 102:
                continue
            due = origin + k * PERIOD
            wall = (1_700_000_000 + k * 5 - (3600 if within >= DAY_SLOTS // 2 else 0)) * SECOND
            length = {99: 11, 103: 6, DAY_SLOTS - 1: 4}.get(within, 1)
            number += 1
            yield Timing(number, batch, origin, due, due + SECOND, due + (1 + length) * SECOND, wall)
            if within == 104:
                number += 1
                yield Timing(number, batch, origin, due, due + SECOND * 3 // 2,
                             due + SECOND * 7 // 4, wall + SECOND // 2)


def offline():
    boundaries()
    expected = DAYS * (DAY_SLOTS - 2)
    tracemalloc.start()
    try:
        result = measure(trace(), expected, PERIOD, PERIOD)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    require(peak < 2 * 1024**2, 'trace_memory_budget')
    require(result == dict(batches=2, unknown_gaps=1, started=expected, period_ns=PERIOD,
                           timeout_ns=PERIOD, observed_ns=DAYS * 86400 * SECOND,
                           planned=DAYS * DAY_SLOTS, covered=DAYS * (DAY_SLOTS - 3),
                           missed=DAYS * 3, missed_busy=DAYS * 2, missed_idle=DAYS,
                           extra_starts=DAYS, overlaps=DAYS * 2,
                           overruns=DAYS * 2, timeouts=DAYS * 2, wall_rollbacks=DAYS,
                           max_wait_ns=16 * SECOND, max_duration_ns=11 * SECOND,
                           max_pending=4, max_missed_streak=3, cadence_ok=False), 'long_trace')
    return {'synthetic_days': DAYS, 'python_peak_bytes': peak, **result}


if __name__ == '__main__':
    print(offline())
