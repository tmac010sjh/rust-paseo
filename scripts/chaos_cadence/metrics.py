"""Fixed-rate coverage on ordered, half-open monotonic intervals. No wall-time scheduling."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable


class Invalid(ValueError):
    """Invalid or incomplete evidence. Only fixed codes go to diagnostics."""


def require(ok, code):
    if not ok:
        raise Invalid(code)


def natural(value):
    return type(value) is int and 0 <= value < 2**63


@dataclass(frozen=True, slots=True)
class Timing:
    number: int
    batch: int  # global number of the first round in this scheduler process
    origin_ns: int
    due_ns: int
    start_ns: int
    end_ns: int
    wall_ns: int


SUMS = ('started', 'planned', 'covered', 'missed', 'extra_starts', 'overlaps', 'overruns',
        'missed_busy', 'missed_idle', 'timeouts', 'observed_ns', 'wall_rollbacks')
PEAKS = ('max_missed_streak', 'max_pending', 'max_wait_ns', 'max_duration_ns')
FAULTS = ('missed', 'extra_starts', 'overlaps', 'overruns', 'timeouts', 'unknown_gaps')


class _Batch:
    def __init__(self, first: Timing, period: int, timeout: int):
        require(first.batch == first.number, 'invalid_batch')
        self.batch = first.batch
        self.origin = self.latest_start = self.furthest_end = first.origin_ns
        self.period = period
        self.timeout = timeout
        self.next_slot = 0
        self.wall = first.wall_ns
        self.stats = dict.fromkeys(SUMS + PEAKS, 0)

    def gap(self, slot: int, until: int, dispatch: bool):
        # [next_slot, slot) expired. At dispatch the current slot is due too;
        # at close the right edge is excluded. Never materialize empty slots.
        s = self.stats
        missed = slot - self.next_slot
        # All previous starts precede these ticks, even for nested intervals.
        # The furthest end divides the gap into a busy prefix and an idle tail.
        first_idle = (self.furthest_end - self.origin + self.period - 1) // self.period
        busy = max(0, min(slot, first_idle) - self.next_slot)
        s['missed'] += missed
        s['missed_busy'] += busy
        s['missed_idle'] += missed - busy
        s['max_missed_streak'] = max(s['max_missed_streak'], missed)
        s['max_pending'] = max(s['max_pending'], missed + int(dispatch))
        oldest = self.origin + self.next_slot * self.period
        s['max_wait_ns'] = max(s['max_wait_ns'], until - oldest)

    def add(self, row: Timing):
        require(row.origin_ns == self.origin and self.latest_start <= row.start_ns < row.end_ns,
                'invalid_monotonic_interval')
        slot = (row.start_ns - self.origin) // self.period
        require(row.due_ns == self.origin + slot * self.period, 'off_grid')
        s = self.stats
        if slot >= self.next_slot:
            self.gap(slot, row.start_ns, True)
            self.next_slot = slot + 1
            s['covered'] += 1
        else:
            s['extra_starts'] += 1
        duration = row.end_ns - row.start_ns
        s['started'] += 1
        s['max_duration_ns'] = max(s['max_duration_ns'], duration)
        s['overlaps'] += row.start_ns < self.furthest_end
        s['overruns'] += row.end_ns > row.due_ns + self.period
        s['timeouts'] += duration > self.timeout
        s['wall_rollbacks'] += row.wall_ns < self.wall
        self.wall = row.wall_ns
        self.latest_start = row.start_ns
        # A short nested round must not hide an outer round still in flight.
        self.furthest_end = max(self.furthest_end, row.end_ns)

    def close(self):
        s = self.stats
        s['observed_ns'] = self.furthest_end - self.origin
        s['planned'] = (s['observed_ns'] + self.period - 1) // self.period
        self.gap(s['planned'], self.furthest_end, False)
        return {'batch': self.batch, 'last_round': self.batch + s['started'] - 1,
                'origin_ns': self.origin, 'end_ns': self.furthest_end,
                'unknown_before': self.batch != 1, **s}


def measure(rows: Iterable[Timing], expected: int, period_ns: int, timeout_ns: int,
            on_batch: Callable[[dict], None] | None = None) -> dict:
    """Stream in commit order. A new process always starts a new clock domain."""
    require(all(natural(n) and n > 0 for n in (expected, period_ns, timeout_ns)), 'bad_plan')
    total = dict.fromkeys(SUMS + PEAKS, 0)
    total.update(batches=0, unknown_gaps=0, period_ns=period_ns, timeout_ns=timeout_ns)

    def finish(batch):
        part = batch.close()
        total['batches'] += 1
        total['unknown_gaps'] += part['unknown_before']
        for key in SUMS:
            total[key] += part[key]
        for key in PEAKS:
            total[key] = max(total[key], part[key])
        if on_batch is not None:
            on_batch(part)

    batch = None
    for number, row in enumerate(rows, 1):
        require(isinstance(row, Timing) and all(natural(getattr(row, k)) for k in Timing.__slots__),
                'invalid_timestamp')
        require(row.number == number <= expected, 'round_sequence')
        if batch is None or batch.batch != row.batch:
            if batch is not None:
                finish(batch)
            batch = _Batch(row, period_ns, timeout_ns)
        batch.add(row)
    require(batch is not None, 'no_rounds')
    finish(batch)
    require(total['started'] == expected, 'incomplete_rounds')
    total['cadence_ok'] = not any(total[key] for key in FAULTS)
    return total
