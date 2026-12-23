"""Offline windows of metrics_contract snapshots, with explicit boot boundaries."""

from dataclasses import dataclass
from itertools import accumulate, pairwise
from pathlib import Path
import sys

# Use the same module name as metrics_contract/verify.py (which imports contract).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "metrics_contract"))
from contract import HISTOGRAMS, STORAGE, Snapshot, require, series, uint

SECOND = 1_000_000_000
QUEUE_LIMIT = 16


@dataclass(frozen=True)
class Sample:
    instance: str
    generation: int  # assigned on start, not inferred from the counters
    at_ns: int
    snapshot: Snapshot


@dataclass(frozen=True)
class Window:
    samples: int
    span_ns: int
    delta: dict[str, int]
    peak_per_second: dict[str, float]
    queue_over_ns: int
    longest_over_ns: int
    gap_ns: int

    @property
    def mean_per_second(self):
        if not self.span_ns:
            return {}
        return {key: n * SECOND / self.span_ns for key, n in self.delta.items()}


def _increments(before, after):
    """Check disjoint bins before converting back to cumulative Prometheus series."""
    yield STORAGE, uint(after.storage - before.storage)
    for family, key in HISTOGRAMS.items():
        a, b = before.histograms[key], after.histograms[key]
        bins = [uint(y - x) for x, y in zip(a.buckets, b.buckets, strict=True)]
        values = (*accumulate(bins), uint(b.count - a.count), uint(b.sum_ms - a.sum_ms))
        yield from zip(series(family), values, strict=True)


def _summarize(points, max_gap_ns, queue_limit):
    peak = {}
    over = run = longest = gap = 0
    for left, right in pairwise(points):
        elapsed = right.at_ns - left.at_ns
        a, b = left.snapshot, right.snapshot
        # Missing interior points combine rates as a time-weighted average.
        # Never divide by a nominal scrape interval or extrapolate a reset.
        for key, n in _increments(a, b):
            peak[key] = max(peak.get(key, 0.0), n * SECOND / elapsed)

        if elapsed > max_gap_ns:
            gap += elapsed
            run = 0
        elif min(a.gauges["queueDepth"], b.gauges["queueDepth"]) > queue_limit:
            over += elapsed
            run += elapsed
            longest = max(longest, run)
        else:
            run = 0

    first, last = points[0], points[-1]
    delta = dict(_increments(first.snapshot, last.snapshot))
    return Window(len(points), last.at_ns - first.at_ns, delta, peak, over, longest, gap)


def windows(samples, *, max_gap_ns, queue_limit=QUEUE_LIMIT):
    """Group one finite replay by (instance, generation); no ordering of arrivals assumed."""
    require(uint(max_gap_ns) > 0, "gap_limit")
    uint(queue_limit)
    groups = {}
    latest = {}
    for sample in sorted(samples, key=lambda s: uint(s.at_ns)):
        require(isinstance(sample.instance, str) and sample.instance, "instance")
        uint(sample.generation)
        previous = latest.get(sample.instance)
        if previous is not None:
            if sample.at_ns == previous.at_ns:
                require(sample == previous, "conflicting_scrape")
                continue
            require(sample.generation >= previous.generation, "stale_generation")
        groups.setdefault((sample.instance, sample.generation), []).append(sample)
        latest[sample.instance] = sample
    return {key: _summarize(points, max_gap_ns, queue_limit) for key, points in groups.items()}
