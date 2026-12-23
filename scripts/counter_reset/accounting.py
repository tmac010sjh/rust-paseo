"""Offline accounting for scheduled scrapes. A missing scrape is not a zero."""

from dataclasses import dataclass
from pathlib import Path
import sys

# Use the same contract module as metrics_contract.verify and its HTTP probe.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "metrics_contract"))
from contract import BOUNDS, Histogram, Snapshot, require, uint


@dataclass(frozen=True)
class Counters:
    storage: int
    requests: Histogram
    stream_first_byte: Histogram

    def __post_init__(self):
        uint(self.storage)
        for h in (self.requests, self.stream_first_byte):
            # Histogram checks count == sum(disjoint bins). Check the duration
            # of each *increment* too, not just the two absolute readings.
            lower = sum((bound + 1) * n for bound, n in zip(BOUNDS, h.buckets[1:]))
            upper = sum(bound * n for bound, n in zip(BOUNDS, h.buckets))
            require(lower <= h.sum_ms and (h.buckets[-1] or h.sum_ms <= upper), "duration_range")

    @classmethod
    def from_snapshot(cls, snap: Snapshot):
        return cls(snap.storage, snap.histograms["requests"], snap.histograms["streamFirstByte"])


def _histogram_delta(a: Histogram, b: Histogram) -> Histogram:
    require(b.count >= a.count, "count_regression")
    require(b.sum_ms >= a.sum_ms, "sum_regression")
    bins = tuple(y - x for x, y in zip(a.buckets, b.buckets, strict=True))
    require(min(bins) >= 0, "bucket_regression")
    return Histogram(bins, b.count - a.count, b.sum_ms - a.sum_ms)


def _delta(a: Counters, b: Counters) -> Counters:
    require(b.storage >= a.storage, "storage_regression")
    return Counters(b.storage - a.storage, _histogram_delta(a.requests, b.requests),
                    _histogram_delta(a.stream_first_byte, b.stream_first_byte))


@dataclass(frozen=True)
class Sample:
    instance: str
    generation: int  # collector-assigned on start, never inferred from a reading
    at_ns: int
    counters: Counters | None


@dataclass(frozen=True)
class Bridge:
    start_ns: int
    end_ns: int
    delta: Counters


@dataclass(frozen=True)
class Window:
    samples: tuple[Sample, ...]
    # One entry per slot, ending there. No preceding slot for the first sample.
    deltas: tuple[Counters | None, ...]
    bridges: tuple[Bridge, ...]  # whole spans only, not estimates for missed slots
    total: Counters | None


def _window(samples):
    deltas, bridges = [], []
    last_good = None
    for i, sample in enumerate(samples):
        delta = None
        if sample.counters is not None:
            if last_good is not None:
                change = _delta(last_good.counters, sample.counters)
                if last_good is samples[i - 1]:
                    delta = change
                else:
                    bridges.append(Bridge(last_good.at_ns, sample.at_ns, change))
            last_good = sample
        deltas.append(delta)
    first, last = samples[0].counters, samples[-1].counters
    total = None
    if len(samples) >= 2 and first is not None and last is not None:
        total = _delta(first, last)
    return Window(tuple(samples), tuple(deltas), tuple(bridges), total)


def windows(samples) -> dict[tuple[str, int], Window]:
    """Sort out-of-order arrivals, deduplicate, then account strictly within boots."""
    latest, groups = {}, {}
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
    return {key: _window(group) for key, group in groups.items()}
