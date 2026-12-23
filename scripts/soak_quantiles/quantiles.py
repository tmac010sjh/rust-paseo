"""Bounded, count-weighted P99 intervals. See docs/prd/rp-8d-soak-quantiles.md."""

from bisect import bisect_left, bisect_right
from collections import Counter
from dataclasses import dataclass, field
from hashlib import sha256
import json
import math


MAX_WINDOWS = 65_536
MAX_SLOTS = 131_072
MAX_SHARDS = 262_144
MAX_OPEN = 128
# Exactly representable ms edges, 64 equal steps per doubling. The last
# upper-endpoint index (len(GRID)) stands for +infinity, never a clipped value.
GRID = (0,) + tuple(i * 2.0 ** (e - 6) for e in range(-10, 20) for i in range(64, 128)) + (2**20,)


class Invalid(ValueError):
    """Only fixed diagnostic codes should cross the CLI boundary."""


def require(ok, code):
    if not ok:
        raise Invalid(code)


def uint(value, low=0, high=2**64 - 1):
    require(type(value) is int and low <= value <= high, 'invalid_integer')
    return value


def latency(value):
    require(type(value) in (float, int) and math.isfinite(value) and value >= 0,
            'invalid_latency_ms')
    return value


def endpoint(counts, rank):
    for index in sorted(counts):  # Only grid indices, never the request vector.
        rank -= counts[index]
        if rank <= 0:
            return GRID[index] if index < len(GRID) else None
    raise AssertionError('rank exceeds sample count')


@dataclass
class Distribution:
    samples: int = 0
    failures: Counter = field(default_factory=Counter)
    lower: Counter = field(default_factory=Counter)
    upper: Counter = field(default_factory=Counter)

    def observe(self, lo, hi, count):
        if count:
            self.lower[bisect_right(GRID, lo) - 1] += count
            self.upper[bisect_left(GRID, hi)] += count
            self.samples += count

    def histogram(self, hist):
        require(isinstance(hist, dict) and set(hist) == {'boundsMs', 'buckets', 'count'},
                'invalid_histogram')
        bounds, buckets = hist['boundsMs'], hist['buckets']
        require(isinstance(bounds, list) and 0 < len(bounds) <= 2048 and
                isinstance(buckets, list) and len(buckets) == len(bounds) + 1, 'invalid_bins')
        lo = 0
        for hi, count in zip(bounds, buckets):
            require(latency(hi) > lo, 'invalid_bounds')
            self.observe(lo, hi, uint(count))
            lo = hi
        self.observe(lo, math.inf, uint(buckets[-1]))
        require(self.samples == uint(hist['count']), 'histogram_count_mismatch')

    def merge(self, other):
        self.samples += other.samples
        self.failures.update(other.failures)
        self.lower.update(other.lower)
        self.upper.update(other.upper)

    def report(self):
        interval = None
        if self.samples:
            # Componentwise bounds remain bounds after taking any order statistic.
            rank = (99 * self.samples + 99) // 100
            interval = {'rank': rank, 'lower_ms': endpoint(self.lower, rank),
                        'upper_ms': endpoint(self.upper, rank)}
        return {'samples': self.samples, 'p99': interval,
                **{k: self.failures.get(k) for k in ('timeouts', 'errors', 'overload')}}


@dataclass
class Evidence:
    succeeded: int
    values: list | dict
    failures: dict = field(default_factory=dict)  # Unknown for W2.2, not zero.

    @classmethod
    def request(cls, bucket):
        require(isinstance(bucket, dict), 'invalid_bucket')
        raw = 'latency_samples_ms' in bucket
        hist = 'latency_histogram_delta_ms' in bucket
        require(raw or hist, 'raw_or_histogram_required')
        require(not (raw and hist), 'ambiguous_distribution')
        require(bucket.get('samples_truncated') is False, 'incomplete_samples')
        succeeded = uint(bucket.get('succeeded'))
        failures = {k: uint(bucket.get(k)) for k in ('timeouts', 'errors', 'overload')}
        require(uint(bucket.get('offered')) == succeeded + sum(failures.values()),
                'offered_mismatch')
        values = bucket['latency_samples_ms'] if raw else bucket['latency_histogram_delta_ms']
        require(isinstance(values, list if raw else dict), 'invalid_distribution')
        return cls(succeeded, values, failures)

    def distribution(self):
        result = Distribution(failures=Counter(self.failures))
        if isinstance(self.values, list):
            require(len(self.values) == self.succeeded, 'sample_count_mismatch')
            for value in self.values:
                result.observe(latency(value), value, 1)
        else:
            result.histogram(self.values)
            require(result.samples == self.succeeded, 'sample_count_mismatch')
        return result

    def digest(self):
        # Hash the actual evidence, not a lossy histogram or supplied quantiles.
        content = json.dumps([self.succeeded, self.failures, self.values], sort_keys=True,
                             separators=(',', ':'), allow_nan=False)
        return sha256(content.encode()).digest()


@dataclass
class Series:
    total: Distribution = field(default_factory=Distribution)
    windows: dict = field(default_factory=dict)
    duplicates: int = 0


class Campaign:
    def __init__(self, expected=None):
        self.expected = None if expected is None else uint(expected, 1, MAX_WINDOWS)
        self.last = 0
        self.groups = {}
        self.seen = {}
        self.pending = {}

    def expect(self, backend, operations):
        for operation in operations:
            self.groups.setdefault((backend, operation), Series())
        require(len(self.groups) * (self.expected or self.last) <= MAX_SLOTS, 'too_many_slots')

    def add(self, backend, operation, window, evidence, shard=1, shards=1):
        uint(window, 1, self.expected or MAX_WINDOWS)
        uint(shard, 1, uint(shards, 1, MAX_SHARDS))
        self.last = max(self.last, window)
        self.expect(backend, [operation])
        group = self.groups[backend, operation]
        row = group.windows.setdefault(window, {'window': window, 'shards': shards,
                                                'received_shards': 0})
        require(row['shards'] == shards, 'shard_count_conflict')
        key = (backend, operation, window)
        identity = (*key, shard)
        dist = evidence.distribution()
        digest = evidence.digest()
        if identity in self.seen:
            require(self.seen[identity] == digest, 'conflicting_replay')
            group.duplicates += 1
            return
        require(len(self.seen) < MAX_SHARDS, 'too_many_shards')
        self.seen[identity] = digest
        group.total.merge(dist)
        row['received_shards'] += 1
        if key in self.pending:
            prior = self.pending.pop(key)
            prior.merge(dist)
            dist = prior
        if row['received_shards'] == shards:
            row.update(dist.report())  # Drop the distribution once the window closes.
        else:
            require(len(self.pending) < MAX_OPEN, 'too_many_open_windows')
            self.pending[key] = dist

    def report(self):
        require(self.last, 'no_observations')
        end = self.expected or self.last
        result = {'expected_windows': end, 'end_declared': self.expected is not None,
                  'coverage_complete': True, 'groups': []}
        for (backend, operation), group in sorted(self.groups.items()):
            missing = [i for i in range(1, end + 1) if i not in group.windows]
            rows, partial = [], []
            for window, row in sorted(group.windows.items()):
                if row['received_shards'] < row['shards']:
                    partial.append(window)
                    row = row | self.pending[backend, operation, window].report()
                rows.append(row)
            if missing or partial:
                result['coverage_complete'] = False
            result['groups'].append({'backend': backend, 'operation': operation,
                                     'missing_windows': missing, 'partial_windows': partial,
                                     'duplicate_shards': group.duplicates, 'windows': rows,
                                     'observed': group.total.report()})
        return result
