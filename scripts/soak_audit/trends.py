"""Resource samples from accepted round positions, never from campaign totals."""
from __future__ import annotations

from collections import defaultdict
import re
from statistics import linear_regression


FD = {
    "resources": ("harness_fd_before", "harness_fd_after", "harness_fd_delta"),
    "sigkill_restart": ("daemon_fd_after_recovery",),
    "slow_consumer_storm": ("daemon_fd_before", "daemon_fd_peak", "daemon_fd_after"),
}
# v1 does not itself sample RSS. Only expose explicitly unit-labelled extensions.
RSS = re.compile(r"(?:(?:harness|daemon)_)?(?:peak_)?rss(?:_(?:before|peak|after|after_recovery))?_(?:bytes|kib|mib)")
MIN_SAMPLES = 3


def number(value, *, integer=False, signed=False):
    """Exclude booleans, non-finite values, impossible counters and missing data."""
    if type(value) is int or (not integer and type(value) is float):
        if -(1 << 63) <= value < (1 << 63) and (signed or value >= 0):
            return value
    return None


def trend(points: list[tuple[int, float]], rounds: int) -> dict:
    result = {"samples": len(points), "missing": rounds - len(points),
              "trend": "unknown", "slope_per_round": None}
    if not points:
        return result
    positions, values = zip(*points)
    result.update(first_round=positions[0], last_round=positions[-1],
                  first=values[0], last=values[-1], min=min(values), max=max(values),
                  delta=values[-1] - values[0] if len(points) > 1 else None)
    if len(points) >= MIN_SAMPLES:
        # Use original campaign positions even with interleaved loads or holes.
        slope = linear_regression(positions, values).slope
        result.update(slope_per_round=slope,
                      trend="rising" if slope > 0 else "falling" if slope < 0 else "flat")
    return result


class Group:
    def __init__(self):
        self.rounds = 0
        self.fd = defaultdict(list)
        self.rss = defaultdict(list)

    def add(self, index: int, sources: dict) -> None:
        self.rounds += 1
        for source, fields in FD.items():
            record = sources.get(source, {})
            for field in fields:
                # resource_leak_check repeats resources.harness_fd_delta.
                sample = record.get(field)
                if field == "harness_fd_delta" and sample is None:
                    sample = sources.get("resource_leak_check", {}).get(field)
                value = number(sample, integer=True, signed=field.endswith("_delta"))
                points = self.fd[f"{source}.{field}"]
                if value is not None:
                    points.append((index, value))
        for source, record in sources.items():
            for field, sample in record.items():
                if RSS.fullmatch(field):
                    points = self.rss[f"{source}.{field}"]
                    value = number(sample)
                    if value is not None:
                        points.append((index, value))

    def summary(self) -> dict:
        return {
            "rounds": self.rounds,
            "fd": {key: trend(points, self.rounds) for key, points in self.fd.items()},
            "rss": {key: trend(points, self.rounds) for key, points in self.rss.items()},
            "rss_status": "observed" if any(len(p) >= MIN_SAMPLES for p in self.rss.values()) else "unknown",
        }


def workload(phases: dict) -> tuple:
    burst = phases.get("agent_create_cancel_burst", {})
    storm = phases.get("slow_consumer_storm", {})
    return tuple(number(value, integer=True) for value in (
        burst.get("requested"), burst.get("created"),
        storm.get("requested_consumers"), storm.get("connected_consumers")))


def summarize(groups: dict) -> list[dict]:
    fields = ("requested", "created", "requested_consumers", "connected_consumers")
    return [{"load": dict(zip(fields, load)), **group.summary()} for load, group in groups.items()]
