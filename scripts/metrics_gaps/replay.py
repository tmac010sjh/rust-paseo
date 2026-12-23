"""Offline model of the two max-by-job gauge rules, not a PromQL engine."""

from bisect import bisect_right
from dataclasses import dataclass
from math import prod
from operator import attrgetter
from pathlib import Path
import re

import yaml

ALERTS = Path(__file__).resolve().parents[1] / "metrics_contract" / "alerts.yml"
SECOND = 1_000_000_000
LOOKBACK = 300 * SECOND
BACKLOG = "PaseoPersistentBacklog"
RSS = "PaseoResidentMemoryHigh"
TARGETS = {
    BACKLOG: ("paseo_daemon_queue_depth", "queue"),
    RSS: ("paseo_daemon_process_rss_bytes", "rss"),
}


@dataclass(frozen=True)
class Rule:
    name: str
    field: str
    threshold: int
    hold_ns: int


class RuleLoader(yaml.SafeLoader):
    # SafeLoader normally accepts a second expr/for silently (last key wins).
    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep)
        if len(mapping) != len(node.value):
            raise ValueError("duplicate YAML key")
        return mapping


def parse_rules(text):
    config = yaml.load(text, Loader=RuleLoader)
    found = {}
    for group in config["groups"]:
        for entry in group["rules"]:
            name = entry.get("alert")
            if name not in TARGETS:
                continue
            if (name in found or group.keys() - {"name", "rules"}
                    or entry.keys() - {"alert", "expr", "for", "labels", "annotations"}
                    or "job" in entry.get("labels", {})):
                raise ValueError("duplicate or unsupported alert configuration")
            metric, field = TARGETS[name]
            expr = re.fullmatch(
                r"max\s+by\s*\(\s*job\s*\)\s*\(\s*(\w+)\s*\)\s*>\s*"
                r"([0-9]+(?:\s*\*\s*[0-9]+)*)", entry.get("expr", "").strip())
            duration = re.fullmatch(r"([1-9][0-9]*)([smh])", entry.get("for", ""))
            if not expr or expr[1] != metric or not duration:
                raise ValueError("unsupported gauge expression or duration")
            threshold = prod(int(n) for n in expr[2].split("*"))
            seconds = int(duration[1]) * {"s": 1, "m": 60, "h": 3600}[duration[2]]
            found[name] = Rule(name, field, threshold, seconds * SECOND)
    if found.keys() != TARGETS.keys():
        raise ValueError("missing gauge rule")
    return tuple(found.values())


@dataclass(frozen=True)
class Scrape:
    at_ns: int
    job: str
    instance: str
    generation: int
    # None marks an absent series; both None invalidate this instance. A missed
    # scrape with no staleness information is *no event*, not a Scrape of zeros.
    queue: int | None = None
    rss: int | None = None

    def __post_init__(self):
        if not all(isinstance(s, str) and s for s in (self.job, self.instance)):
            raise ValueError("invalid target")
        if type(self.generation) is not int or self.generation < 1:
            raise ValueError("invalid generation")
        if type(self.at_ns) is not int or self.at_ns < 0:
            raise ValueError("invalid timestamp")
        for value in (self.queue, self.rss):
            if value is not None and (type(value) is not int or not 0 <= value < 2**64):
                raise ValueError("invalid gauge")


@dataclass(frozen=True)
class Point:
    at_ns: int
    maximum: int | None
    state: str
    since_ns: int | None
    resolved: bool  # firing -> inactive, including loss of all data


def _index(scrapes):
    jobs = {}
    for sample in sorted(scrapes, key=attrgetter("at_ns")):
        series = jobs.setdefault(sample.job, {}).setdefault(sample.instance, [])
        if series:
            last = series[-1]
            if sample == last:
                continue
            if sample.at_ns == last.at_ns or sample.generation < last.generation:
                raise ValueError("conflicting scrape or generation rollback")
        series.append(sample)
    return jobs


def _step(rule, at_ns, maximum, previous):
    if maximum is None or maximum <= rule.threshold:
        resolved = previous is not None and previous.state == "firing"
        return Point(at_ns, maximum, "inactive", None, resolved)
    since = previous.since_ns if previous and previous.since_ns is not None else at_ns
    state = "firing" if at_ns - since >= rule.hold_ns else "pending"
    return Point(at_ns, maximum, state, since, False)


def replay(rules, scrapes, evaluations):
    """Return a trace per (job, alert); evaluation instants are independent of scrapes."""
    jobs = _index(scrapes)
    traces = {(job, rule.name): [] for job in jobs for rule in rules}
    last_tick = -1
    for tick in evaluations:
        if type(tick) is not int or tick <= last_tick:
            raise ValueError("expected increasing evaluation timestamps")
        last_tick = tick
        for job, targets in jobs.items():
            fresh = []
            for series in targets.values():
                end = bisect_right(series, tick, key=attrgetter("at_ns"))
                if end and series[end - 1].at_ns > tick - LOOKBACK:
                    # Select BEFORE filtering missing gauges: never look through
                    # a stale marker or new generation for a previous high value.
                    fresh.append(series[end - 1])
            for rule in rules:
                values = (getattr(sample, rule.field) for sample in fresh)
                maximum = max((v for v in values if v is not None), default=None)
                trace = traces[job, rule.name]
                trace.append(_step(rule, tick, maximum, trace[-1] if trace else None))
    return traces
