"""The daemon's v1 JSON and Prometheus 0.0.4 subset, not a general PromQL parser."""

import json
import re
from dataclasses import dataclass
from itertools import pairwise

PREFIX = "paseo_daemon_"
BOUNDS = (1, 5, 10, 25, 50, 100, 250, 1000)
GAUGES = {
    "active_sessions": "activeSessions",
    "active_connections": "activeConnections",
    "active_provider_processes": "activeProviderProcesses",
    "queue_depth": "queueDepth",
}
PROCESS = {"process_rss_bytes": "rssBytes", "process_open_fds": "openFileDescriptors"}
# Extra headroom outside the bracket for this small read-only workload, not an SLO.
PROCESS_DRIFT = {"rssBytes": 8 * 1024 * 1024, "openFileDescriptors": 8}
STORAGE = "storage_operations_total"
HISTOGRAMS = {
    "request_duration_milliseconds": "requests",
    "stream_first_byte_duration_milliseconds": "streamFirstByte",
}
TYPES = {**dict.fromkeys(GAUGES | PROCESS, "gauge"), STORAGE: "counter",
         **dict.fromkeys(HISTOGRAMS, "histogram")}
HEALTH_TOTALS = ("uptimeMs", "recoveredSessions", "gcRemoved", "logDropped")


class ContractError(ValueError):
    """Only constant check names, never include a response or an offending value."""


def require(condition, check):
    if not condition:
        raise ContractError(check)


def uint(value):
    require(type(value) is int and 0 <= value < 2**64, "unsigned_integer")
    return value


@dataclass(frozen=True)
class Histogram:
    # Normalize both formats to disjoint bins. Comparing cumulative counts alone
    # would allow an observation to silently migrate to a faster bucket.
    buckets: tuple[int, ...]
    count: int
    sum_ms: int

    def __post_init__(self):
        require(len(self.buckets) == len(BOUNDS) + 1, "bucket_length")
        require(sum(map(uint, self.buckets)) == uint(self.count), "bucket_total")
        uint(self.sum_ms)


@dataclass(frozen=True)
class Snapshot:
    gauges: dict[str, int | None]
    storage: int
    histograms: dict[str, Histogram]
    health_totals: tuple[int, ...] = ()  # JSON only


def unique_object(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate_field")
    return result


def fields(obj, *names):
    require(isinstance(obj, dict) and set(obj) == set(names), "json_fields")


def parse_diagnostics(text):
    try:
        doc = json.loads(text, object_pairs_hook=unique_object)
    except (ValueError, RecursionError):
        raise ContractError("diagnostics_json") from None
    fields(doc, "health", "runtime", "process")
    health, runtime, process = doc["health"], doc["runtime"], doc["process"]
    fields(health, "schemaVersion", "phase", "activeSessions", "activeConnections", *HEALTH_TOTALS)
    fields(runtime, "activeProviderProcesses", "queueDepth", "storageOperations", *HISTOGRAMS.values())
    fields(process, *PROCESS.values())
    require(uint(health["schemaVersion"]) == 1 and health["phase"] == "ready", "health_v1_ready")
    values = health | runtime
    gauges = {key: uint(values[key]) for key in GAUGES.values()}
    gauges.update({key: None if val is None else uint(val) for key, val in process.items()})
    histograms = {}
    for key in HISTOGRAMS.values():
        h = runtime[key]
        fields(h, "boundsMs", "buckets", "count", "sumMs")
        require(isinstance(h["boundsMs"], list) and tuple(map(uint, h["boundsMs"])) == BOUNDS,
                "histogram_bounds")
        require(isinstance(h["buckets"], list), "bucket_array")
        histograms[key] = Histogram(tuple(h["buckets"]), h["count"], h["sumMs"])
    return Snapshot(gauges, uint(runtime["storageOperations"]), histograms,
                    tuple(uint(health[k]) for k in HEALTH_TOTALS))


def series(name):
    if name not in HISTOGRAMS:
        return [name]
    buckets = [f'{name}_bucket{{le="{limit}"}}' for limit in (*BOUNDS, "+Inf")]
    return buckets + [name + "_count", name + "_sum"]


def parse_prometheus(text):
    # Families are grouped in the daemon's output. Restrict series names AND
    # labels, so an otherwise valid sample with an extra ID cannot slip through.
    require(text.endswith("\n"), "metrics_termination")
    lines = iter(text.splitlines())
    seen, gauges, histograms = set(), {}, {}
    storage = None
    for line in lines:
        name, _, description = line.removeprefix("# HELP " + PREFIX).partition(" ")
        require(line.startswith("# HELP " + PREFIX) and name in TYPES and description.strip(),
                "family_help")
        require(name not in seen, "duplicate_family")
        seen.add(name)
        require(next(lines, None) == f"# TYPE {PREFIX}{name} {TYPES[name]}", "family_type")
        values = []
        for key in series(name):
            sample, _, number = next(lines, "").partition(" ")
            require(sample == PREFIX + key and re.fullmatch(r"[0-9]{1,20}", number), "series")
            values.append(uint(int(number)))
        if name in HISTOGRAMS:
            *cumulative, count, total = values
            bins = tuple(b - a for a, b in pairwise([0, *cumulative]))
            histograms[HISTOGRAMS[name]] = Histogram(bins, count, total)
        elif name == STORAGE:
            storage = values[0]
        else:
            gauges[(GAUGES | PROCESS)[name]] = values[0]
    require(seen >= TYPES.keys() - PROCESS.keys(), "missing_family")
    for key in PROCESS.values():
        gauges.setdefault(key, None)
    return Snapshot(gauges, storage, histograms)


def check_window(before, metrics, after):
    """Sequential diagnostics -> metrics -> diagnostics, without a restart."""
    require(all(a <= b for a, b in zip(before.health_totals, after.health_totals, strict=True)),
            "health_regressed")
    require(before.storage <= metrics.storage <= after.storage, "storage_drift")
    for key in HISTOGRAMS.values():
        a, m, b = (snap.histograms[key] for snap in (before, metrics, after))
        require(a.sum_ms <= m.sum_ms <= b.sum_ms, "sum_drift")
        require(a.count <= m.count <= b.count, "count_drift")
        require(all(x <= y <= z for x, y, z in zip(a.buckets, m.buckets, b.buckets, strict=True)),
                "bucket_drift")
    for key in GAUGES.values():
        values = [snap.gauges[key] for snap in (before, metrics, after)]
        if key == "activeConnections":
            # The HTTP scrape itself counts; a preceding close may still be unwinding.
            require(max(values) - min(values) <= 1, "connection_drift")
        else:
            # No session transition, queued work or provider launch inside this window.
            require(len(set(values)) == 1, "gauge_drift")
    for key, allowance in PROCESS_DRIFT.items():
        # Optional process probes can fluctuate in either direction. If availability
        # changed between the JSON reads, the text may match either side.
        endpoints = [snap.gauges[key] for snap in (before, after)]
        middle = metrics.gauges[key]
        if middle is None:
            require(None in endpoints, "process_availability")
        else:
            available = [v for v in endpoints if v is not None]
            require(available, "process_availability")
            require(min(available) - allowance <= middle <= max(available) + allowance,
                    "process_drift")


def check_load(snap, sessions, requests, storage):
    """Known, completed RPCs only; no histogram update in flight here."""
    require(snap.gauges["activeSessions"] == sessions, "sessions")
    require(sessions + 1 <= snap.gauges["activeConnections"] <= sessions + 2, "connections")
    require(snap.gauges["activeProviderProcesses"] == snap.gauges["queueDepth"] == 0, "idle")
    require(snap.storage == storage, "storage_rpcs")
    require(snap.histograms["requests"].count == requests, "request_rpcs")
    require(snap.histograms["streamFirstByte"].count == 0, "unexpected_stream")
    for h in snap.histograms.values():
        # as_millis() truncates, so a nonempty first bin can legitimately sum to 0.
        lower = sum((limit + 1) * n for limit, n in zip(BOUNDS, h.buckets[1:]))
        upper = sum(limit * n for limit, n in zip(BOUNDS, h.buckets))
        require(lower <= h.sum_ms and (h.buckets[-1] or h.sum_ms <= upper), "settled_sum")


def check_reset(previous, fresh):
    require(previous.storage > 0 and previous.histograms["requests"].count > 0, "empty_baseline")
    check_load(fresh, sessions=0, requests=0, storage=0)
