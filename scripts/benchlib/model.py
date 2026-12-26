"""Versioned workload and metrics contract (PRD rp-4b-high-concurrency-bench)."""

from collections import Counter
from dataclasses import asdict, dataclass, field
import math

OPERATIONS = ("logs", "inspect", "project_ls", "workspace_ls")
MAX_SAMPLES = 65_536
TIMEOUT_PHASES = ('before_dispatch', 'awaiting_result', 'late_result')


@dataclass(frozen=True)
class BenchConfig:
    duration: float = 300.0
    warmup: float = 5.0
    idle_seconds: float = 2.0
    connections: int = 50
    short_rate: float = 20.0
    request_rate: float = 1.0
    agents: int = 10
    stream_hz: float = 20.0
    payload_bytes: int = 128
    timeout: float = 2.0
    max_inflight: int = 256
    cold_runs: int = 20

    def __post_init__(self):
        for name in ("duration", "short_rate", "request_rate", "stream_hz", "timeout"):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"invalid_{name}")
        for name in ("warmup", "idle_seconds"):
            value = getattr(self, name)
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"invalid_{name}")
        for name in ("connections", "agents", "payload_bytes", "max_inflight", "cold_runs"):
            if type(getattr(self, name)) is not int or getattr(self, name) < 1:
                raise ValueError(f"invalid_{name}")
        if self.connections < self.agents:
            raise ValueError("every_agent_needs_a_subscriber")
        # Prevent accidental unbounded allocations in fixture or scheduling.
        if self.connections > 1000 or self.payload_bytes > 65_536:
            raise ValueError("workload_too_large")

    @classmethod
    def quick(cls):
        return cls(duration=2.0, warmup=0.2, idle_seconds=0.2, cold_runs=5)

    def to_dict(self):
        return asdict(self)


def percentile(values, p):
    """Nearest-rank percentile; an empty set is unknown, never zero latency."""
    if not 0 < p <= 1:
        raise ValueError("invalid_percentile")
    if not values:
        return None
    return sorted(values)[max(0, math.ceil(p * len(values)) - 1)]


def distribution(values):
    return {
        "p50_ms": percentile(values, 0.50),
        "p99_ms": percentile(values, 0.99),
        "max_ms": max(values) if values else None,
    }


@dataclass
class RequestStats:
    offered: int = 0
    succeeded: int = 0
    errors: int = 0
    timeouts: int = 0
    overload: int = 0
    error_codes: Counter = field(default_factory=Counter)
    latency_ms: list = field(default_factory=list)
    service_ms: list = field(default_factory=list)
    timeout_phases: Counter = field(default_factory=Counter)

    def success(self, scheduled, sent, completed):
        self.succeeded += 1
        if len(self.latency_ms) < MAX_SAMPLES:
            self.latency_ms.append(max(0.0, (completed - scheduled) * 1000))
            self.service_ms.append(max(0.0, (completed - sent) * 1000))

    def failure(self, kind, *, phase=None):
        if kind == "timeout":
            self.timeouts += 1
            if phase is not None:
                self.timeout_phases[phase] += 1
        elif kind == "overload":
            self.overload += 1
        else:
            self.errors += 1
        self.error_codes[kind] += 1

    def report(self, elapsed):
        phases = {name: self.timeout_phases[name] for name in TIMEOUT_PHASES}
        return {
            "offered": self.offered,
            "succeeded": self.succeeded,
            "errors": self.errors,
            "timeouts": self.timeouts,
            "timeout_phases": phases if sum(phases.values()) == self.timeouts else None,
            "overload": self.overload,
            "error_codes": dict(self.error_codes),
            "throughput_rps": self.succeeded / elapsed if elapsed > 0 else None,
            "latency": distribution(self.latency_ms),
            "service": distribution(self.service_ms),
            "samples_truncated": self.succeeded > len(self.latency_ms),
            "latency_samples_ms": self.latency_ms,
            "service_samples_ms": self.service_ms,
        }


@dataclass
class StreamStats:
    payload_bytes: int
    counts: Counter = field(default_factory=Counter)
    last_sequence: dict = field(default_factory=dict)
    gaps: int = 0
    duplicates: int = 0
    out_of_order: int = 0
    invalid: int = 0
    errors: int = 0

    def observe(self, connection, agent, event):
        if (not isinstance(event, dict) or type(event.get("agent")) is not int
                or event.get("agent") != agent
                or type(event.get("seq")) is not int or event["seq"] < 1
                or event.get("payload") != "x" * self.payload_bytes):
            self.invalid += 1
            return
        seq = event["seq"]
        previous = self.last_sequence.get(connection)
        if previous is not None:
            if seq == previous:
                self.duplicates += 1
            elif seq < previous:
                self.out_of_order += 1
            elif seq > previous + 1:
                self.gaps += seq - previous - 1
        # Retain high-water mark even after a duplicate or out-of-order event.
        self.last_sequence[connection] = max(seq, previous or 0)
        self.counts[connection] += 1

    def report(self, config):
        return {
            "events": sum(self.counts.values()),
            "by_connection": {str(i): self.counts[i] for i in range(config.connections)},
            "by_agent": {
                str(a): sum(self.counts[i] for i in range(config.connections)
                            if i % config.agents == a)
                for a in range(config.agents)
            },
            "gaps": self.gaps,
            "duplicates": self.duplicates,
            "out_of_order": self.out_of_order,
            "invalid": self.invalid,
            "errors": self.errors,
        }
