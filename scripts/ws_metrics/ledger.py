"""Client facts first; never infer an open, a close or an RPC from a scrape."""

import asyncio
from dataclasses import asdict, dataclass, field
import json
import time

from metrics_contract.contract import (ContractError, PREFIX, STORAGE, parse_diagnostics,
                                       parse_prometheus, require)

ENDPOINTS = ("/diagnostics", "/metrics")
HTTP_CONNECTIONS = 1  # A single serial GET, including during the idle baseline.
STABLE_PAIRS = 3
JSON_FIELDS = ("health.activeSessions", "health.activeConnections",
               "runtime.requests.count", "runtime.storageOperations")
SERIES = ("active_sessions", "active_connections", "request_duration_milliseconds_count", STORAGE)


@dataclass(frozen=True)
class Sample:
    sessions: int
    connections: int  # raw, before removing the GET
    requests: int
    storage: int

    @property
    def ws(self):
        return self.connections - HTTP_CONNECTIONS


def parse(path, text):
    # Preserve the shared v1 validator (types, duplicates, histogram integrity),
    # but name a missing required measurement rather than just 'json_fields'.
    if path == "/diagnostics":
        try:
            snap = parse_diagnostics(text)
        except ContractError as exc:
            if str(exc) in ("json_fields", "unsigned_integer"):
                doc = json.loads(text)
                for name in JSON_FIELDS:
                    value = doc
                    for key in name.split("."):
                        require(isinstance(value, dict) and value.get(key) is not None,
                                "missing_metric:" + name)
                        value = value[key]
            raise
    else:
        require(path == "/metrics", "unknown_endpoint")
        samples = {line.partition(" ")[0] for line in text.splitlines()}
        for suffix in SERIES:
            require(PREFIX + suffix in samples, "missing_metric:" + PREFIX + suffix)
        snap = parse_prometheus(text)
    return Sample(snap.gauges["activeSessions"], snap.gauges["activeConnections"],
                  snap.histograms["requests"].count, snap.storage)


@dataclass
class Ledger:
    live: set[str] = field(default_factory=set)
    opened: int = 0
    closed: int = 0
    exited: int = 0
    requests: int = 0
    storage: int = 0

    def acknowledge(self, client, event):
        if event == "hello":
            require(client not in self.live, "duplicate_open")
            self.live.add(client)
            self.opened += 1
            return
        require(client in self.live, "not_connected")
        if event in ("close", "exit"):
            self.live.remove(client)
            self.closed += event == "close"
            self.exited += event == "exit"
        else:
            require(event in ("clients", "projects"), "unknown_rpc")
            self.requests += 1
            self.storage += event == "projects"

    def expected(self):
        active = len(self.live)
        require(self.opened - self.closed - self.exited == active, "unbalanced_ledger")
        return Sample(active, active + HTTP_CONNECTIONS, self.requests, self.storage)


async def settle(ledger, previous, read, *, timeout=4, interval=0.03):
    """Require consecutive exact pairs. Only lag is retryable, never counter drift."""
    target = ledger.expected()
    last = previous
    stable = pairs = 0
    started = time.monotonic()
    mismatch = "insufficient_stable_pairs"
    pending = None
    try:
        async with asyncio.timeout(timeout):
            while stable < STABLE_PAIRS:
                matched = True
                for path in ENDPOINTS:
                    pending = path
                    point = await read(path)
                    pending = None
                    require(point.connections >= HTTP_CONNECTIONS, path + ":missing_sampler")
                    for name in ("requests", "storage"):
                        value = getattr(point, name)
                        require(last is None or value >= getattr(last, name), path + ":regression:" + name)
                        require(value <= getattr(target, name), path + ":overcount:" + name)
                    if point != target:
                        matched = False
                        mismatch = path + ":" + ",".join(
                            f"{key}={value}/expected={getattr(target, key)}"
                            for key, value in asdict(point).items() if value != getattr(target, key))
                    last = point
                pairs += 1
                stable = stable + 1 if matched else 0
                if stable < STABLE_PAIRS:
                    await asyncio.sleep(interval)
    except TimeoutError:
        reason = pending + ":no_sample" if pending else mismatch
        raise ContractError("settle_timeout:" + reason) from None

    delta = None if previous is None else {
        "requests": last.requests - previous.requests,
        "storage": last.storage - previous.storage,
    }
    return last, {
        "ledger": {**asdict(ledger), "live": sorted(ledger.live)},
        "observed": {**asdict(last), "ws": last.ws}, "delta": delta,
        "pairs": pairs, "elapsed_ms": round(1000 * (time.monotonic() - started), 2),
    }
