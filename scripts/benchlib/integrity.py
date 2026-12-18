"""Bounded, redacted source/subscription evidence (PRD rp-4e-stream-integrity)."""
import asyncio
from collections import Counter
import math
import os
from pathlib import Path
import tempfile
import time

from .model import StreamStats

ERROR_CODES = frozenset({
    'first_event_timeout', 'first_sequence_not_one', 'invalid_stream_record',
    'stream_gap', 'stream_duplicate', 'stream_out_of_order', 'stream_timeout',
    'stream_read_failed', 'invalid_stream_event', 'unexpected_stream_agent',
    'provider_stream_ended', 'invalid_stream_item', 'unexpected_provider_item',
    'stream_queue_full', 'invalid_provider_delta', 'timeline_invalidated',
    'session_read_failed', 'session_closed',
})


def atomic_epoch(root, epoch):
    """Readers must see either no gate or the complete finite timestamp."""
    if type(epoch) not in (int, float) or not math.isfinite(epoch) or epoch <= 0:
        raise ValueError('invalid_stream_epoch')
    descriptor, name = tempfile.mkstemp(prefix='.stream-epoch-', dir=root)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, 'w') as file:
            file.write(str(epoch))
        temporary.replace(root / 'stream-epoch')
    finally:
        temporary.unlink(missing_ok=True)


class StreamIntegrity:
    def __init__(self, config):
        self.config = config
        self.stats = StreamStats(config.payload_bytes)
        self.started = time.monotonic()
        self.first = {}
        self.last = {}
        self.failures = {i: Counter() for i in range(config.connections)}
        self.ready = asyncio.Event()
        self.startup_result = None

    def error(self, index, code):
        code = code if code in ERROR_CODES else 'stream_read_failed'
        self.failures[index][code] += 1
        self.stats.errors += 1

    def observe(self, index, event):
        before = {key: getattr(self.stats, key) for key in
                  ('gaps', 'duplicates', 'out_of_order', 'invalid')}
        self.stats.observe(index, index % self.config.agents, event)
        for key, code in (('gaps', 'stream_gap'), ('duplicates', 'stream_duplicate'),
                          ('out_of_order', 'stream_out_of_order'),
                          ('invalid', 'invalid_stream_record')):
            if getattr(self.stats, key) != before[key]:
                self.error(index, code)
        if self.stats.invalid != before['invalid']:
            return
        if index not in self.first:
            elapsed = time.monotonic() - self.started
            self.first[index] = {'seq': event['seq'], 'after_ms': elapsed * 1000}
            if elapsed > self.config.timeout:
                self.error(index, 'first_event_timeout')
            if event['seq'] != 1:
                self.error(index, 'first_sequence_not_one')
            if len(self.first) == self.config.connections:
                self.ready.set()
        self.last[index] = event['seq']

    async def wait_first(self):
        try:
            await asyncio.wait_for(self.ready.wait(), self.config.timeout)
        except asyncio.TimeoutError:
            for i in range(self.config.connections):
                if i not in self.first:
                    self.error(i, 'first_event_timeout')
        self.startup_result = len(self.first) == self.config.connections and not self.stats.errors
        return self.startup_result

    @property
    def startup_ready(self):
        if self.startup_result is not None:
            return self.startup_result
        return len(self.first) == self.config.connections and not self.stats.errors

    def report(self, sources):
        subscriptions = {}
        agents = {}
        for i in range(self.config.connections):
            subscriptions[str(i)] = {
                'agent': i % self.config.agents,
                'events': self.stats.counts[i],
                'first_seq': self.first.get(i, {}).get('seq'),
                'first_event_after_ms': self.first.get(i, {}).get('after_ms'),
                'last_seq': self.last.get(i),
                'error_codes': dict(self.failures[i]),
            }
        for agent in range(self.config.agents):
            indices = [i for i in range(self.config.connections) if i % self.config.agents == agent]
            source = sources.get(str(agent), {})
            failed = any(self.failures[i] for i in indices)
            if source.get('healthy') is False:
                classification = 'fixture_failure'
            elif failed and source.get('healthy') and source.get('emitted', 0) > 0:
                classification = 'delivery_failure'
            elif failed:
                classification = 'unresolved'
            else:
                classification = 'healthy' if source.get('healthy') else 'unresolved'
            agents[str(agent)] = {
                'subscriptions': indices,
                'subscriptions_with_events': sum(i in self.first for i in indices),
                'source': source,
                'classification': classification,
            }
        return {'startup_ready': self.startup_ready,
                'whole_run': self.stats.report(self.config),
                'by_subscription': subscriptions, 'by_agent': agents}
