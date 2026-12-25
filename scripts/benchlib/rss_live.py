"""Owned-daemon RSS sampling across idle, load and cooldown phases."""

import asyncio
import json
import math
import os
from pathlib import Path
import time
import urllib.error
import urllib.parse
import urllib.request

from .process import sample_proc


class RssSeriesWriter:
    def __init__(self, pid, path, interval=1.0, endpoint=None, credential=None):
        self.pid = pid
        self.path = Path(path)
        self.interval = interval
        self.started = time.monotonic()
        self.health_url = self._health_url(endpoint)
        self.credential = credential
        self.health_samples = 0
        self.health_failures = 0
        self.start_ticks = None
        self.phase = 'idle'
        self.rows = 0
        self.missing = 0
        self.file = None
        self.task = None
        self.sample_lock = asyncio.Lock()
        self.error = None

    @staticmethod
    def _health_url(endpoint):
        if not isinstance(endpoint, str):
            return None
        try:
            parsed = urllib.parse.urlsplit(endpoint)
            hostname, port = parsed.hostname, parsed.port
        except ValueError:
            return None
        if (parsed.scheme != 'ws' or hostname not in ('127.0.0.1', 'localhost')
                or port is None or parsed.username is not None or parsed.password is not None):
            return None
        return urllib.parse.urlunsplit(('http', f'{hostname}:{port}', '/diagnostics/timeline', '', ''))

    def _health(self):
        if self.health_url is None or not isinstance(self.credential, str):
            return {}
        request = urllib.request.Request(
            self.health_url,
            headers={'Authorization': f'Bearer {self.credential}', 'Cache-Control': 'no-store'},
        )
        try:
            with urllib.request.urlopen(request, timeout=min(1.0, max(0.1, self.interval))) as response:
                if response.status != 200:
                    raise OSError('health_status')
                body = response.read(64 * 1024 + 1)
                if len(body) > 64 * 1024:
                    raise OSError('health_limit')
            value = json.loads(body)
            if not isinstance(value, dict):
                raise ValueError('health_shape')
            counter_fields = {
                'timelineRetainedBytes': 'timeline_retained_bytes',
                'timelineBroadcastPendingEvents': 'timeline_broadcast_pending_events',
                'projectionEncodedBytes': 'projection_encoded_bytes',
                'projectionRows': 'projection_rows',
                'projectionFoldedRows': 'projection_folded_rows',
                'timelineDurableAppendInflight': 'timeline_durable_append_inflight',
                'timelineDurableAppendCommitted': 'timeline_durable_append_committed',
                'timelineDurableAppendFailures': 'timeline_durable_append_failures',
                'timelineDurableAppendWaitMsTotal': 'timeline_durable_append_wait_ms_total',
                'timelineDurableAppendWaitMsMax': 'timeline_durable_append_wait_ms_max',
            }
            fields = {}
            for source, target in counter_fields.items():
                number = value.get(source)
                if type(number) is int and number >= 0:
                    fields[target] = number
            if fields:
                self.health_samples += 1
            return fields
        except (OSError, ValueError, TypeError, urllib.error.URLError, json.JSONDecodeError):
            self.health_failures += 1
            return {}

    async def _sample(self):
        async with self.sample_lock:
            return await self._sample_locked()

    async def _sample_locked(self):
        worker = asyncio.create_task(asyncio.to_thread(self._sample_sync))
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            try:
                await worker
            finally:
                raise

    def _sample_sync(self):
        sample = sample_proc(self.pid)
        anon_mib = None
        if sample is not None:
            try:
                status = (Path('/proc') / str(self.pid) / 'status').read_text()
                anon_kib = next(int(line.split()[1]) for line in status.splitlines()
                                if line.startswith('RssAnon:'))
                anon_mib = anon_kib / 1024
                if self.start_ticks is None:
                    self.start_ticks = sample.start_ticks
                elif sample.start_ticks != self.start_ticks:
                    raise RuntimeError('owned_process_identity_changed')
            except (OSError, ValueError, IndexError, StopIteration):
                sample = None
        if sample is None:
            self.missing += 1
        row = {
            't_seconds': max(0.0, time.monotonic() - self.started),
            'phase': self.phase,
            'pid': self.pid,
            'start_ticks': self.start_ticks,
            'rss_mib': sample.rss_mib if sample else None,
            'hwm_mib': sample.hwm_mib if sample else None,
            'anon_mib': anon_mib,
        }
        row.update(self._health())
        self.file.write(json.dumps(row, separators=(',', ':'), allow_nan=False) + '\n')
        self.file.flush()
        os.fsync(self.file.fileno())
        self.rows += 1
        return row

    async def _run(self):
        deadline = time.monotonic()
        while True:
            await self._sample()
            deadline += self.interval
            await asyncio.sleep(max(0.0, deadline - time.monotonic()))

    async def __aenter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.file = self.path.open('x', encoding='utf-8')
        self.task = asyncio.create_task(self._run())
        return self

    async def set_phase(self, phase):
        async with self.sample_lock:
            self.phase = phase
            await self._sample_locked()

    async def __aexit__(self, exc_type, exc, tb):
        if self.task:
            self.task.cancel()
            results = await asyncio.gather(self.task, return_exceptions=True)
            if results and isinstance(results[0], BaseException) and not isinstance(results[0], asyncio.CancelledError):
                self.error = 'rss_sampler_failed'
        if self.file:
            self.file.close()

    def identity(self):
        return {'pid': self.pid, 'start_ticks': self.start_ticks,
                'sample_count': self.rows, 'missing_samples': self.missing,
                'sampling_interval_seconds': self.interval,
                'health_samples': self.health_samples,
                'health_failures': self.health_failures,
                'sampler_error': self.error}


async def wait_phase(seconds):
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError('invalid_phase_duration')
    await asyncio.sleep(seconds)
