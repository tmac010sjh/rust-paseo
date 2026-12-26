#!/usr/bin/env python3
"""Reconstruct v2 timeline sidecars independently, before the first history replay."""

import asyncio
import json
import os
import signal
import struct

from benchlib.load import run_benchmark
from benchlib.model import BenchConfig
from benchlib.release import ReleaseTarget


def checked(data):
    fnv = 0x811c9dc5
    for byte in data:
        fnv = ((fnv ^ byte) * 0x01000193) & 0xffffffff
    return data + struct.pack('<I', fnv)


def header(meta):
    return checked(struct.pack('<8sIQQQqqqqI', b'PSTIDX01', 2, meta.st_dev, meta.st_ino,
                               meta.st_size, *divmod(meta.st_mtime_ns, 10**9),
                               *divmod(meta.st_ctime_ns, 10**9), 128))


def verify(path):
    """Only called for a drained, newly created offline agent in this process's home."""
    with path.open('rb') as source:
        expected = bytearray(header(os.fstat(source.fileno())))
        rows = last = first = offset = start = 0
        for line in source:
            if not line.endswith(b'\n'):
                raise ValueError('partial_jsonl')
            seq = json.loads(line)['seq']
            if type(seq) is not int or not last < seq <= 2**53 - 1:
                raise ValueError('invalid_sequence')
            if not rows % 128:
                start, first = offset, seq
            rows += 1
            last = seq
            offset += len(line)
            if not rows % 128:
                expected.extend(checked(struct.pack('<QQQQI', first, last, start, offset, 128)))
        if rows % 128:
            expected.extend(checked(struct.pack('<QQQQI', first, last, start, offset, rows % 128)))
        if rows < 257:
            raise ValueError('missing_batch_boundaries')
        sidecar = path.with_suffix('.index')
        if (sidecar.stat().st_mode & 0o777 != 0o600 or sidecar.read_bytes() != expected
                or header(path.stat()) != expected[:76]):
            raise ValueError('index_mismatch')
        return {'rows': rows, 'batches': (rows + 127) // 128, 'bytes': len(expected)}


class IndexOracleTarget(ReleaseTarget):
    def __init__(self):
        super().__init__('rust')
        self.verify_stream_tail = True
        self.verified = []
        self.index_error = None
        self.drain_summary = {}

    async def verify_reconnect_history(self, drain):
        mismatches = 0
        for i in range(self.config.connections):
            seq = drain['final_subscription_seq'].get(str(i))
            emitted = drain['final_source_emitted'].get(str(i % self.config.agents))
            mismatches += seq is None or seq != emitted
        self.drain_summary = {
            'sources_stopped': drain['provider_sources_stopped'],
            'completed': drain['completed_subscriptions'], 'unmatched_sequences': mismatches,
            'pending_events': sum(drain['pending_client_events'].values())}
        if not drain['all_subscription_events_drained']:
            self.index_error = 'not_drained'
        else:
            try:
                for agent in self.agent_ids:
                    self.verified.append(verify(self.home / 'timelines' / f'{agent}.jsonl'))
            except (OSError, ValueError, KeyError, TypeError, struct.error) as exc:
                code = str(exc)
                self.index_error = (code if code in ('partial_jsonl', 'invalid_sequence',
                                                     'missing_batch_boundaries', 'index_mismatch')
                                    else 'unreadable_source_or_index')
        # Keep independent history evidence even when the disk comparison fails.
        return await super().verify_reconnect_history(drain)


async def run():
    if not os.environ.get('CARGO_TARGET_DIR'):
        raise ValueError('explicit_release_required')
    target = IndexOracleTarget()
    config = BenchConfig(duration=15)
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    try:
        report = await run_benchmark(target, config)
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
    checks = report['acceptance']['checks']
    return {'schema_version': 1, 'measurement_kind': 'timeline_index_oracle',
            'release_sha256': target.artifacts, 'peer_sha256': target.peer_hash,
            'verified': target.verified, 'index_error': target.index_error,
            'drain': target.drain_summary, 'measured_events': report['streams']['events'],
            'request_drain_events': report['streams']['request_drain_events'],
            'whole_events': report['stream_diagnostics']['whole_run']['events'],
            'cleanup_completed': target.cleanup_completed, 'short_workload_checks': checks,
            'passed': (target.index_error is None
                       and len(target.verified) == len(set(target.agent_ids)) == config.agents
                       and target.cleanup_completed and checks['subscriptions_drained']
                       and checks['reconnect_history_complete'] and checks['release_artifacts_unchanged']),
            'performance_eligible': False}


if __name__ == '__main__':
    try:
        result = asyncio.run(run())
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, EOFError,
            struct.error, asyncio.CancelledError):
        result = {'error': 'index_oracle_failed', 'passed': False}
    print(json.dumps(result))
    raise SystemExit(0 if result['passed'] else 1)
