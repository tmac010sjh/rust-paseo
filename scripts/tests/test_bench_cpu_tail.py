"""CPU-window counts and delivery through the actual source tail are independent."""

import asyncio
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench_high_concurrency import execute
from benchlib.integrity import StreamIntegrity
from benchlib.load import check_stream_tail, run_benchmark
from benchlib.model import BenchConfig
from benchlib.release import ReleaseTarget
from benchlib.target import FixtureTarget


class TailTests(unittest.IsolatedAsyncioTestCase):
    async def assess(self, received=(1, 2, 3), measured=2, failure=False):
        cfg = BenchConfig(connections=1, agents=1, duration=0.1)
        integrity = StreamIntegrity(cfg)
        target = ReleaseTarget('rust')
        target.verify_reconnect_history = AsyncMock(return_value={'passed': True})
        if failure:
            target.verify_reconnect_history.side_effect = RuntimeError('private details')
        for seq in received:
            integrity.observe(0, {'seq': seq, 'agent': 0, 'payload': 'x' * cfg.payload_bytes})
        report = {'streams': {'by_connection': {'0': measured}},
                  'stream_diagnostics': integrity.report({'0': {'healthy': True}}),
                  'acceptance': {'eligible': True, 'checks': {}, 'threshold_checks': {}}}
        drain = {'provider_sources_stopped': True, 'all_subscription_events_drained': True,
                 'pending_client_events': {'0': 0}, 'final_source_emitted': {'0': 3}}
        await check_stream_tail(target, integrity, report, drain)
        return report

    async def test_tail_cannot_top_up_the_window(self):
        result = await self.assess()
        self.assertTrue(result['acceptance']['passed'])
        self.assertEqual(result['streams']['by_connection']['0'], 2)
        self.assertEqual(result['stream_diagnostics']['whole_run']['events'], 3)
        short = await self.assess(measured=1)
        self.assertFalse(short['acceptance']['checks']['full_window_streams'])
        self.assertFalse(short['self_test_passed'])

    async def test_last_record_missing_repeated_or_in_wrong_order(self):
        for records in ((1, 2), (1, 3), (1, 2, 3, 3), (1, 3, 2, 3)):
            result = await self.assess(records)
            self.assertFalse(result['acceptance']['checks']['subscriptions_drained'])
            self.assertFalse(result['acceptance']['passed'])

    async def test_failed_history_preserves_counts_not_error_text(self):
        result = await self.assess(failure=True)
        self.assertFalse(result['self_test_passed'])
        self.assertFalse(result['acceptance']['passed'])
        self.assertEqual(result['streams']['by_connection']['0'], 2)
        self.assertNotIn('private', json.dumps(result))

    async def test_regular_load_records_timeout_and_keeps_consuming(self):
        class DelayedTarget(FixtureTarget):
            require_first_events = True
            diagnostics = None

            async def connect(self, agent):
                session = await super().connect(agent)
                receive = session.next_event
                calls = 0
                offset = None

                async def delayed():
                    nonlocal calls, offset
                    calls += 1
                    if calls == 2:
                        # Stall only this read. The same subscription has a
                        # contiguous backlog when the next read is admitted.
                        await asyncio.Event().wait()
                    event = await receive()
                    if offset is None:
                        offset = event['seq'] - 1
                    return dict(event, seq=event['seq'] - offset)

                session.next_event = delayed
                return session

            def source_diagnostics(self):
                return {'0': {'healthy': True, 'phase': 'emitting'}}

            def metadata(self):
                return {'provider_sources_healthy': True}

        cfg = BenchConfig(connections=1, agents=1, duration=1.4, idle_seconds=0,
                          warmup=0, cold_runs=1, short_rate=1, stream_hz=20)
        report = await run_benchmark(DelayedTarget(), cfg)
        self.assertEqual(report['streams']['errors'], 1)
        self.assertGreater(report['streams']['by_connection'].get('0', 0), 1)
        self.assertEqual(report['stream_diagnostics']['whole_run']['gaps'], 0)
        self.assertFalse(report['acceptance']['checks']['whole_run_streams_intact'])
        self.assertFalse(report['self_test_passed'])

    async def test_stop_before_metadata_preserves_live_snapshot_and_drain_error(self):
        order = []

        class OrderedTarget(FixtureTarget):
            verify_stream_tail = require_first_events = True
            diagnostics = None

            async def connect(self, agent):
                session = await super().connect(agent)
                receive = session.next_event
                offset = None

                async def from_subscription():
                    nonlocal offset
                    event = await receive()
                    # Fixture sequence starts at server startup, not subscribe.
                    if offset is None:
                        offset = event['seq'] - 1
                    return dict(event, seq=event['seq'] - offset)

                session.next_event = from_subscription
                return session

            def source_diagnostics(self):
                return {'0': {'healthy': 'stop' not in order, 'phase': 'emitting'}}

            async def stop_streams(self, integrity):
                order.append('stop')
                integrity.error(0, 'stream_timeout')
                return {'provider_sources_stopped': True, 'all_subscription_events_drained': True,
                        'pending_client_events': {'0': 0}, 'final_source_emitted': {'0': integrity.last[0]}}

            async def close_subscriptions(self):
                await self.sessions[0].close()
                order.append('closed')

            def metadata(self, *, sources):
                order.append('metadata')
                return {'provider_sources_healthy': sources['0']['healthy']}

            async def verify_reconnect_history(self, drain):
                order.append('replay')
                return {'passed': True}

        cfg = BenchConfig(connections=1, agents=1, duration=.05, idle_seconds=0,
                          warmup=0, cold_runs=1, short_rate=1)
        report = await run_benchmark(OrderedTarget(), cfg)
        self.assertEqual(order, ['stop', 'closed', 'metadata', 'replay'])
        checks = report['acceptance']['checks']
        self.assertTrue(checks['provider_sources_healthy'])
        self.assertTrue(report['stream_diagnostics']['by_agent']['0']['source']['healthy'])
        self.assertFalse(checks['whole_run_streams_intact'])
        self.assertFalse(checks['subscriptions_drained'])
        self.assertFalse(report['self_test_passed'])

    def test_metadata_does_not_erase_earlier_source_failure(self):
        target = ReleaseTarget('rust')
        target.config = BenchConfig(connections=1, agents=1)
        sources = {'0': {'healthy': True, 'phase': 'emitting'}}
        self.assertTrue(target.metadata(sources=sources)['provider_sources_healthy'])
        target.source_failures['0'] = 'peer_not_emitting'
        self.assertFalse(target.metadata(sources=sources)['provider_sources_healthy'])
        self.assertFalse(target.metadata(sources={})['provider_sources_healthy'])

    async def test_requires_a_real_target_and_separate_from_rss(self):
        for kind, rss in [('fixture', None), ('rust', Path('not-used'))]:
            with self.assertRaisesRegex(ValueError, 'tail_verification_requires_release_without_rss'):
                await execute(BenchConfig.quick(), kind, verify_stream_tail=True, rss_series=rss)


if __name__ == '__main__':
    unittest.main()
