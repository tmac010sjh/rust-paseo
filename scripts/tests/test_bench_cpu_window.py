"""Don't buy a complete CPU workload with extra drain time or abandon live RPCs."""

import asyncio
from pathlib import Path
import sys
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.integrity import StreamIntegrity
from benchlib.load import MeasuredStreams, next_after_startup, offer_load
from benchlib.model import BenchConfig


def event(seq):
    return {'agent': 0, 'seq': seq, 'payload': 'x' * 128}


class QueueSession:
    def __init__(self):
        self.queue = asyncio.Queue()

    async def next_event(self):
        return await self.queue.get()


class WindowTests(unittest.IsolatedAsyncioTestCase):
    def test_half_open_window_even_if_event_loop_stalls(self):
        config = BenchConfig(connections=1, agents=1)
        times = iter([11.0, 310.999, 311.0, 312.5])
        measured = MeasuredStreams(config, 11, times.__next__)
        whole = StreamIntegrity(config)
        for seq in range(1, 5):
            whole.observe(0, event(seq))
            measured.observe(0, 0, event(seq))
        self.assertEqual(measured.report(config)['events'], 2)
        self.assertEqual(measured.report(config)['request_drain_events'], 2)
        self.assertEqual(whole.last[0], 4)
        self.assertEqual(whole.stats.errors, 0)

    async def test_request_drain_can_finish_without_counting_late_delta(self):
        config = BenchConfig(connections=1, agents=1, duration=.02, short_rate=1)
        loop = asyncio.get_running_loop()
        start = loop.time()
        measured = MeasuredStreams(config, start, loop.time)

        class Target:
            async def request(self, *args):
                await asyncio.sleep(.04)
                measured.observe(0, 0, event(1))

            async def cli(self, *args):
                pass

        stats, elapsed = await offer_load(Target(), [Target()], config, config.duration, start=start)
        self.assertGreaterEqual(elapsed, .04)
        self.assertEqual(stats['persistent'].succeeded, 1)
        self.assertEqual(measured.report(config)['events'], 0)
        self.assertEqual(measured.request_drain_events, 1)

    async def test_expired_queue_wait_stays_failed_after_recovery(self):
        integrity = StreamIntegrity(BenchConfig(connections=1, agents=1))
        integrity.observe(0, event(1))
        session = QueueSession()

        def expired():
            integrity.error(0, 'stream_timeout')
            if integrity.stats.errors == 2:
                session.queue.put_nowait(event(2))

        item = await asyncio.wait_for(next_after_startup(session, .01, expired), 2)
        integrity.observe(0, item)
        self.assertEqual(integrity.last[0], 2)
        self.assertEqual(integrity.failures[0], {'stream_timeout': 2})
        self.assertEqual(integrity.stats.errors, 2)
        self.assertEqual(integrity.stats.gaps, 0)

    async def test_late_completion_before_timer_callback_keeps_record_and_failure(self):
        class Stalled:
            async def next_event(self):
                time.sleep(.02)  # Prevent the scheduled deadline callback from running.
                return event(2)

        expired = []
        item = await next_after_startup(Stalled(), .005, lambda: expired.append(True))
        self.assertEqual(item, event(2))
        self.assertEqual(expired, [True])

    async def test_terminal_session_timeout_and_cancellation_are_not_retried(self):
        class Failed:
            async def next_event(self):
                raise asyncio.TimeoutError('from_session')

        with self.assertRaisesRegex(asyncio.TimeoutError, 'from_session'):
            await next_after_startup(Failed(), 1, self.fail)
        task = asyncio.create_task(next_after_startup(QueueSession(), 1, self.fail))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
