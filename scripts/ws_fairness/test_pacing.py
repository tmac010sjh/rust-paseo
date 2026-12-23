"""Exercise the real offline peer with a deliberately stalled consumer."""
import asyncio
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.integrity import atomic_epoch
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.release import PEER
from ws_fairness.verify import Lane, STREAMS


class PeerPacing(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory(prefix='fairness-peer-', dir='/tmp')
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        env = isolated_env(self.root)
        shutil.copyfile(PEER, self.root / PEER.name)
        shutil.copyfile(Path(__file__).with_name('peer.py'), self.root / 'pi')
        (self.root / 'stream-config.json').write_text(json.dumps({
            'agents': len(STREAMS), 'streams': STREAMS,
        }))
        fifo = self.root / 'credit-0'
        os.mkfifo(fifo, 0o600)
        credit = os.open(fifo, os.O_RDWR | os.O_NONBLOCK)
        self.addCleanup(os.close, credit)
        self.lane = Lane(0, credit)
        self.window = self.lane.spec['window']
        self.peer = await spawn_owned(['/usr/bin/python3', 'pi'], self.root, env,
                                      stdin=asyncio.subprocess.PIPE)
        self.addAsyncCleanup(stop_child, self.peer)
        self.peer.stdin.write(b'{"type":"prompt","id":"start","message":"bench-stream:0"}\n')
        atomic_epoch(self.root, time.monotonic())

    async def next_delta(self):
        while True:
            msg = json.loads(await self.peer.stdout.readline())
            if msg['type'] == 'message_start':
                self.message_id = msg['message']['responseId']
            if msg['type'] == 'message_update':
                return {'type': 'timeline', 'provider': 'pi', 'item': {
                    'type': 'assistant_message', 'messageId': self.message_id,
                    'text': msg['assistantMessageEvent']['delta'],
                }}

    async def test_stall_duplicate_and_resume(self):
        async with asyncio.timeout(10):
            held = [await self.next_delta() for _ in range(self.window)]
            # Intentionally cross the real measurement deadline. No next record
            # until a credit arrives; the old records must STILL count as late.
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(self.next_delta(), 1.05)
            first = held.pop(0)
            self.lane.event(first, time.monotonic_ns())
            self.lane.event(first, time.monotonic_ns())
            held.append(await self.next_delta())
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(self.next_delta(), .15)
            for row in held:
                self.lane.event(row, time.monotonic_ns())
            while len(self.lane.waits) < self.lane.expected:
                self.lane.event(await self.next_delta(), time.monotonic_ns())
            self.peer.stdin.close()
            self.assertEqual(await self.peer.wait(), 0)
        result = self.lane.report()
        self.assertEqual(result['peak_inflight'], self.window)
        self.assertGreater(result['credit_wait_ms'], 0)
        self.assertGreaterEqual(result['timeouts'], self.window)
        self.assertEqual(result['duplicates'], 1)
        self.assertEqual(result['missing'], 0)
        self.assertEqual(result['out_of_order'], 0)
        spacing = 1_000_000_000 // self.lane.spec['stream_hz']
        self.assertTrue(all(b - a >= spacing for a, b in zip(self.lane.sent, self.lane.sent[1:])))

    async def test_eof_while_waiting_for_credit(self):
        async with asyncio.timeout(3):
            for _ in range(self.window):
                await self.next_delta()
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(self.next_delta(), .15)
            self.peer.stdin.close()
            self.assertEqual(await self.peer.wait(), 0)
            state = json.loads((self.root / 'peer-state-0.json').read_text())
            self.assertEqual(state['emitted'], self.window)
            self.assertFalse(state['thread_alive'])
