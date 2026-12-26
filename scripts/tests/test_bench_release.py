"""Release adapter failures must not masquerade as successful fixture results."""
import asyncio
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.model import BenchConfig
from benchlib.release import (ReleaseTarget, StreamingSession, validate_load_cli, validate_load_rpc,
                              validate_timeline_items)
from benchlib.websocket import WebSocketError
from test_bench_real import FakeSocket


class ProviderStreamTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.socket = FakeSocket()
        self.session = StreamingSession(self.socket, 'owned')

    async def asyncTearDown(self):
        await self.session.close()

    def payload(self, event, agent='owned'):
        return {'agentId': agent, 'event': event}

    async def test_foreign_lifecycle_is_allowed_but_foreign_timeline_fails(self):
        self.session._event(self.payload({'type': 'thread_started'}, 'other'))
        self.assertTrue(self.session.events.empty())
        with self.assertRaisesRegex(WebSocketError, 'unexpected_stream_agent'):
            self.session._event(self.payload({'type': 'timeline'}, 'other'))

    async def test_valid_delta_and_premature_terminal(self):
        data = {'agent': 0, 'seq': 1, 'payload': 'x' * 128}
        self.session._event(self.payload({'type': 'timeline', 'provider': 'pi',
            'item': {'type': 'assistant_message', 'text': json.dumps(data)}}))
        self.assertEqual(await self.session.next_event(), data)
        for kind in ('turn_completed', 'turn_failed', 'turn_canceled'):
            with self.assertRaisesRegex(WebSocketError, 'provider_stream_ended'):
                self.session._event(self.payload({'type': kind}))

    async def test_expected_completion_does_not_discard_buffered_business_data(self):
        self.session.draining = True
        data = {'agent': 0, 'seq': 1, 'payload': 'x' * 128}
        timeline = self.payload({'type': 'timeline', 'provider': 'pi',
            'item': {'type': 'assistant_message', 'text': json.dumps(data)}})
        self.session._event(timeline)
        self.session._event(self.payload({'type': 'turn_completed'}))
        self.assertTrue(self.session.completed)
        self.assertEqual(await self.session.next_event(), data)
        with self.assertRaisesRegex(WebSocketError, 'provider_stream_ended'):
            await asyncio.wait_for(self.session.next_event(), 0.2)
        self.assertTrue(self.session.events.empty())
        for invalid in (timeline, self.payload({'type': 'turn_failed'}),
                        self.payload({'type': 'turn_canceled'})):
            with self.assertRaisesRegex(WebSocketError, 'unexpected_provider_item'):
                self.session._event(invalid)

    async def test_coalesced_node_text_keeps_every_business_sequence(self):
        data = [{'agent': 0, 'seq': seq, 'payload': 'x' * 128} for seq in (2, 3)]
        self.session._event(self.payload({'type': 'timeline', 'provider': 'pi',
            'item': {'type': 'assistant_message', 'text': ''.join(map(json.dumps, data))}}))
        self.assertEqual([await self.session.next_event() for _ in range(2)], data)

    async def test_injection_and_corrupt_delta_do_not_count_as_provider_output(self):
        for item in ({'type': 'plugin', 'data': {'seq': 1}},
                     {'type': 'assistant_message', 'text': '{corrupt'},
                     {'type': 'assistant_message', 'text': '[]'}):
            with self.assertRaises(WebSocketError):
                self.session._event(self.payload({'type': 'timeline', 'provider': 'pi', 'item': item}))
        self.assertTrue(self.session.events.empty())

    async def test_reconnect_replays_every_business_delta_across_before_pages(self):
        class FakeHistorySession:
            def __init__(self, replies):
                self.replies = iter(replies)
                self.requests = []
                self.closed = False

            async def request(self, request):
                self.requests.append(request)
                return next(self.replies)

            async def close(self):
                self.closed = True

        rows = [
            {'item': {'type': 'assistant_message', 'text': json.dumps(
                {'agent': 0, 'seq': seq, 'payload': 'x' * 128})}}
            for seq in (2, 3)
        ]
        replies = [
            {'agentIds': ['agent-0']},
            {'entries': rows, 'hasOlder': True,
             'startCursor': {'epoch': 'e1', 'seq': 2}},
            {'entries': [
                {'item': {'type': 'user_message', 'text': 'bench-stream:0'}},
                {'item': {'type': 'assistant_message', 'text': json.dumps(
                    {'agent': 0, 'seq': 1, 'payload': 'x' * 128})}},
            ], 'hasOlder': False, 'startCursor': {'epoch': 'e1', 'seq': 1}},
        ]
        session = FakeHistorySession(replies)
        target = ReleaseTarget('rust')
        target.config = BenchConfig.quick()
        target.agent_ids = ['agent-0']
        target.endpoint, target.token = 'ws://127.0.0.1:12345', 'temporary'
        with patch('benchlib.release.StreamingSession.connect', new=AsyncMock(return_value=session)):
            report = await target.verify_reconnect_history({'final_source_emitted': {'0': 3}})
        self.assertTrue(report['passed'])
        self.assertEqual(report['business_deltas'], 3)
        self.assertEqual(session.requests[2]['cursor'], {'epoch': 'e1', 'seq': 2})
        self.assertTrue(session.closed)
        # Sorting the business records would incorrectly accept this replay.
        rows.reverse()
        session = FakeHistorySession(replies)
        with patch('benchlib.release.StreamingSession.connect', new=AsyncMock(return_value=session)):
            with self.assertRaisesRegex(WebSocketError, 'reconnect_history_incomplete'):
                await target.verify_reconnect_history({'final_source_emitted': {'0': 3}})
        self.assertTrue(session.closed)

    async def test_start_requires_ten_distinct_prompted_processes(self):
        target = ReleaseTarget('node')
        target.config = BenchConfig.quick()
        with tempfile.TemporaryDirectory() as root:
            target.root = Path(root)
            rows = [{'kind': 'prompt', 'pid': 123, 'agent': a} for a in range(10)]
            (target.root / 'peer-processes.jsonl').write_text(
                ''.join(json.dumps(row) + '\n' for row in rows))
            with self.assertRaisesRegex(WebSocketError, 'active_provider_count_mismatch'):
                await target.begin_streams()
            self.assertFalse((target.root / 'stream-epoch').exists())

    async def test_stream_epoch_is_published_only_after_sources_are_ready(self):
        target = ReleaseTarget('rust')
        target.config = BenchConfig.quick()
        with tempfile.TemporaryDirectory() as root:
            target.root = Path(root)
            rows = [{'kind': kind, 'pid': 1000 + a, 'agent': a}
                    for a in range(target.config.agents) for kind in ('spawn', 'prompt')]
            (target.root / 'peer-processes.jsonl').write_text(
                ''.join(json.dumps(row) + '\n' for row in rows))
            gate = target.root / 'stream-epoch'
            target.source_diagnostics = lambda: {
                str(agent): {'healthy': True, 'phase': 'waiting'}
                for agent in range(target.config.agents)
            }
            with patch('benchlib.release.time.monotonic', return_value=123.0):
                await target.begin_streams()
            self.assertEqual(float(gate.read_text()), 123.1)
            self.assertEqual(target.peer_pids, list(range(1000, 1010)))
            self.assertEqual(target.stage, 'first_events')


class ContentValidationTests(unittest.TestCase):
    def test_logs_validate_record_payload_sequence_and_agent(self):
        rows = [{'type': 'assistant_message', 'text': json.dumps(
            {'agent': 2, 'seq': seq, 'payload': 'x' * 128})} for seq in (8, 9)]
        validate_timeline_items(rows, 2, 128)
        for corrupted in ([rows[1], rows[0]], [rows[0], rows[0]]):
            with self.assertRaises(WebSocketError):
                validate_timeline_items(corrupted, 2, 128)
        with self.assertRaises(WebSocketError):
            validate_timeline_items(rows, 3, 128)
        with self.assertRaises(WebSocketError):
            validate_timeline_items(rows, 2, 64)

    def test_parseable_wrong_cli_and_rpc_contents_fail(self):
        for operation, value in (('inspect', {'Id': 'other'}), ('logs', {'agentId': 'owned', 'items': []}),
                                 ('project_ls', [{}]), ('workspace_ls', [])):
            with self.assertRaises(WebSocketError):
                validate_load_cli(operation, value, 'owned')
        with self.assertRaises(WebSocketError):
            validate_load_rpc('logs', {'agentId': 'owned', 'entries': [{'item': {'type': 'plugin'}}]}, 'owned')
