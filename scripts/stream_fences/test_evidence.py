"""Evidence failures which must not be hidden by equal final counters."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.integrity import StreamIntegrity
from benchlib.model import BenchConfig
from stream_fences.evidence import Evidence, Mismatch, stopped_seq


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        integrity = StreamIntegrity(BenchConfig(agents=1, connections=1, payload_bytes=1))
        self.lane = Evidence(0, 'agent-id', 3, 'private-marker', integrity)
        self.lane.canonical(self.page(0))
        self.lane.subscription = 'subscription-id'
        self.lane.report['phase'] = 'input_stopped'

    def row(self, seq, **changes):
        item = {'type': 'user_message', 'text': 'bench-stream:0'}
        if seq:
            data = {'agent': 0, 'seq': seq, 'payload': 'x'}
            if seq == 3:
                data['fence'] = self.lane.marker
            data.update(changes)
            item = {'type': 'assistant_message', 'text': json.dumps(data),
                    'messageId': f'bench-0-{seq}'}
        return {'turnId': 'turn', 'provider': 'pi', 'item': item}

    def page(self, count):
        return {
            'agentId': self.lane.agent_id, 'direction': 'tail', 'projection': 'canonical',
            'epoch': 'epoch', 'reset': False, 'gap': False, 'staleCursor': False,
            'hasOlder': False, 'hasNewer': False, 'window': {'maxSeq': count + 1},
            'startCursor': {'epoch': 'epoch', 'seq': 1},
            'endCursor': {'epoch': 'epoch', 'seq': count + 1},
            'entries': [dict(self.row(i), seqStart=i + 1, seqEnd=i + 1)
                        for i in range(count + 1)],
        }

    def live(self, seq, **changes):
        event = (dict(self.row(seq, **changes), type='timeline') if seq else
                 {'type': 'turn_completed', 'turnId': 'turn', 'provider': 'pi'})
        return {'agentId': self.lane.agent_id, 'subscriptionId': self.lane.subscription,
                'epoch': 'epoch', 'seq': seq + 1, 'event': event}

    def test_stop_is_not_a_periodic_count(self):
        state = dict(agent=0, pid=42, phase='stopped', emitted=3, thread_alive=False,
                     error_code=None)
        self.assertEqual(stopped_seq(state, 0, 42, 3), 3)
        active = dict(state, phase='emitting', thread_alive=True)
        self.assertIsNone(stopped_seq(active, 0, 42, 3))
        for change in (dict(pid=43), dict(agent=False), dict(phase='failed'),
                       dict(emitted=2), dict(thread_alive=True), dict(error_code='failed')):
            with self.subTest(change=change), self.assertRaises(Mismatch):
                stopped_seq(dict(state, **change), 0, 42, 3)

    def test_first_lag_survives_write_and_drain(self):
        lane = self.lane
        lane.receive(self.live(1))
        lane.record('input_stopped', 3, lane.canonical(self.page(2)))
        lane.record('write_complete', 3, lane.canonical(self.page(3)))
        for seq in (2, 3, 0):
            lane.receive(self.live(seq))
        lane.record('subscription_drained', 3, lane.canonical(self.page(3)))
        self.assertEqual(lane.report['first_divergence'], {
            'stage': 'input_stopped', 'layer': 'peer_to_durable', 'first_seq': 3, 'delta': 1})
        self.assertEqual(lane.report['first_by_layer']['durable_to_client'], {
            'stage': 'input_stopped', 'layer': 'durable_to_client', 'first_seq': 2, 'delta': 1})
        stages = lane.report['stages']
        self.assertEqual(stages['write_complete']['durable_to_client'], 2)
        self.assertEqual(stages['subscription_drained']['durable_to_client'], 0)
        self.assertNotIn('private-marker', json.dumps(lane.report))

    def test_subscriber_lag_is_not_closure(self):
        self.lane.receive(self.live(1))
        self.lane.record('write_complete', 3, 4)
        self.assertEqual(self.lane.report['first_divergence'], {
            'stage': 'write_complete', 'layer': 'durable_to_client', 'first_seq': 2, 'delta': 2})
        with self.assertRaisesRegex(Mismatch, 'premature_or_wrong_completion'):
            self.lane.receive(self.live(0))
        self.assertEqual(self.lane.report['first_divergence']['delta'], 2)

    def test_terminal_count_does_not_prove_completion(self):
        for seq in (1, 2, 3):
            self.lane.receive(self.live(seq))
        with self.assertRaisesRegex(Mismatch, 'subscription_not_drained'):
            self.lane.record('subscription_drained', 3, 4)
        self.lane.receive(self.live(0))
        with self.assertRaisesRegex(Mismatch, 'event_after_completion'):
            self.lane.receive(self.live(3))

    def test_bad_live_row_never_extends_prefix(self):
        lane = self.lane
        lane.receive(self.live(1))
        for payload in (self.live(1), self.live(3), self.live(2, agent=1),
                        self.live(2, fence=lane.marker), dict(self.live(2), epoch='old'),
                        dict(self.live(2), subscriptionId='other'), dict(self.live(2), agentId='other'),
                        dict(self.live(2), event=dict(self.row(1), type='timeline'))):
            with self.assertRaises(Mismatch):
                lane.receive(payload)
            self.assertEqual(lane.count, 1)
        self.assertEqual(lane.report['first_divergence']['first_seq'], 2)

    def test_wrong_final_marker_does_not_count_or_leak(self):
        for seq in (1, 2):
            self.lane.receive(self.live(seq))
        with self.assertRaisesRegex(Mismatch, 'missing_or_wrong_fence'):
            self.lane.receive(self.live(3, fence='wrong-private-marker'))
        self.assertEqual(self.lane.count, 2)
        self.assertFalse(self.lane.received_marker)
        self.assertNotIn('private-marker', json.dumps(self.lane.report))
        self.assertEqual(self.lane.report['first_divergence']['layer'], 'durable_to_client')

    def test_timeline_head_does_not_hide_gap(self):
        page = self.page(3)
        page['entries'][2] = page['entries'][1]
        with self.assertRaisesRegex(Mismatch, 'wrong_timeline_sequence'):
            self.lane.canonical(page)
        self.assertEqual(self.lane.report['first_divergence']['first_seq'], 2)

    def test_canonical_fence_does_not_prove_log_complete(self):
        page = self.page(3)
        self.assertEqual(self.lane.canonical(page), 4)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'timeline.jsonl'
            lines = [json.dumps(dict(self.row(i), seq=i + 1)) + '\n' for i in range(4)]
            path.write_text(''.join(lines))
            self.lane.verify_log(path, page)
            for broken in (lines[:-1], lines + lines[-1:], lines[:2] + lines[3:]):
                path.write_text(''.join(broken))
                with self.assertRaises(Mismatch):
                    self.lane.verify_log(path, page)
        self.assertEqual(self.lane.report['first_divergence']['first_seq'], 3)
        self.assertEqual(self.lane.report['first_divergence']['layer'], 'peer_to_durable')


if __name__ == '__main__':
    unittest.main()
