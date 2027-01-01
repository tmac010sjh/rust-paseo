"""Exercise the existing queue render cases without granting other actions the capability."""
import os
import unittest

from scripts.product_cases.extensions import action_peer, cli_peer, send_render
from scripts.product_cases.extensions.test_send_contract import check_sends
import extension_actions
import extension_lists


def send_cases():
    return [case for case in extension_actions.cases() if case[0]['behavior_id'] == 'rust:cli:agent.send']


class QueueContract(unittest.TestCase):
    def test_only_extend_the_reviewed_server_info(self):
        public = dict(status='server_info', protocolVersion=1, version='0.21.0')
        status = cli_peer.queue_payload('status', dict(public), None)
        self.assertEqual(status, dict(public, features=dict(nonAgentMessageQueue=True)))
        self.assertIs(status['features']['nonAgentMessageQueue'], True)
        for patch in (dict(protocolVersion=True), dict(features=dict(nonAgentMessageQueue=False))):
            with self.assertRaises(ValueError):
                cli_peer.queue_payload('status', dict(public, **patch), None)

    def test_receipt_echoes_the_current_send_only(self):
        _, calls, _ = send_cases()[0]
        request, (kind, fields) = calls[1]
        _, refused, _ = next(case for case in send_cases() if case[0]['scenario'] == 'refused')
        error, data = refused[1][1]
        for n in (1, 2):
            key = f'cli-{n}-2'
            mid = f'00000000-0000-4000-8000-{n:012d}'
            message = dict(request, requestId=key, messageId=mid)
            receipt = cli_peer.queue_payload(kind, dict(fields, requestId=key), message)
            self.assertIs(receipt['accepted'], True)
            self.assertEqual(receipt, dict(fields, requestId=key, accepted=True,
                                          agentId=extension_actions.AGENT, messageId=mid))
            with self.assertRaises(ValueError):
                cli_peer.queue_payload(kind, dict(fields, requestId='stale'), message)
            payload = dict(data, requestId=key)
            self.assertEqual(cli_peer.queue_payload(error, dict(payload), message), payload)

    def test_short_target_gets_the_same_canonical_receipt(self):
        _, calls, _ = send_cases()[0]
        request, (kind, fields) = calls[-1]
        message = dict(request, agentId='abcdeff', requestId='req', messageId='00000000-0000-4000-8000-000000000001')
        payload = dict(fields, requestId='req')
        self.assertEqual(cli_peer.queue_payload(kind, payload, message),
                         dict(payload, accepted=True, agentId=extension_actions.AGENT, messageId=message['messageId']))
        with self.assertRaises(ValueError):
            cli_peer.queue_payload(kind, payload, dict(message, agentId='other'))

    def test_only_explicit_user_queue_gets_a_receipt(self):
        _, calls, _ = send_cases()[0]
        request, (kind, fields) = calls[1]
        self.assertIs(cli_peer.is_queue(calls), True)
        self.assertIs(cli_peer.is_queue(calls[:1]), False)
        for patch in (dict(activeTurnBehavior='steer'), dict(sourceAgentId='agent'),
                      dict(messageId='fixed'), dict(agentId='other')):
            with self.assertRaises(ValueError):
                cli_peer.is_queue([calls[0], (dict(request, **patch), (kind, fields))])
        for patch in (dict(accepted=False), dict(agentId='other'), dict(messageId='unbound')):
            with self.assertRaises(ValueError):
                cli_peer.is_queue([calls[0], (request, (kind, dict(fields, **patch)))])


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class SendRender(unittest.TestCase):
    def test_dual_send_receipts(self):
        for version in ('0.21.0', '0.18.2'):
            batch = send_render.execute(version, os.environ['RP13L_TEST_CLI'])
            check_sends(version, batch['rows'])
            for row in batch['rows']:
                self.assertIs(row['rust']['output_matches_public'], True)
                self.assertIs(row['node']['output_matches_public'], row['scenario'] in ('quiet', 'short-quiet'))
                self.assertIn('trace', row['differences'])

    def test_queue_rendering(self):
        cases = send_cases()
        self.assertEqual(len(cases), 12)
        rows = []
        for case in cases:
            row = cli_peer.render(os.environ['RP13L_TEST_CLI'], *case)
            rows.append(row)
            self.assertIs(row['unchanged'], True, row['case_id'])
            self.assertEqual(row['exit_code'], int(row['scenario'] == 'refused'), row['case_id'])
            self.assertIs(row['assertion_ok'], True, row['case_id'])
        extension_lists.check_rendering(rows, cases)

    def test_missing_queue_capability_still_blocks(self):
        row = cli_peer.public_send_rejection(os.environ['RP13L_TEST_CLI'])
        self.assertEqual(row['trace'], ['fetch_agent_request', 'fetch_agent_response'])
        for patch in (dict(exit_code=True), dict(trace=[]), dict(unchanged=False),
                      dict(stderr_sha256=action_peer.fingerprint(b''))):
            with self.assertRaises(ValueError):
                cli_peer.check_send_rejection(dict(row, **patch))
