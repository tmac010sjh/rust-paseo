"""Mutate only the observations of real full-ID prompt-file journeys."""
from copy import deepcopy
import os
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import profiles, send_history
from cli_config import encode, fingerprint


def check_rejection(row):
    """The receipt says accepted=false. Both clients must preserve the fixture reason."""
    reason = 'Fixture refused message'
    for side, code, message in (
        ('node', 'SEND_FAILED', 'Failed to send message: ' + reason),
        ('rust', 'DAEMON_REQUEST_FAILED', reason),
    ):
        result = row[side]
        error = encode(dict(error=dict(code=code, message=message)))
        if (type(result['exit_code']) is not int or result['exit_code'] != 1
                or result['stdout_sha256'] != fingerprint(b'') or result['stderr_sha256'] != fingerprint(error)):
            raise ValueError('unreviewed prompt-file rejection: ' + side)


def check_history(cases, dual):
    """Recount from the public plan and observations, independent of the gate's expected rows."""
    run = profiles.run
    version = dual['upstream_version']
    legacy = version == profiles.LEGACY_VERSION
    if (version not in (profiles.VERSION, profiles.LEGACY_VERSION)
            or dual['snapshot_sha256'] != (run.LEGACY_SHA256 if legacy else run.SNAPSHOT_SHA256)):
        raise ValueError('unknown prompt-file snapshot')
    run.prompt_file.check_batch(cases, legacy)
    rows = run.dispatch.checked_batch(cases, (r for r in dual['results'] if r['driver'] == 'cli-send'))
    run.prompt_file.check_history(cases, rows, legacy)
    if len(rows) != 8:
        raise ValueError('missing prompt-file steps')
    hello = run.digest(dict(type='hello', clientId='rust-cli-$pid', clientType='cli', protocolVersion=1,
                            capabilities=dict(selective_agent_timeline=True, owned_subscriptions=True,
                                              agent_active_turn_behaviors=True)))
    mismatch = False
    for case, row in zip(cases, rows, strict=True):
        node, rust = row['node'], row['rust']
        differences = run.differences(node, rust, case)
        if (row['differences'] != differences or row['status'] != ('different' if differences else 'matched')
                or not node['assertion_ok']):
            raise ValueError('incorrect prompt-file verdict')
        mismatch |= bool(differences)
        # Node's public assertion binds the file bytes, receipt and identity transitions.
        shared = ('sent_bytes', 'text_sha256', 'receipt_sha256', 'closed', 'unchanged', 'exit_code')
        args = case['args']
        request = dict(type='send_agent_message_request', agentId=args[3], requestId='cli-$pid-2',
                       messageId='$message', text=run.prompt_file.prompt(case).decode())
        if '--behavior' in args:
            request['activeTurnBehavior'] = args[args.index('--behavior') + 1]
        if (any(rust[key] != node[key] for key in shared)
                or rust['hello_sha256'] != hello or rust['request_sha256'] != run.digest(request)
                or rust['sequence'] != ['fetch_agent_request', 'send_agent_message_request']
                or rust['client_before'] != 'absent' or rust['client_after'] != 'absent'
                or rust['client_change'] != 'same' or rust['valid_ids'] is not False):
            raise ValueError('unexpected prompt-file delivery or identity')
        if case['scenario'] == 'prompt-file-refused':
            check_rejection(row)
            continue
        target = args[3]
        if case['scenario'] == 'prompt-file-queued':
            expected = dict(agentId=target, status='queued', message='已排队，等待当前轮次结束',
                            activeTurnBehavior='queue')
        else:
            expected = dict(agentId=target, status='sent', message='Message sent, not waiting for completion')
        if rust['stdout_sha256'] != fingerprint(encode(expected)) or rust['stderr_sha256'] != fingerprint(b''):
            raise ValueError('unexpected prompt-file success output')
    return mismatch


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class SendHistory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.batches = {}
        plans, _ = profiles.profiles()
        run = profiles.run
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version, profile in plans.items():
                items = [dict(item, cases=group) for item in profile['plan']
                         if (group := [c for c in item['cases'] if c.get('driver') == 'cli-send'])]
                cases = [c for item in items for c in item['cases']]
                legacy = version == profiles.LEGACY_VERSION
                run.prompt_file.check_batch(cases, legacy)
                rows = run.run_cli_send(cases, cli.path, profile['oracle'])
                dual = run.summarize(items, 'all', dict(sha256=cli.sha256), rows, focused=True, legacy=legacy)
                cls.batches[version] = items, cases, dual

    def test_rejection_cannot_change_behind_the_same_difference(self):
        for version, (_, cases, dual) in self.batches.items():
            with self.subTest(version=version):
                case, row = cases[6], dual['results'][6]
                self.assertEqual(case['scenario'], 'prompt-file-refused')
                check_rejection(row)
                self.assertIn('stderr_sha256', row['differences'])
                for code, message in [('WRONG', 'Fixture refused message'), ('DAEMON_REQUEST_FAILED', 'Changed')]:
                    changed = deepcopy(row)
                    error = encode(dict(error=dict(code=code, message=message)))
                    changed['rust']['stderr_sha256'] = fingerprint(error)
                    self.assertEqual(row['differences'], profiles.run.differences(row['node'], changed['rust'], case))
                    with self.assertRaisesRegex(ValueError, 'rejection: rust'):
                        check_rejection(changed)

    def test_recount_detects_new_errors_and_wrong_recovery_target(self):
        from scripts.product_cases.extensions.test_recount import dual_reasons
        for version, (items, cases, dual) in self.batches.items():
            self.assertTrue(send_history.blocked(version, dual))
            self.assertIn('prompt-file-difference', dual_reasons(items, dual))
            target = cases[7]['args'][3]
            other = target[:-1] + ('1' if target.endswith('0') else '0')
            sent = dict(status='sent', message='Message sent, not waiting for completion')
            for index, field, data in (
                (6, 'stderr_sha256', dict(error=dict(code='DAEMON_REQUEST_FAILED', message='Changed'))),
                (7, 'stdout_sha256', dict(sent, agentId='0000001')),
                (7, 'stdout_sha256', dict(sent, agentId=target[:7])),
                (7, 'stdout_sha256', dict(sent, agentId=other)),
                (5, 'stdout_sha256', dict(agentId=target[:7], status='queued',
                                          message='已排队，等待当前轮次结束', activeTurnBehavior='queue')),
            ):
                with self.subTest(version=version, field=field):
                    changed = deepcopy(dual)
                    row = changed['results'][index]
                    row['rust'][field] = fingerprint(encode(data))
                    delta = profiles.run.differences(row['node'], row['rust'], cases[index])
                    # Recompute the comparison so the independent output check
                    # must reject a wrong ID even when both verdicts say different.
                    self.assertTrue(delta)
                    row['differences'] = delta
                    with self.assertRaises(ValueError):
                        send_history.blocked(version, changed)
                    with self.assertRaises(ValueError):
                        dual_reasons(items, changed)

    def test_incomplete_or_relabelled_history(self):
        for version, (_, cases, dual) in self.batches.items():
            rows = dual['results']
            other, = [d for v, (_, _, d) in self.batches.items() if v != version]
            stale = dict(dual, snapshot_sha256=other['snapshot_sha256'])
            with self.assertRaises(ValueError):
                send_history.blocked(version, stale)
            with self.assertRaises(ValueError):
                check_history(cases, stale)
            for invalid in ([], rows[:-1], rows[::-1], rows + [rows[-1]], other['results']):
                with self.subTest(version=version, size=len(invalid)):
                    changed = dict(dual, results=invalid)
                    with self.assertRaises(ValueError):
                        send_history.blocked(version, changed)
                    with self.assertRaises(ValueError):
                        check_history(cases, changed)
            for side, field, value in (
                ('node', 'client_change', 'replaced'), ('rust', 'unchanged', 1),
                ('rust', 'sequence', rows[-1]['rust']['sequence'] + ['extra']),
                ('rust', 'receipt_sha256', rows[-2]['rust']['receipt_sha256']),
                ('rust', 'hello_sha256', '0' * 64),
                ('rust', 'request_sha256', rows[5]['rust']['request_sha256']),
            ):
                with self.subTest(version=version, field=field):
                    changed = deepcopy(dual)
                    changed['results'][-1][side][field] = value
                    with self.assertRaises(ValueError):
                        send_history.blocked(version, changed)
                    with self.assertRaises(ValueError):
                        check_history(cases, changed)
