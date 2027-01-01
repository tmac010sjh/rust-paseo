"""A public host list refusal, a completed rendering and a dual action serve different purposes."""
from copy import deepcopy
from hashlib import sha256
import os
import unittest

from scripts.product_cases.extensions import cli_peer, host_actions, profiles, test_host_list_public as public
from scripts.product_cases.extensions.test_host_actions import check_hosts
from scripts.product_cases.extensions.test_ledger import host_rows
import extension_lists


def rehash(row, **patch):
    changed = dict(row, **patch)
    del changed['evidence_sha256']
    return dict(changed, evidence_sha256=extension_lists.digest(changed))


def rendered(cases, actions):
    rows = []
    for meta, _, outputs in cases:
        action, = [r for r in actions if r['path'] == 'host.ls' and r['step'] == meta['scenario']]
        rust = action['rust']
        row = dict(meta, stdout_sha256=rust['stdout'], stderr_sha256=rust['stderr'], exit_code=rust['exit'],
                   trace=[event['type'] for event in rust['trace'][2:]], unchanged=True)
        row['assertion_ok'] = extension_lists.valid(row, outputs)
        rows.append(dict(row, evidence_sha256=extension_lists.digest(row)))
    return rows


class HostListPair(unittest.TestCase):
    def test_another_failing_json_output_is_still_drift(self):
        controls = public.expected_rejections()
        cases = cli_peer._list_cases()
        actions = host_rows(profiles.VERSION)
        rows = rendered(cases, actions)
        other = rehash(rows[1], stdout_sha256=sha256(b'[]\n').hexdigest())
        changed = [rows[0], other]
        # Both JSON outputs miss the public expectation. The public verdict alone cannot distinguish them.
        self.assertIs(other['assertion_ok'], False)
        extension_lists.check_rendering(changed, cases)
        public.check_public_list(controls)
        with self.assertRaisesRegex(ValueError, 'host list'):
            public.check_list_renderings(controls, changed, actions)

    def test_joint_replacement_cannot_hide_a_changed_summary_or_directory(self):
        controls = public.expected_rejections()
        cases = cli_peer._list_cases()
        for change in ('shortened', 'dir-other-owner', 'dir-public-owned', 'dir-public', 'extra'):
            actions = host_rows(profiles.VERSION)
            listing = {r['step']: r for r in actions if r['path'] == 'host.ls'}
            for side in ('node', 'rust'):
                receipt = listing['json'][side]
                if change == 'shortened':
                    receipt['stdout'] = sha256(b'[]\n').hexdigest()
                elif change == 'extra':
                    receipt['trace'].append(dict(type='unexpected', sha256=profiles.catalog.digest('extra')))
                else:
                    receipt['trace'][-1] = listing[change][side]['trace'][-1]
            rows = rendered(cases, actions)
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'host list'):
                public.check_list_renderings(controls, rows, actions)

    def test_pair_requires_original_sources_and_current_dual_actions(self):
        controls = public.expected_rejections()
        cases = cli_peer._list_cases()
        actions = host_rows(profiles.VERSION)
        rows = rendered(cases, actions)
        public.check_list_renderings(controls, rows, actions)
        table, data = rows
        for change, changed in (
            ('missing', [table]), ('duplicate', [table, data, data]), ('order', rows[::-1]),
            ('assertion', [table, rehash(data, assertion_ok=True)]),
            ('arguments', [table, rehash(data, args=['host', 'ls', '--json'])]),
            ('type', [rehash(table, exit_code=False), data]),
            ('files', [table, rehash(data, unchanged=1)]),
            ('extra-event', [table, rehash(data, trace=[*data['trace'], 'unexpected'])]),
            ('stderr', [table, rehash(data, stderr_sha256=controls[1]['stderr_sha256'])]),
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                public.check_list_renderings(controls, changed, actions)
        for change, altered in (('legacy', host_rows(profiles.LEGACY_VERSION)), ('duplicate', actions * 2)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                public.check_list_renderings(controls, rows, altered)
        for step, side, field, value in (
            ('hello-public', 'rust', 'stderr', controls[0]['stderr_sha256']),
            ('dir-public', 'node', 'stdout', data['stdout_sha256']),
            ('dir-public-owned', 'node', 'stdout', data['stdout_sha256']),
            ('default', 'node', 'stdout', table['stdout_sha256']),
            ('json', 'rust', 'stdout', table['stdout_sha256']),
            ('json', 'node', 'stdout', table['stdout_sha256']),
        ):
            altered = deepcopy(actions)
            item, = [r for r in altered if r['step'] == step]
            item[side][field] = value
            with self.subTest(step=step, side=side), self.assertRaises(ValueError):
                public.check_list_renderings(controls, rows, altered)

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_public_controls_and_completed_directory_on_same_cli(self):
        binary = os.environ['RP13L_TEST_CLI']
        controls = cli_peer.public_list_rejections(binary)
        cases = cli_peer._list_cases()
        rows = [cli_peer.render(binary, *case) for case in cases]
        extension_lists.check_rendering(rows, cases)
        self.assertEqual([r['assertion_ok'] for r in rows], [True, False])
        oracle, _ = profiles.verify_sources(profiles.read(profiles.CATALOG / 'snapshot.json'))
        actions = host_actions.execute(profiles.VERSION, {'oracle': oracle}, binary)
        check_hosts(profiles.VERSION, actions)
        public.check_list_renderings(controls, rows, actions)
