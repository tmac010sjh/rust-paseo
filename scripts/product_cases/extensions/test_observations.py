"""A stale observation freeze must fail before it can launch the expensive plan."""
from copy import deepcopy
import os
import unittest

from scripts.product_cases.extensions import audit, cli_peer, ledger, profiles, regression, review
from scripts.product_cases.extensions import render_history


def expected_failures():
    prefix = 'rp13b.extensions.cli.'
    failures = [prefix + 'host.ls.render-' + step + '.r1'
                for step in ('json', 'yaml', 'override', 'recovered')]
    failures.extend(prefix + 'host.' + action + '.action-' + step + '.r1'
                    for action in ('add', 'inspect', 'disable', 'enable', 'update', 'rm')
                    for step in ('default', 'table', 'alias', 'json', 'yaml', 'override',
                                 'no-headers', 'no-color', 'recovered'))
    failures.append(prefix + 'agent.stop.action-refused.r1')
    return failures


class Observations(unittest.TestCase):
    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_current_and_historical_controls_are_independent(self):
        import extension_actions
        import extension_lists

        binary = os.environ['RP13L_TEST_CLI']
        cases = [case for case in (*extension_lists.cases(), *extension_actions.cases())
                 if case[0]['args'][0] == 'host' or case[0]['case_id'] == regression.STOP
                 or case[0]['behavior_id'] == 'rust:cli:agent.send']
        self.assertEqual(len(cases), 97)
        before = ledger.digest(cases)
        self.assertEqual(len(regression.expected_failures()), 59)
        render_history.check_current()
        rows = [extension_lists.probe(binary, *case) for case in cases]
        extension_lists.check_rendering(rows, cases)
        self.assertEqual([r['case_id'] for r in rows if r['assertion_ok'] is not True], [])
        self.assertEqual(ledger.digest(cases), before)

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_reordered_stop_with_matching_failure_list(self):
        binary = os.environ['RP13L_TEST_CLI']
        cases = [*render_history.list_cases(), *render_history.action_cases()]
        hosts = [cli_peer.render(binary, *case) for case in cases if case[0]['args'][0] == 'host']
        stop, = [case for case in cases if case[0]['case_id'] == regression.STOP]
        refusal, stderr = regression.stop(binary, *stop)

        # Only the rendering and refusal slice, never a full execution report.
        def project(rows):
            failed = [row['case_id'] for row in rows if not row['assertion_ok']]
            return regression.fingerprint(dict(results=rows, failed=failed, stop_stderr_sha256=stderr,
                                               unimplemented=[], inventory={}))

        ordered = project([*hosts, refusal])
        self.assertEqual(ordered['count'], 85)
        self.assertEqual(ordered['failed'], expected_failures())
        with self.assertRaisesRegex(ValueError, 'reordered'):
            project([refusal, *hosts])

    def test_host_rendering_and_stop_failure_order(self):
        prefix = 'rp13b.extensions.cli.'
        failures = expected_failures()
        # Rebuild the public host contracts without treating them as live receipts.
        displays = regression.host_displays()
        different = []
        for meta, calls, outputs in (*render_history.list_cases(), *render_history.action_cases()):
            if meta['args'][0] != 'host':
                continue
            code, out, err = outputs
            trace = [name for request, (reply, _) in calls for name in (request['type'], reply)]
            public = dict(meta, exit_code=code, stdout_sha256=out, stderr_sha256=err,
                          trace=trace, unchanged=True, assertion_ok=True)
            if displays[meta['case_id']] != ledger.digest(public):
                different.append(meta['case_id'])
        self.assertEqual(len(displays), 84)
        reviewed = [*different, regression.STOP]
        self.assertEqual(reviewed, failures)
        data = audit.observations()
        record = data[profiles.VERSION]['extensions']
        with self.subTest(label='pin'):
            self.assertEqual(record['failed'], reviewed)
        for label, changed in [('previous', failures[-1:]), ('no-stop', failures[:-1]),
                               ('substitution', [prefix + 'host.ls.render-quiet.r1', *failures[1:]]),
                               ('extra', [*failures, prefix + 'host.ls.render-quiet.r1']),
                               ('host-order', [failures[1], failures[0], *failures[2:]]),
                               ('duplicate', [failures[1], *failures[1:]]), ('order', failures[::-1])]:
            with self.subTest(label=label), self.assertRaisesRegex(ValueError, 'unreviewed ledger drift'):
                ledger.verify(reviewed, changed)
            record['failed'] = changed
            with self.subTest(preflight=label), self.assertRaisesRegex(ValueError, 'regression failures'):
                ledger.check_observations(data)

    def test_all_planned_boot_controls_are_frozen(self):
        data = audit.observations()
        for version in review.VERSIONS:
            groups = data[version]['groups']
            self.assertIn('availability', groups)
            self.assertIn('session.3.greeting', groups['observation']['shared'])
            self.assertIn('sdk.config.3', groups['observation']['changed'])
            self.assertIn('sdk.providers.3', groups['observation']['changed'])
            self.assertIn('3.sdk:mcp.enabled', groups['config-value']['changed'])
            self.assertEqual('3.wire:mcp.injectIntoAgents' in groups['config-value']['changed'],
                             version == profiles.VERSION)

    def test_replaced_observation_and_missing_provider_layer(self):
        original = audit.observations()
        for version in review.VERSIONS:
            for surface, key in [('observation','session.3.greeting'), ('availability','2.wire:pi'),
                                 ('config-value','1.sdk:mcp.enabled'), ('sequence','sdk.config.3'),
                                 ('mcp-http',None)]:
                changed = deepcopy(original)
                group = changed[version]['groups'][surface]
                names = next(value for k, value in group.items() if k != 'sha256' and (not key or key in value))
                if surface == 'availability':
                    for values in (v for k,v in group.items() if k != 'sha256'):
                        values[:] = [x for x in values if not x.startswith('2.wire:')]
                else:
                    names[names.index(key) if key else 0] = 'unexpected'
                with self.subTest(version=version, surface=surface), self.assertRaises(ValueError):
                    ledger.check_observations(changed)

    def test_public_driver_inputs_are_bound(self):
        inputs = ledger.inputs()
        for key in ('run.py', 'common/process.py', 'common/sdk.mjs', 'common/reverse.py'):
            self.assertEqual(inputs['drivers'][key], profiles.file_hash(profiles.HERE.parent / key))

    def test_missing_evidence_or_duplicate_direction(self):
        original = audit.observations()
        for path in [('extensions',), ('extensions','evidence'), ('tui',), ('mcp',), ('cases',),
                     ('groups','capability'), ('groups','member'), ('groups','mcp-live')]:
            changed = deepcopy(original)
            value = changed[profiles.VERSION]
            for key in path[:-1]:
                value = value[key]
            del value[path[-1]]
            with self.subTest(path=path), self.assertRaises(ValueError):
                ledger.check_observations(changed)
        group = original[profiles.VERSION]['groups']['observation']
        group['changed'].append(group['shared'][0])
        with self.assertRaises(ValueError):
            ledger.check_observations(original)
