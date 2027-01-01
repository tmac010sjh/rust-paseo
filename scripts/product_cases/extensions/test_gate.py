"""A green-looking subset or a re-labelled check must never prove parity."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import bindings, companions, profiles, review


class Gate(unittest.TestCase):
    def test_no_profiles_or_stale_replay(self):
        report = dict(tui=dict(case_id='rp13l.extensions.tui.replay.r1', replay=True,
                              cli_exposed=False, clean=True), unbound_incidents={},
                      extensions=dict(failed=[], unimplemented=[]), profiles={})
        with self.assertRaises(ValueError):
            bindings.unresolved(report)
        report['tui']['replay'] = 1
        with self.assertRaises(ValueError):
            bindings.unresolved(report)

    def test_swapped_approved_test_names(self):
        data = profiles.read(profiles.HERE / 'decisions.json')
        a, b = (data['candidates'][name] for name in ('doctor', 'force'))
        a['regression'], b['regression'] = b['regression'], a['regression']
        with self.assertRaises(ValueError):
            review.check_decisions(data)

    def test_mcp_wrong_or_missing_call(self):
        rows = [dict(id=1, method='initialize', ok=True), dict(id=2, method='tools/list', ok=True,
                tools=[['list_schedules','a'*64]])]
        for idx, call in enumerate(('list_terminals','list_schedules','inspect_schedule','list_schedules'), 3):
            row = dict(id=idx, method='tools/call', call=call, ok=idx != 5)
            if call == 'list_schedules':
                row['hasSeed'] = True
            rows.append(row)
        companions.operations(rows, reference=False)
        for index, change in [(0, {'id': True}), (1, {'tools': []}), (4, {'call':'other'}),
                              (5, {'id':5}), (5, {'method':'other'})]:
            wrong = deepcopy(rows)
            wrong[index].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                companions.operations(wrong, reference=False)
        with self.assertRaises(ValueError):
            companions.operations(rows[:-1], reference=False)

    def test_mcp_reference_needs_seed_and_rejection(self):
        rows = [dict(id=1, method='initialize', ok=True), dict(method='notifications/initialized',status=202),
                dict(id=2,method='tools/list',ok=True,tools=[['list_schedules','a'*64]])]
        for idx, name in enumerate(('list_terminals','list_schedules','inspect_schedule','list_schedules'), 3):
            rows.append(dict(id=idx, method='tools/call', call=name, ok=idx != 5, hasSeed=True))
        companions.operations(rows, reference=True)
        for idx, field, value in [(4,'hasSeed',False),(5,'ok',True),(6,'hasSeed',False)]:
            wrong = deepcopy(rows)
            wrong[idx][field] = value
            with self.assertRaises(ValueError):
                companions.operations(wrong, reference=True)

    def test_reassigned_scope_witness_or_source(self):
        original = profiles.read(profiles.HERE / 'decisions.json')
        for a, b, field in [('plugins','speech','witness'), ('opencode','omp','node'),
                            ('browser-tools','dictation','rust')]:
            cuts = (data := deepcopy(original))['cuts']
            cuts[a][field], cuts[b][field] = cuts[b][field], cuts[a][field]
            with self.subTest(field=field), self.assertRaises(ValueError):
                review.check_decisions(data)

    def test_browser_reference_never_counts_as_a_dual_case(self):
        for prefix in ('', 'legacy:'):
            owner = prefix + 'ws:session.out:browser.automation.execute.request'
            related = prefix + 'ws:session.in:browser.automation.execute.response'
            item = dict(behavior_id=owner, cases=[], reference_cases=[
                dict(case_id='reference', related=[related], behavior_id=owner)])
            _, dual, references = review.index_plan([item])
            for key in (owner, related):
                self.assertEqual(dual[key], [])
                self.assertEqual(references[key], ['reference'])
