from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from scripts.product_cases.extensions import evidence, journey, review, profiles


def check_disk(test, receipt):
    receipt = {key: receipt[key] for key in ('disk', 'unchanged')}
    test.assertIs(evidence.disk_unchanged(receipt), receipt['unchanged'])
    for value in (not receipt['unchanged'], int(receipt['unchanged'])):
        with test.subTest(unchanged=value), test.assertRaises(ValueError):
            evidence.disk_unchanged(dict(receipt, unchanged=value))
    for name, checks in receipt['disk'].items():
        for flag in ('exact', 'private', 'untouched'):
            for change in ('missing', 'numeric'):
                altered = deepcopy(receipt)
                fields = altered['disk'][name]
                if change == 'missing':
                    del fields[flag]
                else:
                    fields[flag] = int(checks[flag])
                with test.subTest(file=name, flag=flag, change=change), test.assertRaises(ValueError):
                    evidence.disk_unchanged(altered)
        extra = {**receipt['disk'], name: dict(checks, unexpected=True)}
        with test.subTest(file=name, change='extra'), test.assertRaises(ValueError):
            evidence.disk_unchanged(dict(receipt, disk=extra))


class Review(unittest.TestCase):
    def test_rewritten_config_cannot_mask_an_extra_schedule(self):
        home = Path(self.enterContext(tempfile.TemporaryDirectory()))
        schedules = home / 'schedules'
        schedules.mkdir()
        seed, config = schedules / 'rp13l-paused.json', home / 'config.json'
        fixtures = {seed: b'{}', config: b'{}', home / 'index.html': journey.INDEX}
        for path, data in fixtures.items():
            path.write_bytes(data)
            path.chmod(0o600)
        before = {p: (p.stat().st_ino, p.stat().st_ctime_ns) for p in fixtures}
        clean = journey.disk_status(fixtures, before, seed)
        self.assertIs(clean['unchanged'], True)
        check_disk(self, clean)
        replacement = home / 'updated'
        replacement.write_bytes(fixtures[config])
        replacement.chmod(0o600)
        replacement.replace(config)
        changed = journey.disk_status(fixtures, before, seed)
        self.assertIs(changed['unchanged'], False)
        self.assertEqual(changed['disk']['config.json'], dict(exact=True, private=True, untouched=False))
        check_disk(self, changed)
        (schedules / 'unexpected.json').write_bytes(b'{}')
        with self.assertRaisesRegex(ValueError, 'schedule'):
            journey.disk_status(fixtures, before, seed)

    def test_no_blanket_approval_or_stale_case(self):
        original = profiles.read(profiles.HERE / 'decisions.json')
        review.check_decisions(original)
        for change in [{'decision': 'approved'}, {'switch': '*'}, {'regression': 'nonexistent'},
                       {'compatibility': 'missing'}, {'versions': ['0.18.2']}, {'owner': 'unknown'}]:
            data = deepcopy(original)
            data['candidates']['doctor'].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                review.check_decisions(data)
        with self.assertRaises(ValueError):
            review.check_decisions(dict(original, allow=['doctor']))

    def test_unmatched_capability_is_blocking(self):
        flag = dict(type='boolean', sha256=profiles.catalog.digest(True))
        node = {'old': flag}
        rust = {'old': flag, 'extra': flag}
        self.assertEqual(evidence.unproven(node, rust, set()), ['extra', 'old'])
        self.assertEqual(evidence.unproven(node, rust, {'extra','old'}), ['extra'])

    def test_event_order_missing_and_type_change(self):
        seq = ['in:a', 'raw:b', 'sdk:b']
        case = dict(sequence=seq, ok=True, count=1)
        for change in [{'sequence': seq + ['raw:extra']}, {'sequence': seq[::-1]},
                       {'ok': 1}, {'count': True}, {'new': None}]:
            self.assertTrue(evidence.delta(case, dict(case, **change)))
        self.assertTrue(evidence.delta(case, {'ok': True}))

    def test_response_members_and_errors_not_only_opaque_digest(self):
        base = dict(sequence=['in:q','raw:r','sdk:r'], digest='same',
                    members={'raw.1.payload.error':'null','result.error':'null'})
        case = dict(case_id=evidence.case_id('0.21.0','sdk.paused'), node=base)
        index = evidence.observed([case], 'node')
        self.assertEqual(index['member','sdk.paused:raw.1.payload.error'],'null')
        self.assertEqual(index['member','sdk.paused:result.error'],'null')
        changed = dict(case, node=dict(base, members={**base['members'],'raw.1.payload.new':'boolean'}))
        current = evidence.observed([changed], 'node')
        self.assertIn(('member','sdk.paused:raw.1.payload.new'),current.keys() - index.keys())

    def test_history_links_both_wire_directions_and_no_incidental_events(self):
        result = [dict(case_id='case', node=dict(sequence=['in:schedule/list',
                    'raw:schedule/list/response','sdk:schedule/list/response']),
                    rust=dict(sequence=['in:schedule/list','raw:extra']))]
        self.assertEqual(evidence.history_links(result), {
            'ws:schedule/list':['case'], 'ws:schedule/list/response':['case']})
