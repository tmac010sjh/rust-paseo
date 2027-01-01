"""A valid event index does not establish the attribution of SDK replay differences."""
import unittest

from scripts.product_cases.extensions import profiles
from scripts.product_cases.extensions.test_ping_pair import FORWARD, REVERSE, pair, replay
from scripts.product_cases.extensions.test_recount import sdk_pass_reasons
from scripts.product_cases.extensions.test_sdk_events import signal
from scripts.product_cases.extensions.test_sdk_repeat import complete_profile, played_retry


class ReplaySummary(unittest.TestCase):
    def test_recount_rejects_detached_summary(self):
        version = profiles.LEGACY_VERSION
        cases = [pair(version), signal(version)]
        first = [replay(FORWARD, FORWARD), played_retry(version)]
        second = [replay(FORWARD, REVERSE), played_retry(version)]
        profile = complete_profile(version, first, second)
        self.assertIn('sdk-repeat-drift', sdk_pass_reasons(version, profile, cases))
        repeat = profile['sdk_repeat']
        summary = repeat['summary']
        ping, retry = (case['case_id'] for case in cases)
        self.assertEqual(summary['changes'], {'rust.fields': [ping], 'rust.trace_sha256': [ping]})
        self.assertEqual(summary['different'], {'first': [retry], 'second': [ping, retry]})
        for change, altered in (
                ('missing', {k: v for k, v in repeat.items() if k != 'summary'}),
                ('wrong-version', dict(repeat, upstream_version=profiles.VERSION)),
                ('extra', dict(repeat, skipped=[])),
                ('empty', dict(repeat, summary={})),
                ('unknown', dict(repeat, summary=dict(summary, ignored=[])))):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, 'SDK repeat'):
                sdk_pass_reasons(version, dict(profile, sdk_repeat=altered), cases)

        changes = summary['changes']
        for label, patch in (
                ('execution', dict(first=summary['second'])),
                ('count-type', dict(second=dict(summary['second'], count=2.0))),
                ('omitted', dict(changes={})),
                ('wrong-peer', dict(changes={'node.fields': [ping], 'node.trace_sha256': [ping]})),
                ('wrong-case', dict(changes={**changes, 'rust.trace_sha256': [retry]})),
                ('order', dict(changes={'rust.order': [ping], 'rust.trace_sha256': [ping]})),
                ('timestamp', dict(timestamps={})),
                ('first-mismatch', dict(different=dict(first=[], second=[ping, retry]))),
                ('reordered', dict(different=dict(first=[retry], second=[retry, ping])))):
            altered = dict(repeat, summary=dict(summary, **patch))
            with self.subTest(change=label), self.assertRaisesRegex(ValueError, 'SDK repeat'):
                sdk_pass_reasons(version, dict(profile, sdk_repeat=altered), cases)
