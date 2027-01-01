"""A parser worker must not split or relabel stateful operations."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import exercise


class Batches(unittest.TestCase):
    def setUp(self):
        self.plan = [dict(behavior_id='cli:root', cases=[
            dict(case_id='a', assertion='help'),
            dict(case_id='first', driver='cli-list', journey='open', step=1),
            dict(case_id='b', assertion='version')]),
            dict(behavior_id='api:status', cases=[dict(case_id='status', driver='sdk')]),
            dict(behavior_id='cli:ls', cases=[dict(case_id='c', assertion='rejection'),
                dict(case_id='second', driver='cli-list', journey='open', step=2)]),
            dict(behavior_id='ws:pending', cases=[])]

    def test_journeys_stay_in_one_batch_and_parsers_follow_plan(self):
        before = deepcopy(self.plan)
        actions, parsers = exercise.batches(self.plan, size=2)
        self.assertEqual([c['case_id'] for i in actions for c in i['cases']], ['first','status','second'])
        self.assertEqual([[c['case_id'] for i in b for c in i['cases']] for b in parsers], [['a','b'],['c']])
        self.assertEqual(before, self.plan)

    def test_no_unknown_or_stateful_case_in_parser_queue(self):
        for patch in [dict(assertion='connect'), dict(driver=None), dict(step=2), dict(journey='open')]:
            plan = deepcopy(self.plan)
            plan[0]['cases'][0].update(patch)
            with self.subTest(change=patch), self.assertRaises(ValueError):
                exercise.batches(plan)
