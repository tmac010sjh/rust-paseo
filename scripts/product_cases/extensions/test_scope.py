"""A nearby action or the right name on another version cannot justify a cut."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import evidence, review
from scripts.product_cases.extensions import scope
from scripts.product_cases.extensions.profiles import VERSION, LEGACY_VERSION


class Scope(unittest.TestCase):
    def test_only_service_operations_belong_to_their_cut(self):
        for version in review.VERSIONS:
            cases = scope.service_cases(version)
            self.assertEqual({k:len(v) for k,v in cases.items()},
                             {'speech':2, 'dictation':4, 'browser-tools':6})
            self.assertEqual({c['method'] for c in cases['speech']}, {'audioPlayed'})
            self.assertEqual({c['method'] for c in cases['browser-tools']},
                             {'sendBrowserAutomationExecuteResponse','registerBrowserHost'})
            self.assertEqual(len({c['case_id'] for group in cases.values() for c in group}),12)

    def test_mcp_regressions_are_not_interchangeable(self):
        for version in review.VERSIONS:
            ids = [evidence.case_id(version,'mcp.'+choice) for choice in ('off','on')]
            controls = [dict(case_id=cid, node={'http':[]}, rust={'http':[1]}, differences=['http']) for cid in ids]
            for name, expected in zip(('mcp-listen','mcp-tools'), ids, strict=True):
                key = review.CONTRACT[name][2]
                self.assertEqual(scope.mcp_case(version, controls, key), expected)
                for bad in (controls[1:],controls[::-1],controls+[controls[0]],
                            [controls[0],dict(controls[1],differences=[])]):
                    with self.assertRaises(ValueError):
                        scope.mcp_case(version, bad, key)

    def test_pages_exclude_health_and_require_all_boots(self):
        rows = {}
        for boot in range(1,4):
            for path in ('/','/rp13l-view','/health'):
                key = evidence.case_id(VERSION,f'http.{boot}.' + (path.strip('/') or 'index'))
                rows[key] = dict(case_id=key, boot=boot, action=['GET',path])
        pages = scope.pages(VERSION, rows)
        self.assertEqual(len(pages), 6)
        self.assertFalse(any('health' in key for key in pages))
        rows[pages[-1]]['action'] = ['GET', '/health']
        with self.assertRaises(ValueError):
            scope.pages(VERSION, rows)

    def test_history_does_not_accept_unrelated_or_other_version_cases(self):
        target = 'ws:session.in:browser.host.register.request'
        record = dict(upstream=target, case_ids=['a'], node_only_cases=['b'])
        action = dict(case_id='a', behavior_id='api:client:DaemonClientCore.registerBrowserHost',related=[target])
        ref = dict(case_id='b', behavior_id='ws:session.out:browser.automation.execute.request',
                   related=[target],reference_only=True)
        scope.check_history(VERSION,[record],[action],[ref])
        for patch in (dict(case_ids=[]),dict(upstream=None),dict(node_only_cases=[]),dict(case_ids=['b'])):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                scope.check_history(VERSION,[dict(record, **patch)],[action],[ref])
        with self.assertRaises(ValueError):
            scope.check_history(LEGACY_VERSION,[record],[action],[ref])
        with self.assertRaises(ValueError):
            scope.check_history(VERSION,[record],[dict(action,related=[])],[ref])

    def test_other_providers_do_not_create_a_witness(self):
        left, right = [['pi',True],['opencode',False]], [['pi',False]]
        controls = [dict(boot=b, case_id=str(b),node=dict(wire=left,sdk=left),
                         rust=dict(wire=right,sdk=right)) for b in (1,2,3)]
        for name, expected in [('opencode',False),('omp',None)]:
            observed = scope.provider(controls,name)
            self.assertEqual(len(observed),3)
            self.assertIs(observed[0]['node']['wire'],expected)
            self.assertIsNone(observed[0]['rust']['wire'])
        for value in (0,True,None):
            changed = deepcopy(controls)
            changed[2]['rust']['sdk'] = [['pi',False],['opencode',value],['opencode',value]]
            with self.assertRaises(ValueError):
                scope.provider(changed,'opencode')
