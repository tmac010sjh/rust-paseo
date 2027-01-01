"""Bind the actual spelling and its control to the affected candidate."""
from copy import deepcopy
import unittest

from scripts.product_cases.extensions import aliases, bindings, evidence, placements, review, root_probe, test_recount
from scripts.product_cases.extensions.test_alias_actions import fixture
from scripts.product_cases.extensions.test_defaults import settings_rows
from scripts.product_cases.extensions.test_ledger import host_rows


class Spelling(unittest.TestCase):
    def rows(self, version):
        root = evidence.case_id(version, 'cli.root.help')
        help_receipt = dict(names=['agent', 'ls'], stdout_sha256='a'*64)
        result = {root: dict(case_id=root, step=1, boot=0, action=['--help'], success_witness=True,
                             initial_sha256=evidence.DIGEST('empty private home'),
                             node=help_receipt, rust=deepcopy(help_receipt), differences=[])}
        for path, pair in aliases.arguments().items():
            for kind, args in zip(('alias','control'), pair, strict=True):
                key = evidence.case_id(version, 'cli.' + path + '.' + kind)
                left = dict(exit=1 if args == ['-V'] else 0, clean=True, stdout='a'*64, stderr=placements.EMPTY)
                right = dict(left, exit=0)
                result[key] = dict(case_id=key, step=len(result)+1, action=args, node=left, rust=right,
                                   initial_sha256=evidence.DIGEST('empty private home'), success_witness=args != ['-V'],
                                   differences=evidence.delta(left, right), boot=0)
        return result

    def attach_candidates(self, version, hosts):
        rows = self.rows(version)
        rows.update(settings_rows(version))
        local = dict(results=list(rows.values()))
        candidates, regressions = {}, []
        for name in ('version-V', 'format-cli'):
            _, label, regression = review.CONTRACT[name]
            candidates[name] = dict(compatibility=label, regression=regression, decision='pending')
            regressions.append(dict(case_id=regression, assertion_ok=True))
        index = dict(history=[], review=dict(cuts={}, candidates=candidates))
        dual = dict(case_count=1, results=[dict(case_id='other')], reference_only=[], upstream_version=version)
        bindings.attach(version, index, local, dual, dict(results=regressions), fixture(version), hosts)
        return candidates, [list(rows.values()), hosts]

    def test_root_match_cannot_mask_version_alias_rejection(self):
        version = review.VERSION
        candidates, _ = self.attach_candidates(version, host_rows(version))
        candidate = candidates['version-V']
        self.assertEqual(candidate['incompatible'], [evidence.case_id(version, 'cli.version-V.alias')])
        self.assertEqual(candidate['independent'], [review.CONTRACT['version-V'][2]])

    def test_root_help_requires_complete_evidence_before_aliases(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            cid = evidence.case_id(version, 'cli.root.help')
            root = rows[cid]
            for change in (dict(case_id='other'), dict(action=['-V']), dict(step=True), dict(step=2),
                           dict(boot=False), dict(initial_sha256='0'*64), dict(success_witness=1),
                           dict(differences=['names']), dict(node={}, rust={}), dict(rust=None)):
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    bindings.spellings(version, {**rows, cid: dict(root, **change)})
            for side in ('node', 'rust'):
                for change in (dict(names=[]), dict(names='ls'), dict(names=['ls', 'ls']), dict(names=[None]),
                               dict(stdout_sha256=''), dict(stdout_sha256=placements.EMPTY), dict(extra=True)):
                    altered = dict(root, **{side: dict(root[side], **change)})
                    altered['differences'] = evidence.delta(altered['node'], altered['rust'])
                    with self.subTest(version=version, side=side, change=change), self.assertRaises(ValueError):
                        bindings.spellings(version, {**rows, cid: altered})
            # Keep genuine differences in both names and output visible to the candidate.
            changed = dict(root, rust=dict(names=['agent', 'doctor', 'ls'], stdout_sha256='b'*64))
            bindings.spellings(version, {**rows, cid: dict(changed, differences=['names', 'stdout_sha256'])})
            with self.assertRaises(ValueError):
                bindings.spellings(version, {**rows, cid: changed})

    def test_root_names_must_be_single_commands_on_both_sides(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            cid = evidence.case_id(version, 'cli.root.help')
            root = rows[cid]
            for side in ('node', 'rust'):
                for name in (' ls', 'ls\n', '--help', 'ls | list', 'agent ls'):
                    changed = dict(root, **{side: dict(root[side], names=['agent', name])})
                    left, right = changed['node'], changed['rust']
                    changed['differences'] = evidence.delta(left, right)
                    with self.subTest(version=version, side=side, name=name, gate='collect'), self.assertRaises(ValueError):
                        root_probe.compare(left['names'], right['names'])
                    with self.subTest(version=version, side=side, name=name, gate='bind'), self.assertRaises(ValueError):
                        bindings.spellings(version, {**rows, cid: changed})

    def test_format_candidate_keeps_table_controls_separate_from_help(self):
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            with self.subTest(version=version):
                hosts = host_rows(version)
                candidates, groups = self.attach_candidates(version, hosts)
                row = candidates['format-cli']
                ids = [f'rp13l.extensions.host.ls.{step}.{tag}.r1'
                       for step in ('default', 'format-cli', 'format-table')]
                self.assertEqual(row['compatibility_cases'][-3:], ids)
                self.assertEqual(row['incompatible'], ids)
                self.assertEqual(row['action_success'], ids)
                self.assertEqual(row['independent'], ['rp13b.extensions.cli.root.format-alias-cli.r1'])
                self.assertEqual(row['decision'], 'pending')
                self.assertEqual(row.get('regression_gap'), 'legacy-action:format-cli' if tag == 'v0182' else None)
                self.assertTrue(test_recount.check_compatibility(candidates.values(), groups))
                for check in (bindings.verify_format_links, test_recount.check_format_links):
                    check(version, hosts, candidates)

    def test_format_links_reject_missing_misassigned_or_relabelled_actions(self):
        for version, other in (('0.21.0', 'v0182'), ('0.18.2', 'v021')):
            hosts = host_rows(version)
            candidates, _ = self.attach_candidates(version, hosts)
            for change in ('missing', 'duplicate', 'order', 'version', 'help', 'owner', 'unrelated', 'differences',
                           'success', 'control', 'comparison', 'independent', 'gap'):
                altered = deepcopy(candidates)
                row = altered['format-cli']
                ids = row['action_cases']
                if change == 'missing':
                    row['compatibility_cases'].remove(ids[1])
                    row['incompatible'].remove(ids[1])
                elif change == 'duplicate':
                    row['compatibility_cases'].append(ids[2])
                elif change == 'order':
                    ids.reverse()
                elif change == 'version':
                    ids[1] = f'rp13l.extensions.host.ls.format-cli.{other}.r1'
                elif change == 'help':
                    ids[1] = row['parser_cases'][0]
                elif change == 'owner':
                    for key in ('compatibility_cases', 'incompatible'):
                        altered['version-V'][key].append(row[key].pop())
                elif change == 'unrelated':
                    for key in ('compatibility_cases', 'incompatible'):
                        row[key].append(hosts[0]['case_id'])
                elif change == 'differences':
                    row['action_differences'].clear()
                elif change == 'success':
                    row['action_success'].pop()
                elif change == 'control':
                    row['action_controls'][0]['control'] = ids[2]
                elif change == 'comparison':
                    row['action_controls'][1]['rust'] = ['stdout']
                elif change == 'independent':
                    row['independent'] = [ids[1]]
                elif change == 'gap':
                    if version == review.VERSION:
                        row['regression_gap'] = 'legacy-action:format-cli'
                    else:
                        del row['regression_gap']
                for check in (bindings.verify_format_links, test_recount.check_format_links):
                    with self.subTest(version=version, change=change, check=check.__name__), self.assertRaises(ValueError):
                        check(version, hosts, altered)

    def test_parser_case_attaches_to_specific_candidate(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            attached = bindings.spellings(version, rows)
            self.assertEqual(set(attached), {'version-V','format-cli','name','allowed-hosts','detach','background'})
            self.assertEqual(len(attached['name']),4)
            self.assertEqual(len(attached['format-cli']),2)
            version_key = evidence.case_id(version, 'cli.version-V.alias')
            self.assertEqual(attached['version-V'][0], version_key)
            self.assertEqual(rows[version_key]['differences'], ['exit'])
            self.assertCountEqual([k for group in attached.values() for k in group], list(rows)[1:])

    def test_spelling_order_is_checked_before_grouping_by_candidate(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            alias = evidence.case_id(version, 'cli.version-V.alias')
            control = evidence.case_id(version, 'cli.version-V.control')
            ordered = list(rows)
            swapped = [*ordered[:-2], control, alias]
            other, = [v for v in review.VERSIONS if v != version]
            for case in (evidence.case_id(version, 'cli.unknown.alias'),
                         evidence.case_id(other, 'cli.version-V.alias')):
                with self.subTest(version=version, extra=case), self.assertRaises(ValueError):
                    bindings.spellings(version, {**rows, case: dict(rows[alias], case_id=case, step=len(rows)+1)})
            for step in (None, False, float(rows[alias]['step']), rows[control]['step']):
                with self.subTest(version=version, step=step), self.assertRaises(ValueError):
                    bindings.spellings(version, {**rows, alias: dict(rows[alias], step=step)})
            for order in (swapped, ordered[1:] + ordered[:1]):
                for renumber in (False, True):
                    altered = {key: dict(rows[key], step=i) if renumber else rows[key]
                               for i, key in enumerate(order, 1)}
                    with self.subTest(version=version, first=order[0], renumber=renumber), self.assertRaises(ValueError):
                        bindings.spellings(version, altered)

    def test_missing_control_or_misassigned_row(self):
        version = review.VERSION
        original = self.rows(version)
        k = evidence.case_id(version, 'cli.version-V.alias')
        for patch in (dict(action=['-v']), dict(boot=False), dict(case_id='changed'),
                      dict(differences=[]), dict(rust=dict(original[k]['rust'], exit=False))):
            rows = deepcopy(original)
            rows[k].update(patch)
            with self.subTest(change=patch), self.assertRaises(ValueError):
                bindings.spellings(version, rows)
        del original[evidence.case_id(version, 'cli.agent.name.control')]
        with self.assertRaises(ValueError):
            bindings.spellings(version, original)

    def test_matching_parser_failures_cannot_claim_success(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            cid = evidence.case_id(version, 'cli.format-cli.control')
            for change in (dict(stdout=placements.EMPTY), dict(stderr='b'*64), dict(clean=False), dict(exit=1)):
                peer = dict(rows[cid]['node'], **change)
                altered = dict(rows[cid], node=peer, rust=peer.copy(), differences=[])
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    bindings.spellings(version, {**rows, cid: altered})
                # Keep a well-formed refusal in the report as a failed witness.
                bindings.spellings(version, {**rows, cid: dict(altered, success_witness=False)})

    def test_rejected_alias_still_requires_a_complete_second_receipt(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            cid = evidence.case_id(version, 'cli.version-V.alias')
            row = rows[cid]
            right = row['rust']
            for change in (dict(exit=-1), dict(exit=3), dict(exit=101), dict(exit=126), dict(exit=127),
                           dict(exit=143), dict(exit=241), dict(exit=255), dict(exit=256),
                           dict(extra=True), dict(stdout=''), dict(stderr=None), dict(clean=1)):
                peer = dict(right, **change)
                altered = dict(row, rust=peer, differences=evidence.delta(row['node'], peer))
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    bindings.spellings(version, {**rows, cid: altered})
            for code in (1, 2, 241):
                peer = dict(right, exit=code)
                matching = dict(row, node=peer, rust=peer.copy(), differences=[])
                with self.subTest(version=version, matching=code):
                    if code == 241:
                        with self.assertRaises(ValueError):
                            bindings.spellings(version, {**rows, cid: matching})
                    else:
                        bindings.spellings(version, {**rows, cid: matching})
            for field in ('stdout', 'stderr'):
                peer = {k: v for k, v in right.items() if k != field}
                altered = dict(row, rust=peer, differences=evidence.delta(row['node'], peer))
                with self.subTest(version=version, missing=field), self.assertRaises(ValueError):
                    bindings.spellings(version, {**rows, cid: altered})
            for change in (dict(initial_sha256='0'*64), dict(success_witness=0), dict(success_witness=True)):
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    bindings.spellings(version, {**rows, cid: dict(row, **change)})
