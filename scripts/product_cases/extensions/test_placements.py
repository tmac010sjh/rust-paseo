"""Global aliases must be checked at each real placement, in both directions."""
from copy import deepcopy
import os
from pathlib import Path
import unittest

from scripts.product_cases.extensions import audit, build, evidence, inventory, ledger, profiles
from scripts.product_cases.extensions import placements, review
from scripts.product_cases.extensions.placements import EMPTY
from scripts.product_cases.extensions.node_batch import node_batch
import cli_list
import sdk


TERMINAL_PATHS = (
    'script', 'script.ls', 'script.start', 'script.stop',
    'terminal', 'terminal.capture', 'terminal.create', 'terminal.kill', 'terminal.ls', 'terminal.send-keys',
)


class Placement(unittest.TestCase):
    def test_terminal_registration_direction_and_owner(self):
        for version, prefix in ((profiles.VERSION, ''), (profiles.LEGACY_VERSION, 'legacy:')):
            snapshot = profiles.reviewed_snapshot(bool(prefix))
            commands = profiles.read_pinned('legacy/cli-tree.json' if prefix else 'cli-tree.json', snapshot)
            cases = profiles.read_pinned('legacy-cases.json' if prefix else 'cases.json', snapshot)
            compiled = profiles.catalog.compile_plan(cases, commands, version=version)
            index = {item['behavior_id']: item for item in compiled}
            listing = index[prefix + 'cli:terminal.ls']
            actions = [c for c in cli_list.list_cases(legacy=bool(prefix)) if c['domain'] == 'terminal']
            self.assertEqual([c['scenario'] for c in actions],
                             ['all-conflicts-cwd', 'all-conflicts-workspace', 'all', 'cwd'])
            listing['cases'].extend(actions)
            targets = ('api:client:DaemonClientCore.listTerminals', 'ws:session.in:list_terminals_request',
                       'ws:session.out:list_terminals_response')
            links = [dict(behavior_id=prefix + ref, domain='terminal', cases=[]) for ref in targets]
            specs = profiles.read_pinned('legacy/sdk-cases.json' if prefix else 'sdk-cases.json', snapshot)
            sdk.attach_sdk(links, [s for s in specs if s['method'] == 'listTerminals'], legacy=bool(prefix))
            sdk_case, = links[0]['cases']
            self.assertEqual(sdk_case['related'], [prefix + ref for ref in targets[1:]])
            tree = inventory.node_cli(commands)
            node = {('cli', name): tree['cli', name] for name in TERMINAL_PATHS}
            rust = {('cli', name): [False, [], '.' not in name] for name in TERMINAL_PATHS}
            groups = inventory.freeze(node, rust)
            plan = [index[prefix + 'cli:' + name] for name in TERMINAL_PATHS]

            def details(commands):
                return ledger.details(dict(plan=[*commands, *links]), version, node, rust, groups)

            rows = details(plan)
            self.assertEqual([(r['position'], r['direction'], r['anchor'], r['owner']) for r in rows],
                             [(name, 'shared', prefix + 'cli:' + name, 'terminal') for name in TERMINAL_PATHS])
            self.assertEqual([r['linked_cases'] for r in rows],
                             [[case['case_id'] for case in item['cases']] for item in plan])
            cli_ids = [c['case_id'] for c in actions[2:]]
            for ordered, expected in (([*links, *plan], [sdk_case['case_id'], *cli_ids]),
                                      ([*plan, *links], [*cli_ids, sdk_case['case_id']])):
                _, linked = ledger.associations(dict(plan=ordered))
                for target in links:
                    self.assertEqual(linked[target['behavior_id']], expected)
            for change, cases in (
                    ('missing', []),
                    ('wrong-result', [dict(sdk_case, listing={'terminals': None})]),
                    ('missing-request', [dict(sdk_case, related=sdk_case['related'][1:])]),
                    ('reversed', [dict(sdk_case, related=sdk_case['related'][::-1])])):
                changed = [dict(links[0], cases=cases), *links[1:]]
                with self.subTest(version=version, sdk=change), self.assertRaises(ValueError):
                    ledger.associations(dict(plan=[*plan, *changed]))
            for ref, target in zip(targets, links, strict=True):
                others = [item for item in links if item is not target]
                other_version = ('' if prefix else 'legacy:') + ref
                extra = dict(behavior_id=target['behavior_id'], domain='terminal', case_id='extra')
                foreign = dict(behavior_id=prefix + 'other', domain='terminal')
                borrowed = dict(foreign, cases=[dict(foreign, case_id='other', related=[target['behavior_id']])])
                for label, changed in (
                        ('missing', others),
                        ('extra-case', [*others, dict(target, cases=[*target['cases'], extra])]),
                        ('borrowed', [*links, borrowed]),
                        ('version', [*others, dict(target, behavior_id=other_version,
                                                   cases=[dict(c, behavior_id=other_version) for c in target['cases']])]),
                        ('owner', [*others, dict(target, domain='agents',
                                                 cases=[dict(c, domain='agents') for c in target['cases']])])):
                    with self.subTest(version=version, target=ref, change=label), self.assertRaises(ValueError):
                        ledger.details(dict(plan=[*plan, *changed]), version, node, rust, groups)
            parsers = listing['cases'][:-len(actions)]
            last = actions[-1]
            for label, changed in (
                    ('parsers-only', parsers),
                    ('swapped-actions', [*parsers, *actions[::-1]]),
                    ('other-args', [*listing['cases'][:-1], dict(last, args=actions[-2]['args'])]),
                    ('other-link', [*listing['cases'][:-1], dict(last, related=[prefix + 'cli:script.ls'])])):
                with self.subTest(version=version, change=label), self.assertRaises(ValueError):
                    details([dict(item, cases=changed) if item is listing else item for item in plan])
            incoming = dict(behavior_id='other', domain='other',
                            cases=[dict(behavior_id='other', domain='other', case_id='other',
                                        related=[listing['behavior_id']])])
            with self.assertRaises(ValueError):
                details([*plan, incoming])
            for name, item in zip(TERMINAL_PATHS, plan, strict=True):
                others = [row for row in plan if row != item]
                other = ('' if prefix else 'legacy:') + 'cli:' + name
                first, *rest = item['cases']
                peer, *remaining = others
                # Keep child cases consistent when testing the command's own domain and version.
                wrong_owner = dict(item, domain='agents', cases=[dict(c, domain='agents') for c in item['cases']])
                wrong_version = dict(item, behavior_id=other, cases=[dict(c, behavior_id=other) for c in item['cases']])
                reordered = dict(item, cases=[item['cases'][1], item['cases'][0], *item['cases'][2:]])
                replaced = dict(item, cases=[dict(first, case_id=first['case_id'] + '.replacement'), *rest])
                unrelated = dict(item, cases=[dict(first, related=['cli:terminal.unexpected']), *rest])
                for label, changed in (
                        ('missing', others), ('duplicate', [*plan, item]),
                        ('owner', [*others, wrong_owner]), ('version', [*others, wrong_version]),
                        ('case-swap', [*remaining, dict(peer, cases=item['cases']), dict(item, cases=peer['cases'])]),
                        ('case-domain', [*others, dict(item, cases=[dict(first, domain='agents'), *rest])]),
                        ('case-id', [*others, dict(item, cases=[dict(first, case_id=rest[0]['case_id']), *rest])]),
                        ('case-order', [*others, reordered]), ('case-replacement', [*others, replaced]),
                        ('case-link', [*others, unrelated]), ('case-empty', [*others, dict(item, cases=[])])):
                    with self.subTest(version=version, path=name, change=label), self.assertRaises(ValueError):
                        details(changed)
                for label in ('duplicate', 'direction', 'replacement'):
                    changed = deepcopy(groups)
                    shared = changed['cli']['shared']
                    if label == 'duplicate':
                        shared.append(name)
                    elif label == 'direction':
                        shared.remove(name)
                        changed['cli']['node_only'] = [name]
                    else:
                        shared[shared.index(name)] = 'unexpected'
                    with self.subTest(version=version, path=name, group=label), self.assertRaises(ValueError):
                        ledger.details(dict(plan=[*plan, *links]), version, node, rust, changed)

    def test_command_alias_owner_is_the_actual_target(self):
        self.assertEqual(ledger.behavior('command-alias','plugin.add'), 'cli:plugin.install')
        self.assertIsNone(ledger.behavior('command-alias','plugin.missing'))

    def test_all_global_placements_and_plugin_control_are_reviewed(self):
        for version, frozen in audit.registrations().items():
            groups = frozen['groups']
            args = list(placements.plan(version))
            self.assertEqual(len(args), 214)
            self.assertEqual(len({cid for cid, _ in args}), len(args))
            self.assertTrue(all(argv[-1] == '--help' for _,argv in args))
            self.assertEqual([a for _,a in args[-2:]], [['plugin','add','--help'],['plugin','install','--help']])
            for surface, flag, control in [('alias','-V','-v'),('value-alias','--format=cli','--format=table')]:
                paths = {row.split(':')[0] for row in groups[surface]['rust_only']
                         if surface != 'alias' or row.endswith(':-V')}
                self.assertEqual(len(paths), 54)
                for spelling in (flag, control):
                    positions = {'.'.join(a[:-2]) for _,a in args if a[-2] == spelling}
                    self.assertEqual(positions, paths - {'root'})

    def test_terminal_and_script_aliases_have_independent_controls(self):
        for version, tag in ((profiles.VERSION, 'v021'), (profiles.LEGACY_VERSION, 'v0182')):
            expected = []
            for owner, tokens in (('version-V', ('-V', '-v')), ('format-cli', ('--format=cli', '--format=table'))):
                for path in TERMINAL_PATHS:
                    for variant, token in zip(('alias', 'control'), tokens, strict=True):
                        cid = f'rp13l.extensions.placement.{path}.{owner}.{variant}.{tag}.r1'
                        expected.append((cid, [*path.split('.'), token, '--help']))
            actual = list(placements.terminal_plan(version))
            with self.subTest(version=version):
                self.assertEqual(actual, expected)
                full = list(placements.plan(version))
                selected = [(cid, argv) for cid, argv in full if argv[0] in ('terminal', 'script')]
                self.assertEqual(selected, expected)
                original = [(cid, argv) for cid, argv in full if argv[0] not in ('terminal', 'script')
                            and argv[:2] != ['project', 'rename']]
                self.assertEqual(len(original), 170)
                self.assertEqual(original, list(placements.original_plan(version)))
                reviewed = audit.baseline()['profiles'][version]['live']['placements']
                self.assertEqual(ledger.digest([cid for cid, _ in original]), reviewed['order'])

    def test_duplicate_home_ids_identify_the_exact_selector_positions(self):
        for version, tag in (('0.21.0', 'v021'), ('0.18.2', 'v0182')):
            expected = []
            for group in ('script', 'terminal'):
                for name, prefix in (('root-leaf', f'--home ./home {group} ls'),
                                     ('leaves', f'{group} ls --home ./home'),
                                     ('duplicate-home', f'--home ./home {group} ls --home ./home')):
                    for step, target in (('same', 'home'), ('different', 'other'), ('retry', 'home')):
                        cid = f'rp13l.extensions.help.{group}.ls.{name}.{step}.{tag}.r1'
                        expected.append((cid, f'{prefix} --home ./{target} --help'.split()))
            with self.subTest(version=version):
                self.assertEqual(list(placements.selector_plan(version)), expected)

    def registered_spellings(self, version):
        node, rust = placements.expected()
        groups = audit.registrations()[version]['groups']
        for source, side in ((node, 'node'), (rust, 'rust')):
            source.update({('cli', path): True for path in ledger.positions(groups, 'cli', side)})
            for kind, suffix, value in (('option', ':--version', ['v', False]),
                                        ('option', ':--help', ['h', False]),
                                        ('option', ':--format', ['o', False]),
                                        ('default', ':--format', ['table'])):
                source.update({(kind, key): value for key in ledger.positions(groups, kind, side)
                               if key.endswith(suffix)})
        return node, rust

    def test_terminal_alias_scope_and_controls(self):
        for version in review.VERSIONS:
            node, rust = self.registered_spellings(version)
            placements.check(node, rust)
            for path in TERMINAL_PATHS:
                command = ('cli', path)
                for side, source in (('node', node), ('rust', rust)):
                    changed = source.copy()
                    del changed[command]
                    left, right = (changed, rust) if side == 'node' else (node, changed)
                    with self.subTest(version=version, path=path, side=side), self.assertRaises(ValueError):
                        placements.check(left, right)
                for kind, suffix, target in (('alias', ':-V', 'version'),
                                              ('value-alias', ':--format:cli', 'table')):
                    key = kind, path + suffix
                    missing = rust.copy()
                    self.assertEqual(missing.pop(key), target)
                    for label, left, right in (
                            ('missing', node, missing), ('reversed', {**node, key: target}, missing),
                            ('shared', {**node, key: target}, rust), ('target', node, {**rust, key: 'other'})):
                        with self.subTest(version=version, key=key, change=label), self.assertRaises(ValueError):
                            placements.check(left, right)
                for kind, suffix, expected in (('option', ':--version', ['v', False]),
                                               ('option', ':--format', ['o', False]),
                                               ('default', ':--format', ['table']),
                                               ('option', ':--help', ['h', False])):
                    key = kind, path + suffix
                    self.assertEqual(rust[key], expected)
                    self.assertEqual(key in node, '.' not in path or suffix == ':--help')
                    changed = node.copy()
                    if key in changed:
                        del changed[key]
                    else:
                        changed[key] = expected
                    with self.subTest(version=version, key=key, side='node'), self.assertRaises(ValueError):
                        placements.check(changed, rust)
                    with self.subTest(version=version, key=key, side='rust'), self.assertRaises(ValueError):
                        placements.check(node, {**rust, key: ['wrong']})

    def test_unchanged_aliases_cannot_hide_command_drift(self):
        for version in review.VERSIONS:
            node, rust = self.registered_spellings(version)
            placements.check(node, rust)
            for missing, added in ((None, 'unexpected'), ('root', None), ('daemon-serve', None),
                                   ('agent.logs', 'agent.unexpected'), ('terminal.kill', 'terminal.extra')):
                changed = rust.copy()
                if missing:
                    del changed['cli', missing]
                if added:
                    changed['cli', added] = True
                with self.subTest(version=version, missing=missing, added=added), self.assertRaisesRegex(
                        ValueError, 'command paths'):
                    placements.check(node, changed)

    def test_changed_direction_or_target_cannot_be_approved_by_equal_counts(self):
        node, rust = self.registered_spellings(profiles.VERSION)
        placements.check(node, rust)
        for key, value in [(('alias','agent.run:-V'),'quiet'), (('alias','run:--name'),'description'),
                           (('value-alias','host.add:--format:cli'),'json'),
                           (('alias','terminal.send-keys:-V'),'literal'),
                           (('value-alias','script.start:--format:cli'),'json')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                placements.check(node, {**rust, key:value})
        key = ('command-alias', 'plugin.add')
        moved = node.copy()
        both = {**rust, key: moved.pop(key)}
        for left, right in [({**node, key: 'plugin.remove'}, rust), (moved, both), (node, both)]:
            with self.assertRaisesRegex(ValueError, 'CLI spelling'):
                placements.check(left, right)

    def test_global_aliases_keep_their_node_command_coverage(self):
        for version in review.VERSIONS:
            node, rust = self.registered_spellings(version)
            placements.check(node, rust)
            self.assertEqual(list(pairs(inventory.freeze(node, rust))), list(placements.pairs()))
            for missing, added in (('root', None), ('agent.run', None), (None, 'doctor'),
                                   ('agent', 'doctor'), ('host.ls', 'daemon-serve')):
                changed = node.copy()
                if missing:
                    del changed['cli', missing]
                if added:
                    changed['cli', added] = True
                with self.subTest(version=version, missing=missing, added=added, gate='collector'):
                    with self.assertRaises(ValueError):
                        placements.check(changed, rust)
                groups = inventory.freeze(changed, rust)
                with self.subTest(version=version, missing=missing, added=added, gate='recount'):
                    with self.assertRaises(ValueError):
                        list(pairs(groups))

    def test_global_aliases_require_their_original_controls(self):
        for version in review.VERSIONS:
            node, rust = self.registered_spellings(version)
            check_controls(self, version, node, rust)

    def test_other_spellings_cannot_hide_behind_complete_global_aliases(self):
        for version in review.VERSIONS:
            node, rust = self.registered_spellings(version)
            moved = rust.copy()
            moved['alias', 'run:--detached'] = moved.pop(('alias', 'run:--detach'))
            for label, left, right in (
                    ('extra-flag', node, {**rust, ('alias', 'agent:--silent'): 'quiet'}),
                    ('extra-value', node, {**rust, ('value-alias', 'host:--format:extra'): 'table'}),
                    ('renamed', node, moved),
                    ('node-only', {**node, ('value-alias', 'root:--format:other'): 'table'}, rust),
                    ('shared', {**node, ('alias', 'onboard:--allowed-hosts'): 'hostnames'}, rust)):
                with self.subTest(version=version, change=label, gate='collector'), self.assertRaises(ValueError):
                    placements.check(left, right)
                groups = inventory.freeze(left, right)
                with self.subTest(version=version, change=label, gate='recount'), self.assertRaises(ValueError):
                    list(pairs(groups))

    def test_plugin_alias_needs_one_node_command_target(self):
        for version in review.VERSIONS:
            node, rust = self.registered_spellings(version)
            placements.check(node, rust)
            self.assertEqual(list(pairs(inventory.freeze(node, rust))), list(placements.pairs()))
            for change in ('parent', 'target', 'collision', 'extra-alias'):
                left, right = node.copy(), rust.copy()
                if change == 'parent':
                    del left['cli', 'plugin']
                elif change == 'target':
                    del left['cli', 'plugin.install']
                elif change == 'collision':
                    left['cli', 'plugin.add'] = True
                else:
                    right['command-alias', 'plugin.unexpected'] = 'plugin.install'
                with self.subTest(version=version, change=change, gate='collector'), self.assertRaises(ValueError):
                    placements.check(left, right)
                groups = inventory.freeze(left, right)
                with self.subTest(version=version, change=change, gate='recount'), self.assertRaises(ValueError):
                    list(pairs(groups))

    def rows(self, version):
        node = dict(exit=0, stdout='a'*64, stderr='b'*64, clean=True)
        rust = dict(node, stdout='c'*64)
        return [dict(case_id=cid, args=args, node=node, rust=rust, differences=['stdout'])
                for cid,args in placements.plan(version)]

    def test_terminal_and_script_cannot_replace_another_path(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            profile = sample(version, rows)
            for cid, args in placements.terminal_plan(version):
                # Preserve the flag, control variant, version, count and output.
                # Exchange the locations, keeping every ID present exactly once.
                index = next(i for i, row in enumerate(rows) if row['args'][-2] == args[-2])
                other = next(i for i, row in enumerate(rows) if row['case_id'] == cid)
                altered = rows.copy()
                altered[index] = dict(rows[index], case_id=cid, args=args)
                altered[other] = dict(rows[other], case_id=rows[index]['case_id'], args=rows[index]['args'])
                with self.subTest(case_id=cid, gate='collector'), self.assertRaises(ValueError):
                    placements.summary(version, altered)
                profile['placements']['results'] = altered
                profile['placements']['summary']['execution'] = ledger.execution(altered)
                with self.subTest(case_id=cid, gate='recount'), self.assertRaises(ValueError):
                    recount(version, profile)

    def test_same_spelling_swap_reports_first_misplaced_receipt(self):
        for version in review.VERSIONS:
            check_swaps(self, version, self.rows(version))

    def test_same_totals_do_not_hide_replacement_and_wrong_version(self):
        version = profiles.VERSION
        rows = self.rows(version)
        expected = placements.summary(version, rows)
        self.assertEqual(len(expected['different']),214)
        self.assertEqual(len(expected['controls']),107)
        self.assertEqual(expected['controls'][-1]['owner'], 'cli:plugin.install')
        for name in ('version-V','format-cli'):
            self.assertEqual(len([r for r in expected['controls'] if r['owner']==name]),53)
        for bad in (rows[:-1], rows[::-1], rows[1:]+rows[:1], rows+[rows[0]], self.rows(profiles.LEGACY_VERSION)):
            with self.assertRaises(ValueError):
                placements.summary(version, bad)
        for patch in (dict(args=['--help']), dict(differences=[]), dict(rust=dict(rows[0]['rust'],exit=False)),
                      dict(node=dict(rows[0]['node'],clean=1)), dict(rust=dict(rows[0]['rust'],stderr=''))):
            with self.assertRaises(ValueError):
                placements.summary(version, [dict(rows[0],**patch),*rows[1:]])
        other = deepcopy(rows)
        other[0]['rust'] = dict(other[0]['rust'],stdout='d'*64)
        actual = placements.summary(version, other)
        self.assertEqual(actual['different'],expected['different'])
        self.assertEqual(actual['controls'][0]['rust'],['stdout'])
        with self.assertRaises(ValueError):
            ledger.verify(expected, actual)

    def test_no_output_or_side_effect_is_not_a_success(self):
        rows = self.rows(profiles.VERSION)
        for patch in (dict(clean=False), dict(exit=1), dict(stdout=placements.EMPTY)):
            both = dict(rows[0]['node'],**patch)
            one = dict(rows[0],node=both,rust=both,differences=[])
            summary = placements.summary(profiles.VERSION,[one,*rows[1:]])
            self.assertIn(one['case_id'],summary['unproven'])

    def test_launch_failures_cannot_replace_a_parser_refusal(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            row = rows[0]
            row.update(node=dict(row['node'], exit=1), rust=dict(row['rust'], exit=2),
                       differences=['exit', 'stdout'])
            profile = sample(version, rows)
            table = profile['placements']
            self.assertIn('unproven-placement', recount(version, profile))
            for side in ('node', 'rust'):
                # A child killed by SIGTERM can reach us directly, via a shell,
                # or through a launcher returning the child's negative status.
                for code in (-15, False, 1.0, 3, 101, 124, 125, 126, 127, 143, 241, 255, 256):
                    # Preserve the peer differences, the failed witness and both control deltas.
                    changed = dict(row, **{side: dict(row[side], exit=code)})
                    table['results'] = [changed, *rows[1:]]
                    table['summary']['execution'] = ledger.execution(table['results'])
                    with self.subTest(version=version, side=side, code=code, gate='collector'):
                        with self.assertRaises(ValueError):
                            placements.checked_summary(version, table)
                    with self.subTest(version=version, side=side, code=code, gate='recount'):
                        with self.assertRaises(ValueError):
                            recount(version, profile)

    def test_invalid_receipts_are_rejected_before_comparing_streams(self):
        for version in review.VERSIONS:
            rows = self.rows(version)
            first = dict(rows[0], node=dict(rows[0]['node'], exit=1))
            for bad in (None, [], dict(first, rust=None), dict(first, node=[])):
                with self.subTest(version=version, row=bad), self.assertRaises(ValueError):
                    placements.summary(version, [bad, *rows[1:]])

    def test_placement_links_are_distinct_from_action_coverage(self):
        plugin = dict(old_id='cli:plugin.install',upstream='cli:plugin.install',review='management',case_ids=[])
        candidates = {key:dict(compatibility_cases=['root'],incompatible=[])
                      for key in ('version-V','format-cli')}
        static = dict(history=[plugin],review=dict(candidates=candidates))
        result = placements.summary(profiles.VERSION,self.rows(profiles.VERSION))
        placements.attach(static,result)
        for name, candidate in candidates.items():
            self.assertEqual(candidate['compatibility_cases'],['root',*candidate['placement_cases']])
            self.assertEqual(len(candidate['incompatible']),106)
            self.assertTrue(all('.'+name+'.' in cid for cid in candidate['incompatible']))
        self.assertEqual(len(plugin['placement_differences']),2)
        self.assertEqual(plugin['case_ids'],[])
        plugin['review'] = 'plugins'
        with self.assertRaises(ValueError):
            placements.attach(static,result)


def check_controls(test, version, node, rust):
    placements.check(node, rust)
    test.assertEqual(list(pairs(inventory.freeze(node, rust))), list(placements.pairs()))
    moved = node.copy()
    moved['option', 'agent.ls:--version'] = moved.pop(('option', 'agent:--version'))
    missing = rust.copy()
    del missing['default', 'host.ls:--format']
    moved_help = node.copy()
    moved_help['option', 'plugin.add:--help'] = moved_help.pop(('option', 'plugin.install:--help'))
    missing_help = rust.copy()
    del missing_help['option', 'daemon-serve:--help']
    version_default = {('default', 'agent:--version'): ['false']}
    for label, left, right in (
            ('moved', moved, rust),
            ('missing', node, missing),
            ('short', node, {**rust, ('option', 'root:--version'): ['x', False]}),
            ('hidden', {**node, ('option', 'agent:--format'): ['o', True]}, rust),
            ('default', {**node, ('default', 'host:--format'): ['json']}, rust),
            ('extra', {**node, ('default', 'agent.run:--format'): ['table']}, rust),
            ('shared-version', node | version_default, rust | version_default),
            ('rust-version', node, {**rust, ('default', 'doctor:--version'): ['true']}),
            ('inherited-version', node, {**rust, ('default', 'host.ls:--version'): ['false']}),
            ('moved-help', moved_help, rust),
            ('missing-help', node, missing_help),
            ('hidden-help', node, {**rust, ('option', 'agent.run:--help'): ['h', True]}),
            ('short-help', {**node, ('option', 'host.ls:--help'): ['H', False]}, rust),
            ('extra-help', {**node, ('option', 'doctor:--help'): ['h', False]}, rust),
            ('node-help', {**node, ('default', 'plugin.install:--help'): [False]}, rust),
            ('rust-help', node, {**rust, ('default', 'agent.run:--help'): ['']}),
            ('changed-help', {**node, ('default', 'agent:--help'): [False]},
                             {**rust, ('default', 'agent:--help'): ['false']})):
        with test.subTest(version=version, change=label, gate='collector'), test.assertRaises(ValueError):
            placements.check(left, right)
        with test.subTest(version=version, change=label, gate='recount'), test.assertRaises(ValueError):
            list(pairs(inventory.freeze(left, right)))
    # The direction stays rust_only. Only the raw registration exposes the changed value.
    for key, value in ((('default', 'host.ls:--format'), ['json']),
                       (('option', 'doctor:--help'), ['h', 0]),
                       (('option', 'doctor:--version'), ['v', 0])):
        with test.subTest(version=version, key=key), test.assertRaises(ValueError):
            placements.check(node, {**rust, key: value})


def pairs(groups):
    """Read the reviewed positions, never use a discovery result as a command."""
    paths = ledger.positions(groups, 'cli', 'rust')
    if 'root' not in paths or set(groups['cli'].get('rust_only', [])) != {'daemon-serve', 'doctor'}:
        raise ValueError('unreviewed Rust-only alias locations')
    node = ledger.positions(groups, 'cli', 'node')
    ledger.positions(groups, 'option')
    for direction, commands in (('shared', paths & node), ('rust_only', paths - node),
                                ('node_only', node - paths), ('changed', set())):
        help_paths = {key.removesuffix(':--help') for key in groups['option'].get(direction, [])
                      if key.endswith(':--help')}
        if help_paths != commands:
            raise ValueError('unreviewed alias help positions')
    if any(p.endswith((':--help', ':--version')) for p in ledger.positions(groups, 'default')):
        raise ValueError('unexpected help or version default')
    shared = {path for path in paths & node if '.' not in path}
    for kind, suffix in (('option', ':--version'), ('option', ':--format'), ('default', ':--format')):
        for direction, members in (('shared', shared), ('rust_only', paths - shared)):
            if not {p + suffix for p in members} <= set(groups[kind].get(direction, [])):
                raise ValueError('unreviewed alias control positions')
    # These seven local options have their own CLI probes, outside the global pairs.
    local = {'onboard:--allowed-hosts'}
    local.update(f'{path}:--{flag}' for path in ('run', 'agent.run') for flag in ('background', 'detach', 'name'))
    for surface, suffix, owner, alias, control in (
            ('alias', ':-V', 'version-V', '-V', '-v'),
            ('value-alias', ':--format:cli', 'format-cli', '--format=cli', '--format=table')):
        expected = {path + suffix for path in paths}
        if surface == 'alias':
            expected.update(local)
        if ledger.positions(groups, surface) != expected or set(groups[surface].get('rust_only', [])) != expected:
            raise ValueError('unreviewed global alias positions')
        # Root spellings belong to the local CLI probes.
        for path in sorted(paths - {'root'}):
            yield owner, path + '.' + owner, path.split('.'), alias, control
    if (ledger.positions(groups, 'command-alias') != {'plugin.add'}
            or groups['command-alias'].get('node_only') != ['plugin.add']
            or not {'plugin', 'plugin.install'} <= node or 'plugin.add' in node):
        raise ValueError('unreviewed Node command alias')
    yield 'cli:plugin.install', 'plugin.add', ['plugin'], 'add', 'install'


def delta(left, right):
    return sorted(key for key in left if left[key] != right[key])


def proven(peer):
    if (not isinstance(peer, dict) or set(peer) != {'exit', 'clean', 'stdout', 'stderr'}
            or type(peer['clean']) is not bool or type(peer['exit']) is not int
            or peer['exit'] not in (0, 1, 2)
            or not all(ledger.fingerprint(peer[key]) for key in ('stdout', 'stderr'))):
        raise ValueError('invalid alias receipt')
    return peer['clean'] and peer['exit'] == 0 and peer['stdout'] != EMPTY and peer['stderr'] == EMPTY


def check_owners(static, assigned, different, unproven):
    plugin, = [item for item in static['history'] if item['old_id'] == 'cli:plugin.install']
    if plugin['review'] != 'management' or plugin['upstream'] != plugin['old_id']:
        raise ValueError('plugin alias does not prove runtime support')
    fields = {'placement_cases', 'placement_differences', 'placement_unproven'}
    candidates = static['review']['candidates']
    if (any(fields.intersection(item) for item in static['history'] if item is not plugin)
            or any(fields.intersection(item) for key, item in candidates.items() if key not in assigned)):
        raise ValueError('unexpected alias control owner')
    for key, ids in assigned.items():
        item = plugin if key == plugin['old_id'] else candidates[key]
        failed = [cid for cid in ids if cid in different]
        if (item.get('placement_cases') != ids or item.get('placement_differences') != failed
                or item.get('placement_unproven') != [cid for cid in ids if cid in unproven]):
            raise ValueError('misassigned alias control')
        if item is not plugin:
            for field, suffix in (('compatibility_cases', ids), ('incompatible', failed)):
                if suffix and item[field][-len(suffix):] != suffix:
                    raise ValueError('detached alias compatibility evidence')
    for key, item in [*candidates.items(), *((row['old_id'], row) for row in static['history'])]:
        ids = assigned.get(key, []) if key in candidates else []
        for field in ('compatibility_cases', 'incompatible', 'parser_cases', 'independent', 'control_cases',
                      'action_cases', 'action_success', 'action_differences', 'case_ids'):
            actual = [cid for cid in item.get(field, []) if cid.startswith('rp13l.extensions.placement.')]
            expected = {'compatibility_cases': ids, 'incompatible': [cid for cid in ids if cid in different]}
            if actual != expected.get(field, []):
                raise ValueError('misassigned alias evidence')


def recount(version, profile):
    tag = {'0.21.0': 'v021', '0.18.2': 'v0182'}[version]
    table = profile['placements']
    if not isinstance(table, dict) or set(table) != {'results', 'summary'} or not isinstance(table['results'], list):
        raise ValueError('unexpected alias evidence')
    rows = table['results']
    different, unproven, controls, assigned = [], [], [], {}
    groups = audit.registrations()[version]['groups']
    for spec, first, second in zip(pairs(groups), rows[::2], rows[1::2], strict=True):
        owner, name, path, alias, control = spec
        for variant, token, row in (('alias', alias, first), ('control', control, second)):
            cid = f'rp13l.extensions.placement.{name}.{variant}.{tag}.r1'
            if (not isinstance(row, dict) or set(row) != {'case_id', 'args', 'node', 'rust', 'differences'}
                    or row['case_id'] != cid or row['args'] != [*path, token, '--help']):
                raise ValueError('wrong alias input: ' + cid)
            assigned.setdefault(owner, []).append(cid)
            left, right = row['node'], row['rust']
            if not all([proven(left), proven(right)]):
                unproven.append(cid)
            fields = delta(left, right)
            if row['differences'] != fields:
                raise ValueError('wrong alias differences: ' + cid)
            if fields:
                different.append(cid)
        controls.append(dict(owner=owner, alias=first['case_id'], control=second['case_id'],
                             node=delta(first['node'], second['node']), rust=delta(first['rust'], second['rust'])))
    expected = dict(execution=ledger.execution(rows), different=different, unproven=unproven, controls=controls)
    ledger.verify(expected, table['summary'])
    check_owners(profile['static'], assigned, different, unproven)
    reasons = set()
    if different:
        reasons.add('placement-difference')
    if unproven:
        reasons.add('unproven-placement')
    return reasons


def placement_reasons(version, profile):
    reasons = recount(version, profile)
    if ledger.digest(profile['placements']['results']) != placements.REVIEWED[version]:
        raise ValueError('alias output drift')
    return reasons


def sample(version, rows):
    candidates = {key: dict(compatibility_cases=[], incompatible=[]) for key in ('version-V', 'format-cli')}
    plugin = dict(old_id='cli:plugin.install', upstream='cli:plugin.install', review='management')
    static = dict(history=[plugin], review=dict(candidates=candidates))
    summary = placements.summary(version, rows)
    placements.attach(static, summary)
    return dict(static=static, placements=dict(results=rows, summary=summary))


def check_swaps(test, version, rows):
    profile = sample(version, rows)
    table = profile['placements']
    # Keep every ID and both peer outputs intact. Only the command order changes.
    anchors = {row['args'][-2]: i for i, row in enumerate(rows) if row['args'][:-2] == ['agent']}
    test.assertEqual(set(anchors), {'-V', '-v', '--format=cli', '--format=table'})
    for i, row in enumerate(rows):
        if row['args'][0] == 'plugin' or i in anchors.values():
            continue
        j = anchors[row['args'][-2]]
        expected = rows[min(i, j)]['case_id']
        swapped = rows.copy()
        swapped[i], swapped[j] = swapped[j], swapped[i]
        table['results'] = swapped
        table['summary']['execution'] = ledger.execution(swapped)
        with test.subTest(case_id=row['case_id'], gate='collector'):
            with test.assertRaises(ValueError) as error:
                placements.checked_summary(version, table)
            test.assertEqual(str(error.exception), 'misassigned placement: ' + expected)
        with test.subTest(case_id=row['case_id'], gate='recount'):
            with test.assertRaises(ValueError) as error:
                recount(version, profile)
            test.assertEqual(str(error.exception), 'wrong alias input: ' + expected)


def mutations(profile):
    for change in ('flags', 'pair', 'owner', 'candidate', 'plugin', 'missing', 'count', 'extra',
                   'duplicate', 'incompatible', 'exit', 'clean', 'controls', 'non-list',
                   'borrow', 'plugin-help', 'other-version', 'action', 'control', 'repeat'):
        changed = deepcopy(profile)
        table, static = changed['placements'], changed['static']
        rows, summary = table['results'], table['summary']
        candidates = static['review']['candidates']
        if change == 'flags':
            rows[0]['args'], rows[1]['args'] = rows[1]['args'], rows[0]['args']
            summary['execution'] = ledger.execution(rows)
        elif change == 'pair':
            pair = summary['controls'][0]
            pair['alias'], pair['control'] = pair['control'], pair['alias']
        elif change == 'owner':
            summary['controls'][-1]['owner'] = 'plugins'
        elif change == 'candidate':
            candidates['version-V'], candidates['format-cli'] = candidates['format-cli'], candidates['version-V']
        elif change == 'plugin':
            static['history'][0]['review'] = 'plugins'
        elif change == 'missing':
            candidates['version-V']['placement_unproven'] = [rows[-1]['case_id']]
        elif change == 'count':
            summary['execution']['count'] = float(len(rows))
        elif change == 'extra':
            table['skipped'] = [rows[0]['case_id']]
        elif change == 'non-list':
            table['results'] = tuple(rows)
        elif change == 'duplicate':
            static['history'].append(dict(old_id='cli:plugin.ls', placement_cases=[rows[-1]['case_id']]))
        elif change == 'incompatible':
            candidates['format-cli']['incompatible'].pop()
        elif change in ('exit', 'clean'):
            rows[0]['rust'][change] = False if change == 'exit' else 1
            summary['execution'] = ledger.execution(rows)
        elif change == 'controls':
            summary['controls'][0]['node'].append('unexpected')
        elif change in ('borrow', 'plugin-help', 'other-version', 'repeat'):
            item = candidates['format-cli']
            cid = candidates['version-V']['placement_cases'][0]
            if change == 'plugin-help':
                item = candidates['doctor'] = dict(compatibility_cases=[], incompatible=[])
                cid = rows[-1]['case_id']
            elif change == 'other-version':
                other = 'v0182' if '.v021.' in cid else 'v021'
                cid = cid.rsplit('.', 2)[0] + '.' + other + '.r1'
            elif change == 'repeat':
                cid = item['placement_cases'][0]
            item['compatibility_cases'].insert(0, cid)
            if cid in summary['different']:
                item['incompatible'].insert(0, cid)
        elif change in ('action', 'control'):
            candidates['version-V'][change + '_cases'] = [rows[0]['case_id']]
        yield change, changed


def check_mutations(test, version, rows):
    profile = sample(version, rows)
    test.assertEqual(recount(version, profile), {'placement-difference', 'unproven-placement'})
    summary = profile['placements']['summary']
    test.assertEqual(placements.checked_summary(version, profile['placements']), summary)
    placements.verify_links(profile['static'], summary)
    for owner, prefix in (('version-V', 'cli.version-V.alias'), ('format-cli', 'host.ls.format-cli')):
        # The parser and host action are attached before the placement checks.
        linked = deepcopy(profile)
        candidate = linked['static']['review']['candidates'][owner]
        for field in ('compatibility_cases', 'incompatible'):
            candidate[field].insert(0, evidence.case_id(version, prefix))
        placements.verify_links(linked['static'], summary)
        recount(version, linked)
        for field in ('compatibility_cases', 'incompatible'):
            ids = candidate[field]
            candidate[field] = [ids[1], ids[0], *ids[2:]]
            with test.subTest(version=version, owner=owner, field=field):
                with test.assertRaises(ValueError):
                    placements.verify_links(linked['static'], summary)
                with test.assertRaises(ValueError):
                    recount(version, linked)
            candidate[field] = ids
    for change, altered in mutations(profile):
        with test.subTest(version=version, change=change), test.assertRaises(ValueError):
            recount(version, altered)
        if altered['static'] != profile['static']:
            with test.subTest(version=version, change=change, gate='live'), test.assertRaises(ValueError):
                placements.verify_links(altered['static'], summary)
        else:
            with test.subTest(version=version, change=change, gate='live'), test.assertRaises(ValueError):
                placements.checked_summary(version, altered['placements'])


class PlacementRecount(unittest.TestCase):
    def test_matching_unreviewed_output_cannot_clear_blockers(self):
        for version in review.VERSIONS:
            peer = dict(exit=0, clean=True, stdout=ledger.digest('unexpected'), stderr=EMPTY)
            rows = [dict(case_id=cid, args=args, node=peer, rust=peer.copy(), differences=[])
                    for cid, args in placements.plan(version)]
            profile = sample(version, rows)
            candidate = profile['static']['review']['candidates']['version-V']
            candidate['incompatible'].append(evidence.case_id(version, 'cli.version-V.alias'))
            placements.verify_links(profile['static'], profile['placements']['summary'])
            with self.subTest(version=version), self.assertRaisesRegex(ValueError, 'alias output drift'):
                placement_reasons(version, profile)

    def test_alias_pairs_cannot_move_between_reviews(self):
        for version in review.VERSIONS:
            node = dict(exit=0, clean=True, stderr=EMPTY, stdout='a' * 64)
            rows = [dict(case_id=cid, args=args, node=node, rust=dict(node, stdout='b' * 64),
                         differences=['stdout']) for cid, args in placements.plan(version)]
            rows[-1].update(rust=dict(node, exit=2), differences=['exit'])
            check_mutations(self, version, rows)


@unittest.skipUnless(os.environ.get('RP13L_PLACEMENT_DIR'), 'requires private CLI and registration helper')
class LivePlacement(unittest.TestCase):
    def test_registered_legacy_and_current_placements(self):
        stage = Path(os.environ['RP13L_PLACEMENT_DIR']).resolve(strict=True)
        cli, helper = (stage / name for name in (build.CLI,build.HELPER))
        start = [profiles.file_hash(p) for p in (cli,helper)]
        _,rust = audit.discover(helper)
        self.enterContext(node_batch())
        for version, profile in profiles.profiles()[0].items():
            with self.subTest(version=version):
                node = inventory.node_sources(profile)
                check_controls(self, version, node, rust)
                rows = placements.execute(version, profile, cli)
                check = placements.summary(version, rows)
                print('placements',version,len(rows),len(check['different']),len(check['unproven']),
                      check['execution']['evidence'],flush=True)
                placements.verify(version,check)
                # Replay all 214 prior placements before removing project.rename.
                before_onboard = placements.replay_parser(
                    version, rows, cli, {'onboard'}, placements.BEFORE_ONBOARD, inventory=placements.PATHS)
                previous = placements.replay_project_parser(version, before_onboard, helper)
                historical = placements.replay_host_parser(version, previous, cli)
                original = [row for row in historical if row['args'][0] not in ('terminal', 'script')]
                ledger.verify(audit.baseline()['profiles'][version]['live']['placements'],
                              ledger.execution(original))
                check_swaps(self, version, rows)
                check_mutations(self, version, rows)
                placement_reasons(version, sample(version, rows))
                mutation = deepcopy(rows)
                mutation[0]['rust']['stdout'] = 'a'*64
                mutation[0]['differences'] = evidence.delta(mutation[0]['node'],mutation[0]['rust'])
                with self.assertRaises(ValueError):
                    placements.verify(version, placements.summary(version,mutation))
        self.assertEqual(start,[profiles.file_hash(p) for p in (cli,helper)])
