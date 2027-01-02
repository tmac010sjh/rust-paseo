"""Independently review the outcome annotations added after the scope freeze."""
from collections import defaultdict
from copy import deepcopy
import json
import unittest

from scripts.product_cases.extensions import audit, evidence, inventory, ledger


def _check(row, expected, fields):
    actual = {k: row[k] for k in fields if k in row}
    if ledger.digest(actual) != ledger.digest(expected):
        raise ValueError('detached scope outcome')


def _outcome(rows):
    return dict(different=[r['case_id'] for r in rows if r['differences']],
                dual_success=[r['case_id'] for r in rows if r['driver'] != 'cli' and not r['differences']
                              and r['kind'] == 'positive' and r['node']['success'] is True
                              and r['rust']['success'] is True],
                parser_only=bool(rows) and all(r['driver'] == 'cli' for r in rows))


def _history(history, dual, local):
    actions, references, observed = defaultdict(list), defaultdict(list), defaultdict(list)
    for rows, index in ((dual['results'], actions), (dual['reference_only'], references)):
        for row in rows:
            for name in (row['behavior_id'], *row['related']):
                index[name.removeprefix('legacy:')].append(row)
    for row in local:
        # A decoded SDK echo cannot establish an original request or raw reply.
        for name in {label.split(':', 1)[1] for label in row['node'].get('sequence', ())
                     if label.startswith(('in:', 'raw:'))}:
            observed['ws:' + name].append(row)
    for record in history:
        key = record['upstream']
        extra = observed[record['old_id']]
        expected = dict(case_ids=[r['case_id'] for r in actions[key]],
                        node_only_cases=[r['case_id'] for r in references[key]],
                        outcome=_outcome(actions[key]), additional=[r['case_id'] for r in extra],
                        local_differences=[r['case_id'] for r in extra if r['differences']],
                        local_success=[r['case_id'] for r in extra
                                       if not r['differences'] and r['success_witness'] is True])
        _check(record, expected, expected)


def _provider_directory(peer):
    ids = peer.get('ids') if isinstance(peer, dict) else None
    if (not isinstance(ids, list) or not ids or any(not isinstance(value, str) for value in ids)
            or len(ids) != len(set(ids))):
        raise ValueError('invalid provider ids')
    layers = peer.get('availability')
    if not isinstance(layers, dict) or set(layers) != {'wire', 'sdk'}:
        raise ValueError('invalid provider layers')
    for values in layers.values():
        if (not isinstance(values, list) or len(values) != len(ids)
                or any(not isinstance(pair, (list, tuple)) or len(pair) != 2
                       or pair[0] != name or type(pair[1]) is not bool
                       for name, pair in zip(ids, values))):
            raise ValueError('invalid provider order or availability')
    return layers


def current_provider_groups():
    """The isolated PATH contains only the agy marker on the second boot."""
    def directory(names):
        expected = {}
        for boot in (1, 2, 3):
            for index, name in enumerate(names):
                expected['advertised-provider', f'{boot}:{name}'] = index
                for layer in ('wire', 'sdk'):
                    expected['availability', f'{boot}.{layer}:{name}'] = name == 'antigravity' and boot == 2
        return expected

    node = directory(('claude', 'codex', 'copilot', 'opencode', 'pi'))
    rust = directory(('pi', 'claude', 'codex', 'antigravity', 'opencode'))
    return inventory.freeze(node, rust)


def provider_outcomes(version, rows, *, current=False):
    """Verify every advertised position and flag before projecting the two cuts."""
    groups = current_provider_groups() if current else audit.observations()[version]['groups']
    positions, flags = defaultdict(dict), defaultdict(dict)
    if len(rows) != 3:
        raise ValueError('incomplete provider controls')
    for boot, row in enumerate(rows, 1):
        if not isinstance(row, dict) or type(row.get('boot')) is not int or row['boot'] != boot:
            raise ValueError('wrong provider boot')
        key = 'sdk.providers' if boot == 1 else f'sdk.providers.{boot}'
        if row.get('case_id') != evidence.case_id(version, key):
            raise ValueError('wrong provider case')
        for side in ('node', 'rust'):
            layers = _provider_directory(row.get(side))
            # The frozen inventory encodes each present scalar as JSON text.
            for index, name in enumerate(row[side]['ids']):
                positions[f'{boot}:{name}'][side] = json.dumps(index)
            for layer, values in layers.items():
                for name, available in values:
                    flags[f'{boot}.{layer}:{name}'][side] = json.dumps(available)
    for surface, entries in (('advertised-provider', positions), ('availability', flags)):
        pairs = [[(surface, key), values.get('node'), values.get('rust')]
                 for key, values in sorted(entries.items())]
        if ledger.digest(pairs) != groups[surface]['sha256']:
            source = 'current' if current else 'frozen'
            raise ValueError(f'provider drift from {source} directory: {surface}')

    def project(row, name):
        item = dict(boot=row['boot'], case_id=row['case_id'])
        for side in ('node', 'rust'):
            item[side] = {layer: dict(values).get(name) for layer, values in row[side]['availability'].items()}
        return item

    return {name: [project(row, name) for row in rows] for name in ('omp', 'opencode')}


def check_scope_outcomes(version, profile):
    """Resolve service steps in journey order, not in the SDK report's API order."""
    dual, local = profile['dual'], profile['live']['results']
    _history(profile['static']['history'], dual, local)
    services = [r for r in dual['results'] if r.get('journey') in ('signals-services', 'browser-host')]
    steps = {(r['journey'], r['step']): r for r in services}
    if (len(services) != 12 or set(steps) != {(journey, step) for journey, count in
            (('signals-services', 9), ('browser-host', 3)) for step in range(1, count + 1)}):
        raise ValueError('incomplete scope outcome service steps')
    signals = [steps['signals-services', n] for n in range(1, 10)]
    hosts = [steps['browser-host', n] for n in range(1, 4)]
    cases = {'speech': signals[:2], 'dictation': signals[2:6], 'browser-tools': signals[6:] + hosts}
    specific = {r['case_id']: r for r in local}

    def probe(label, boot, action):
        row = specific.get(evidence.case_id(version, label))
        if not row or row['action'] != action or type(row['boot']) is not int or row['boot'] != boot:
            raise ValueError('missing scope outcome probe')
        return row

    pages = [probe(f'http.{boot}.{page}', boot, ['GET', path]) for boot in (1, 2, 3)
             for page, path in (('index', '/'), ('rp13l-view', '/rp13l-view'))]
    providers = [probe('sdk.providers' + suffix, boot, 'listAvailableProviders')
                 for boot, suffix in enumerate(('', '.2', '.3'), 1)]
    directories = provider_outcomes(version, providers)
    probes = {'web-ui': pages, 'plugins': [probe('sdk.plugins', 1, 'listPlugins')],
              'speech': [probe('sdk.speech', 1, 'listLocalSpeechModels')],
              'omp': providers, 'opencode': providers}
    for name, record in profile['static']['review']['cuts'].items():
        rows, checks = cases.get(name, []), probes.get(name, [])
        outcome = _outcome(rows)
        outcome['local_differences'] = [r['case_id'] for r in checks if r['differences']]
        outcome['no_local_success'] = [r['case_id'] for r in checks if r['success_witness'] is not True]
        expected = dict(case_ids=[r['case_id'] for r in rows + checks], outcome=outcome)
        if name == 'browser-tools':
            expected['node_only_cases'] = [r['case_id'] for r in dual['reference_only']
                                           if r['journey'] == 'browser-pending' and r['reference_only'] is True]
        if name in directories:
            directory = directories[name]
            expected['availability'] = directory
            outcome['provider_differences'] = [r['case_id'] for r in directory if r['node'] != r['rust']]
            outcome['launch_witness'] = False
        _check(record, expected, ('case_ids', 'outcome', 'node_only_cases', 'availability'))


def changed_outcomes(static):
    """Leave the registered decisions and all underlying receipts untouched."""
    history = static['history']
    cuts = static['review']['cuts']

    def old(target, **patch):
        return dict(static, history=[dict(r, **patch) if r is target else r for r in history])

    def cut(key, **patch):
        changed = {**cuts, key: dict(cuts[key], **patch)}
        return dict(static, review=dict(static['review'], cuts=changed))

    schedule, = [r for r in history if r['old_id'] == 'ws:schedule/list']
    parser = next(r for r in history if r['outcome']['parser_only'])
    yield 'parser-as-action', old(parser, outcome=dict(parser['outcome'], parser_only=False))
    yield 'lost-retry', old(schedule, additional=schedule['additional'][::2])
    yield 'false-local-success', old(schedule, local_success=schedule['additional'])
    yield 'empty-only', old(schedule, outcome=dict(schedule['outcome'], different=[]))
    yield 'lost-dual-success', old(schedule, outcome=dict(schedule['outcome'], dual_success=[]))
    yield 'speech', cut('speech', case_ids=cuts['speech']['case_ids'][:-1])
    yield 'dictation', cut('dictation', case_ids=cuts['dictation']['case_ids'][::-1])
    browser = cuts['browser-tools']
    yield 'reference-as-dual', cut('browser-tools', case_ids=browser['node_only_cases'][:1] + browser['case_ids'][1:])
    yield 'lost-reference', cut('browser-tools', node_only_cases=browser['node_only_cases'][:-1])
    yield 'plugins', cut('plugins', outcome=dict(cuts['plugins']['outcome'], no_local_success=[]))
    yield 'page-fallback', cut('web-ui', case_ids=cuts['web-ui']['case_ids'][:-1])
    yield 'invented-launch', cut('opencode', outcome=dict(cuts['opencode']['outcome'], launch_witness=True))
    first, *rest = cuts['omp']['availability']
    yield 'absence-as-disabled', cut('omp', availability=[dict(first, rust=dict(first['rust'], sdk=False)), *rest])
    yield 'wrong-provider', cut('opencode', availability=cuts['omp']['availability'])


def check_provider_controls(test, version, providers, *, current=False):
    """Run the same mutations on the small fixture and on fresh SDK receipts."""
    outcomes = provider_outcomes(version, providers, current=current)
    other = 'frozen' if current else 'current'
    with (test.subTest(version=version, rejected_directory=other),
          test.assertRaisesRegex(ValueError, f'{other} directory: advertised-provider')):
        provider_outcomes(version, providers, current=not current)
    for layer in ('wire', 'sdk'):
        for row in outcomes['opencode']:
            test.assertIs(row['node'][layer], False)
            test.assertIs(row['rust'][layer], False if current else None)
        for row in outcomes['omp']:
            test.assertIsNone(row['node'][layer])
            test.assertIsNone(row['rust'][layer])
    for change in ('wire-order', 'sdk-order', 'all-reordered', 'extra-layer', 'wire-only',
                   'both-enabled', 'marker-ignored', 'still-enabled'):
        altered = deepcopy(providers)
        first, second, third = (row['rust'] for row in altered)
        if change in ('wire-order', 'sdk-order'):
            first['availability'][change.split('-')[0]].reverse()
        elif change == 'all-reordered':
            first['ids'].reverse()
            for pairs in first['availability'].values():
                pairs.reverse()
        elif change == 'extra-layer':
            first['availability']['unexpected'] = []
        elif change == 'wire-only':
            first['availability']['wire'][0][1] = True
        elif change == 'both-enabled':
            for side in ('node', 'rust'):
                for pairs in altered[0][side]['availability'].values():
                    next(pair for pair in pairs if pair[0] == 'pi')[1] = True
        elif change == 'marker-ignored':
            second['availability'] = first['availability']
        else:
            third['availability'] = second['availability']
        with test.subTest(version=version, change=change), test.assertRaisesRegex(ValueError, 'provider'):
            provider_outcomes(version, altered, current=current)


class ScopeOutcomes(unittest.TestCase):
    def controls(self, version, *, current=False):
        def peer(names, boot):
            return dict(ids=names, availability={
                layer: [[name, name == 'antigravity' and boot == 2] for name in names]
                for layer in ('wire', 'sdk')})
        return [dict(boot=n, case_id=evidence.case_id(version, 'sdk.providers' + suffix),
                     node=peer(['claude', 'codex', 'copilot', 'opencode', 'pi'], n),
                     rust=peer(['pi', 'claude', 'codex', 'antigravity'] + (['opencode'] if current else []), n))
                for n, suffix in enumerate(('', '.2', '.3'), 1)]

    def test_provider_order_and_availability_across_restarts(self):
        for version in ('0.21.0', '0.18.2'):
            frozen = self.controls(version)
            current = self.controls(version, current=True)
            check_provider_controls(self, version, frozen)
            check_provider_controls(self, version, current, current=True)
            for boot in range(3):
                # A single foreign receipt keeps its case ID and boot number in either direction.
                for use_current, expected, foreign in ((False, frozen, current), (True, current, frozen)):
                    mixed = expected.copy()
                    mixed[boot] = foreign[boot]
                    source = 'current' if use_current else 'frozen'
                    with (self.subTest(version=version, foreign_boot=boot + 1, source=source),
                          self.assertRaisesRegex(ValueError, f'{source} directory: advertised-provider')):
                        provider_outcomes(version, mixed, current=use_current)
                for layer in ('wire', 'sdk'):
                    for value in (True, 0, None):
                        altered = deepcopy(current)
                        altered[boot]['rust']['availability'][layer][-1][1] = value
                        with (self.subTest(version=version, boot=boot + 1, layer=layer, value=value),
                              self.assertRaisesRegex(ValueError, 'provider')):
                            provider_outcomes(version, altered, current=True)

    def test_provider_receipts_require_the_original_version_and_boot(self):
        for version, other in (('0.21.0', '0.18.2'), ('0.18.2', '0.21.0')):
            for current in (False, True):
                rows = self.controls(version, current=current)
                foreign = self.controls(other, current=current)
                for index, row in enumerate(rows):
                    missing = row.copy()
                    del missing['boot']
                    for change, replacement, error in (
                            ('missing', missing, 'boot'),
                            ('wrong type', dict(row, boot=True if not index else float(row['boot'])), 'boot'),
                            ('wrong boot number', dict(row, boot=rows[index - 1]['boot']), 'boot'),
                            ('other version', foreign[index], 'case'),
                            ('wrong boot case', dict(row, case_id=rows[index - 1]['case_id']), 'case')):
                        altered = rows.copy()
                        altered[index] = replacement
                        with (self.subTest(version=version, current=current, boot=index + 1, change=change),
                              self.assertRaisesRegex(ValueError, 'wrong provider ' + error)):
                            provider_outcomes(version, altered, current=current)

    def test_unregistered_provider_cannot_hide_in_both_directories(self):
        rows = self.controls('0.21.0')
        provider_outcomes('0.21.0', rows)
        altered = deepcopy(rows)
        for side in ('node', 'rust'):
            altered[0][side]['ids'].append('unexpected')
            for layer in ('wire', 'sdk'):
                altered[0][side]['availability'][layer].append(['unexpected', False])
        with self.assertRaisesRegex(ValueError, 'frozen directory'):
            provider_outcomes('0.21.0', altered)
