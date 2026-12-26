"""Checks of configuration contracts and real, redacted daemon observations."""
import copy
import json
from pathlib import Path

import run
from catalog import DOMAINS
from config import config_plan
from process import differences

HERE = Path(__file__).resolve().parent


def check_config(rejects, *, legacy=False):
    source = HERE / ('legacy/config-tree.json' if legacy else 'config-tree.json')
    reviewed = json.loads(source.read_bytes())
    live = [{k: v for k, v in row.items() if k != 'domain'} for row in reviewed]
    if legacy:
        new = json.loads((HERE / 'config-tree.json').read_bytes())
        other = [{k: v for k, v in r.items() if k != 'domain'} for r in new]
        rejects('current tools on historical daemon', config_plan, reviewed, other, DOMAINS)
        if len(live) != 150 or any(r['path'].startswith(('tools.', 'daemon.tools.')) for r in live):
            raise AssertionError('wrong historical config contracts')
    rejects('missing persisted key', config_plan, reviewed, live[1:], DOMAINS)
    rejects('new config key', config_plan, reviewed, live + [dict(live[0], path='future')], DOMAINS)
    rejects('duplicate config key', config_plan, reviewed, live + [live[0]], DOMAINS)
    rejects('wrong config type', config_plan, reviewed, [dict(live[0], type='boolean'), *live[1:]], DOMAINS)
    # Corrupt both copies: a superficially equal comparison must still reject
    # a detached file -> RPC mapping or a cross-domain owner mismatch.
    rejects('wrong reload target', config_plan, [*reviewed[:-1], dict(reviewed[-1], target='future')],
            [*live[:-1], dict(live[-1], target='future')], DOMAINS)
    rejects('wrong reload ownership', config_plan, [*reviewed[:-1], dict(reviewed[-1], domain='agents')],
            live, DOMAINS)


def check_config_journeys(plan, rows, identity, rejects, *, legacy=False):
    # Exercise report validation using the real observations. Do not require any
    # particular candidate defect: both a gap and a future fix must be reportable.
    subset = [dict(i, cases=steps) for i in plan
              if (steps := [c for c in i['cases'] if c.get('driver') == 'sdk' and c.get('initial')])]
    results = [r for r in rows if r.get('journey', '').startswith('config-')]
    def summarize(observations):
        return run.summarize(subset, 'daemon', identity, observations, legacy=legacy, focused=True)

    report = summarize(results)
    restart = sorted((r for r in results if r['journey'] == 'config-restart'), key=lambda r: r['step'])
    if [(r['scenario'], r['boot']) for r in restart] != [
            ('read-initial', 1), ('patch-enabled', 1), ('retry-enabled', 1),
            ('read-after-retry', 1), ('read-restarted', 2)]:
        raise AssertionError('missing restart, write, retry or read-back')
    original, *saved = [r['node']['disk_sha256'] for r in restart]
    if original in saved or len(set(saved)) != 1:
        raise AssertionError('Node did not retain exactly the committed config')
    rejects('lost reboot step', summarize,
            [r for r in results if r['scenario'] != 'read-restarted'])
    for label in ('boot', 'step', 'event order', 'unknown event', 'rewritten', 'raw default',
                  'wrong read', 'wrong file', 'disk digest'):
        faulty = copy.deepcopy(results)
        by_name = {r['scenario']: r for r in faulty}
        retry = by_name['retry-enabled']['node']
        sequence = by_name['config-change-release']['node']['sequence']
        if label in ('boot', 'step'):
            by_name['read-restarted'][label] = 1
        elif label == 'event order':
            sequence[3], sequence[4] = sequence[4], sequence[3]
        elif label == 'unknown event':
            sequence[3] = 'out:unknown'
        elif label == 'rewritten':
            retry['config']['unchanged'] = False
        elif label == 'raw default':
            by_name['read-initial']['node']['config']['wire'] = ['missing']
        elif label == 'wrong read':
            by_name['read-restarted']['node']['config']['responses'] = ['false']
        elif label == 'wrong file':
            retry['config']['disk'] = 'false'
        else:
            retry['disk_sha256'] = original
        rejects('config ' + label, summarize, faulty)
    check_reload(subset, results, rejects, legacy)
    print(f'real {report["upstream_version"]} Node/Rust config: {report["matched"]}/{len(results)} matched; '
          'write, retry, reboot, notification, reload and recovery checked')


def check_reload(subset, results, rejects, legacy):
    prefix = 'legacy:config:' if legacy else 'config:'
    steps = sorted((r for r in results if r['journey'] == 'config-reload'), key=lambda r: r['step'])
    if [r['scenario'] for r in steps] != [
            'read-before-reload', 'reload-edited', 'reload-unchanged', 'read-after-reload',
            'reload-invalid-type', 'read-after-rejection', 'reload-repaired', 'read-repaired']:
        raise AssertionError('incomplete external edit and recovery journey')
    cases = {c['scenario']: c for i in subset for c in i['cases']}
    by_name = {r['scenario']: r for r in steps}
    for r in steps:
        if cases[r['scenario']]['method'] != 'reloadDaemonConfig':
            continue
        if (prefix + 'reload:daemon.autoArchiveAfterMerge' not in r['related']
                or prefix + 'patch:autoArchiveAfterMerge' in r['related']):
            raise AssertionError('reload is not a config patch')
        if r['rust']['outcome'] == 'sdk-unsupported' and r['status'] != 'different':
            raise AssertionError('missing capability was accepted as a rejection')
    edited = by_name['reload-edited']
    if edited['node']['config']['reload'] != ('applied-with-mcp' if legacy else 'applied'):
        raise AssertionError('wrong initial reload paths')
    if legacy:
        if prefix + 'reload:daemon.mcp.injectIntoAgents' not in edited['related']:
            raise AssertionError('missing historical reload association')
        bad = copy.deepcopy(edited['node'])
        bad['config']['reload'] = 'applied'
        rejects('lost historical second path', differences, bad, bad, cases['reload-edited'])
        for name in ('read-before-reload', 'read-after-reload', 'read-after-rejection', 'read-repaired'):
            enabled = name == 'read-before-reload'
            for layer in ('sdk', 'wire'):
                bad = copy.deepcopy(by_name[name]['node'])
                if bad['config']['inject'][layer] != [str(enabled).lower()]:
                    raise AssertionError('missing historical injection state')
                bad['config']['inject'][layer] = [str(not enabled).lower()]
                rejects('wrong injection state ' + layer, differences, bad, bad, cases[name])
    negative = by_name['reload-invalid-type']
    if (negative['kind'] != 'rejection' or negative['node']['success']
            or negative['node']['sequence'] != ['in:daemon.config.reload.request', 'out:rpc_error']):
        raise AssertionError('missing typed reload rejection')
    # Identical invalid evidence must be rejected even without a comparison delta.
    for name, field, swapped in [
            ('reload-edited', 'reload', 'unchanged'),
            ('reload-unchanged', 'reload', 'applied'),
            ('reload-invalid-type', 'reload', 'other'),
            ('reload-invalid-type', 'disk', 'false'),
            ('read-before-reload', 'responses', ['true']),
            ('read-after-rejection', 'responses', ['false']),
            ('read-repaired', 'responses', ['true'])]:
        bad = copy.deepcopy(by_name[name]['node'])
        bad['config'][field] = swapped
        rejects('reload ' + field, differences, bad, bad, cases[name])
    bad = dict(negative['node'], requests=0, received=0, sequence=[], correlated=False)
    rejects('unsent reload rejection', differences, bad, bad, cases['reload-invalid-type'])
    bad = dict(negative['node'], outcome='sdk-unsupported')
    rejects('unsupported with response', differences, bad, bad, cases['reload-invalid-type'])
