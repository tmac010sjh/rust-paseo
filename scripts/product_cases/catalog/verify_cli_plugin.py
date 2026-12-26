"""Acceptance for the local plugin required flag, not plugin installation."""
import copy
from collections import Counter

import run
from cli_config import cli_config_side, encode, fingerprint
from cli_plugin import attach_cli_plugin, plugin_output
from process import differences


def check_cli_plugin(plan, binary, oracle, rejects):
    items = [dict(i, cases=cs) for i in plan
             if (cs := [c for c in i['cases'] if c.get('driver') == 'cli-plugin'])]
    cases = {c['scenario']: c for i in items for c in i['cases']}
    if (Counter(c['args'][5] for c in cases.values()) != {'require': 5, 'unrequire': 5}
            or any(i['domain'] != 'services' or 'action' not in i['unimplemented'] for i in items)
            or any('config:persisted:plugins' not in c['related'] or c['args'][-1] != '--offline'
                   for c in cases.values())):
        raise AssertionError('missing plugin coverage or partial probes cleared obligations')
    rejects('offline plugin detached from file', attach_cli_plugin,
            [dict(i, cases=[]) for i in plan if i['behavior_id'] != 'config:persisted:plugins'])
    steps = [c for c in cases.values() if c['journey'] == 'cli-plugin-edit']
    rejects('lost plugin step', cli_config_side, steps[:-1], [binary])
    # Never attempt an online invocation, even if the guard itself regresses.
    bad = copy.deepcopy(steps)
    bad[0]['args'].pop()
    rejects('lost --offline', cli_config_side, bad, [])

    rows = run.execute(items, binary, oracle)
    report = run.summarize(items, 'services', {}, rows, focused=True)
    left = {r['scenario']: r['node'] for r in rows}
    if failures := [name for name, obs in left.items() if not obs['assertion_ok']]:
        raise AssertionError('offline plugin contract drift: ' + ', '.join(failures))
    if (sum(obs['success'] for obs in left.values()) != 6 or
            Counter(obs['error'] for obs in left.values()) != {None: 6, 'plugin-absent': 3, 'plugin-invalid-id': 1}
            or bool(report['no_dual_success']) == any(r['rust']['success'] for r in rows)):
        raise AssertionError('mistaken plugin success or rejection')
    if left['require-disabled']['before_sha256'] != left['clear-default']['disk_sha256']:
        raise AssertionError('final clear did not restore the original file')
    for name in ('retry-disabled', 'retry-clear'):
        if (left[name]['change'] != 'replaced' or left[name]['before_sha256'] != left[name]['disk_sha256']):
            raise AssertionError('expected atomic same-value plugin rewrite')
    # Clearing must remove the key on disk while returning required=false.
    wrong = copy.deepcopy(cases['clear-disabled']['after'])
    wrong['plugins']['alpha']['required'] = False
    default = dict(plugin_output(cases['require-default']), enabled=False)
    for name, key, value in [
            ('clear-disabled', 'disk_sha256', fingerprint(encode(wrong))),
            ('require-default', 'stdout_sha256', fingerprint(encode(default))),
            ('absent-home', 'disk_sha256', fingerprint(b'')),
            ('unknown-plugin', 'change', 'replaced'), ('retry-clear', 'change', 'same'),
            ('clear-default', 'private', False), ('invalid-id', 'error', 'plugin-absent')]:
        bad = dict(left[name], **{key: value})
        rejects('plugin evidence ' + name, differences, bad, bad, cases[name])
    print(f'real Node/Rust offline plugin: {report["matched"]}/{len(rows)} matched; '
          f'{sum(r["rust"]["error"] == "missing-command" for r in rows)} missing-command rejections')
