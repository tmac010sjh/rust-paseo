"""Independent server file, client-visible config, patch and reload obligations."""
import json

from oracle import CATALOG, export_registration, runtime_base

CHECKS = {
    'persisted': ['load-default', 'persist-restart'],
    'read': ['snapshot-default', 'snapshot-configured'],
    'patch': ['apply-and-notify', 'invalid-or-unsupported-value', 'retry'],
    'reload': ['reload-apply', 'reload-unchanged'],
}


def config_plan(reviewed, live, domains, *, legacy=False):
    prefix = 'legacy:config:' if legacy else 'config:'

    def index(rows):
        result = {(r['surface'], r['path']): r for r in rows}
        if len(result) != len(rows) or {s for s, _ in result} != CHECKS.keys():
            raise ValueError('duplicate or incomplete config surfaces')
        return result

    expected, actual = index(reviewed), index(live)
    if expected.keys() != actual.keys():
        raise ValueError(f'config key drift: new={sorted(actual.keys() - expected.keys())}, '
                         f'missing={sorted(expected.keys() - actual.keys())}')
    plan = []
    for (surface, path), row in expected.items():
        spec = dict(row)
        domain = spec.pop('domain')
        if domain not in domains or spec != actual[surface, path]:
            raise ValueError(f'config declaration drift: {surface}:{path}')
        checks = CHECKS[surface].copy()
        if surface == 'reload':
            # e.g. agents.metadataGeneration reloads as one object, not
            # separate keys for its providers and instructions.
            for side, root in [('persisted', path), ('read', spec['target'])]:
                owners = {r['domain'] for (s, k), r in expected.items()
                          if s == side and (k == root or k.startswith(root + '.'))}
                if owners != {domain}:
                    raise ValueError(f'detached config reload mapping: {side}:{root}')
            checks = [c + ':' + spec['target'] for c in checks]
        elif any(t in spec['type'] for t in ('array<', 'record<', '|')):
            checks.append('container-or-union-values')
        plan.append({'behavior_id': f'{prefix}{surface}:{path}', 'domain': domain,
                     'cases': [], 'unimplemented': checks})
    return plan


def load_config(oracle, domains, *, legacy=False):
    node, base = oracle
    source = CATALOG / ('legacy/config-tree.json' if legacy else 'config-tree.json')
    live = export_registration((node, runtime_base(base)), 'config')
    return config_plan(json.loads(source.read_bytes()), live, domains, legacy=legacy)
