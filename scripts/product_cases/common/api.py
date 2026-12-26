"""Review public declarations, independently of the types seen on the wire."""
import json
from oracle import CATALOG, export_registration, runtime_base


def api_plan(reviewed, live, domains, *, legacy=False):
    prefix = 'legacy:api:' if legacy else 'api:'

    def index(rows):
        table = {r['id']: r for r in rows}
        if not table or len(table) != len(rows):
            raise ValueError('empty or duplicate public API declarations')
        return table

    expected, actual = index(reviewed), index(live)
    if expected.keys() != actual.keys():
        raise ValueError(f'public API drift: new={sorted(actual.keys() - expected.keys())}, '
                         f'missing={sorted(expected.keys() - actual.keys())}')
    plan = []
    for name, row in expected.items():
        decl = dict(row)
        domain = decl.pop('domain')
        if domain not in domains or not decl['entries'] or not decl['signatures']:
            raise ValueError(f'unowned or incomplete public declaration: {name}')
        if decl != actual[name]:
            raise ValueError(f'public declaration changed: {name}')
        if decl['kind'] == 'missing-export':
            missing = ['upstream:missing-export']
        else:
            missing = [f"{decl['kind']}:signature-{n}:dual-trace"
                       for n in range(1, 1 + len(decl['signatures']))]
        plan.append({'behavior_id': prefix + name, 'domain': domain,
                     'cases': [], 'unimplemented': missing})
    return plan


def load_api(oracle, domains, *, legacy=False):
    node, base = oracle
    source = CATALOG / ('legacy/api-tree.json' if legacy else 'api-tree.json')
    live = export_registration((node, runtime_base(base)), 'api')
    return api_plan(json.loads(source.read_bytes()), live, domains, legacy=legacy)
