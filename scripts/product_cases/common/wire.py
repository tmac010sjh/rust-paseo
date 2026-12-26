"""Audit wire registrations. An inventory row without an executor is a gap."""
import json
from oracle import CATALOG, export_registration, runtime_base

ROLES = {
    'session.in': {'client-message', 'reverse-response'},
    'session.out': {'response', 'reverse-request', 'error', 'event'},
    'ws.in': {'control', 'envelope'}, 'ws.out': {'control', 'envelope'},
    'tunnel.out': {'control'},
}


def wire_plan(reviewed, live, domains, *, legacy=False):
    prefix = 'legacy:ws:' if legacy else 'ws:'

    def index(rows):
        result = {}
        for row in rows:
            name = f"{prefix}{row['layer']}:{row['type']}"
            if name in result:
                raise ValueError(f'duplicate wire behavior: {name}')
            result[name] = row
        return result

    expected, actual = index(reviewed), index(live)
    if not expected or expected.keys() != actual.keys():
        raise ValueError(f'wire registration drift: new={sorted(actual.keys() - expected.keys())}, '
                         f'missing={sorted(expected.keys() - actual.keys())}')
    plan = []
    for name, row in expected.items():
        fields = dict(row)
        owner, role = fields.pop('domain'), fields.pop('role')
        if owner not in domains or role not in ROLES.get(row['layer'], set()):
            raise ValueError(f'unowned or misdirected wire behavior: {name}')
        if fields != actual[name]:
            raise ValueError(f'wire schema drift: {name}')
        # These are open obligations, not runnable cases or evidence. In
        # particular requestId presence alone never proves request semantics.
        plan.append({'behavior_id': name, 'domain': owner, 'cases': [],
                     'unimplemented': [role + ':dual-trace']})
    return plan


def load_wire(oracle, domains, *, legacy=False):
    node, base = oracle
    source = CATALOG / ('legacy/ws-tree.json' if legacy else 'ws-tree.json')
    live = export_registration((node, runtime_base(base)), 'ws')
    return wire_plan(json.loads(source.read_bytes()), live, domains, legacy=legacy)
