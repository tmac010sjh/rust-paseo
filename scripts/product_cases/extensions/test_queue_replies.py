"""Distinguish a missing queue API, a pre-send refusal and an actual daemon reply."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import audit, evidence, host_routes, inventory, ledger, profiles
from scripts.product_cases.extensions.profiles import HERE, LEGACY_VERSION, VERSION

WORKER = Path(__file__).with_suffix('.mjs').resolve()
CLIENTS = {VERSION: (VERSION,), LEGACY_VERSION: (LEGACY_VERSION, VERSION)}


def observe(profile, version, clients, cli):
    suffix = {VERSION: 'v021', LEGACY_VERSION: 'v0182'}[version]
    node = profile['oracle'][0]
    with tempfile.TemporaryDirectory(prefix='rp13l-queue-') as tmp:
        home, env = host_routes._home(Path(tmp) / 'host')
        path = home / 'config.json'
        initial = path.read_bytes()
        command = ([node, HERE / 'rust_status.mjs', profile['runtime']] if cli is None else
                   [cli, '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'])
        servers, results = set(), {}
        for boot in (1, 2):
            with host_routes.child(command, home.parent, env, umask=0o077) as daemon:
                address = host_routes.endpoint(daemon, home)
                for sdk, client in clients.items():
                    worker = subprocess.run([node, WORKER, client['runtime'], sdk, address, suffix, str(boot)],
                                            cwd=home.parent, env=env, umask=0o077, stdin=subprocess.DEVNULL,
                                            capture_output=True, timeout=35)
                    if worker.returncode or daemon.poll() is not None:
                        raise RuntimeError(f'queue capture failed on boot {boot} for SDK {sdk}')
                    data = json.loads(worker.stdout, object_pairs_hook=profiles.unique)
                    servers.add(data.pop('server'))
                    results[sdk, boot] = data
            if (daemon.returncode or path.read_bytes() != initial or list((home.parent / 'empty').iterdir())
                    or list((home / 'agents').rglob('*.json'))):
                raise ValueError('queue rejection shutdown or disk change')
        if len(servers) != 1 or not ledger.fingerprint(servers.pop()):
            raise ValueError('queue identity changed across clients or boots')
        return results


def expected(version, sdk, boot, *, node):
    """Rebuild whole requests, wire replies and SDK callbacks, including nulls."""
    exposed = not node or version == VERSION
    rows = []
    for step in (('first', 'retry') if boot == 1 else ('reopen',)):
        for op in ('withdraw', 'promote'):
            cid = evidence.case_id(version, f'sdk.queue.{sdk}.{op}.{step}')
            trace = []
            if sdk == LEGACY_VERSION:
                outcome = 'absent'
            else:
                error = "Update the host to view or manage an agent's message queue."
                if exposed:
                    agent = 'rp13l-missing'
                    error = f"Unknown agent '{agent}'" if node else 'Agent not found'
                    ids = dict(requestId=cid, agentId=agent, messageId='rp13l-message')
                    request = dict(ids, type=f'agent.queue.{op}.request')
                    payload = dict(ids, error=error, reason=None)
                    if op == 'withdraw':
                        payload.update(withdrawn=False, item=None)
                    else:
                        request.update(activeTurnBehavior='steer')
                        payload.update(promoted=False)
                    reply = dict(type=f'agent.queue.{op}.response', payload=payload)
                    trace = [['request', ledger.digest(request)], ['response', ledger.digest(reply)],
                             ['callback', ledger.digest(reply)]]
                outcome = ledger.digest(['threw', 'Error', error])
            rows.append(dict(case_id=cid, outcome=outcome, trace=trace))
    return dict(wire={'agentMessageQueue': True} if exposed else {},
                sdk={'agentMessageQueue': True} if exposed and sdk == VERSION else {}, rows=rows)


def changes(page):
    """Mutate real receipts, keeping unrelated evidence intact."""
    first, second, *rest = page['rows']
    yield 'missing', dict(page, rows=page['rows'][:-1])
    yield 'order', dict(page, rows=[second, first, *rest])
    for layer in ('wire', 'sdk'):
        yield layer + '-type', dict(page, **{layer: {'agentMessageQueue': 1}})
        yield layer + '-presence', dict(page, **{layer: {} if page[layer] else {'agentMessageQueue': True}})

    def replace(**fields):
        return dict(page, rows=[dict(first, **fields), second, *rest])

    yield 'duplicate-id', replace(case_id=second['case_id'])
    yield 'outcome', replace(outcome=ledger.digest(['returned', None]))
    trace = first['trace']
    yield 'extra-event', replace(trace=[*trace, ['response', ledger.digest({'type': 'unexpected'})]])
    if trace:
        request, response, callback = trace
        yield 'crossed-request', replace(trace=[second['trace'][0], response, callback])
        yield 'crossed-reply', replace(trace=[request, *second['trace'][1:]])
        yield 'missing-callback', replace(trace=[request, response])
        yield 'double-response', replace(trace=[request, response, response])
        yield 'early-callback', replace(trace=[request, callback, response])


def rejection(row):
    if row['outcome'] == 'absent':
        return 'method-absent'
    return 'daemon-rejected' if row['trace'] else 'sdk-rejected-before-send'


class QueueReplies(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.plans, _ = profiles.profiles()

    def test_versioned_registrations(self):
        rust = inventory.rust_sources()
        for version, static in audit.registrations().items():
            groups = inventory.freeze(inventory.node_sources(self.plans[version]), rust)
            for surface in ('route', 'emit', 'payload', 'ws'):
                ledger.verify(static['groups'][surface], groups[surface])
            methods = ledger.positions(groups, 'api', 'node')
            self.assertEqual(methods, ledger.positions(static['groups'], 'api', 'node'))
            direction = 'shared' if version == VERSION else 'rust_only'
            for op in ('withdraw', 'promote'):
                api = f'client:DaemonClientCore.{op}AgentQueueItem'
                self.assertEqual(api in methods, version == VERSION)
                request, reply = f'agent.queue.{op}.request', f'agent.queue.{op}.response'
                for kind, name in [('route', request), ('emit', reply), ('payload', reply),
                                   ('ws', 'session.in:' + request), ('ws', 'session.out:' + reply)]:
                    self.assertIn(name, groups[kind][direction])

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_reachability(self):
        self.assertEqual(self.plans.keys(), CLIENTS.keys())
        ids = set()
        rejected = 0
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as candidate:
            for version, profile in self.plans.items():
                clients = {sdk: self.plans[sdk] for sdk in CLIENTS[version]}
                node = observe(profile, version, clients, None)
                rust = observe(profile, version, clients, candidate.path)
                keys = [(sdk, boot) for boot in (1, 2) for sdk in CLIENTS[version]]
                self.assertEqual(list(node), keys)
                self.assertEqual(list(rust), keys)
                for sdk, boot in keys:
                    left, right = node[sdk, boot], rust[sdk, boot]
                    with self.subTest(version=version, sdk=sdk, boot=boot):
                        for peer, actual in [('node', left), ('rust', right)]:
                            wanted = expected(version, sdk, boot, node=peer == 'node')
                            self.assertEqual(actual, wanted)
                            ledger.verify(wanted, actual)
                            for label, change in changes(actual):
                                with self.subTest(peer=peer, change=label), self.assertRaises(ValueError):
                                    ledger.verify(wanted, change)
                                rejected += 1
                        print(version, sdk, boot, 'differences', evidence.delta(left, right), flush=True)
                        for a, b in zip(left['rows'], right['rows'], strict=True):
                            self.assertNotIn(a['case_id'], ids)
                            ids.add(a['case_id'])
                            layers = evidence.delta(dict(a['trace']), dict(b['trace']))
                            print(a['case_id'], 'node', rejection(a), 'rust', rejection(b),
                                  'different layers', layers, 'different outcome', a['outcome'] != b['outcome'],
                                  flush=True)
        self.assertEqual(len(ids), 18)
        print('queue cases', len(ids), 'negative controls', rejected, flush=True)
