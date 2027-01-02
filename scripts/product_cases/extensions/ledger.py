"""Immutable projections for review. A registered difference is still a difference."""
from collections import Counter, defaultdict
from functools import cache
import re
from urllib.parse import quote

from . import (alias_actions, aliases, claims, evidence, host_actions, host_history, host_routes, inventory, journey,
               messages, review, rust_status, send_contract, send_history)
from . import profiles
from .profiles import HERE, ROOT, catalog, file_hash
from .build import SDK
from .regression import case_ids as extension_case_ids, expected_failures
from cli_list import list_cases
from sdk import compile_sdk

digest = catalog.digest
# Independent of the collected replay and of both submitted ledgers.
TUI_REPLAY_SHA256 = digest(dict(case_id='rp13l.extensions.tui.replay.r1', replay=True,
                               cli_exposed=False, clean=True))
DIRECTIONS = ('rust_only', 'node_only', 'changed', 'shared')

# Count and digest of the ordered case IDs from each verified RP-13B plan.
# Node browser references never contribute to dual coverage. No outcome is pinned here.
PUBLIC_ORDERS = {
    review.VERSION: {
        'dual': (1305, '3fbe3826e85c0b7f0c674e3199e1f9836f6aab905a8726cea2c95dc4f33eca80'),
        'reference': (5, 'cc3d1df930eb750ea7f1a0ab5d967bc3797fa347be5c148c2b8f48a9bbf8ee27'),
    },
    review.LEGACY_VERSION: {
        'dual': (1263, 'bfab880dca0e4fad699d837c9aced371551a5fd454129ecdd45dc0852e33bbd6'),
        'reference': (5, '902d867fadf920a0801e3b2a6396cd44345dc9d2498da7d09a65001c3225ba72'),
    },
}

# Canonical digest of the historical frozen.json. Only this complete reference
# predates the current contracts. Copying its pending fields cannot opt a draft out.
HISTORICAL_LEDGER = '9f2c59fb894bae7b10c0bed5a6631cc54b799aac887872ce08302ac15d42907d'

# Ordered open obligations projected from each reviewed plan, including reserved IDs,
# historical sources, dual case links and separate Node-only references.
PUBLIC_PENDING = {
    review.VERSION: 'ad036ab5d631beb6a59ae254d26feb27a9e00f31e948012a87b3ad3577faefca',
    review.LEGACY_VERSION: 'e128034c7625ff49aa0a754d6befd2ab559f32c9a6819411852ffaa8b0721500',
}


def inputs():
    # Catch registration via macros, indirect dispatch, split client modules or
    # new source files even when literal extraction cannot name the new action.
    sources = {}
    for folder in sorted((ROOT / 'crates').glob('paseo-*')):
        files = [folder / 'Cargo.toml', *(folder / 'src').rglob('*.rs'), *(folder / 'examples').rglob('*.rs')]
        if (folder / 'build.rs').exists():
            files.append(folder / 'build.rs')
        sources[folder.name] = digest({str(p.relative_to(folder)): file_hash(p) for p in files})
    if not {'paseo-cli','paseo-daemon','paseo-protocol','paseo-providers'} <= sources.keys():
        raise ValueError('incomplete Rust sources')
    drivers = [HERE.parent / 'run.py', *(HERE.parent / 'common').rglob('*.py'),
               *(HERE.parent / 'common').rglob('*.mjs')]
    sdk = [SDK / 'Cargo.toml', SDK / 'Cargo.lock', SDK / 'examples/status.rs', *(SDK / 'src').rglob('*.rs')]
    if (SDK / 'build.rs').exists():
        sdk.append(SDK / 'build.rs')
    return dict(crates=sources, workspace=digest([file_hash(ROOT / name) for name in ('Cargo.toml','Cargo.lock')]),
                rust_sdk={str(p.relative_to(SDK)):file_hash(p) for p in sorted(sdk)},
                drivers={str(p.relative_to(HERE.parent)):file_hash(p) for p in sorted(drivers)},
                comparators={f:file_hash(ROOT / 'scripts' / f) for f in
                             ('wire_catalog/catalog.py','parity/matrix.py','cli_outcomes/peer.py')},
                helper={f:file_hash(HERE / 'registration' / f)
                        for f in ('registration.rs','sdk.rs','Cargo.toml','Cargo.lock')},
                policy={f:file_hash(HERE / f) for f in ('decisions.json','exclusions.json','incidents.json')},
                tui={f:file_hash(ROOT / 'scripts/tui' / f) for f in ('offline.py','sample.jsonl')},
                probes={p.name:file_hash(p) for p in HERE.iterdir() if p.suffix in ('.py','.mjs')
                        and p.name != 'pins.py' and not p.name.startswith('test_')})


def behavior(kind, name):
    if kind == 'host-send':
        return 'ws:' + name
    if (kind, name) == ('command-alias', 'plugin.add'):
        return 'cli:plugin.install'
    if kind in ('ws','api','config','cli'):
        return kind + ':' + name
    if kind in ('option','default','positional','alias','value-alias'):
        return 'cli:' + name.split(':',1)[0]
    if kind in ('payload','route','emit'):
        return 'ws:session.' + ('in:' if kind == 'route' else 'out:') + name
    if kind == 'config-value':
        return 'config:read:' + name.split(':',1)[1]
    if kind in ('sequence','observation') and name.startswith('sdk.'):
        return 'api:client:DaemonClientCore.' + evidence.METHODS[name.split('.')[1]]
    return None


@cache
def _terminal_cases(legacy):
    """Bind CLI actions and the independent SDK call to the reviewed list RPCs."""
    version = review.LEGACY_VERSION if legacy else review.VERSION
    snapshot = profiles.reviewed_snapshot(legacy)
    folder = 'legacy/' if legacy else ''
    tree = profiles.read_pinned(folder + 'cli-tree.json', snapshot)
    cases = profiles.read_pinned('legacy-cases.json' if legacy else 'cases.json', snapshot)
    plan = catalog.compile_plan(cases, tree, version=version)
    commands = {item['behavior_id']: item['cases'] for item in plan if item['domain'] == 'terminal'}
    profiles.read_pinned(folder + 'cli-list.json', snapshot)
    for case in list_cases(legacy=legacy):
        if case['domain'] == 'terminal':
            commands[case['behavior_id']].append(case)
    targets = {link: [] for rows in commands.values() for case in rows for link in case.get('related', ())}
    specs = profiles.read_pinned(folder + 'sdk-cases.json', snapshot)
    for case in compile_sdk(specs, legacy=legacy):
        if case['behavior_id'] in targets:
            targets[case['behavior_id']].append(case)
    # The SDK owner can precede or follow the CLI. Keep each owner's case order
    # exact and separately check who contributes evidence to each RPC.
    callers = {target: Counter() for target in targets}
    for owner, rows in (commands | targets).items():
        for case in rows:
            for link in (owner, *case.get('related', ())):
                if link in callers:
                    callers[link][case['case_id']] += 1
    return ({owner: digest(rows) for owner, rows in commands.items()},
            {key: (digest(rows), callers[key]) for key, rows in targets.items()})


def associations(profile):
    items, links = {}, defaultdict(list)
    case_ids = set()
    terminal_targets = {}
    plan = profile.get('plan')
    if not isinstance(plan, list):
        raise ValueError('missing or invalid audit plan')
    for item in plan:
        if not isinstance(item, dict):
            raise ValueError('invalid audit behavior')
        owner = item.get('behavior_id')
        domain = item.get('domain')
        cases = item.get('cases')
        if not isinstance(owner, str) or not owner or not isinstance(domain, str) or not domain:
            raise ValueError('invalid audit behavior owner')
        if not isinstance(cases, list):
            raise ValueError('invalid audit case list: ' + owner)
        name = owner.removeprefix('legacy:')
        if name in items:
            raise ValueError('duplicate audit behavior: ' + name)
        items[name] = item
        for case in cases:
            if not isinstance(case, dict):
                raise ValueError('invalid audit case: ' + name)
            cid = case.get('case_id')
            related = case.get('related', ())
            if (case.get('behavior_id') != owner or case.get('domain') != domain
                    or not isinstance(cid, str) or not cid or cid in case_ids):
                raise ValueError('duplicate or misassigned audit case: ' + name)
            if (not isinstance(related, (list, tuple))
                    or any(not isinstance(link, str) or not link for link in related)
                    or len(set(related)) != len(related)):
                raise ValueError('invalid audit case links: ' + cid)
            case_ids.add(cid)
            for key in [owner, *related]:
                links[key].append(cid)
        if domain == 'terminal' and owner.startswith(('cli:', 'legacy:cli:')):
            expected, targets = _terminal_cases(owner.startswith('legacy:'))
            if digest(cases) != expected.get(owner):
                raise ValueError('terminal audit case order or identity drift: ' + owner)
            for case in cases:
                for target in case.get('related', ()):
                    terminal_targets[target] = targets[target]
    # RPC entries can precede or follow their CLI caller in the public plan.
    unknown = sorted(links.keys() - {item['behavior_id'] for item in plan})
    if unknown:
        raise ValueError('unregistered audit case link: ' + unknown[0])
    for target, (direct, callers) in terminal_targets.items():
        item = items[target.removeprefix('legacy:')]
        if item['domain'] != 'terminal':
            raise ValueError('misassigned terminal RPC target: ' + target)
        if digest(item['cases']) != direct or Counter(links[target]) != callers:
            raise ValueError('terminal RPC case or caller drift: ' + target)
    return items, links


def registration_id(version, kind, name):
    return evidence.case_id(version, 'audit.' + kind + '.' + quote(name, safe=''))


def details(profile, version, node, rust, groups):
    inventory.verify(groups, node, rust)
    items, links = associations(profile)
    prefix = 'legacy:' if version == review.LEGACY_VERSION else ''
    rows = []
    for kind, table in groups.items():
        for direction in DIRECTIONS:
            for name in table.get(direction, []):
                key = kind, name
                item = items.get(behavior(kind,name), {})
                anchor = item.get('behavior_id')
                if kind == 'cli' and key in node:
                    if anchor != prefix + 'cli:' + name:
                        raise ValueError('missing or wrong-version CLI behavior: ' + name)
                    if name.partition('.')[0] in ('script', 'terminal'):
                        if (item['domain'] != 'terminal'
                                or links[anchor] != [case['case_id'] for case in item['cases']]):
                            raise ValueError('misassigned terminal command: ' + name)
                cid = registration_id(version, kind, name)
                rows.append(dict(case_id=cid, surface=kind, position=name, direction=direction,
                                 node_sha256=digest(node[key]) if key in node else None,
                                 rust_sha256=digest(rust[key]) if key in rust else None,
                                 owner=item.get('domain','extensions'), anchor=anchor,
                                 linked_cases=links.get(anchor, []),
                                 pending_cases=list(item.get('pending_case_ids',{}).values()),
                                 decision='unverified' if direction == 'shared' else 'pending'))
                if kind == 'payload' and direction != 'shared':
                    rows[-1].update(node_variants=node.get(key), rust_variants=rust.get(key))
    if not rows or len({r['case_id'] for r in rows}) != len(node.keys() | rust.keys()):
        raise ValueError('detached or duplicate audit record')
    return rows


def static(profile, version, rust):
    from . import placements
    node = inventory.node_sources(profile)
    placements.check(node, rust)
    policy = review.decisions(profile)
    for key, positions in review.scope_surfaces(node, rust).items():
        policy['cuts'][key]['registrations'] = positions
    history = review.history(profile, version, rust)
    groups = inventory.freeze(node, rust)
    rows = details(profile, version, node, rust, groups)
    baseline = dict(upstream=profile['snapshot'], plan=digest(profile['plan']), review=digest(policy),
                    history=digest(history), entries=digest(rows), groups=groups)
    return baseline, dict(entries=rows, review=policy, history=history,
                          counts=dict(Counter(r['direction'] for r in rows)))


def live(version, observations, mcp):
    rows = evidence.local(version, observations)
    node, rust = (evidence.observed(rows, peer) for peer in ('node','rust'))
    if [r['case_id'] for r in mcp] != [evidence.case_id(version,'mcp.' + flag) for flag in ('off','on')]:
        raise ValueError('missing MCP control or opt-in observation')
    for index, source in ((node,mcp[1]['node']['http']), (rust,mcp[1]['rust']['tcp'])):
        listing, = [r['tools'] for r in source if r.get('method') == 'tools/list']
        for name, fingerprint in listing:
            inventory.put(index, 'mcp-live', name, fingerprint)
    for row in mcp:
        inventory.put(node, 'mcp-http', row['case_id'], digest(row['node']['http']))
        inventory.put(rust, 'mcp-http', row['case_id'], digest(row['rust']['http']))
    groups = inventory.freeze(node, rust)
    proof = [r for r in rows if r['differences']]
    unproven = {}
    for row in rows:
        if 'features' not in row['node']:
            continue
        for layer in ('wire','sdk'):
            # No generic action can stand in for every combination of a
            # capability. Leave every unbound claim blocking until reviewed.
            unproven[f"{row['boot']}.{layer}"] = evidence.unproven(
                row['node']['features'][layer], row['rust']['features'][layer], set())
    local = dict(results=rows, mcp=mcp, host_directory=evidence.host_directory(observations),
        host_multiplexing=evidence.host_multiplexing(version, observations),
        root_differences=[dict(g._asdict()) for g in evidence.root_probe.compare(
            rows[0]['node']['names'], rows[0]['rust']['names'])],
        different=[r['case_id'] for r in proof],
        no_dual_success=[r['case_id'] for r in rows if not r['success_witness']],
        capabilities_without_action=unproven)
    claims.directory_boundary(version, local)
    claims.physical_link_boundary(version, local)
    return dict(cases=digest(rows), mcp=digest(mcp), groups=groups), local


def verify(expected, current):
    if not current or digest(expected) != digest(current):
        raise ValueError('unreviewed ledger drift')


def fingerprint(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def positions(groups, name, side=None):
    """Reject duplicated positions, including those repeated under different directions."""
    table = groups.get(name, {})
    if not isinstance(table, dict) or table.keys() - {*DIRECTIONS, 'sha256'} or not fingerprint(table.get('sha256')):
        raise ValueError('invalid observation group: ' + name)
    seen, selected = set(), set()
    for direction in DIRECTIONS:
        entries = table.get(direction, [])
        if (not isinstance(entries, list) or not all(isinstance(k, str) and k for k in entries)
                or len(set(entries)) != len(entries) or seen.intersection(entries)):
            raise ValueError('invalid observation positions: ' + name)
        seen.update(entries)
        if side is None or direction in ('shared','changed',side + '_only'):
            selected.update(entries)
    if not selected:
        raise ValueError('empty observation group: ' + name)
    return selected


def check_regression(record):
    require_execution(record)
    if (set(record) != {'count','order','evidence','failed','unimplemented','inventory'}
            or not fingerprint(record['inventory'])
            or not all(isinstance(record[k], list) for k in ('failed','unimplemented'))):
        raise ValueError('invalid regression evidence')
    ids = extension_case_ids()
    if record['count'] != len(ids) or record['order'] != digest(ids):
        raise ValueError('extension regression plan drift')
    if record['failed'] != expected_failures():
        raise ValueError('unreviewed regression failures')


def check_observations(data):
    """Check the active plan independently of a self-consistent old file and its pin."""
    if set(data) != set(review.VERSIONS):
        raise ValueError('incomplete observation freeze')
    required = {'cli.root.help'}
    required.update(f'cli.{key}.{kind}' for key in aliases.arguments() for kind in ('control','alias'))
    sequences, switches = set(), set()
    for boot, actions in enumerate(journey.ACTIONS, 1):
        required.update((f'disk.{boot}', f'session.{boot}.features', f'session.{boot}.greeting'))
        required.update(f'http.{boot}.' + (p.strip('/').replace('/', '.') or 'index') for p in journey.PAGES)
        for action in actions:
            suffix = f'.{boot}' if boot > 1 and action in ('providers','config') else ''
            sequences.add('sdk.' + action + suffix)
        switches.update(f'{boot}.{layer}:mcp.{key}' for layer in ('wire','sdk')
                        for key in ('enabled','injectIntoAgents'))
    surfaces = {'observation', 'member', 'sequence', 'advertised-provider', 'availability', 'capability',
                'config-value', 'mcp-live', 'mcp-http'}
    for version, profile in data.items():
        main = version == review.VERSION
        keys = {'cases', 'mcp', 'groups'} | ({'extensions','tui'} if main else set())
        if set(profile) != keys or not all(fingerprint(profile[k]) for k in keys - {'groups','extensions'}):
            raise ValueError('missing observation evidence')
        if main:
            check_regression(profile['extensions'])
        groups = profile['groups']
        if set(groups) != surfaces:
            raise ValueError('missing or unexpected surface')
        boots = {str(i) for i in range(1, len(journey.ACTIONS) + 1)}
        layers = {f'{boot}.{layer}' for boot in boots for layer in ('sdk', 'wire')}
        mcp = {evidence.case_id(version, 'mcp.' + k) for k in ('off','on')}
        for side in ('node','rust'):
            if (positions(groups, 'observation', side) != required | sequences
                    or positions(groups, 'sequence', side) != sequences
                    or positions(groups, 'mcp-http', side) != mcp
                    or {k.split(':')[0] for k in positions(groups, 'member', side)} != sequences
                    or {k.split(':')[0] for k in positions(groups, 'capability', side)} != layers
                    or not switches <= positions(groups, 'config-value', side)):
                raise ValueError('missing boot control: ' + version)
            positions(groups, 'mcp-live', side)
            providers = positions(groups, 'advertised-provider', side)
            if {k.split(':')[0] for k in providers} != boots:
                raise ValueError('missing provider boot')
            expected = {f'{boot}.{layer}:{name}' for item in providers for boot,name in [item.split(':',1)]
                        for layer in ('wire','sdk')}
            if positions(groups, 'availability', side) != expected:
                raise ValueError('incomplete provider observation')


def execution(rows):
    """Freeze only complete, ordered, already redacted driver results."""
    ids = [r['case_id'] for r in rows]
    if not ids or not all(isinstance(cid, str) and cid for cid in ids) or len(set(ids)) != len(ids):
        raise ValueError('missing or duplicate execution')
    return dict(count=len(ids), order=digest(ids), evidence=digest(rows))


def action_execution(version, source):
    """Rebuild both sides from the reviewed CLI contracts without reading the submitted digest."""
    rows = []
    for case in source.cases(version):
        node, rust = (source.expected(version, case, side) for side in ('node', 'rust'))
        rows.append(dict(case, node=node, rust=rust, differences=evidence.delta(node, rust)))
    return execution(rows)


def require_execution(record):
    if (not isinstance(record, dict) or type(record.get('count')) is not int or record['count'] < 1
            or not fingerprint(record.get('order')) or not fingerprint(record.get('evidence'))):
        raise ValueError('missing ordered execution')


def guard(frozen, actual, *, require_current=False):
    from . import placements

    historical = digest(frozen) == HISTORICAL_LEDGER
    for data, archived in ((frozen, historical), (actual, historical and not require_current)):
        if (set(data) != {'schema','inputs','profiles'} or set(data['profiles']) != set(review.VERSIONS)
                or type(data['schema']) is not int or data['schema'] != 1 or not data['inputs']
                or any(set(parts) != {'static','live'} or not all(part.get('groups') for part in parts.values())
                       for parts in data['profiles'].values())):
            raise ValueError('incomplete frozen ledger')
        # An old execution receipt in one profile must not mask a stale
        # checklist in the other when a historical ledger is resubmitted.
        for version in review.VERSIONS:
            pending = frozen['profiles'][version]['live']['pending'] if archived else PUBLIC_PENDING[version]
            if data['profiles'][version]['live'].get('pending') != pending:
                raise ValueError(f'{version} pending obligation drift')
        for version, parts in data['profiles'].items():
            live = parts['live']
            if not all(fingerprint(live.get(k)) for k in ('cases','mcp','links')):
                raise ValueError('missing review or local evidence')
            if not all(fingerprint(live.get(k)) for k in ('sdk_events', 'sdk_repeat')):
                raise ValueError('missing SDK event or repeat digest')
            # The repeat wraps rows, an event index and a summary, even for identical runs.
            if live['sdk_events'] == live['sdk_repeat']:
                raise ValueError('SDK event index reused as repeat report')
            if archived:
                # The final comparison binds every historical receipt to the pinned reference.
                continue
            for key, expected in PUBLIC_ORDERS[version].items():
                record = live.get(key)
                require_execution(record)
                if (set(record) != {'count', 'order', 'evidence'}
                        or (record['count'], record['order']) != expected):
                    raise ValueError(f'{version} {key} execution plan drift')
            placements.verify(version, dict(execution=live.get('placements')))
            verify(execution(rust_status.expected_rows(version)), live.get('rust_status'))
            verify(action_execution(version, alias_actions), live.get('alias_actions'))
            verify(action_execution(version, host_actions), live.get('host_actions'))
            # Public send IDs are identical across versions. Check the versioned frame
            # and stream digests as well as the order, even for a self-consistent draft.
            verify(execution(send_contract.expected_rows(version)), live.get('send_render'))
            verify(execution(send_history.expected_rows(version)), live.get('send_history'))
            verify(execution(claims.expected_directory(version)), live.get('host_directory'))
            verify(execution(claims.expected_multiplexing(version)), live.get('host_multiplexing'))
            verify(execution(host_routes.expected_rows(version)), live.get('host_routes'))
            verify(execution(host_history.expected_rows(version)), live.get('host_history'))
            verify(execution(messages.expected_rows(version)), live.get('messages'))
            if version == review.VERSION:
                check_regression(live.get('extensions'))
                if live.get('tui') != TUI_REPLAY_SHA256:
                    raise ValueError('missing or changed TUI evidence')
    for version, reference in frozen['profiles'].items():
        for part in ('static', 'live'):
            before, after = reference[part]['groups'], actual['profiles'][version][part]['groups']
            changed = evidence.delta(before, after)
            if changed:
                raise ValueError(f'{version} {part} ledger drift: ' + ', '.join(changed))
    verify(frozen, actual)
