#!/usr/bin/env python3
"""Catalog acceptance is independent of product parity. Never record new goldens."""
import argparse
from collections import Counter
import copy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import run
from api import api_plan
from candidate import build_env, candidate
from export_plan import export_plan
from extensions import digest as extension_digest
from catalog import DOMAINS, compile_plan, load, validate_plan, verify_snapshot
from verify_config import check_config, check_config_journeys
from verify_cli_config import check_cli_config
from verify_cli_plugin import check_cli_plugin
from verify_cli_list import check_cli_list
from verify_folder import check_folder
from verify_lists import check_lists
from verify_connections import check_connections
from verify_signals import check_signals
from verify_browser import check_browser
from verify_schedule import check_schedule
from verify_dispatch import check_dispatch, check_evidence
from verify_export import check_export, check_export_evidence
from verify_report import audit_report, decode_report
from verify_history import check_history
from verify_workspace_title import check_workspace_title
from verify_workspace_watch import check_workspace_watch
from verify_placements import verify_placements
from verify_worker import verify_worker
from verify_doctor import verify_doctor
from verify_legacy_sdk import check_legacy_sdk, check_order
from legacy import LEGACY_SHA256, load_legacy, verify_legacy_snapshot
from oracle import compare_cli, export_registration
from process import differences, run_one, run_sdk
from reverse import (audit_candidate, check_index, load_reverse, run_extensions,
                     summarize_extensions)
from wire import wire_plan


def rejects(label, fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f'mutation accepted: {label}')


def check_wire(plan, snapshot, *, legacy=False):
    base = HERE / 'legacy' if legacy else HERE
    reviewed = json.loads((base / 'ws-tree.json').read_bytes())
    prefix = 'legacy:ws:' if legacy else 'ws:'

    def compare(expected, actual):
        return wire_plan(expected, actual, DOMAINS, legacy=legacy)

    stripped = [{k: v for k, v in row.items() if k not in ('domain', 'role')} for row in reviewed]
    for label in ('removed', 'unknown', 'duplicate', 'direction', 'correlation'):
        live = copy.deepcopy(stripped)
        if label == 'removed':
            live.pop()
        elif label == 'unknown':
            live.append(dict(live[0], type='not.registered'))
        elif label == 'duplicate':
            live.append(live[0])
        elif label == 'direction':
            live[0]['layer'] = 'session.out'
        else:
            live[0]['ids'] = ['wrong.requestId']
        rejects(label, compare, reviewed, live)
    for field, bad in [('role', 'event'), ('domain', 'unknown')]:
        rejects(field, compare, [dict(reviewed[0], **{field: bad}), *reviewed[1:]], stripped)
    if legacy:
        current = json.loads((HERE / 'ws-tree.json').read_bytes())
        primary = {(r['layer'], r['type']): {k: r[k] for k in stripped[0]} for r in current}
        rejects('current wire tree as historical', compare, reviewed, list(primary.values()))
        # Same names and IDs can still carry different request fields.
        wrong = [primary[r['layer'], r['type']] if r['type'] == 'fetch_agents_request' else r
                 for r in stripped]
        rejects('current order field on old request', compare, reviewed, wrong)
        if (Counter(r['layer'] for r in reviewed) != {'session.in': 243, 'session.out': 267,
                'ws.in': 5, 'ws.out': 3, 'tunnel.out': 2} or
                sum(r['role'] == 'event' for r in reviewed) != 48):
            raise AssertionError('unreviewed 0.18.2 wire profile')
    mutant = copy.deepcopy(plan)
    wire = next(i for i in mutant if i['behavior_id'].startswith(prefix) and not i['cases'])
    wire['unimplemented'].clear()
    rejects('erased WS gap', run.select, mutant, 'all')
    rejects('erased WS obligation', validate_plan, mutant, snapshot)


def check_api(*, legacy=False):
    base = HERE / 'legacy' if legacy else HERE
    reviewed = json.loads((base / 'api-tree.json').read_bytes())
    live = [{k: v for k, v in row.items() if k != 'domain'} for row in reviewed]
    overload = next(r for r in live if r['id'] == 'client:DaemonClientCore.fetchAgent')
    if len(overload['signatures']) != 3 or overload['entries'] != ['client/node/lean']:
        raise AssertionError('missing overloads or private imports counted as public')
    index = {r['id']: r for r in reviewed}
    protocol = [r for r in reviewed if r['id'].startswith('protocol:')]
    if (len(protocol) != (212 if legacy else 294)
            or index['protocol:encodeTerminalKeyInput']['domain'] != 'terminal'
            or index['client:PaseoWorkspaceCreateOptions.onEvent']['domain'] != 'projects'
            or index['server:AgentCaller']['kind'] != 'callback'
            or index['protocol:encodeNetworkTunnelFrame']['entries'] != [
                'protocol/network-tunnel', 'protocol/network-tunnel/index', 'protocol/network-tunnel/internal/codec']):
        raise AssertionError('missing protocol path, callback or ownership')
    tunnel = next(r for r in live if r['id'] == 'protocol:encodeNetworkTunnelFrame')
    rejects('omitted exact tunnel export', api_plan, reviewed,
            [dict(r, entries=r['entries'][1:]) if r is tunnel else r for r in live], DOMAINS)
    if not legacy:
        alias = next(r for r in live if r['id'] == 'protocol:FrameTransport.send')
        if ('protocol:ChunkedTransport.send' in index or alias.get('aliases') != [
                'protocol/chunked-transport:ChunkedTransport']):
            raise AssertionError('renamed frame transport counted twice or alias missing')
        rejects('dropped public frame alias', api_plan, reviewed,
                [dict(r, aliases=[]) if r is alias else r for r in live], DOMAINS)
    if legacy:
        primary = json.loads((HERE / 'api-tree.json').read_bytes())
        ids = {r['id'] for r in live}
        old_only = {'protocol:ChunkedTransport.' + name for name in
                    ('constructor', 'isWriting', 'queuedByteLength', 'send', 'receive', 'close')}
        if (ids - {r['id'] for r in primary} != old_only | {'server:isAgentMcpRequestAuthorized'}
                or 'client:DaemonClientCore.listConnectedClients' in ids):
            raise AssertionError('missing legacy-only API or mixed daemon versions')
        name = 'client:DaemonClientCore.archiveWorkspace'
        new_signature = next(r['signatures'] for r in primary if r['id'] == name)
        mixed = [dict(r, signatures=new_signature) if r['id'] == name else r for r in live]
        rejects('current signature on old API', api_plan, reviewed, mixed, DOMAINS)
    rejects('missing API', api_plan, reviewed, live[1:], DOMAINS)
    rejects('duplicate API', api_plan, reviewed, live + [overload], DOMAINS)
    rejects('unknown API', api_plan, reviewed, live + [dict(overload, id='client:future')], DOMAINS)
    for key in ('entries', 'signatures', 'file'):
        faulty = [dict(r, **{key: r[key][1:]}) if r is overload else r for r in live]
        rejects(f'wrong API {key}', api_plan, reviewed, faulty, DOMAINS)


def check_plan(plan):
    raw = (HERE / 'snapshot.json').read_bytes()
    snapshot = verify_snapshot(raw)
    rejects('stale snapshot', verify_snapshot, raw.replace(b'"schema_version": 2', b'"schema_version": 1'))
    for label in ('missing', 'added', 'wrong association', 'wrong value', 'deleted gap'):
        mutant = copy.deepcopy(plan)
        cases = mutant[0]['cases']
        if label == 'missing':
            cases.pop()
        elif label == 'added':
            cases.append(dict(cases[0], case_id='rp13b.daemon.unreviewed.v021.r1'))
        elif label == 'wrong association':
            cases[0]['behavior_id'] = 'cli:agent'
        elif label == 'wrong value':
            cases[0]['expected'] = 'not the reviewed usage'
        else:
            mutant[0]['unimplemented'].pop()
        rejects(label, validate_plan, mutant, snapshot)

    data = json.loads((HERE / 'cases.json').read_bytes())
    tree = json.loads((HERE / 'cli-tree.json').read_bytes())
    for section, key, field in [('commands', 0, 'action'), ('options', '--format', 'required')]:
        live = copy.deepcopy(tree)
        live[section][key][field] = int(tree[section][key][field])
        rejects('integer instead of boolean ' + field, compare_cli, tree, live)
    for label in ('duplicate', 'unowned', 'changed value'):
        live = copy.deepcopy(tree)
        if label == 'duplicate':
            live['commands'].append(live['commands'][0])
        elif label == 'unowned':
            live['commands'].append(dict(live['commands'][0], path=['newly-registered']))
        else:
            live['options']['--format']['default'] = 'json'
        rejects(label, compare_cli, tree, live)
        if label != 'changed value':
            rejects(label, compile_plan, data, live)

    check_wire(plan, snapshot)
    check_api()
    check_config(rejects)
    check_export(plan, rejects)
    return check_disjoint(plan)


def check_disjoint(plan):
    check_dispatch(plan, rejects)
    behaviors = [i['behavior_id'] for i in run.select(plan, 'all')]
    owned = [i['behavior_id'] for d in DOMAINS for i in run.select(plan, d)]
    if len(set(behaviors)) != len(behaviors) or Counter(behaviors) != Counter(owned):
        raise AssertionError('missing or duplicate behavior ownership')
    ids = [c['case_id'] for i in run.select(plan, 'all') for c in i['cases']]
    suites = [c['case_id'] for d in DOMAINS for i in run.select(plan, d) for c in i['cases']]
    if len(set(ids)) != len(ids) or Counter(ids) != Counter(suites):
        raise AssertionError('six suites are not a disjoint cover of --all')
    return len(ids)


def check_legacy(plan, binary, current_oracle):
    old_oracle, old = load_legacy()
    rejects('main snapshot for legacy', verify_legacy_snapshot, (HERE / 'snapshot.json').read_bytes())
    rejects('legacy snapshot for main', verify_snapshot, (HERE / 'legacy/snapshot.json').read_bytes())
    current = {i['behavior_id'] for i in plan if i['behavior_id'].startswith('cli:')}
    snapshot = verify_legacy_snapshot((HERE / 'legacy/snapshot.json').read_bytes())
    check_wire(old, snapshot, legacy=True)
    check_api(legacy=True)
    check_config(rejects, legacy=True)
    check_export(old, rejects, legacy=True)
    check_disjoint(old)
    if any(c.get('driver') == 'cli-plugin' for i in old for c in i['cases']):
        raise AssertionError('offline plugin command on historical profile')
    historical = {i['behavior_id'].removeprefix('legacy:') for i in old
                  if i['behavior_id'].startswith('legacy:cli:')}
    wires = [i for i in old if i['behavior_id'].startswith('legacy:ws:')]
    if len(wires) != 520 or any(not i['unimplemented'] for i in wires):
        raise AssertionError('missing legacy wire obligations')
    missing = {'cli:hub.run', 'cli:plugin.require', 'cli:plugin.unrequire'}
    api_count = sum(i['behavior_id'].startswith('legacy:api:') for i in old)
    config_count = sum(i['behavior_id'].startswith('legacy:config:') for i in old)
    history = {i['behavior_id'] for i in plan if i['behavior_id'].startswith('history:')}
    old_history = {i['behavior_id'].removeprefix('legacy:') for i in old
                   if i['behavior_id'].startswith('legacy:history:')}
    if (historical != current - missing or api_count != 699 or config_count != 150
            or len(history) != 39 or old_history != history
            or len(historical) + len(wires) + api_count + config_count + len(old_history) != len(old)):
        raise AssertionError('unreviewed historical path changes')
    cases = [c for i in old for c in i['cases']]
    ids = {c['case_id'] for c in cases}
    if len(ids) != len(cases) or not ids.isdisjoint(c['case_id'] for i in plan for c in i['cases']):
        raise AssertionError('overlapping case IDs across profiles')
    wanted = {('root', 'version'), ('root', 'help'), ('root', 'unknown-command'),
              ('plugin', 'no-require-command'), ('plugin', 'no-unrequire-command'),
              ('hub', 'no-run-command'), ('plugin.install', 'alias-add')}
    selected = []
    for item in old:
        path = item['behavior_id'].removeprefix('legacy:cli:')
        subset = [c for c in item['cases'] if (path, c['scenario']) in wanted]
        if subset:
            selected.append(dict(item, cases=subset))
    rows = run.execute(selected, binary, old_oracle)
    check_evidence(selected, rows, rejects, legacy=True)
    rejects('old parser on current oracle', run.execute, selected, binary, current_oracle)
    rejects('partial legacy plan as full', lambda: run.summarize(selected, 'all', {}, rows, legacy=True))
    report = run.summarize(selected, 'all', {}, rows, legacy=True, focused=True)
    if (report['suite'] != 'subset' or report['upstream_version'] != '0.18.2' or report['snapshot_sha256'] != LEGACY_SHA256
            or len(rows) != len(wanted) or not report['no_dual_success']
            or not all(r['node']['assertion_ok'] and r['node']['pristine'] for r in rows)):
        raise AssertionError('legacy probe drift or parser results counted as actions')
    rejects('legacy results as main', run.summarize, selected, 'all', {}, rows)
    check_cli_config(old, binary, old_oracle, rejects, legacy=True)
    check_cli_list(old, binary, old_oracle, rejects, legacy=True, current=(plan, current_oracle))
    check_history(old, binary, old_oracle, rejects, legacy=True)
    check_legacy_sdk(old, binary, old_oracle, current_oracle, rejects)
    return len(historical), len(wires), api_count, config_count, len(cases), len(rows)


def check_extensions(plan, binary):
    declared, index = load_reverse(plan)
    wires = declared['schema_wire']
    rejects('reverse missing', check_index, declared, plan, wires[:-1])
    rejects('reverse unknown', check_index, declared, plan, wires + ['ws:ws.out:future'])
    rejects('reverse duplicate', check_index, declared, plan, wires + wires[:1])
    changed = copy.deepcopy(declared)
    changed['cli']['root']['children'].append('future')
    rejects('reverse unlinked CLI', check_index, changed, plan, wires)
    changed = copy.deepcopy(declared)
    changed['cli']['daemon.restart']['flags'].remove('--force')
    rejects('reverse flag', check_index, changed, plan, wires)
    for path in ('terminal', 'script.start'):
        changed = copy.deepcopy(declared)
        changed['cli'][path]['flags'].remove('--home')
        rejects('missing public option', check_index, changed, plan, wires)
        changed = copy.deepcopy(declared)
        changed['cli'][path]['help_sha256'] = '0' * 64
        rejects('changed public help', audit_candidate, binary, changed)
    # Inspect the actual executable; do not accept changing just the declaration.
    rejects('reverse candidate', audit_candidate, binary, {'cli': {'root': changed['cli']['ls']}})
    report = run_extensions(plan, binary)
    if (report['inventory'] != index or report['failed'] or report['unimplemented']
            or index['candidate_only_paths'] != ['daemon-serve', 'doctor']):
        raise AssertionError('incomplete reverse audit or failed Rust-only probe')
    rows = report['results']
    if len(rows) != 741 or summarize_extensions(index, rows) != report:
        raise AssertionError('unverified Rust extension report')
    for field, value in [('candidate_only_options', []), ('candidate_only_paths', ['invented']),
                         ('schema_wire_count', False), ('node_wire_absent_from_schema', []),
                         ('schema_only_not_handler_evidence', 1), ('extra', True),
                         ('node_paths_absent_from_candidate', index['node_paths_absent_from_candidate'][::-1])]:
        rejects('altered inventory ' + field, summarize_extensions, dict(index, **{field: value}), rows)
    rejects('missing inventory field', summarize_extensions,
            {k: v for k, v in index.items() if k != 'candidate_cli_count'}, rows)
    rejects('reverse skip', summarize_extensions, index, rows[:-1])
    rejects('reverse duplicate evidence', summarize_extensions, index, [rows[1], *rows[1:]])
    verify_placements(report, rejects)
    verify_worker(report, rejects)
    verify_doctor(report, rejects)
    probes = [r for r in rows if 'placement' not in r and 'journey' not in r]
    if (len(probes) != 14 or 'root:format-alias-cli' in report['unimplemented']
            or sum(row['kind'] == 'rejection' for row in probes) != 6):
        raise AssertionError('incomplete offline format or restart parser coverage')
    for n, field, value in [(0, 'exit_code', 42), (0, 'status', 'skipped'), (0, 'stdout_sha256', '0' * 64),
                            (0, 'stderr_sha256', 'x'), (1, 'observation', 'table-ok'), (2, 'exit_code', 0),
                            (5, 'case_sha256', rows[4]['case_sha256']), (7, 'assertion_ok', 1),
                            (8, 'kind', 'rejection'), (13, 'control_sha256', '1' * 64)]:
        broken = copy.deepcopy(rows)
        broken[n][field] = value
        # Recompute the checksum to exercise the independent semantic controls.
        broken[n].pop('evidence_sha256')
        broken[n]['evidence_sha256'] = extension_digest(broken[n])
        rejects('reverse evidence ' + field, summarize_extensions, index, broken)
    return index


def check_probes(plan, binary, oracle):
    # Minimal real regression for the old exit-only and cross-command match.
    wanted = {('cli:root', 'help'), ('cli:root', 'unknown-command'), ('cli:root', 'version'),
              ('cli:terminal', 'help'), ('cli:run', 'missing-argument'),
              ('cli:plugin.install', 'alias-add'), ('cli:plugin.update', 'missing-value-version'),
              ('cli:daemon.config.get', 'help-child'), ('cli:send', 'invalid-choice-behavior')}
    probes = {(c['behavior_id'], c['scenario']): c for item in plan for c in item['cases']
              if (c['behavior_id'], c['scenario']) in wanted}
    if probes.keys() != wanted or probes['cli:terminal', 'help']['args'] != ['terminal', '--help']:
        raise AssertionError('missing or substituted parser journey')
    for key, case in probes.items():
        row = run_one(case, binary, oracle)
        if not row['node']['assertion_ok'] or not row['node']['pristine']:
            raise AssertionError(f'Node contract drift: {case["case_id"]}')
        if key == ('cli:root', 'help') and not row['rust']['success']:
            raise AssertionError('no real dual success')
        if key == ('cli:root', 'unknown-command') and row['rust']['exit_code'] not in (1, 2):
            raise AssertionError('no real dual rejection')
        if row['node'] != row['rust'] and row['status'] == 'matched':
            raise AssertionError('unequal parser observations counted as matched')
        if key[0] == 'cli:root':
            # Both peers wrong in the same way must not make an assertion true.
            observation = row['node']
            bad = [('exit_code', 42), ('success', not observation['success']),
                   ('pristine', 1), ('stderr_sha256', 'truncated')]
            if key[1] == 'version':
                bad.append(('stdout_sha256', '0' * 64))
            if key[1] == 'unknown-command':
                bad.append(('stderr_sha256', observation['stdout_sha256']))
            for field, value in bad:
                wrong = dict(observation, **{field: value})
                rejects(f'parser {key[1]} {field}', differences, wrong, wrong, case)
    # Real negative assertion, not just a different catalog hash.
    wrong = dict(probes['cli:root', 'help'], expected='not the usage prefix')
    row = run_one(wrong, binary, oracle)
    if row['node']['assertion_ok'] or row['status'] == 'matched':
        raise AssertionError('bad assertion accepted with successful exit')


def check_sdk(plan, binary, oracle, identity):
    cases = [c for i in plan for c in i['cases'] if c.get('driver') == 'sdk']
    if len(cases) != 137 or {c['domain'] for c in cases} != set(DOMAINS):
        raise AssertionError('missing real SDK domain probes')
    rows = run_sdk(cases, binary, oracle)
    if any(not r['node']['assertion_ok'] for r in rows):
        raise AssertionError('Node SDK contract drift: ' + ', '.join(
            r['scenario'] for r in rows if not r['node']['assertion_ok']))
    check_config_journeys(plan, rows, identity, rejects)
    check_folder(plan, rows, identity, rejects)
    check_lists(plan, rows, oracle, rejects)
    check_connections(plan, rows, oracle, rejects)
    check_signals(plan, rows, oracle, rejects)
    check_browser(plan, rows, oracle, rejects)
    check_schedule(plan, rows, rejects)
    check_workspace_title(plan, rows, rejects)
    check_workspace_watch(plan, rows, rejects)
    check_order(cases, rows, rejects)
    by_name = {r['scenario']: r for r in rows}
    if not by_name['round-trip']['rust']['success']:
        raise AssertionError('no real correlated Rust SDK success')
    if not all(by_name[name]['kind'] == 'rejection' for name in ('deleted-file', 'stale-write')):
        raise AssertionError('missing stateful rejection probes')
    watch = by_name['edit-release']
    case = next(c for c in cases if c['case_id'] == watch['case_id'])
    for field, value in [('requests', 0), ('received', 2), ('disk_sha256', None), ('correlated', False)]:
        rejects('false SDK evidence: ' + field, differences,
                dict(watch['node'], **{field: value}), watch['rust'], case)
    wrong = dict(watch['node'], trace_sha256='0' * 64)
    if 'trace_sha256' not in differences(watch['node'], wrong, case):
        raise AssertionError('changed session trace treated as a match')
    return len(rows), sum(r['status'] == 'matched' for r in rows)


def check_report(plan, report, identity):
    rows = report['results']
    check_export_evidence(export_plan(plan, 'transport'), report)
    check_evidence(run.select(plan, 'transport'), rows, rejects)
    # The subprocess receives the staged executable explicitly even for a queued build.
    expected = dict(identity, source='explicit', git_sha=None)
    if audit_report(plan, 'transport', expected, report) != 1:
        raise AssertionError('incomplete transport report accepted as parity')
    for field, value in [('case_count', float(len(rows))), ('schema_version', 2.0),
                         ('candidate', dict(expected, sha256='0' * 64)), ('suite', 'all'),
                         ('snapshot_sha256', LEGACY_SHA256), ('unimplemented', []),
                         ('unresolved_differences', 0), ('extensions', {}), ('extra', False)]:
        rejects('altered report ' + field, audit_report, plan, 'transport', expected,
                dict(report, **{field: value}))
    raw = json.dumps(report)
    rejects('duplicate report field', decode_report, '{"suite":"all",' + raw[1:])
    rejects('duplicate nested field', decode_report,
            raw.replace('"candidate": {', '"candidate": {"source":"queued",', 1))
    for value in ('NaN', 'Infinity', '-Infinity', '1e400'):
        rejects('invalid JSON number', decode_report, '{"case_count":' + value + '}')
    if not report['unimplemented_count'] or any(not r['node']['assertion_ok'] for r in rows):
        raise AssertionError('missing gaps or drift in transport parser contracts')
    selected = run.select(plan, 'transport')
    pending = next(i for i in selected if not i['cases'])
    rejects('missing unexecuted behavior', run.summarize, [i for i in selected if i is not pending],
            'transport', identity, rows)
    first = next(r for r in rows if r['driver'] == 'cli')
    reduced = [dict(i, cases=[c for c in i['cases'] if c['case_id'] != first['case_id']]) for i in selected]
    rejects('simultaneous omission of case and evidence', run.summarize, reduced, 'transport', identity,
            [r for r in rows if r is not first])
    for label in ('missing', 'duplicate', 'skipped', 'wrong domain', 'wire link', 'hidden difference'):
        faulty = copy.deepcopy(rows)
        if label == 'missing':
            faulty.pop()
        elif label == 'duplicate':
            faulty[0] = faulty[1]
        elif label == 'skipped':
            faulty[0]['status'] = 'skipped'
        elif label == 'wrong domain':
            faulty[0]['domain'] = 'daemon'
        elif label == 'wire link':
            next(r for r in faulty if r['driver'] == 'sdk')['related'] = ['ws:session.in:abort_request']
        else:
            faulty[0]['rust']['exit_code'] = 42
            faulty[0]['status'] = 'matched'
            faulty[0]['differences'] = []
        rejects(label, run.summarize, plan, 'transport', identity, faulty)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, help='exact candidate, otherwise queue a build of HEAD')
    args = parser.parse_args()
    env = build_env()
    if (env.get('CARGO_INCREMENTAL') != '1' or env.get('SCCACHE_ALLOW_INCREMENTAL') != '1'
            or env.get('RUST_PASEO_OFFLOAD') != '0' or env.get('RUST_PASEO_DISABLE_SCCACHE') != '1'):
        raise AssertionError('queued local dev build must retain incremental compilation')
    oracle, plan = load()
    total = check_plan(plan)
    # Real installations may be addressed through a release-directory symlink.
    with TemporaryDirectory(prefix='rp13b-link-') as temp:
        alias = Path(temp) / 'latest'
        alias.symlink_to(oracle[1], target_is_directory=True)
        wire_plan(json.loads((HERE / 'ws-tree.json').read_bytes()),
                  export_registration((oracle[0], alias), 'ws'), DOMAINS)
    with TemporaryDirectory(prefix='rp13b-verify-') as tmp, candidate(args.binary) as (binary, identity):
        old_count, old_wire, old_api, old_config, old_total, old_probes = check_legacy(plan, binary, oracle)
        reverse = check_extensions(plan, binary)
        check_probes(plan, binary, oracle)
        check_cli_config(plan, binary, oracle, rejects)
        check_cli_plugin(plan, binary, oracle, rejects)
        check_cli_list(plan, binary, oracle, rejects)
        check_history(plan, binary, oracle, rejects)
        sdk_count, matches = check_sdk(plan, binary, oracle, identity)
        path = Path(tmp) / 'results.json'
        proc = subprocess.run([sys.executable, '-B', str(HERE.parent / 'run.py'),
                               '--suite', 'transport', '--binary', str(binary), '--out', str(path)],
                              timeout=600)
        if proc.returncode != 1:
            raise AssertionError(f'expected unresolved gaps exit 1, got {proc.returncode}')
        report = decode_report(path.read_bytes())
        check_report(plan, report, identity)
    counts = Counter(i['behavior_id'].split(':')[0] for i in plan)
    print(f'catalog PASS: {dict(counts)}, {total} disjoint cases; mutations rejected')
    print(f'separate 0.18.2: {old_count} CLI paths, {old_wire} WS registrations, {old_api} APIs, '
          f'{old_config} config, {old_total} cases, {old_probes} parser probes plus offline, CLI list and SDK actions')
    print(f'Rust-only audit: {reverse["candidate_cli_count"]} candidate paths, '
          f'{reverse["schema_wire_count"]} repository wire registrations (not handler evidence)')
    print(f'real Node/Rust SDK: {matches}/{sdk_count} matched; all six domains exercised')
    print(f'real Node/Rust probes + transport ({report["case_count"]} cases, '
          f'{report["unresolved_differences"]} differences, {report["unimplemented_count"]} '
          'unimplemented checks); NOT a full parity pass')


if __name__ == '__main__':
    main()
