"""Supervise one isolated local peer and one real SDK per side of a journey."""
from collections import Counter
from contextlib import contextmanager
from functools import cache
from itertools import groupby
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import shutil
import signal
import subprocess
import time

from oracle import CATALOG, LEGACY_VERSION, VERSION, isolated_env, runtime_base
import browser_host
import workspace_title
import workspace_watch
import agent_connections
import session_signals
import schedule

WORKER = Path(__file__).with_name('sdk.mjs')


def compile_sdk(specs, *, legacy=False):
    prefix, tag = ('legacy:', 'v0182') if legacy else ('', 'v021')
    seen = set()
    for spec in specs:
        domain, method, name = spec['domain'], spec['method'], spec['scenario']
        owner = prefix + 'api:client:DaemonClientCore.' + method
        links = list(session_signals.links(spec['signal'])) if 'signal' in spec else []
        if 'host' in spec:
            links.extend(browser_host.LINKS)
        for sent, received in spec['exchanges']:
            links.extend(['ws:session.in:' + sent, 'ws:session.out:' + received])
        links.extend('ws:session.out:' + event for event in spec.get('events', []))
        if 'watch' in spec:
            links.extend(workspace_watch.links(spec))
        if spec['scenario'] == 'default-flags':
            links.extend(['config:read:autoArchiveAfterMerge', 'config:read:relay.enabled',
                          'config:read:mcp.enabled'])
        if spec.get('initial'):
            links.extend(['config:persisted:daemon.autoArchiveAfterMerge',
                          'config:persisted:daemon.relay.enabled', 'config:read:relay.enabled'])
            if method == 'reloadDaemonConfig':
                links.append('config:reload:daemon.autoArchiveAfterMerge')
                if spec['expect']['reload'] == 'applied-with-mcp':
                    links.append('config:reload:daemon.mcp.injectIntoAgents')
            if 'inject' in spec['expect']:
                links.append('config:read:mcp.injectIntoAgents')
            if method in ('getDaemonConfig', 'observeEvents'):
                links.append('config:read:autoArchiveAfterMerge')
            if method in ('patchDaemonConfig', 'observeEvents'):
                links.append('config:patch:autoArchiveAfterMerge')
        links = [prefix + link for link in links]
        if name in seen or not spec['exchanges']:
            raise ValueError(f'invalid SDK association: {name}')
        seen.add(name)
        case = dict(spec, behavior_id=owner, related=list(dict.fromkeys(links)),
                    case_id=f'rp13b.{domain}.sdk.{method}.{name}.{tag}.r1',
                    assertion='rejection' if spec.get('negative') else 'sdk', driver='sdk')
        yield case


def attach_sdk(plan, specs, *, legacy=False):
    by_id = {i['behavior_id']: i for i in plan}
    for case in compile_sdk(specs, legacy=legacy):
        owner = case['behavior_id']
        if (owner not in by_id or by_id[owner]['domain'] != case['domain']
                or any(link not in by_id for link in case['related'])):
            raise ValueError('invalid SDK association: ' + case['scenario'])
        # A partial journey never clears the full signature or wire obligation.
        by_id[owner]['cases'].append(case)


def config_value(case):
    # The negative fixture holds a JSON string, never a coerced boolean.
    return {'true': True, 'false': False, 'invalid': 'false'}[case['expect']['disk']]


def config_specs(*, legacy=False):
    source = CATALOG / ('legacy/config-cases.json' if legacy else 'config-cases.json')
    spec = json.loads(source.read_bytes())
    if spec.get('upstream_version', VERSION) != (LEGACY_VERSION if legacy else VERSION):
        raise ValueError('wrong daemon configuration journey version')
    result = []
    for journey, steps in spec['journeys'].items():
        initial = spec['fixtures'].get(journey, spec['initial'])
        daemon = initial['daemon']
        if daemon['relay']['enabled'] is not False or 'listen' in daemon:
            raise ValueError('unsafe config fixture')
        value = daemon['autoArchiveAfterMerge']
        for n, c in enumerate(steps, 1):
            if journey == 'config-reload':
                if 'edit' in c:
                    if type(c['edit']['from']) is not type(value) or c['edit']['from'] != value:
                        raise ValueError('external edit detached from previous step')
                    value = c['edit']['to']
                expected = config_value(c)
                if type(value) is not type(expected) or value != expected:
                    raise ValueError('reload changed fixture without a declared edit')
            result.append(dict(c, journey=journey, step=n, initial=initial, domain='daemon'))
    return result


def folder_specs(legacy):
    source = json.loads((CATALOG / 'folder-cases.json').read_bytes())
    # v0.18.2 uses Dirent.isDirectory() for a symlink. v0.21.0 stats its target.
    kind = 'file' if legacy else 'directory'
    for label, path, names, kinds in [
        ('link-directory', 'links', ['alias', 'target'], [kind, 'directory']),
        ('link-child', 'links/alias', ['leaf'], ['file']),
        ('link-dangling', 'links', ['moved'], ['directory']),
        ('link-restored', 'links', ['alias', 'target'], [kind, 'directory']),
        ('link-file', 'links', ['alias', 'target'], ['file', 'directory']),
        ('link-removed', 'links', ['target'], ['directory']),
    ]:
        source.append(dict(label=label, path=path, names=names, kinds=kinds))
    return [{'method': 'listDirectory', 'scenario': 'folder-' + row['label'], 'folder': row,
             'journey': 'folder-refresh', 'step': step, 'boot': 1, 'domain': 'projects',
             'negative': row['names'] is None,
             'exchanges': [['file_explorer_request', 'file_explorer_response']]}
            for step, row in enumerate(source, 1)]


def base_specs(legacy):
    source = CATALOG / ('legacy/sdk-cases.json' if legacy else 'sdk-cases.json')
    return json.loads(source.read_bytes())


def sdk_specs(legacy):
    specs = base_specs(legacy)
    specs.extend(agent_connections.specs(specs, legacy))
    specs.extend(session_signals.specs(legacy))
    specs.extend(schedule.specs())
    specs.extend(browser_host.specs())
    specs.extend(config_specs(legacy=legacy))
    specs.extend(workspace_title.specs(legacy))
    specs.extend(workspace_watch.specs(legacy))
    specs.extend(folder_specs(legacy))
    return specs


def load_sdk(plan, *, legacy=False):
    attach_sdk(plan, sdk_specs(legacy), legacy=legacy)
    browser_host.attach_reference(plan, legacy)


@contextmanager
def child(argv, root, env, *, umask=-1):
    proc = subprocess.Popen(argv, cwd=root, env=env, umask=umask, start_new_session=True,
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        yield proc
    finally:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=5)
        except ProcessLookupError:
            proc.wait()
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
            raise RuntimeError('unresponsive SDK peer during cleanup') from None
        finally:
            proc.stdout.close()


def endpoint(daemon, home, *, startup_timeout=20):
    deadline = time.monotonic() + startup_timeout
    buf = b''
    with selectors.DefaultSelector() as poller:
        poller.register(daemon.stdout, selectors.EVENT_READ)
        while len(buf) <= 16384 and poller.select(max(0, deadline - time.monotonic())):
            chunk = os.read(daemon.stdout.fileno(), 4096)
            if not chunk:
                break
            buf += chunk
            try:
                ready = json.loads(buf)
            except json.JSONDecodeError:
                continue
            if not isinstance(ready, dict):
                break
            match = re.fullmatch(r'127\.0\.0\.1:([1-9]\d{0,4})', str(ready.get('listen')))
            if (ready.get('pid') == daemon.pid and ready.get('home') == str(home)
                    and ready.get('action') == 'started' and match
                    and int(match[1]) <= 65535 and int(match[1]) != 6767 and daemon.poll() is None):
                return ready['listen']
            break
    if not buf and daemon.poll() is None and time.monotonic() >= deadline:
        raise RuntimeError(f'foreground daemon receipt timeout after {startup_timeout}s')
    raise RuntimeError('missing or unsafe foreground daemon receipt')


@cache
def allowed_messages(legacy):
    source = CATALOG / ('legacy/ws-tree.json' if legacy else 'ws-tree.json')
    rows = json.loads(source.read_bytes())
    return {r['layer'][8:] + ':' + r['type'] for r in rows if r['layer'].startswith('session.')}


def check_sequence(case, row):
    sequence = row['sequence']
    unknown = {'in:unknown', 'out:unknown'}
    legacy = case['behavior_id'].startswith('legacy:')
    if (not isinstance(sequence, list) or any(not isinstance(x, str) for x in sequence)
            or set(sequence) - allowed_messages(legacy) - unknown):
        raise ValueError('unreviewed SDK message label')
    sent = [x[3:] for x in sequence if x.startswith('in:')]
    received = [x[4:] for x in sequence if x.startswith('out:')]
    if len(sent) != row['requests'] or len(received) != row['received']:
        raise ValueError('SDK counts disagree with sequence')
    if not row['correlated'] or 'signal' in case or case.get('reference_only'):
        return
    events = case.get('events', [])
    expected_in, expected_out = zip(*case['exchanges'])
    if (tuple(sent) != expected_in or set(sequence) & unknown or set(events) - set(received)
            or Counter(x for x in received if x not in events) != Counter(expected_out)):
        raise ValueError('wrong correlated SDK messages')
    order = [x for a, b in case['exchanges'] for x in ('in:' + a, 'out:' + b)]
    if case['scenario'] in ('inflight-pair', 'concurrent-unicode'):
        # Both requests are in flight before either response. The two replies
        # have the same type; IDs and their actual order remain in the trace.
        order = order[::2] + order[1::2]
    elif case['scenario'] == 'config-change-release':
        order.insert(3, 'out:status')
    elif 'watch' in case and events:
        order.insert(1, 'out:workspace_update')
    elif case['scenario'] == 'edit-release':
        update = 'out:fs.file.update'
        if sequence[:3] != [*order[:2], update] or sequence[-1] != order[-1]:
            raise ValueError('file update outside subscription lifetime')
        sequence = [x for x in sequence if x != update]
    if sequence != order:
        raise ValueError('wrong SDK event or reply order')


def check_config_evidence(case, row):
    data = row['config']
    fields = {'responses', 'wire', 'relay', 'aligned', 'disk', 'unchanged'}
    if case['method'] == 'reloadDaemonConfig':
        fields.add('reload')
        if not isinstance(data, dict) or data.get('reload') not in (
                'applied', 'applied-with-mcp', 'unchanged', 'invalid-flag', 'other', 'no-reply'):
            raise ValueError('invalid reload result')
        if row['outcome'] == 'sdk-unsupported' and data['reload'] != 'no-reply':
            raise ValueError('missing feature cannot have a reload result')
    flags = ('true', 'false', 'missing', 'invalid')
    if 'inject' in case['expect']:
        fields.add('inject')
        inject = data.get('inject') if isinstance(data, dict) else None
        if (not isinstance(inject, dict) or inject.keys() != {'sdk', 'wire'}
                or any(not isinstance(inject[layer], list) or not isinstance(data.get(source), list)
                       or len(inject[layer]) != len(data[source]) or any(v not in flags for v in inject[layer])
                       for layer, source in [('sdk', 'responses'), ('wire', 'wire')])):
            raise ValueError('invalid injection observations')
    if (not isinstance(data, dict) or data.keys() != fields or data['disk'] not in flags
            or type(data['unchanged']) is not bool or type(data['aligned']) is not bool
            or any(not isinstance(data[k], list) or any(v not in flags for v in data[k])
                   for k in ('responses', 'wire', 'relay'))
            or len(data['wire']) != len(data['relay'])
            or len(data['responses']) != sum(x in ('out:get_daemon_config_response',
                'out:set_daemon_config_response') for x in row['sequence'])):
        raise ValueError('invalid config evidence')
    expected = case['expect']
    if row['assertion_ok'] and data != dict(expected, wire=expected['responses'], aligned=True,
                                           relay=['false'] * len(expected['responses'])):
        raise ValueError('config assertions disagree with actual response or file state')


def check_folder_evidence(case, row):
    data = row['folder']
    names = case['folder']['names']
    fields = {'result', 'order', 'exact', 'unchanged', 'aligned'}
    if 'kinds' in case['folder']:
        fields.add('kinds')
    if (not isinstance(data, dict) or set(data) != fields
            or data['result'] not in ('listed', 'enoent', 'rpc-error', 'other', 'no-reply')
            or any(type(data[k]) is not bool for k in ('exact', 'unchanged', 'aligned'))):
        raise ValueError('invalid folder evidence')
    order = data['order']
    if order is not None and (not isinstance(order, list) or any(
            type(i) is not int or not -1 <= i < len(names or []) for i in order)):
        raise ValueError('invalid folder ordering evidence')
    expected = {'result': 'enoent' if names is None else 'listed', 'exact': True, 'aligned': True,
                'order': None if names is None else list(range(len(names))), 'unchanged': True}
    if 'kinds' in fields:
        kinds = data['kinds']
        if ((order is None) != (kinds is None) or kinds is not None and (
                not isinstance(kinds, list) or len(kinds) != len(order)
                or any(kind not in ('file', 'directory', 'other') for kind in kinds))):
            raise ValueError('invalid directory entry kinds')
        expected['kinds'] = case['folder']['kinds']
    if row['assertion_ok'] and data != expected:
        raise ValueError('folder assertion disagrees with listing or disk')


def check_list_fields(case, row):
    data = row['listing']
    choices = {'subscription': ('absent', 'null', 'other'), 'total': ('absent', 'zero', 'other'),
               'error': ('none', 'invalid_cursor', 'other')}
    if not isinstance(data, dict) or set(data) != {'wire', 'sdk'}:
        raise ValueError('missing list observations')
    expected = {'subscription': 'absent', 'error': 'invalid_cursor' if case.get('negative') else 'none',
                'total': 'zero' if 'totalCount' in case['listing'].get('pageInfo', {}) else 'absent'}
    for layer, values in data.items():
        if (not isinstance(values, list) or any(not isinstance(item, dict) or item.keys() != choices.keys()
                or any(item[k] not in v for k, v in choices.items()) for item in values)
                or layer == 'sdk' and len(values) != row['received']
                or row['assertion_ok'] and values != [expected]):
            raise ValueError('list observation disagrees with reply')


def check_default_flags(row):
    data = row['defaults']
    if not isinstance(data, dict) or set(data) != {'wire', 'sdk'}:
        raise ValueError('missing default flag observations')
    for values in data.values():
        if (not isinstance(values, list) or any(not isinstance(flags, dict)
                or set(flags) != {'autoArchiveAfterMerge', 'relay', 'mcp'}
                or any(v not in ('true', 'false', 'missing', 'invalid') for v in flags.values())
                for flags in values)):
            raise ValueError('unrecognized default flag evidence')
    if (len(data['sdk']) != row['sequence'].count('out:get_daemon_config_response')
            or row['assertion_ok'] and any(len(values) != 1 or set(values[0].values()) != {'false'}
                                           for values in data.values())):
        raise ValueError('default flags do not substantiate SDK assertion')


def validate_observation(case, row):
    fields = {'outcome', 'correlated', 'sequence', 'assertion_ok', 'success', 'trace_sha256',
              'disk_sha256', 'requests', 'received'}
    if case.get('initial'):
        fields.add('config')
    if case.get('folder'):
        fields.add('folder')
    if 'workspace' in case:
        fields.add('workspace')
    if 'watch' in case:
        fields.add('watch')
    if 'listing' in case:
        fields.add('listing')
    if 'connection' in case:
        fields.add('connection')
    if 'host' in case:
        fields.add('host')
    if 'signal' in case:
        fields.add('signal')
    if 'schedule' in case:
        fields.add('schedule')
    if case['scenario'] == 'default-flags':
        fields.add('defaults')
    if set(row) != fields or row['outcome'] not in ('ok', 'assertion', 'rpc-error', 'error', 'sdk-unsupported'):
        raise ValueError('invalid SDK evidence')
    if row['outcome'] == 'sdk-unsupported' and (case['method'] != 'reloadDaemonConfig' or row['sequence']):
        raise ValueError('unsupported SDK call cannot have session traffic')
    for k in ('requests', 'received'):
        if type(row[k]) is not int or row[k] < 0:
            raise ValueError('invalid SDK operation count')
    for k in ('trace_sha256', 'disk_sha256'):
        if (k == 'disk_sha256' and not case.get('initial') and not case.get('folder')
                and 'workspace' not in case and 'schedule' not in case
                and case.get('method') not in ('readFile', 'writeFile', 'observeFile')):
            if row[k] is not None:
                raise ValueError('unexpected SDK fixture')
        elif not isinstance(row[k], str) or not re.fullmatch('[a-f0-9]{64}', row[k]):
            raise ValueError('missing SDK digest')
    check_sequence(case, row)
    if case.get('initial'):
        check_config_evidence(case, row)
    if case.get('folder'):
        check_folder_evidence(case, row)
    if 'listing' in case:
        check_list_fields(case, row)
    if 'connection' in case:
        agent_connections.check(case, row)
    if case['scenario'] == 'default-flags':
        check_default_flags(row)
    if 'signal' not in case and not case.get('reference_only') and row['correlated']:
        count = len(case['exchanges'])
        if row['requests'] != count or row['received'] < count + len(case.get('events', [])):
            raise ValueError('incomplete SDK exchange')
    ok = row['outcome'] == 'ok' and row['correlated']
    if (type(row['correlated']) is not bool or row['assertion_ok'] is not ok
            or row['success'] is not (ok and not case.get('negative') and 'signal' not in case and not case.get('reference_only'))):
        raise ValueError('inconsistent SDK assertion')


def side(cases, oracle, binary=None):
    # The catalog is keyed by API owner, not execution order. Group and order
    # stateful steps, then restore the exact caller order for the report.
    if not cases:
        return []
    legacy = cases[0]['behavior_id'].startswith('legacy:')
    reviewed = {c['case_id']: c for c in compile_sdk(sdk_specs(legacy), legacy=legacy)}
    groups, seen = {}, set()
    for case in cases:
        key = case['case_id']
        if (key in seen or key not in reviewed or
                json.dumps(case, sort_keys=True) != json.dumps(reviewed[key], sort_keys=True)):
            raise ValueError('duplicate, mixed version or misassociated SDK case')
        seen.add(key)
        groups.setdefault(case.get('journey'), []).append(case)
    # Finish checking all groups, including API and wire links, before launch.
    for name, group in groups.items():
        if name:
            group.sort(key=lambda c: c['step'])
            expected = [key for key, c in reviewed.items() if c.get('journey') == name]
            if [c['case_id'] for c in group] != expected:
                raise ValueError('missing or reordered SDK journey step')
    by_id = {}
    for group in groups.values():
        observations = run_group(group, oracle, binary, LEGACY_VERSION if legacy else VERSION)
        for c, row in zip(group, observations, strict=True):
            by_id[c['case_id']] = row
    return [by_id[c['case_id']] for c in cases]


def run_group(cases, oracle, binary, version):
    if any(c.get('reference_only') for c in cases) and binary is not None:
        raise ValueError('Node broker probes must not substitute for a Rust operation')
    node, base = oracle
    base = runtime_base(base)
    for name in ('server', 'protocol', 'client', 'relay'):
        if json.loads((base / name / 'package.json').read_bytes())['version'] != version:
            raise ValueError(f'wrong SDK runtime version: {name}')
    # Reuse the existing sdk_file fixture's exact private root contract.
    root = Path('/tmp') / ('rp-8u-file-' + secrets.token_hex(3))
    root.mkdir(mode=0o700)
    try:
        home = root / '.paseo'
        home.mkdir(mode=0o700)
        env = dict(isolated_env(root), PASEO_HOME=str(home), TMPDIR=str(root),
                   PATH='/usr/bin:/bin', GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL='/dev/null',
                   GIT_TERMINAL_PROMPT='0')
        title = 'workspace' in cases[0]
        scheduling = 'schedule' in cases[0]
        mask = 0o077 if title or scheduling else -1
        if scheduling:
            previous = schedule.seed(home)
        if title:
            initial_files = workspace_title.seed(home)
        if cases[0].get('initial'):
            with (home / 'config.json').open('x') as output:
                os.fchmod(output.fileno(), 0o600)
                json.dump(cases[0]['initial'], output)

        def exercise(address, batch):
            if 'host' in batch[0]:
                batch = [dict(c, host_expected=browser_host.declared(c['host'])) for c in batch]
            args = [node, str(WORKER), str(base), address, version, json.dumps(batch)]
            with child(args, root, env, umask=mask) as sdk:
                try:
                    output, _ = sdk.communicate(timeout=45 + 10 * len(cases))
                except subprocess.TimeoutExpired:
                    raise RuntimeError('SDK peer deadline exceeded') from None
                if sdk.returncode:
                    raise RuntimeError(f'SDK worker failed ({sdk.returncode})')
                data = json.loads(output)
                if [r['case_id'] for r in data] != [c['case_id'] for c in batch]:
                    raise ValueError('wrong SDK operation or missing evidence')
                return [r['observation'] for r in data]
        results = []
        boots = groupby(cases, key=lambda c: c.get('boot', 1))
        for expected_boot, (boot, steps) in enumerate(boots, 1):
            if boot != expected_boot:
                raise ValueError('nonsequential daemon boots')
            batch = list(steps)
            if binary is None:
                current = exercise('reference', batch)
                if scheduling:
                    previous = schedule.link(current, previous, home)
                results.extend(current)
                continue
            argv = [binary, '--home', str(home), 'daemon', 'start', '--foreground',
                    '--listen', '127.0.0.1:0', '--json']
            with child(argv, root, env, umask=mask) as daemon:
                current = exercise(endpoint(daemon, home), batch)
                if daemon.poll() is not None:
                    raise RuntimeError('candidate daemon exited early')
            if daemon.returncode != 0:
                raise RuntimeError('candidate daemon shutdown failed')
            if scheduling:
                previous = schedule.link(current, previous, home)
            results.extend(current)
        if title:
            workspace_title.link_steps(results, initial_files)
        return results
    finally:
        shutil.rmtree(root)
