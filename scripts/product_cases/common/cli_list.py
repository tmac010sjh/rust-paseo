"""Review-only CLI list contracts. A shared empty array is not enough to pass."""
from dataclasses import dataclass, replace
from itertools import groupby
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile

from cli_config import encode, fingerprint
from oracle import CATALOG, LEGACY_VERSION, VERSION, isolated_env, runtime_base
from sdk import child, endpoint
import restart_inspect
import stored_agents
import cli_host

# Related calls are source associations, not a recording of the CLI transport.
AGENTS = ('agents', 'fetchAgents', 'fetch_agents_request', 'fetch_agents_response')
CALLS = {
    'ls': AGENTS, 'agent.ls': AGENTS,
    'project.ls': ('projects', 'listProjects', 'project.list.request', 'project.list.response'),
    'workspace.ls': ('projects', 'fetchWorkspaces', 'fetch_workspaces_request', 'fetch_workspaces_response'),
    'terminal.ls': ('terminal', 'listTerminals', 'list_terminals_request', 'list_terminals_response'),
    'schedule.ls': ('services', 'scheduleList', 'schedule/list', 'schedule/list/response'),
}
PRECONNECT = ('invalid-label', 'conflicting-cwd', 'conflicting-workspace', 'conflicting-home')
EXPLICIT_HOME = '../.paseo'
DUPLICATES = {'home-conflict': '../user/fallback', 'home-same-path': '../.paseo/.',
              'home-repeat': EXPLICIT_HOME}
OUTPUTS = {'json': b'[]\n', 'silent': b''}
CONFIG = encode({'version': 1, 'daemon': {'relay': {'enabled': False}, 'mcp': {'enabled': False},
                                           'hostnames': []}, 'pluginsEnabled': False})
SENTINEL = b'untouched\n'


def list_cases(*, legacy=False):
    prefix, tag = ('legacy:', 'v0182') if legacy else ('', 'v021')
    version = LEGACY_VERSION if legacy else VERSION
    path = CATALOG / ('legacy/cli-list.json' if legacy else 'cli-list.json')
    spec = json.loads(path.read_bytes())
    if spec['upstream_version'] != version or set(spec['journeys']) != {c[0] for c in CALLS.values()}:
        raise ValueError('unreviewed CLI list profile')
    seen = set()
    journeys = [('cli-list-' + d, d, steps) for d, steps in spec['journeys'].items()]
    journeys.append((stored_agents.JOURNEY, 'agents', spec['stored_agents']))
    for journey, domain, entries in journeys:
        connected = False
        for step, entry in enumerate(entries, 1):
            name, cmd, flags, expect = (entry[k] for k in ('scenario', 'command', 'flags', 'expect'))
            extra = {}
            if journey == stored_agents.JOURNEY:
                if '--quiet' not in flags or not name.startswith('stored-'):
                    raise ValueError('unreviewed populated list mode')
                if isinstance(expect, list):
                    if len(set(expect)) != len(expect) or not set(expect) <= stored_agents.RECORDS.keys():
                        raise ValueError('invalid list of stored agent IDs')
                    extra['short_ids'] = expect
                    expect = 'ids'
                elif expect != 'invalid-label' or legacy:
                    raise ValueError('unexpected populated list rejection')
            if '--home' in flags or name in DUPLICATES:
                if (cmd != 'project.ls' or name not in DUPLICATES
                        or flags != ['--home', DUPLICATES[name], '--json']
                        or expect != ('json' if DUPLICATES[name] == EXPLICIT_HOME else 'conflicting-home')):
                    raise ValueError('unreviewed duplicate CLI home')
            if (cmd not in CALLS or CALLS[cmd][0] != domain or (cmd, name) in seen
                    or (not extra and expect not in (*OUTPUTS, *PRECONNECT, 'invalid-thinking'))
                    or any(f.startswith('-') and f not in {'--all', '-a', '-g', '--json', '--quiet', '-o',
                           '--background', '--no-headers', '--no-color', '--label', '--thinking',
                           '--workspace', '--cwd', '--home'} for f in flags)):
                raise ValueError('unreviewed CLI list command or expectation')
            seen.add((cmd, name))
            _, api, sent, received = CALLS[cmd]
            links = ['api:client:DaemonClientCore.' + api, 'ws:session.in:' + sent, 'ws:session.out:' + received]
            positive = expect in OUTPUTS or expect == 'ids'
            client = 'reuse' if connected else 'absent' if expect in PRECONNECT else 'create'
            connected = client != 'absent'
            yield {'case_id': f'rp13b.{domain}.cli.{cmd}.{name}.{tag}.r1', 'domain': domain,
                   'behavior_id': prefix + 'cli:' + cmd, 'driver': 'cli-list', 'scenario': name,
                   'args': ['--home', EXPLICIT_HOME, *cmd.split('.'), *flags],
                   'journey': journey, 'step': step, 'boot': 1,
                   'related': [prefix + link for link in links] if positive else [], 'client': client,
                   'assertion': 'cli-list' if positive else 'rejection', 'expect': expect, **extra}
        if not connected:
            raise ValueError('empty CLI list journey')
    yield from cli_host.cases(legacy, EXPLICIT_HOME)


def attach_cli_list(plan, *, legacy=False):
    index = {i['behavior_id']: i for i in plan}
    for case in list_cases(legacy=legacy):
        item = index.get(case['behavior_id'])
        if (not item or item['domain'] != case['domain'] or 'action' not in item['unimplemented']
                or any(link not in index for link in case['related'])
                or any(c['case_id'] == case['case_id'] for c in item['cases'])):
            raise ValueError('duplicate or detached CLI list action')
        item['cases'].append(case)


def expected_streams(case):
    if case['journey'] == restart_inspect.JOURNEY:
        return restart_inspect.streams(case)
    if case['journey'] == cli_host.JOURNEY:
        return cli_host.streams(case)
    expect = case['expect']
    if expect == 'ids':
        return 0, b''.join(uid.encode('ascii') + b'\n' for uid in case['short_ids']), b''
    if expect in OUTPUTS:
        return 0, OUTPUTS[expect], b''
    if expect == 'invalid-label':
        label = case['args'][case['args'].index('--label') + 1]
        err = encode({'error': {'code': 'INVALID_LABEL', 'message': 'Invalid label format: ' + label,
                                 'details': 'Labels must include a non-empty key in key=value format'}})
    elif expect == 'conflicting-home':
        err = encode({'error': {'code': 'TARGET_AMBIGUOUS',
                                 'message': 'Conflicting duplicate --home selectors.'}})
    elif expect == 'invalid-thinking':
        # Upstream catches a thrown plain object, not an Error with .message.
        err = encode({'error': {'code': 'LIST_AGENTS_FAILED',
                                 'message': 'Failed to list agents: [object Object]'}})
    else:
        flag = {'conflicting-cwd': '--cwd <path>', 'conflicting-workspace': '--workspace <id>'}[expect]
        err = f"error: option '--all' cannot be used with option '{flag}'\n".encode()
    return 1, b'', err


def id_output(case, stdout_sha256):
    # Diagnostic only. Full UUIDs with otherwise correct membership and order
    # are still a wire-visible CLI difference, never normalized into a pass.
    if stdout_sha256 == fingerprint(b''):
        return 'empty'
    if stdout_sha256 == fingerprint(expected_streams(case)[1]):
        return 'short'
    full = ''.join(stored_agents.full_id(uid) + '\n' for uid in case['short_ids'])
    return 'full' if stdout_sha256 == fingerprint(full.encode()) else 'other'


def expected(case):
    code, out, err = expected_streams(case)
    before, after, change = {'absent': ('absent', 'absent', 'same'),
                             'create': ('absent', 'private', 'created'),
                             'reuse': ('private', 'private', 'same')}[case['client']]
    extra = {}
    if case['journey'] == cli_host.JOURNEY:
        extra = cli_host.expected(case)
    if case['journey'] in (stored_agents.JOURNEY, restart_inspect.JOURNEY):
        extra = {'records_unchanged': True, 'registries_unchanged': True}
        if case['journey'] == restart_inspect.JOURNEY:
            extra['cwd_substituted'] = case['expect'] is not None
            extra['inspect_mismatches'] = []
            if restart_inspect.last(case):
                extra['shutdown_unchanged'] = True
            if restart_inspect.first(case):
                extra['record_boot'] = 'replaced'
        elif case['step'] == 1:
            extra['record_boot'] = 'replaced'
        if 'short_ids' in case:
            extra['id_output'] = 'short' if case['short_ids'] else 'empty'
    return {**extra, 'exit_code': code, 'stdout_sha256': fingerprint(out), 'stderr_sha256': fingerprint(err),
            'client_before': before, 'client_after': after, 'client_change': change,
            'cwd_unchanged': True, 'config_unchanged': True, 'fallback_unchanged': True}


def consistent_client(obs):
    before, after, change = (obs[key] for key in ('client_before', 'client_after', 'client_change'))
    if any(value not in ('absent', 'private', 'invalid', 'permissions') for value in (before, after)):
        return False
    if change == 'same':
        return before == after
    if before == 'absent' or after == 'absent':
        return before != after and change == ('created' if before == 'absent' else 'removed')
    return change in ('modified', 'replaced')


def cli_list_differences(node, rust, case):
    want = expected(case)
    delta = []
    for peer, obs in (('node', node), ('rust', rust)):
        if case['journey'] == cli_host.JOURNEY:
            if not isinstance(obs, dict) or not obs.keys() >= want.keys():
                raise ValueError('missing host observations')
            cli_host.check(obs)
        correct = all(obs.get(k) == v for k, v in want.items())
        if (obs.keys() != {*want, 'assertion_ok', 'success'} or type(obs['exit_code']) is not int
                or any(not isinstance(obs[k], str) or not re.fullmatch('[a-f0-9]{64}', obs[k])
                       for k in ('stdout_sha256', 'stderr_sha256'))
                or any(type(obs[k]) is not bool for k, v in want.items() if type(v) is bool)
                or ('record_boot' in obs and obs['record_boot'] not in ('replaced', 'same', 'other'))
                or ('id_output' in obs and obs['id_output'] != id_output(case, obs['stdout_sha256']))
                or not consistent_client(obs)
                or obs['assertion_ok'] is not correct or obs['success'] is not (correct and not want['exit_code'])):
            raise ValueError('inconsistent CLI list evidence')
        if case['journey'] == restart_inspect.JOURNEY:
            restart_inspect.check_projection(case, obs)
        if not correct:
            delta.append(peer + '.assertion')
    return delta + [k for k in want if node[k] != rust[k]]


@dataclass(frozen=True)
class FileState:
    identity: tuple[int, int]
    ctime_ns: int
    mtime_ns: int
    mode: int
    data: bytes


def file_state(path):
    """Private in-memory equality witness only. Never serialize file IDs or client IDs."""
    def require_regular(info):
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 16384:
            raise RuntimeError('unsafe file in CLI list fixture')

    try:
        require_regular(path.lstat())
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    # The worker replaces its starting record atomically when it becomes ready.
    # Use one open file for both the identity and bytes, even across rename.
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(fd)
        if info.st_nlink == 0:
            # Unlinked between open and fstat. Treat it like a missed poll,
            # never as a usable identity for an already published worker.
            return None
        require_regular(info)
        data = stream.read(16385)
        if len(data) != info.st_size:
            raise RuntimeError('file size changed while observing CLI fixture')
    return FileState((info.st_dev, info.st_ino), info.st_ctime_ns, info.st_mtime_ns,
                     stat.S_IMODE(info.st_mode), data)


def classify(state):
    if state is None:
        return 'absent'
    if state.mode != 0o600:
        return 'permissions'
    if not re.fullmatch(rb'cid_[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}', state.data):
        return 'invalid'
    return 'private'


def transition(first, last):
    if first == last:
        return 'same'
    if first is None or last is None:
        return 'created' if first is None else 'removed'
    return 'modified' if first.identity == last.identity else 'replaced'


def check_peer(daemon, home, listen):
    if home.is_symlink() or not home.is_dir() or daemon.poll() is not None:
        raise RuntimeError('CLI list daemon unavailable')
    state = file_state(home / 'paseo.pid')
    lock = json.loads(state.data) if state else None
    if (not isinstance(lock, dict) or type(lock.get('pid')) is not int or lock['pid'] != daemon.pid
            or lock.get('listen') != listen or lock.get('unixSocket') is not None):
        raise RuntimeError('CLI list target changed')


def stored_state(paths):
    # The two registries and all six records are in private, known directories.
    # Never follow a replacement directory link, even on the candidate side.
    projects, records = paths[0].parent, paths[-1].parent
    for directory in (projects, records.parent, records):
        if directory.is_symlink() or not directory.is_dir():
            raise RuntimeError('unsafe stored list directory')
    if set(records.parent.iterdir()) != {records} or set(records.iterdir()) != set(paths[2:]):
        raise RuntimeError('stored agent fixture membership changed')
    return tuple(file_state(p) for p in paths)


def record_boot(initial, ready):
    # The server's restart recovery upserts even closed records. Check every
    # original path and byte; a rewrite in place is not an atomic replacement.
    if initial == ready:
        return 'same'
    if all(b and a.identity != b.identity and (a.mode, a.data) == (b.mode, b.data)
           for a, b in zip(initial, ready, strict=True)):
        return 'replaced'
    return 'other'


def exercise(cases, oracle, binary):
    node, base = oracle
    version = LEGACY_VERSION if cases[0]['behavior_id'].startswith('legacy:') else VERSION
    runtime = runtime_base(base)
    for package in (base / 'cli', runtime / 'server'):
        if json.loads((package / 'package.json').read_bytes())['version'] != version:
            raise ValueError('CLI list peer version mismatch')
    with tempfile.TemporaryDirectory(prefix='rp13b-list-', dir='/tmp') as tmp:
        root = Path(tmp)
        home, cwd = root / '.paseo', root / 'work'
        home.mkdir(mode=0o700)
        cwd.mkdir(mode=0o700)
        env = dict(isolated_env(root), PASEO_HOME=str(home), TMPDIR=tmp, PATH='/usr/bin:/bin',
                   GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_NOSYSTEM='1', GIT_TERMINAL_PROMPT='0')
        # Neither fallback can resolve the daemon. Only the explicit relative
        # --home can reach it. No inherited host/credentials or external files.
        user = root / 'user'
        user.mkdir(mode=0o700)
        user_ctime = user.stat().st_ctime_ns
        cli_env = dict(env, HOME=str(user), PASEO_HOME=str(user / 'fallback'))

        def untouched():
            return (not user.is_symlink() and user.is_dir() and not any(user.iterdir())
                    and user.stat().st_ctime_ns == user_ctime)

        config, sentinel, client = home / 'config.json', cwd / 'sentinel', home / 'cli-client-id'
        for file, contents in ((config, CONFIG), (sentinel, SENTINEL)):
            file.write_bytes(contents)
            file.chmod(0o600)
        initial, work = file_state(config), file_state(sentinel)
        if binary is None:
            launch = [node, Path(__file__).with_name('cli-peer.mjs'), runtime, version]
            program = [node, base / 'cli/bin/paseo']
        else:
            launch = [binary, '--home', home, 'daemon', 'start', '--foreground',
                      '--listen', '127.0.0.1:0', '--json']
            program = [binary]
        rows = []
        hosts = cases[0]['journey'] == cli_host.JOURNEY
        if hosts:
            directory = home / 'hosts.json'
            directory.write_bytes(cli_host.contents('initial'))
            directory.chmod(0o600)
            previous = file_state(directory)
        restart = cases[0]['journey'] == restart_inspect.JOURNEY
        stored = restart or cases[0]['journey'] == stored_agents.JOURNEY
        if stored:
            paths = stored_agents.seed(home, cwd)
            seeded = stored_state(paths)
        last = None
        for _, steps in groupby(cases, key=lambda c: c['boot']):
            batch = list(steps)
            with child(launch, root, env, umask=0o077 if stored else -1) as daemon:
                # Importing the real test server can take over 20s on a busy CI host.
                listen = endpoint(daemon, home, startup_timeout=60 if binary is None else 20)
                # Node secures the existing config at boot. Only ctime may change
                # before readiness; even a same-value rewrite later is a failure.
                ready = file_state(config)
                if not ready or replace(initial, ctime_ns=ready.ctime_ns) != ready:
                    raise RuntimeError('CLI list config changed during startup')
                if stored:
                    baseline = stored_state(paths)
                for case in batch:
                    check_peer(daemon, home, listen)
                    first = file_state(client)
                    if hosts and file_state(directory) != previous:
                        raise RuntimeError('host directory changed between commands')
                    if (first != last or cwd.is_symlink() or not cwd.is_dir() or file_state(config) != ready
                            or not untouched()):
                        raise RuntimeError('CLI list state changed between steps')
                    try:
                        proc = subprocess.run([*program, *case['args']], cwd=cwd, env=cli_env,
                                              stdin=subprocess.DEVNULL, capture_output=True, timeout=30)
                    except subprocess.TimeoutExpired:
                        raise RuntimeError('CLI list timeout: ' + case['case_id']) from None
                    check_peer(daemon, home, listen)
                    last = file_state(client)
                    stdout = proc.stdout
                    if restart:
                        stdout, substituted = restart_inspect.normalize(stdout, cwd)
                    row = {'exit_code': proc.returncode, 'stdout_sha256': fingerprint(stdout),
                           'stderr_sha256': fingerprint(proc.stderr), 'config_unchanged': file_state(config) == ready,
                           'cwd_unchanged': not cwd.is_symlink() and cwd.is_dir() and list(cwd.iterdir()) == [sentinel]
                                            and file_state(sentinel) == work,
                           'fallback_unchanged': untouched(),
                           'client_before': classify(first), 'client_after': classify(last),
                           'client_change': transition(first, last)}
                    if restart:
                        row['cwd_substituted'] = substituted
                        row['inspect_mismatches'] = restart_inspect.mismatches(case, stdout)
                    if hosts:
                        current = file_state(directory)
                        row.update(cli_host.observe(previous, current, transition, home))
                        previous = current
                    if stored:
                        after = stored_state(paths)
                        if 'short_ids' in case:
                            row['id_output'] = id_output(case, row['stdout_sha256'])
                        row.update(records_unchanged=after[2:] == baseline[2:],
                                   registries_unchanged=after[:2] == baseline[:2] == seeded[:2])
                        if case is batch[0]:
                            row['record_boot'] = record_boot(seeded[2:], baseline[2:])
                    rows.append(row)
            if daemon.returncode != 0:
                raise RuntimeError('CLI list peer shutdown failed')
            if restart:
                # No intervening commands or re-seeding. Verify shutdown before starting again.
                if file_state(home / 'paseo.pid') is not None:
                    raise RuntimeError('private daemon left a PID lock after shutdown')
                seeded = stored_state(paths)
                rows[-1]['shutdown_unchanged'] = (seeded == baseline and file_state(client) == last
                    and file_state(config) == ready and file_state(sentinel) == work and untouched())
        if hosts and file_state(directory) != previous:
            raise RuntimeError('host directory changed at shutdown')
        for case, row in zip(cases, rows, strict=True):
            ok = row == expected(case)
            row.update(assertion_ok=ok, success=ok and not row['exit_code'])
        return rows


def list_groups(cases):
    # Validate all groups before any daemon or CLI can start. JSON equality also
    # distinguishes step/boot numbers from booleans and floating point values.
    if not cases:
        return ()
    reviewed = list(list_cases(legacy=cases[0]['behavior_id'].startswith('legacy:')))
    groups = {}
    for c in cases:
        groups.setdefault(c['journey'], []).append(c)
    domains = {c['domain'] for c in cases}
    if groups.keys() != {c['journey'] for c in reviewed if c['domain'] in domains}:
        raise ValueError('missing or unknown CLI list journey')
    for journey, steps in groups.items():
        steps.sort(key=lambda c: c['step'])
        trusted = [c for c in reviewed if c['journey'] == journey]
        if json.dumps(steps, sort_keys=True) != json.dumps(trusted, sort_keys=True):
            raise ValueError('missing, unsafe or altered CLI list journey')
    return groups.values()


def check_list_history(cases, results):
    rows = {r['case_id']: r for r in results if r['driver'] == 'cli-list'}
    for group in list_groups([c for c in cases if c.get('driver') == 'cli-list']):
        for peer in ('node', 'rust'):
            previous = 'absent'
            directory = (fingerprint(cli_host.contents('initial')), 0o600, 'initial')
            for case in group:
                obs = rows[case['case_id']][peer]
                if case['journey'] == cli_host.JOURNEY:
                    if cli_host.state(obs, 'before') != directory:
                        raise ValueError('discontinuous CLI host state: ' + case['case_id'])
                    directory = cli_host.state(obs, 'disk')
                if obs['client_before'] != previous:
                    raise ValueError('discontinuous CLI client state: ' + case['case_id'])
                previous = obs['client_after']


def cli_list_side(cases, oracle, binary=None):
    by_id = {}
    for group in list_groups(cases):
        rows = exercise(group, oracle, binary)
        for case, row in zip(group, rows, strict=True):
            by_id[case['case_id']] = row
    return [by_id[c['case_id']] for c in cases]
