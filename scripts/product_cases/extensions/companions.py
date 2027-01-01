"""Exercise the separate TUI example and opt-in MCP listener on private fixtures."""
import json
from pathlib import Path
import select
import socket
import subprocess
import tempfile

from .profiles import HERE, catalog, unique
from .journey import SEED, initial
from .evidence import case_id, delta
from sdk import child
from oracle import isolated_env
from scripts.tui.offline import offline


def tui(binary, registrations):
    if not __debug__:
        raise ValueError('TUI checks require assertions')
    if any('tui' in component for row in registrations['commands'] for component in row['path']):
        raise ValueError('unexpected TUI command')
    with tempfile.TemporaryDirectory(prefix='rp13l-tui-') as tmp:
        home = Path(tmp)
        offline(binary, dict(isolated_env(home), PATH=str(home), TMPDIR=tmp))
        if list(home.iterdir()):
            raise ValueError('TUI changed home')
    return dict(case_id='rp13l.extensions.tui.replay.r1', replay=True, cli_exposed=False, clean=True)


def mcp(profile, version, binary=None, enabled=False):
    with tempfile.TemporaryDirectory(prefix='rp13l-mcp-') as tmp:
        root = Path(tmp)
        home = root / '.paseo'
        (home / 'schedules').mkdir(parents=True, mode=0o700)
        (root / 'empty').mkdir()
        (root / 'static').mkdir()
        config = initial(1)
        config['daemon']['mcp']['enabled'] = enabled
        seed = home / 'schedules/rp13l-paused.json'
        fixtures = {seed: json.dumps(SEED).encode(), home / 'config.json': json.dumps(config).encode()}
        for path, data in fixtures.items():
            path.write_bytes(data)
            path.chmod(0o600)
        env = dict(isolated_env(home), HOME=tmp, PATH=str(root/'empty'),
                   GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_NOSYSTEM='1')

        def invoke(mode, port):
            args = [profile['oracle'][0], HERE/'mcp.mjs', profile['runtime'], version, mode,
                    str(port), 'on' if enabled else 'off']
            with child(args, root, env, umask=0o077) as peer:
                try:
                    out, _ = peer.communicate(timeout=65)
                except subprocess.TimeoutExpired:
                    raise RuntimeError('MCP deadline') from None
                if peer.returncode:
                    raise RuntimeError('MCP probe failed: ' + mode)
                rows = json.loads(out, object_pairs_hook=unique)
                if not rows or rows[0]['method'] != 'initialize':
                    raise ValueError('missing MCP handshake')
                return rows

        if binary is None:
            result = {'http': invoke('node',0)}
        else:
            args = [binary, '--home', home, '--listen', '127.0.0.1:0']
            if enabled:
                with socket.socket() as reservation:
                    reservation.bind(('127.0.0.1',0))
                    port = reservation.getsockname()[1]
                if port == 6767:
                    raise ValueError('reserved MCP port')
                args.extend(['--mcp-listen', f'127.0.0.1:{port}'])
            with child(args, root, env, umask=0o077) as daemon:
                if not select.select([daemon.stdout],[],[],25)[0]:
                    raise RuntimeError('MCP startup timeout')
                ready = json.loads(daemon.stdout.readline(8192))
                host, raw = ready['address'].rsplit(':',1)
                if (ready['event'] != 'listening' or host != '127.0.0.1' or not 0 < int(raw) <= 65535
                        or int(raw) == 6767 or daemon.poll() is not None):
                    raise ValueError('bad MCP endpoint')
                result = {'http': invoke('http',int(raw))}
                if enabled:
                    result['tcp'] = invoke('tcp',port)
                if daemon.poll() is not None:
                    raise RuntimeError('MCP daemon terminated early')
            if daemon.returncode:
                raise RuntimeError('MCP shutdown failed')
        result['initial_sha256'] = catalog.digest([config,SEED])
        result['files'] = {p.name: not p.is_symlink() and p.read_bytes() == data and
                           p.stat().st_mode & 0o777 == 0o600 for p,data in fixtures.items()}
        return result


def operations(rows, *, reference):
    expected = [(1, 'initialize', None), (2, 'tools/list', None)]
    expected.extend((i, 'tools/call', name) for i, name in enumerate(
        ('list_terminals', 'list_schedules', 'inspect_schedule', 'list_schedules'), 3))
    if reference:
        expected.insert(1, (None, 'notifications/initialized', None))
    actual = [(r.get('id'), r.get('method'), r.get('call')) for r in rows]
    if catalog.digest(actual) != catalog.digest(expected):
        raise ValueError('missing or reassigned MCP operation')
    replies = [r for r in rows if 'id' in r]
    if (len(replies) != 6 or any(type(r.get('ok')) is not bool for r in replies)
            or not replies[0]['ok'] or not replies[1]['ok'] or not replies[1].get('tools')):
        raise ValueError('incomplete MCP handshake or catalog')
    tools = dict(replies[1]['tools'])
    if len(tools) != len(replies[1]['tools']):
        raise ValueError('duplicate MCP tool')
    if reference and (rows[1].get('status') != 202 or replies[4]['ok'] or any(
            not row['ok'] or row.get('hasSeed') is not True for row in (replies[3], replies[5]))):
        raise ValueError('invalid Node MCP schedule control')
    return tools


def compare(profile, version, binary, rust):
    results = []
    for enabled in (False, True):
        left = mcp(profile, version, enabled=enabled)
        right = mcp(profile, version, binary, enabled)
        row = dict(case_id=case_id(version,'mcp.' + ('on' if enabled else 'off')), node=left, rust=right,
                   differences=delta(left,right))
        if left['initial_sha256'] != right['initial_sha256']:
            raise ValueError('different MCP initial state')
        if not enabled and (len(left['http']) != 1 or left['http'][0].get('status') != 404):
            raise ValueError('invalid Node MCP disabled control')
        if enabled:
            operations(left['http'], reference=True)
            tools = operations(right['tcp'], reference=False)
            if set(tools) != {name for k,name in rust if k == 'mcp'}:
                raise ValueError('unreviewed tool registration')
            success = {r['call'] for r in right['tcp'] if r.get('call') and r['ok']
                       and r['id'] != 5 and r.get('hasSeed', True) is True}
            row['no_success'] = sorted(tools.keys() - success)
        results.append(row)
    return results
