"""Offline SDK and HTTP observations over three boots of the same private home."""
import json
from pathlib import Path
import subprocess
import tempfile

from .profiles import HERE, catalog, isolated_program
from oracle import isolated_env
from sdk import child, endpoint

DATE = '2026-01-01T00:00:00.000Z'
SEED = dict(id='rp13l-paused', name='offline', prompt='never run',
            cadence=dict(type='every', everyMs=3600000),
            target={'type': 'new-agent', 'config': dict(provider='claude', cwd='.')},
            status='paused', createdAt=DATE, updatedAt=DATE, pausedAt=DATE,
            lastRunAt=None, nextRunAt=None, expiresAt=None, maxRuns=None, runs=[])
ACTIONS = [('paused', 'retry', 'config', 'providers', 'plugins', 'speech'),
           ('reopen','config','providers'), ('config','providers')]
PAGES = ('/', '/rp13l-view', '/api/health', '/health', '/metrics', '/diagnostics', '/diagnostics/timeline')
INDEX = b'<html>rp13l</html>'


def initial(boot):
    values = dict(daemon=dict(relay=dict(enabled=False), mcp=dict(enabled=False)), pluginsEnabled=False)
    if boot == 2:
        values['features'] = {'webUi': dict(enabled=True, distDir='ui')}
        values['daemon']['mcp'] = dict(enabled=True, injectIntoAgents=True)
    elif boot == 3:
        del values['daemon']['mcp']
    elif boot != 1:
        raise ValueError('unknown boot')
    return values


def initial_hash(boot):
    return catalog.digest([SEED, initial(boot), INDEX.decode(), '0600', 'agy-marker' if boot == 2 else 'empty'])


def disk_status(fixtures, before, seed):
    # A config rewrite can already make unchanged false. Check the schedule
    # directory separately so a second write cannot disappear behind it.
    if seed.parent.is_symlink() or list(seed.parent.iterdir()) != [seed]:
        raise ValueError('unexpected schedule directory contents')
    disk = {}
    for path, data in fixtures.items():
        status = path.lstat()
        disk[path.name] = dict(exact=not path.is_symlink() and path.read_bytes() == data,
                               private=status.st_mode & 0o777 == 0o600,
                               untouched=before[path] == (status.st_ino, status.st_ctime_ns))
    unchanged = all(all(checks.values()) for checks in disk.values())
    return dict(disk=disk, unchanged=unchanged)


def side(version, profile, binary=None):
    with tempfile.TemporaryDirectory(prefix='rp-13l-') as tmp:
        root = Path(tmp)
        home = root / '.paseo'
        schedules = home / 'schedules'
        schedules.mkdir(parents=True, mode=0o700)
        (root / 'empty').mkdir()
        (root / 'static').mkdir()
        (home / 'ui').mkdir()
        config = home / 'config.json'
        seed = schedules / (SEED['id'] + '.json')
        index = home / 'ui/index.html'
        fixtures = {seed: json.dumps(SEED, separators=(',', ':')).encode(), index: INDEX}
        env = dict(isolated_env(home), HOME=tmp, PATH=str(root / 'empty'),
                   GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_NOSYSTEM='1')

        def capture(address):
            args = [profile['oracle'][0], HERE / 'observe.mjs', profile['runtime'], address, version, str(boot)]
            with child(isolated_program(args), root, env, umask=0o077) as peer:
                try:
                    data, _ = peer.communicate(timeout=70)
                except subprocess.TimeoutExpired:
                    raise RuntimeError('observation deadline') from None
                if peer.returncode:
                    raise RuntimeError(f'{version} boot {boot} SDK observation failed')
                report = json.loads(data)
                if (tuple(x['name'] for x in report['rows']) != ACTIONS[boot-1]
                        or tuple(report['pages']) != PAGES or not report['features']['wire']):
                    raise ValueError('incomplete observations')
                return report

        for path, data in fixtures.items():
            path.write_bytes(data)
            path.chmod(0o600)
        results = []
        servers, requests = set(), set()
        marker = root / 'empty/agy'
        for boot in range(1, len(ACTIONS)+1):
            if boot == 2:
                # Only filesystem executability is under test. Never launch a provider.
                marker.write_bytes(b'#!/bin/false\n')
                marker.chmod(0o700)
            elif boot == 3:
                marker.unlink()
            values = initial(boot)
            fixtures[config] = json.dumps(values).encode()
            config.write_bytes(fixtures[config])
            config.chmod(0o600)
            before = {p: (p.stat().st_ino, p.stat().st_ctime_ns) for p in fixtures}
            if binary is None:
                result = capture('reference')
            else:
                args = [binary, '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json']
                with child(args, root, env, umask=0o077) as daemon:
                    result = capture(endpoint(daemon, home))
                    if daemon.poll() is not None:
                        raise RuntimeError('premature daemon exit')
                if daemon.returncode:
                    raise RuntimeError('unclean daemon shutdown')
            directory = result['host_directory']
            servers.add(directory.pop('server_sha256'))
            requests.add(directory.pop('request_sha256'))
            route = result.get('host_multiplexing')
            tag = {'0.21.0': 'v021', '0.18.2': 'v0182'}[version]
            if (not isinstance(route, dict)
                    or route.get('case_id') != f'rp13l.extensions.sdk.hosts.route.{boot}.{tag}.r1'
                    or route.get('hello', {}).pop('destination_sha256', None) not in servers):
                raise ValueError('host multiplexing receipt detached from daemon')
            if len(servers) != 1 or len(requests) != boot or (home / 'hosts.json').exists() or (home / 'hosts.json').is_symlink():
                raise ValueError('host directory identity, request or storage changed')
            result['initial_sha256'] = initial_hash(boot)
            if (list(marker.parent.iterdir()) != ([marker] if boot == 2 else []) or
                    boot == 2 and (marker.is_symlink() or marker.read_bytes() != b'#!/bin/false\n'
                                  or marker.stat().st_mode & 0o777 != 0o700)):
                raise ValueError('provider path changed')
            result.update(disk_status(fixtures, before, seed))
            results.append(result)
        return results
