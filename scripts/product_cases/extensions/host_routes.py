"""Two isolated manager boots against one live, authenticated Node destination."""
import json
from pathlib import Path
import re
import secrets
import subprocess
import tempfile

from . import evidence, journey
from .profiles import HERE, LEGACY_VERSION, VERSION, unique
from oracle import isolated_env
from sdk import child, endpoint


STEPS = ('online', 'first', 'sibling', 'survivor', 'retry', 'release',
         'restored', 'reopen', 'close', 'disabled', 'removed')
OPENS = ('first', 'sibling', 'retry', 'reopen')
FEATURE_SETS = {
    VERSION: 'ff199e8201c12c1293f731819734e0b24b32894f9ca2eb130db65e2c3acada89',
    LEGACY_VERSION: 'a0aaed25fcb55bf62a015d101051cb9eaf6e35c5bba6bf728ffa238011ddd5a4',
    'rust': 'aa253304255d28cc9cd3ba89db7a0f4b15827a61d38bd30032de85c34e5565fd',
}


def pair(version, node, rust):
    rows = []
    for i, (step, left, right) in enumerate(zip(STEPS, node, rust, strict=True)):
        cid = evidence.case_id(version, 'sdk.hosts.registered.' + step)
        boot = 1 if i < STEPS.index('restored') else 2
        if any(r.get('step') != step or r.get('case_id') != cid or r.get('boot') != boot for r in (left, right)):
            raise ValueError('misattributed host route')
        rows.append(dict(case_id=cid, step=step, boot=boot, node=left, rust=right,
                         differences=evidence.delta(left, right)))
    return rows


def execute(version, profile, cli):
    rows = pair(version, side(version, profile), side(version, profile, cli))
    review(version, rows)
    return rows


def _home(root):
    home = root / '.paseo'
    for folder in (root, home, root / 'empty', root / 'static'):
        folder.mkdir(mode=0o700)
    config = home / 'config.json'
    config.write_text(json.dumps(journey.initial(1)))
    config.chmod(0o600)
    env = dict(isolated_env(home), HOME=str(root), PATH=str(root / 'empty'),
               GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_NOSYSTEM='1')
    return home, env


def side(version, profile, cli=None):
    node, runtime = profile['oracle'][0], profile['runtime']
    reference = [node, HERE / 'rust_status.mjs', runtime]
    secret = secrets.token_hex(24).encode()

    def drive(home, env, mode, *addresses):
        # Password only on a private stdin pipe. Never expose worker stderr or raw messages.
        result = subprocess.run([node, HERE / 'host_routes.mjs', runtime, version, mode, *addresses],
                                input=secret, cwd=home.parent, env=env, umask=0o077,
                                capture_output=True, timeout=45)
        if result.returncode or secret in result.stdout:
            line = re.fullmatch(rb'route observation failed at ([0-9]+)\n', result.stderr)
            where = line[1].decode() if line else 'worker'
            raise RuntimeError(f'{version} {mode} route observation failed at {where}')
        return json.loads(result.stdout, object_pairs_hook=unique)

    with tempfile.TemporaryDirectory(prefix='rp13l-routes-') as tmp:
        peer, peer_env = _home(Path(tmp) / 'destination')
        home, env = _home(Path(tmp) / 'manager')
        config = home / 'config.json'
        initial = config.read_bytes()
        if drive(peer, peer_env, 'prepare') != {'prepared': True}:
            raise ValueError('missing destination setup')
        args = reference if cli is None else [
            cli, '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json']
        receipts = []
        with child(reference, peer.parent, peer_env, umask=0o077) as destination:
            target = endpoint(destination, peer)
            for mode in ('first', 'restart'):
                with child(args, home.parent, env, umask=0o077) as daemon:
                    address = endpoint(daemon, home)
                    if address == target:
                        raise ValueError('route destination aliases manager')
                    result = drive(home, env, mode, address, target)
                    if daemon.poll() is not None or destination.poll() is not None:
                        raise RuntimeError('premature host shutdown')
                if daemon.returncode or config.read_bytes() != initial or (peer / 'hosts.json').exists():
                    raise ValueError('host route shutdown or configuration changed')
                if mode == 'first':
                    identity = result['identity']
                elif result['identity'] != identity:
                    raise ValueError('manager, destination or registration changed on restart')
                receipts.extend(result['rows'])
        if destination.returncode or json.loads((home / 'hosts.json').read_bytes()) != []:
            raise ValueError('incomplete host cleanup')
        return receipts


def _expected(version, node):
    # The standalone SDK parses both the raw message and the result. The worker
    # checks their equality before exporting these non-secret projections.
    grants = ['daemon.read', 'daemon.manage', 'tunnel.manage', 'access.manage', 'workspace.read',
              'workspace.write', 'workspace.manage', 'automation.manage', 'hub.execute']
    saved = ['registrationId', 'serverId', 'label', 'source', 'metadata', 'enabled', 'status',
             'targetDescription', 'lastOnlineAt', 'nextRetryAt', 'error']
    first = [*saved[:2], 'connection', 'label', 'metadata', 'source', *saved[5:]]
    restored = [*saved, 'connection']
    if not node:
        first = restored = [*saved[:2], 'connection', *saved[2:]]
    online = dict(status='online', saved='online', source='owner', count=1, hostMultiplexing=True)
    if node and version == LEGACY_VERSION:
        online.update(fields=sorted(saved))
    else:
        online.update(fields=sorted([*saved, 'connectedAt', 'permissions', 'version']), permissions=grants)
    fields = ['capabilities', 'desktopManaged', 'features', 'hostname', 'machineKind', 'permissions',
              'protocolVersion', 'serverId', 'sourceId', 'status', 'version']
    if version == VERSION:
        fields.extend(['localCredentialAuth', 'passwordConfigured', 'passwordManagedByEnv'])

    def exchange(request, response):
        return ['in:' + request, 'raw:' + response, 'sdk:' + response]

    frame = exchange('hosts.route.frame.request', 'hosts.route.frame')
    opened = exchange('hosts.route.open.request', 'hosts.route.open.response')
    close = ['in:hosts.route.close.request']
    listing = exchange('hosts.list.request', 'hosts.list.response')
    update = exchange('hosts.update.request', 'hosts.update.response')
    refusal = exchange('hosts.route.open.request', 'rpc_error')
    error = 'Enable host $destination before using it' if node else 'Enable this host before using it'
    cases = dict(online=dict(online, keys=first), restored=dict(online, keys=restored),
                 survivor=dict(sequence=close + frame[:1] + frame, count=0),
                 release=dict(sequence=close * 2 + listing, count=1),
                 close=dict(sequence=close + listing, count=1),
                 disabled=dict(sequence=update + refusal, code='host_disabled', error=evidence.DIGEST(error),
                               keys=restored),
                 removed=dict(sequence=exchange('hosts.remove.request', 'hosts.remove.response'), count=0))
    for step in OPENS:
        cases[step] = dict(sequence=opened + frame * 2, count=0, fields=sorted(fields),
                           features=FEATURE_SETS[version if node else 'rust'],
                           scope='rp13l-B' if step == 'sibling' else 'rp13l-A',
                           permissions=grants if node else ['daemon.read', 'workspace.read', 'workspace.write'])
        if node:
            cases[step]['hostMultiplexing'] = True
    return [dict(cases[step], step=step, boot=1 if i < 6 else 2,
                 case_id=evidence.case_id(version, 'sdk.hosts.registered.' + step))
            for i, step in enumerate(STEPS)]


def expected_rows(version):
    return pair(version, _expected(version, True), _expected(version, False))


def review(version, rows):
    if evidence.DIGEST(rows) != evidence.DIGEST(expected_rows(version)):
        raise ValueError('missing or changed registered host route receipts')
    return dict(case_ids=[r['case_id'] for r in rows],
                opened=[r['case_id'] for r in rows if r['step'] in OPENS],
                different=[r['case_id'] for r in rows if r['differences']])
