"""Hold two complete reads across startup and verify real per-agent recovery."""
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from dataclasses import replace
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, evidence, profiles
from scripts.product_cases.extensions import test_inspect_retry as retry
from scripts.product_cases.extensions.test_inspect_history import rust_receipt
import cli_list
import restart_inspect
import stored_agents
from cli_config import fingerprint
from cli_list import file_state, stored_state
from oracle import isolated_env
from sdk import child, endpoint


def cases(version):
    # Only the two distinct full IDs are eligible for this comparison.
    closed, archived = list(restart_inspect.cases(version == profiles.LEGACY_VERSION))[:2]
    if (closed['expect'], archived['expect']) != ('a000001', 'e000005'):
        raise ValueError('incorrect rotation targets')
    return closed, archived


def receipt(proc, cwd):
    try:
        out, err = proc.communicate(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()
        raise ValueError('rotation reader timed out') from None
    data, substituted = restart_inspect.normalize(out, cwd)
    return dict(exit_code=proc.returncode, stdout_sha256=fingerprint(data),
                stderr_sha256=fingerprint(err), cwd_substituted=substituted)


def hold(listener, pending, proc, case, version, side, client, credential):
    if not peer.connected(listener, proc):
        raise ValueError('inspect terminated before pending read')
    conn, _ = listener.accept()
    pending.enter_context(conn)
    stream = pending.enter_context(conn.makefile('rb'))
    if side == 'node':
        retry.handshake(conn, stream, proc.pid, version, side, client)
    else:
        # The private credential is only compared in memory. Never retain a raw hello.
        conn.settimeout(8)
        peer.upgrade(stream, conn)
        hello = peer.receive(stream)
        auth = hello.pop('auth', None)
        expected = dict(peer.hello(version, side), clientId=f'rust-cli-{proc.pid}')
        if (profiles.catalog.digest(hello) != profiles.catalog.digest(expected) or not credential
                or auth != dict(kind='localCredential', token=credential.data.decode().strip())):
            raise ValueError('unexpected pending reader identity')
    info = dict(status='server_info', protocolVersion=1, serverId=stored_agents.SERVER_ID, version=version)
    request = dict(type='fetch_agent_request', agentId=case['args'][-2])
    key, _ = retry.read_lookup(conn, stream, proc.pid, side, info, request=request)
    return key, conn


def observe(version, profile, cli, side):
    node, base = profile['oracle']
    with tempfile.TemporaryDirectory(prefix='rp13b-list-', dir='/tmp') as tmp:
        root = Path(tmp)
        home, cwd, user = (root / name for name in ('.paseo', 'work', 'user'))
        for path in (home, cwd, user):
            path.mkdir(mode=0o700)
        env = dict(isolated_env(root), PASEO_HOME=str(home), TMPDIR=tmp, PATH='/usr/bin:/bin',
                   GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_NOSYSTEM='1', GIT_TERMINAL_PROMPT='0')
        settings = dict(env=dict(env, HOME=str(user), PASEO_HOME=str(user / 'fallback')), cwd=cwd,
                        start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE, umask=0o077)
        config, pid, client, key = (home / name for name in (
            'config.json', 'paseo.pid', 'cli-client-id', 'local-credential'))
        config.write_bytes(cli_list.CONFIG)
        config.chmod(0o600)
        initial = file_state(config)
        paths = stored_agents.seed(home, cwd)
        if side == 'node':
            launch = [node, Path(cli_list.__file__).with_name('cli-peer.mjs'), profile['runtime'], version]
            program = [node, base / 'cli/bin/paseo']
        else:
            launch = [cli, '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json']
            program = [cli]
        pair = cases(version)
        boots, credentials = [], []

        @contextmanager
        def boot():
            seeded = stored_state(paths)
            with child(launch, root, env, umask=0o077) as daemon:
                listen = endpoint(daemon, home, startup_timeout=60)
                cli_list.check_peer(daemon, home, listen)
                ready, records, secret = file_state(config), stored_state(paths), file_state(key)
                if (not ready or replace(initial, ctime_ns=ready.ctime_ns) != ready or not secret
                        or secret.mode != 0o600 or records[:2] != seeded[:2]):
                    raise ValueError('invalid rotation startup state')
                credentials.append(secret)
                yield
                cli_list.check_peer(daemon, home, listen)
                if stored_state(paths) != records or file_state(key) != secret or file_state(config) != ready:
                    raise ValueError('rotation read changed storage')
            if (daemon.returncode or file_state(pid) or stored_state(paths) != records
                    or file_state(config) != ready or any(user.iterdir()) or any(cwd.iterdir())):
                raise ValueError('unclean rotation shutdown')
            after = file_state(key)
            if after and after != secret:
                raise ValueError('unexpected credential rewrite at shutdown')
            boots.append(dict(records=cli_list.record_boot(seeded[2:], records[2:]), retained=bool(after)))

        def fresh():
            result = []
            for case in pair:
                with subprocess.Popen([*program, *case['args']], **settings) as proc:
                    result.append(receipt(proc, cwd))
            return result

        with boot():
            before = fresh()
            identity = file_state(client)
        closed = stored_state(paths)
        with socket.create_server(('127.0.0.1', 0)) as listener, ExitStack() as readers, ExitStack() as pending:
            owner = retry.publish(pid, retry.address(listener), server_id=stored_agents.SERVER_ID)
            procs, keys, sockets = [], set(), []
            for case in pair:
                proc = readers.enter_context(subprocess.Popen([*program, *case['args']], **settings))
                readers.callback(proc.kill)
                request, conn = hold(listener, pending, proc, case, version, side, client, file_state(key))
                procs.append(proc)
                keys.add(request)
                sockets.append(conn)
            if (len(keys) != 2 or file_state(pid) != owner or file_state(client) != identity
                    or stored_state(paths) != closed):
                raise ValueError('unbound pending reads')
            pid.unlink()  # Only the test listener's verified record. Neither daemon is running.
            with boot():
                if any(p.poll() is not None for p in procs) or select.select(sockets, [], [], 0)[0]:
                    raise ValueError('readers did not overlap daemon startup')
                pending.close()
                interrupted = [receipt(proc, cwd) for proc in procs]
                after = fresh()
            if select.select([listener], [], [], 0)[0] or file_state(client) != identity:
                raise ValueError('stale connection or changed rotation client')
        rows = []
        for case, first, held, last in zip(pair, before, interrupted, after, strict=True):
            label = case['scenario'].removeprefix('restart-')
            rows.append(dict(case_id=evidence.case_id(version, 'cli.inspect.rotation-' + label),
                             args=case['args'], before=first, interrupted=held, after=last))
        return dict(boots=boots, reused=credentials[0].data == credentials[1].data,
                    client=cli_list.classify(identity), rows=rows)


def expected(version, node):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    rows = []
    for case, label in zip(cases(version), ('closed', 'archived'), strict=True):
        if node:
            code, out, err = restart_inspect.streams(case)
            normal = dict(exit_code=code, stdout_sha256=fingerprint(out), stderr_sha256=fingerprint(err),
                          cwd_substituted=True)
            code, out, err = retry.streams('refresh', True, server_id=stored_agents.SERVER_ID)
            interrupted = dict(exit_code=code, stdout_sha256=fingerprint(out), stderr_sha256=fingerprint(err),
                               cwd_substituted=False)
        else:
            data = rust_receipt(case)
            normal = {k: data[k] for k in ('exit_code', 'stdout_sha256', 'stderr_sha256', 'cwd_substituted')}
            interrupted = normal
        rows.append(dict(case_id=f'rp13l.extensions.cli.inspect.rotation-{label}.{tag}.r1',
                         args=case['args'], before=normal, interrupted=interrupted, after=normal))
    boot = dict(records='replaced' if node else 'same', retained=not node)
    return dict(boots=[boot, boot], reused=not node, client='private' if node else 'absent', rows=rows)


def check(version, node, rust):
    for side, actual in (('node', node), ('rust', rust)):
        if fields := evidence.delta(expected(version, side == 'node'), actual):
            raise ValueError(f'wrong rotation evidence {version} {side} {fields}')


def mutations(node, rust):
    first, second = rust['rows']
    for name, side, path, value in (
        ('swapped-id', 'rust', ('rows', 0, 'interrupted'), second['interrupted']),
        ('wrong-recovery', 'rust', ('rows', 1, 'interrupted'), first['interrupted']),
        ('false-exit', 'rust', ('rows', 1, 'interrupted', 'exit_code'), False),
        ('silent-loss', 'node', ('rows', 0, 'interrupted', 'stderr_sha256'), first['before']['stderr_sha256']),
        ('retention-type', 'rust', ('boots', 1, 'retained'), 1),
        ('partial-retention', 'node', ('boots', 0, 'retained'), True),
        ('missing-boot', 'node', ('boots',), node['boots'][:1]),
        ('wrong-version', 'rust', ('rows', 0, 'case_id'), 'unknown'),
    ):
        altered = deepcopy(dict(node=node, rust=rust))
        item = altered[side]
        for key in path[:-1]:
            item = item[key]
        item[path[-1]] = value
        yield name, altered


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class Rotation(unittest.TestCase):
    def test_two_pending_reads_through_real_startup(self):
        plans, _ = profiles.profiles()
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in (profiles.VERSION, profiles.LEGACY_VERSION):
                node, rust = (observe(version, plans[version], cli.path, side) for side in ('node', 'rust'))
                check(version, node, rust)
                for left, right in zip(node['rows'], rust['rows'], strict=True):
                    print(left['case_id'], 'interrupted exits', left['interrupted']['exit_code'],
                          right['interrupted']['exit_code'], 'different', evidence.delta(left, right), flush=True)
                for name, altered in mutations(node, rust):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(
                            ValueError, 'wrong rotation evidence'):
                        check(version, **altered)
