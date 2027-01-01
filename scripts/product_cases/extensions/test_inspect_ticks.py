"""Audit inspect before the first dial while only the owner's start ticks change."""
from contextlib import contextmanager
from copy import deepcopy
import ctypes
import json
import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import tempfile
import time
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, evidence, profiles
from scripts.product_cases.extensions import test_inspect_owner as owner, test_inspect_retry as retry
from cli_config import encode, fingerprint
from cli_list import classify, file_state, transition
from oracle import isolated_env

IN_ACCESS, IN_CLOSE_NOWRITE = 0x01, 0x10


def start_ticks(process):
    if process.poll() is not None:
        raise ValueError('inspect owner exited')
    return Path(f'/proc/{process.pid}/stat').read_text().rsplit(') ', 1)[1].split()[19]


def inputs(ticks):
    stale = str(int(ticks) + 1)
    return {
        'current': dict(processStartTicks=ticks),
        'stale': dict(processStartTicks=stale),
        'number': dict(processStartTicks=int(ticks)),
        'stale-number': dict(processStartTicks=int(stale)),
        'alias-stale': dict(startTicks=stale),
        'alias-shadow': dict(processStartTicks=ticks, startTicks=stale),
        'restore-stale': dict(processStartTicks=stale),
        'restore-number': dict(processStartTicks=int(ticks)),
    }


def offsets(record, ticks):
    # Keep the JSON type and exact signed difference, without storing host ticks.
    data, result = json.loads(record.data), {}
    for key in ('processStartTicks', 'startTicks'):
        if key in data:
            value = data[key]
            if type(value) not in (int, str) or str(int(value)) != str(value):
                raise ValueError('unexpected tick representation')
            result[key] = type(value)(int(value) - int(ticks))
    return result


@contextmanager
def watch_record(path):
    # Linux, as for /proc/<pid>/stat. No harness reads between arming this
    # watch on the original inode and draining it before the atomic repair.
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
    if fd < 0:
        raise OSError(ctypes.get_errno(), 'cannot observe inspect reads')
    try:
        # IN_CLOSE_NOWRITE separates IN_ACCESS events on successive opens,
        # preventing inotify from coalescing independent discovery attempts.
        if libc.inotify_add_watch(fd, os.fsencode(path), IN_ACCESS | IN_CLOSE_NOWRITE) < 0:
            raise OSError(ctypes.get_errno(), 'cannot watch inspect record')
        yield fd
    finally:
        os.close(fd)


def record_events(fd):
    for _, mask, _, size in struct.iter_unpack('=iIII', os.read(fd, 65536)):
        if size:
            raise ValueError('unexpected named inspect record event')
        yield mask


def completed_reads(fd, *, until=None, listener=None):
    reads = 0
    accessed = False
    deadline = time.monotonic() + 5
    while True:
        if until is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or select.select([fd, listener], [], [], remaining)[0] != [fd]:
                raise ValueError('inspect timed out or dialed before record publication')
        # IN_ACCESS and the matching close may arrive in different batches.
        for mask in record_events(fd):
            if mask not in (IN_ACCESS, IN_CLOSE_NOWRITE):
                raise ValueError('unexpected inspect record event')
            if mask == IN_ACCESS:
                accessed = True
            elif accessed:
                reads += 1
                accessed = False
        if until is None:
            return reads
        if reads >= until:
            if reads != until or accessed:
                raise ValueError('missed inspect publication boundary')
            return reads


def before_repair(fd, listener, trace):
    if not select.select([fd], [], [], 8)[0]:
        raise ValueError('inspect did not read the original record')
    early = bool(select.select([listener], [], [], 0.4)[0])
    reads = completed_reads(fd)
    if reads < (1 if early else 2):
        raise ValueError('missing completed inspect record reads before repair')
    trace.append('read')
    if not early:
        trace.append('reread-without-dial')
    return early


def restore(pid, record, ticks, listener, proc, trace):
    if proc.poll() is not None:
        raise ValueError('inspect already exited before tick repair')
    if file_state(pid) != record or select.select([listener], [], [], 0)[0]:
        raise ValueError('changed record or unexpected pending dial before tick repair')
    old = json.loads(record.data)
    current = retry.replace_record(pid, encode(dict(old, processStartTicks=ticks)))
    if proc.poll() is not None or current.mode != record.mode:
        raise ValueError('inspect exited or mode changed during tick repair')
    trace.append(dict(restored=offsets(current, ticks), instance=transition(record, current),
                      changed=evidence.delta(old, json.loads(current.data))))
    return current


def rejection(reads, side, home, err, started, first_read):
    # Rust retries to a deadline, so the exact number of reads varies with load.
    if reads < 2:
        raise ValueError('missing inspect reread before rejection')
    if side == 'rust':
        return err, 4.5 <= time.monotonic() - started <= 8
    # Node uses a fixed attempt count. Exclude loading the Node runtime from
    # the short retry window and bind all three paths in its JSON diagnostic.
    path = os.fsencode(home)
    if b'$home' in err or err.count(path) != 3:
        raise ValueError('unbound inspect lock diagnostic')
    return err.replace(path, b'$home'), dict(reads=reads, short=0.45 <= time.monotonic() - first_read < 4.5)


def invoke(program, settings, version, side, listener, control, ticks, record, repair, republish):
    home = settings['cwd'] / 'home'
    pid, client = home / 'paseo.pid', home / 'cli-client-id'
    before = identity = file_state(client)
    trace = []
    info = dict(status='server_info', protocolVersion=1, serverId=retry.SERVER, version=version)
    started = time.monotonic()
    with watch_record(pid) as fd, subprocess.Popen(
            [*program, *retry.ARGS], stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, **settings) as proc:
        try:
            if not repair and side == 'node' and not select.select([fd], [], [], 8)[0]:
                raise ValueError('inspect did not read the original record')
            first_read = time.monotonic()
            early = before_repair(fd, listener, trace) if repair else False
            if repair and not early:
                record = restore(pid, record, ticks, listener, proc, trace)
            if republish is None:
                connected = early or peer.connected(listener, proc)
            else:
                record, reads, connected = republish(fd, pid, record, listener, proc, trace)
                if side == 'rust' and time.monotonic() - started > 5:
                    raise ValueError('inspect PID recovery exceeded discovery window')
            if repair and (not connected or time.monotonic() - started > 5):
                raise ValueError('inspect did not dial within discovery window')
            if connected:
                with owner.accepted(control) as conn, conn.makefile('rb') as stream:
                    hello, identity = retry.handshake(conn, stream, proc.pid, version, side, client)
                    key, request = retry.read_lookup(conn, stream, proc.pid, side, info)
                    trace.extend([dict(hello=hello), request])
                    if early:
                        record = restore(pid, record, ticks, listener, proc, trace)
                    trace.append(owner.respond(conn, stream, key))
            out, err = proc.communicate(timeout=8)
            waited = None
            if not connected:
                if republish is None:
                    reads = completed_reads(fd)
                err, waited = rejection(reads, side, home, err, started, first_read)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    if (proc.returncode < 0 or select.select([listener], [], [], 0)[0]
            or file_state(pid) != record or file_state(client) != identity):
        raise ValueError('unexpected inspect termination, dial or file change')
    return dict(trace=trace, exit=proc.returncode, stdout=fingerprint(out), stderr=fingerprint(err),
                waited=waited, client=classify(identity), change=transition(before, identity))


def tick_cases(base, ticks, run):
    rows = {}
    for step, fields in inputs(ticks).items():
        record, row = run(dict(base, **fields), repair=step.startswith('restore-'))
        rows[step] = dict(row, initial=offsets(record, ticks))
    return rows


def observe(program, version, side, *, cases=tick_cases):
    with tempfile.TemporaryDirectory(prefix='rp13l-ticks-') as tmp, socket.create_server(('127.0.0.1', 0)) as listener:
        root = Path(tmp)
        home, user = root / 'home', root / 'user'
        for folder in (home, user):
            folder.mkdir(mode=0o700)
        env = dict(isolated_env(user), PASEO_HOME=str(user / 'fallback'), PATH='/usr/bin:/bin')
        settings = dict(cwd=root, env=env, start_new_session=True, umask=0o077)
        pid, config, client = (home / name for name in ('paseo.pid', 'config.json', 'cli-client-id'))
        address = retry.address(listener)
        config.write_bytes(encode(peer.initial(address)))
        config.chmod(0o600)
        before = file_state(config)
        with owner.acceptor(listener, settings) as (process, control):
            ticks = start_ticks(process)
            base = json.loads(retry.publish(pid, address, owner_pid=process.pid).data)
            if base['pid'] != process.pid or base['listen'] != address:
                raise ValueError('wrong inspect instance for discovery comparison')

            def run(data, *, repair=False, republish=None):
                if repair and republish is not None:
                    raise ValueError('conflicting inspect repairs')
                record = retry.replace_record(pid, encode(data))
                row = invoke(program, settings, version, side, listener, control, ticks, record, repair, republish)
                if (start_ticks(process) != ticks or file_state(config) != before or home.is_symlink()
                        or user.is_symlink() or any(user.iterdir()) or set(root.iterdir()) != {home, user}
                        or set(home.iterdir()) - {client, pid, config}):
                    raise ValueError('changed inspect owner or unexpected disk effects')
                return record, row

            rows = cases(base, ticks, run)
            owner.reap(process, control)
        return rows


# Independent of the PID fixture. Values are offsets from the live owner.
CONTRACT = {
    'current': dict(processStartTicks='0'),
    'stale': dict(processStartTicks='1'),
    'number': dict(processStartTicks=0),
    'stale-number': dict(processStartTicks=1),
    'alias-stale': dict(startTicks='1'),
    'alias-shadow': dict(processStartTicks='0', startTicks='1'),
    'restore-stale': dict(processStartTicks='1'),
    'restore-number': dict(processStartTicks=0),
}


def expected(version, step, side):
    node = side == 'node'
    error = None
    if not node and step in ('stale', 'alias-stale'):
        error = dict(code='DAEMON_STALE_SELECTION',
                     message='Daemon discovery metadata changed or no longer identifies a live daemon')
    if not node and step in ('number', 'stale-number'):
        error = dict(code='DAEMON_INVALID_INSTANCE', message='Invalid daemon instance identity')
    if error:
        code, out, err = 1, b'', encode(dict(error=error))
        trace = []
    else:
        code, out, err = retry.streams('direct', node)
        trace = [dict(hello=profiles.catalog.digest(peer.hello(version, side))), 'fetch_agent_request']
        if step in ('restore-stale', 'restore-number'):
            change = dict(restored=dict(processStartTicks='0'), instance='replaced', changed=['processStartTicks'])
            trace = ['read', *trace, change] if node else ['read', 'reread-without-dial', change, *trace]
        trace.append('fetch_agent_response')
    return dict(initial=CONTRACT[step], trace=trace, exit=code, stdout=fingerprint(out), stderr=fingerprint(err),
                waited=True if error else None, client='private' if node else 'absent',
                change='created' if node and step == 'current' else 'same')


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    for step, actual in zip(CONTRACT, rows, strict=True):
        case_id = f'rp13l.extensions.cli.inspect.ticks-{step}.{tag}.r1'
        node, rust = (expected(version, step, side) for side in ('node', 'rust'))
        wanted = dict(case_id=case_id, args=['--home', './home', 'inspect', peer.AGENT['id'], '--json'],
                      node=node, rust=rust, differences=evidence.delta(node, rust))
        if changed := evidence.delta(wanted, actual):
            raise ValueError(f'wrong inspect ticks evidence {case_id} {changed}')


def mutations(rows):
    current, stale, number, _, alias, shadow, restored, typed = rows
    read, reread, repair, hello, request, response = restored['rust']['trace']
    original = restored['node']['trace']
    for name, index, side, patch in (
        ('number-as-text', 2, 'rust', dict(initial=current['rust']['initial'])),
        ('stale-as-number', 1, 'node', dict(initial=dict(processStartTicks=1))),
        ('wrong-offset', 3, 'node', dict(initial=number['node']['initial'])),
        ('wrong-alias', 4, 'rust', dict(initial=stale['rust']['initial'])),
        ('alias-shadow-ignored', 5, 'rust', dict(initial=current['rust']['initial'])),
        ('alias-overrides-primary', 5, 'rust', dict(exit=1, stderr=alias['rust']['stderr'], trace=[])),
        ('node-skipped-query', 1, 'node', dict(trace=[])),
        ('early-stale-dial', 1, 'rust', dict(trace=[hello])),
        ('terminal-without-wait', 2, 'rust', dict(waited=False)),
        ('wait-type', 4, 'rust', dict(waited=1)),
        ('invalid-as-stale', 3, 'rust', dict(stderr=stale['rust']['stderr'])),
        ('stale-as-invalid', 1, 'rust', dict(stderr=number['rust']['stderr'])),
        ('no-reread', 6, 'rust', dict(trace=[read, repair, hello, request, response])),
        ('dial-before-repair', 6, 'rust', dict(trace=[read, reread, hello, repair, request, response])),
        ('new-pid', 6, 'rust', dict(trace=[read, reread, dict(repair, changed=['pid']), hello, request, response])),
        ('lost-repair', 6, 'node', dict(trace=[*original[:3], response])),
        ('plain-success', 7, 'rust', dict(trace=shadow['rust']['trace'])),
        ('duplicate-query', 7, 'node', dict(trace=[*original[:-1], request, response])),
        ('new-event', 7, 'rust', dict(trace=[*typed['rust']['trace'], 'unexpected_event'])),
        ('client-replaced', 7, 'node', dict(change='replaced')),
    ):
        altered = deepcopy(rows)
        row = altered[index]
        row[side].update(patch)
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield name, altered


class RecordReads(unittest.TestCase):
    def test_publish_only_at_the_requested_read_boundary(self):
        with (tempfile.TemporaryDirectory(prefix='rp13l-cutoff-') as tmp,
              socket.create_server(('127.0.0.1', 0)) as listener):
            pid = Path(tmp) / 'paseo.pid'
            retry.publish(pid, retry.address(listener))
            with watch_record(pid) as fd:
                with pid.open('rb', buffering=0) as stream:
                    stream.read(1)
                    stream.read()
                with pid.open('rb'):
                    pass
                pid.read_bytes()
                self.assertEqual(completed_reads(fd, until=2, listener=listener), 2)
                for _ in range(3):
                    pid.read_bytes()
                with self.assertRaisesRegex(ValueError, 'missed inspect publication boundary'):
                    completed_reads(fd, until=2, listener=listener)

    def test_one_open_and_empty_reopen_cannot_prove_a_reread(self):
        with (tempfile.TemporaryDirectory(prefix='rp13l-read-') as tmp,
              socket.create_server(('127.0.0.1', 0)) as listener):
            pid = Path(tmp) / 'paseo.pid'
            retry.publish(pid, retry.address(listener))
            with watch_record(pid) as fd:
                with pid.open('rb', buffering=0) as stream:
                    stream.read(1)
                    stream.read()
                with pid.open('rb'):
                    pass
                with self.assertRaisesRegex(ValueError, 'missing completed'):
                    before_repair(fd, listener, [])
            with watch_record(pid) as fd:
                self.assertEqual(pid.read_bytes(), pid.read_bytes())
                trace = []
                self.assertFalse(before_repair(fd, listener, trace))
                self.assertEqual(trace, ['read', 'reread-without-dial'])


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class InspectTicks(unittest.TestCase):
    def test_start_ticks_before_first_dial(self):
        plans, _ = profiles.profiles()
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in (profiles.VERSION, profiles.LEGACY_VERSION):
                node, base = plans[version]['oracle']
                left = observe([node, base / 'cli/bin/paseo'], version, 'node')
                right = observe([cli.path], version, 'rust')
                self.assertEqual(tuple(left), tuple(right))
                rows = []
                for step, a in left.items():
                    b = right[step]
                    cid = evidence.case_id(version, 'cli.inspect.ticks-' + step)
                    rows.append(dict(case_id=cid, args=retry.ARGS, node=a, rust=b, differences=evidence.delta(a, b)))
                    print(cid, 'node', a['exit'], 'rust', b['exit'], 'dialed', bool(b['trace']), flush=True)
                check(version, rows)
                for name, altered in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(
                            ValueError, 'wrong inspect ticks evidence'):
                        check(version, altered)
                for altered in (rows[:-1], rows[::-1], [*rows[:-1], rows[0]]):
                    with self.subTest(version=version), self.assertRaises(ValueError):
                        check(version, altered)
