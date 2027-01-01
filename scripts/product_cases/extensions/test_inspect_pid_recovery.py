"""Republish only the missing PID while the original inspect is still running."""
from contextlib import contextmanager, suppress
from copy import deepcopy
from functools import partial
import json
import os
import select
import signal
import time
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import action_peer as peer, evidence, profiles
from scripts.product_cases.extensions import test_inspect_identity as identity
from scripts.product_cases.extensions import test_inspect_retry as retry, test_inspect_ticks as ticks
from cli_config import encode
from cli_list import file_state, transition


@contextmanager
def pause_for_publication(proc, count):
    """Stop only the test's CLI and leave any exit status for Popen to reap."""
    handle = os.pidfd_open(proc.pid)
    try:
        signal.pidfd_send_signal(handle, signal.SIGSTOP)
        deadline = time.monotonic() + 1
        flags = os.WSTOPPED | os.WEXITED | os.WNOHANG | os.WNOWAIT
        while not (event := os.waitid(os.P_PIDFD, handle, flags)):
            if time.monotonic() >= deadline:
                raise ValueError(f'inspect did not pause at read {count}')
            time.sleep(0.001)
        if event.si_code != os.CLD_STOPPED or event.si_status != signal.SIGSTOP:
            raise ValueError(f'inspect exited before PID publication at read {count}')
        yield
    finally:
        try:
            with suppress(ProcessLookupError):
                signal.pidfd_send_signal(handle, signal.SIGCONT)
        finally:
            os.close(handle)


def require_quiet(fd, count):
    if select.select([fd], [], [], 0)[0]:
        masks = list(ticks.record_events(fd))
        raise ValueError(f'extra old record activity after read {count}: {masks}')


def republish(base, count, fd, pid, record, listener, proc, trace, *, slow=False):
    # Stage off the watched inode. Neither the old nor the new record may be
    # read by the harness between arming its watch and collecting the events.
    stage = pid.with_suffix('.ready')
    ready = retry.replace_record(stage, encode(base))
    # Keep the old inode alive without reading it. IN_IGNORED depends on when
    # the last file reference goes away, not on the instant of replacement.
    with pid.open('rb') as original, ticks.watch_record(stage) as fresh:
        reads = ticks.completed_reads(fd, until=count, listener=listener)
        with pause_for_publication(proc, count):
            # A retry may already have won the race between the close and SIGSTOP.
            require_quiet(fd, count)
            info = os.fstat(original.fileno())
            if ((info.st_dev, info.st_ino) != record.identity or info.st_ctime_ns != record.ctime_ns
                    or proc.poll() is not None or select.select([listener, proc.stdout, proc.stderr], [], [], 0)[0]):
                raise ValueError(f'inspect ended, dialed or changed the record before publication at read {count}')
            if slow:
                # Exercise a publisher held up longer than one discovery retry.
                start = time.monotonic()
                time.sleep(0.15)
                if time.monotonic() - start < 0.15:
                    raise ValueError('short inspect publication delay')
            os.replace(stage, pid)
            if proc.poll() is not None:
                raise ValueError(f'inspect exited during PID publication at read {count}')
            if os.fstat(original.fileno()).st_nlink:
                raise ValueError(f'incomplete inspect record still linked at read {count}')
        connected = peer.connected(listener, proc)
        require_quiet(fd, count)
        new_reads = ticks.completed_reads(fresh) if select.select([fresh], [], [], 0)[0] else 0
    current = file_state(pid)
    if not current or current.identity != ready.identity or current.data != ready.data:
        raise ValueError('wrong inspect record after PID publication')
    old, new = (json.loads(item.data, object_pairs_hook=profiles.unique) for item in (record, current))
    trace.extend([dict(reads=reads, dialed=False),
                  dict(instance=transition(record, current), changed=evidence.delta(old, new),
                       restored=identity.describe(current, base), in_flight=True),
                  dict(reads=new_reads, dialed=connected)])
    if slow:
        trace[1]['hold_ms'] = 150
    return current, reads, connected


def cases(base, _ticks, run):
    missing = base.copy()
    del missing['pid']
    rows = {}
    for step in ('2', '9', '10', 'slow-2', 'slow-10'):
        count = int(step.removeprefix('slow-'))
        publish = partial(republish, base, count, slow=step.startswith('slow-'))
        record, row = run(missing, republish=publish)
        rows[step] = dict(row, initial=identity.describe(record, base))
    return rows


def expected(version, side, count, slow=False):
    node = side == 'node'
    failed = node and count == 10
    result = identity.expected(version, 'missing' if failed else 'retry', side)
    trace = [dict(reads=count, dialed=False),
             dict(instance='replaced', changed=['pid'], restored=identity.FULL, in_flight=True),
             dict(reads=0 if failed else 2 if node else 1, dialed=not failed),
             *result['trace']]
    if slow:
        trace[1]['hold_ms'] = 150
    return dict(result, initial=identity.CONTRACT['missing'], trace=trace,
                client='private' if node else 'absent', change='created' if node and count == 2 and not slow else 'same')


def check(version, rows):
    tag = {profiles.VERSION: 'v021', profiles.LEGACY_VERSION: 'v0182'}[version]
    boundaries = ((2, False), (9, False), (10, False), (2, True), (10, True))
    for (count, slow), actual in zip(boundaries, rows, strict=True):
        step = f'slow-{count}' if slow else str(count)
        cid = f'rp13l.extensions.cli.inspect.pid-recover-{step}.{tag}.r1'
        node, rust = (expected(version, side, count, slow) for side in ('node', 'rust'))
        wanted = dict(case_id=cid, args=['--home', './home', 'inspect', peer.AGENT['id'], '--json'],
                      node=node, rust=rust, differences=evidence.delta(node, rust))
        if changed := evidence.delta(wanted, actual):
            raise ValueError(f'wrong inspect PID recovery {cid} {changed}')


def mutations(rows):
    early, ninth, last, slow_early, slow_last = rows
    before, repair, after, hello, request, response = ninth['rust']['trace']
    old, change, new = last['node']['trace']
    for name, index, side, patch in (
        ('manual-retry', 0, 'node', dict(initial=identity.FULL, trace=early['node']['trace'][3:])),
        ('no-publication', 0, 'rust', dict(trace=early['rust']['trace'][3:])),
        ('null-pid', 1, 'node', dict(initial=identity.CONTRACT['pid-null'])),
        ('wrong-count', 1, 'rust', dict(trace=early['rust']['trace'])),
        ('dial-before-publication', 1, 'rust', dict(trace=[before, hello, repair, after, request, response])),
        ('no-new-read', 1, 'rust', dict(trace=[before, repair, dict(after, reads=0), hello, request, response])),
        ('extra-request', 1, 'rust', dict(trace=[*ninth['rust']['trace'], request])),
        ('late-exit', 2, 'node', dict(trace=[old, dict(change, in_flight=False), new])),
        ('wrong-field', 2, 'node', dict(trace=[old, dict(change, changed=['uid']), new])),
        ('text-pid', 2, 'node', dict(trace=[old, dict(change, restored=identity.CONTRACT['pid-text']), new])),
        ('extra-read', 2, 'node', dict(trace=[old, change, dict(new, reads=1)])),
        ('late-success', 2, 'node', dict(ninth['node'], trace=[old, change, *ninth['node']['trace'][2:]])),
        ('lost-diagnostic', 2, 'node', dict(stderr=ninth['node']['stderr'])),
        ('replaced-client', 2, 'node', dict(change='replaced')),
        ('extra-event', 2, 'rust', dict(trace=[*last['rust']['trace'], 'unexpected_event'])),
        ('missing-hold', 3, 'rust', dict(trace=early['rust']['trace'])),
        ('slow-wrong-count', 3, 'node', dict(trace=slow_last['node']['trace'])),
        ('slow-late-success', 4, 'node', dict(slow_early['node'])),
    ):
        altered = deepcopy(rows)
        row = altered[index]
        row[side].update(patch)
        row['differences'] = evidence.delta(row['node'], row['rust'])
        yield name, altered


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class InspectPidRecovery(unittest.TestCase):
    def test_repair_before_and_after_final_node_read(self):
        plans, _ = profiles.profiles()
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in (profiles.VERSION, profiles.LEGACY_VERSION):
                node, base = plans[version]['oracle']
                left = ticks.observe([node, base / 'cli/bin/paseo'], version, 'node', cases=cases)
                right = ticks.observe([cli.path], version, 'rust', cases=cases)
                self.assertEqual(tuple(left), tuple(right))
                rows = []
                for step, a in left.items():
                    b = right[step]
                    cid = evidence.case_id(version, f'cli.inspect.pid-recover-{step}')
                    rows.append(dict(case_id=cid, args=retry.ARGS, node=a, rust=b, differences=evidence.delta(a, b)))
                    print(cid, 'node', a['exit'], 'rust', b['exit'], 'after publication',
                          a['trace'][2], b['trace'][2], flush=True)
                check(version, rows)
                for name, altered in mutations(rows):
                    with self.subTest(version=version, change=name), self.assertRaisesRegex(
                            ValueError, 'wrong inspect PID recovery'):
                        check(version, altered)
                for altered in (rows[:-1], rows[::-1], [*rows[:-1], rows[0]]):
                    with self.subTest(version=version), self.assertRaises(ValueError):
                        check(version, altered)
