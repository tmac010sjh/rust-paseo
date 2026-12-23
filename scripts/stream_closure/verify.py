"""Isolated, offline acceptance for PRD rp-6n. Run with python3 -B."""
import asyncio
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from benchlib.integrity import StreamIntegrity
from benchlib.model import BenchConfig
from stream_closure.audit import MAX_DETAILS, MAX_INPUT, audit
from stream_closure.drain import Fence, SourceCounter, Watermark, drain

PRIVATE = 'PRIVATE_FIXTURE:/home/private/key'


class CheckFailed(Exception):
    """Fixed check labels only, never data or exceptions from readers."""


def check(ok, reason):
    if not ok:
        raise CheckFailed(reason)


class Run:
    """Bounded producer outboxes and independent FIFO deliveries. No inferred stops."""
    def __init__(self, connections, agents):
        config = BenchConfig(connections=connections, agents=agents, payload_bytes=8, timeout=5)
        self.integrity = StreamIntegrity(config)
        self.agents = agents
        self.outboxes = [asyncio.Queue(8) for _ in range(agents)]
        self.queues = [asyncio.Queue(12) for _ in range(connections)]
        self.readers = [q.get for q in self.queues]
        self.start = {str(a): f'{PRIVATE}-{a}' for a in range(agents)}
        self.counters = [SourceCounter(a, self.start[str(a)]) for a in range(agents)]
        self.samples = {}
        self.marks = {}

    async def produce(self, a, end):
        counter = self.counters[a]
        for seq in range(counter.emitted + 1, end + 1):
            await self.outboxes[a].put({'agent': a, 'seq': seq, 'payload': 'xxxxxxxx'})
            counter.written(seq)

    async def route(self, a, *, drop=(), no_fence=()):
        item = await self.outboxes[a].get()
        for i in range(a, len(self.queues), self.agents):
            if isinstance(item, Watermark):
                if i not in no_fence:
                    await self.queues[i].put(Fence(i, item))
            elif (i, item['seq']) not in drop:
                await self.queues[i].put(item)
        return isinstance(item, Watermark)

    async def begin(self):
        for a in range(self.agents):
            await self.produce(a, 1)
            await self.route(a)
            self.samples[str(a)] = {'healthy': True, 'phase': 'emitting', 'process_alive': True,
                                    'thread_alive': True, 'emitted': self.counters[a].emitted,
                                    'generation': self.start[str(a)], 'private': PRIVATE}
        for i, queue in enumerate(self.queues):
            self.integrity.observe(i, await queue.get())
        check(await self.integrity.wait_first(), 'startup barrier')

    async def stop(self, *, drop=(), no_fence=(), failed=(), restarted=()):
        for a in restarted:
            self.counters[a].stop()
            generation = f'{PRIVATE}-replacement-{a}'
            self.counters[a] = SourceCounter(a, generation)
            self.samples[str(a)]['generation'] = generation
        # Join real writers before freezing. Even sources keep an early periodic sample.
        await asyncio.gather(*(self.produce(a, 5 + a % 2) for a in range(self.agents)))
        for a, counter in enumerate(self.counters):
            if a % 2 or a in restarted:
                self.samples[str(a)]['emitted'] = counter.emitted
            mark = self.marks[str(a)] = counter.stop(failed=a in failed)
            await self.outboxes[a].put(mark)
            while not await self.route(a, drop=drop, no_fence=no_fence):
                pass

    async def finish(self, timeout=3):
        return await drain(self.integrity, self.samples, self.marks, self.readers,
                           start_generations=self.start, timeout=timeout)


def verdicts(summary, complete, missing=0, failures=0, unknown=0, lost=0):
    check(summary['counts'] == {'complete': complete, 'tail_missing': missing,
                                'source_failure': failures, 'insufficient_evidence': unknown},
          'wrong subscription verdicts')
    check(summary['all_complete'] == (complete == summary['subscriptions']), 'wrong overall verdict')
    check(summary['confirmed_missing_events'] == lost, 'wrong confirmed tail count')
    check(PRIVATE not in json.dumps(summary), 'private source metadata leaked')


async def slow_and_skew():
    run = Run(50, 10)
    await run.begin()
    await run.stop()
    # Sample 1 leads the still-paused receiver. Sample 0 will lag after drain.
    before = run.integrity.report(run.samples)
    check(before['by_agent']['1']['source']['emitted'] == 6, 'missing leading sample')
    verdicts(audit(before), 0, unknown=50)
    fast_done, wire = asyncio.Event(), asyncio.Queue(1)

    async def fast_read():
        item = await run.queues[10].get()
        if isinstance(item, Fence):
            fast_done.set()
        return item

    async def relay():
        # Slow subscription is empty until another subscriber has finished.
        await fast_done.wait()
        while True:
            item = await run.queues[0].get()
            await wire.put(item)
            if isinstance(item, Fence):
                return

    async def slow_read():
        item = await wire.get()
        await asyncio.sleep(0.002)
        return item

    run.readers[0], run.readers[10] = slow_read, fast_read
    async with asyncio.TaskGroup() as group:
        group.create_task(relay())
        bundle = await run.finish()
    summary = audit(bundle)
    verdicts(summary, 50)
    check(summary['by_subscription']['0']['last_seq'] == 5 and wire.empty(), 'slow reader')
    report = bundle['stream_diagnostics']
    check(report['by_agent']['0']['source']['emitted'] == 1, 'missing trailing sample')
    verdicts(audit({'stream_diagnostics': report}), 0, unknown=50)
    # A valid stop cannot turn an old pre-drain report into a delivery verdict.
    verdicts(audit(dict(bundle, stream_diagnostics=before)), 0, unknown=50)
    return bundle


async def truncation_and_timeout():
    run = Run(8, 2)
    await run.begin()
    await run.stop(drop={(2, 4), (2, 5), (3, 6)}, no_fence={3, 4})

    async def broken():
        raise OSError(PRIVATE)

    run.readers[7] = broken
    bundle = await run.finish(timeout=0.15)
    check(bundle['stream_diagnostics']['whole_run']['gaps'] == 0, 'tail must evade gap counter')
    summary = audit(bundle)
    verdicts(summary, 4, missing=1, unknown=3, lost=2)
    rows = summary['by_subscription']
    check(rows['2']['missing'] == 2 and rows['0']['status'] == 'complete', 'sibling isolation')
    check(rows['3']['reason'] == rows['4']['reason'] == 'timeout' and rows['4']['last_seq'] == 5,
          'timeout is not proof, even at final sequence')
    check(rows['7']['reason'] == 'read_failed' and PRIVATE not in str(bundle['stream_closure']['drains']['7']),
          'reader errors must be redacted')
    return bundle


async def source_changes():
    run = Run(8, 4)
    await run.begin()
    # The replacement's first packet is suppressed: the resulting prefix looks perfect.
    await run.stop(failed={1}, restarted={2}, drop={(2, 1), (6, 1)})
    del run.marks['3']
    bundle = await run.finish()
    summary = audit(bundle)
    verdicts(summary, 2, failures=4, unknown=2)
    rows = summary['by_subscription']
    check(rows['2']['reason'] == 'source_restarted' and rows['2']['last_seq'] == 5,
          'restarted producer was accepted')
    check(rows['5']['reason'] == 'source_failed' and rows['7']['reason'] == 'no_stop', 'stop evidence')
    run.samples['0'].update(phase='failed', healthy=False, error_code=PRIVATE)
    run.samples['1'].update(phase='stopped', healthy=False, thread_alive=False)
    verdicts(audit(run.integrity.report(run.samples)), 0, failures=2, unknown=6)
    try:
        run.counters[0].written(6)
    except RuntimeError:
        pass
    else:
        raise CheckFailed('write after stop accepted')
    return summary['counts']


async def damaged_prefix():
    run = Run(5, 1)
    await run.begin()
    await run.queues[1].put({'agent': 0, 'seq': 1, 'payload': 'xxxxxxxx'})
    await run.queues[2].put({'agent': 0, 'seq': 2, 'payload': PRIVATE})
    await run.queues[3].put({'agent': 0, 'seq': 3, 'payload': 'xxxxxxxx'})
    await run.stop(drop={(0, 2), (0, 3)})
    bundle = await run.finish()
    whole = bundle['stream_diagnostics']['whole_run']
    check(whole['gaps'] >= 2 and all(whole[k] > 0 for k in ('duplicates', 'invalid', 'out_of_order')),
          'prefix anomalies not observed')
    verdicts(audit(bundle), 1, unknown=4)


async def late_fence():
    run = Run(1, 1)
    await run.begin()
    await run.stop()

    async def blocked_read():
        item = await run.queues[0].get()
        if isinstance(item, Fence):
            # Block the loop itself so the scheduled timeout cannot run first.
            time.sleep(0.05)
        return item

    run.readers[0] = blocked_read
    result = audit(await run.finish(timeout=0.025))
    verdicts(result, 0, unknown=1)
    check(result['by_subscription']['0']['reason'] == 'timeout', 'late fence accepted')


async def cancellation():
    run = Run(2, 1)
    await run.begin()
    await run.stop()
    cancelled = asyncio.get_running_loop().create_future()
    cancelled.cancel()
    run.readers[0] = lambda: cancelled
    summary = audit(await run.finish())
    verdicts(summary, 1, unknown=1)
    check(summary['by_subscription']['0']['reason'] == 'read_failed', 'cancelled reader')

    run = Run(2, 1)
    await run.begin()
    await run.stop()
    waiting, released = asyncio.Event(), asyncio.Event()

    async def wait():
        waiting.set()
        try:
            await asyncio.Event().wait()
        finally:
            released.set()

    run.readers[0] = wait
    task = asyncio.create_task(run.finish())
    await waiting.wait()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        check(released.is_set(), 'reader leaked on cancellation')
    else:
        raise CheckFailed('cancellation swallowed')


def conflicting_evidence(bundle):
    for path, value in [
        (('watermarks', '0', 'final_seq'), True),
        (('watermarks', '0', 'state'), 'emitting'),
        (('watermarks', '0', 'start_generation'), None),
        (('drains', '1'), None),
        (('drains', '1', 'subscription'), True),
        (('drains', '1', 'watermark', 'generation'), PRIVATE),
        (('drains', '1', 'watermark', 'final_seq'), 7),
        (('drains', '1', 'state'), PRIVATE),
    ]:
        copy = deepcopy(bundle)
        obj = copy['stream_closure']
        for key in path[:-1]:
            obj = obj[key]
        obj[path[-1]] = value
        affected = 5 if path[0] == 'watermarks' else 1
        verdicts(audit(copy), 50 - affected, unknown=affected)
    copy = deepcopy(bundle)
    copy['stream_diagnostics']['by_agent']['0']['source']['emitted'] = 9
    verdicts(audit(copy), 45, unknown=5)
    copy = deepcopy(bundle)
    copy['stream_closure']['watermarks']['0']['final_seq'] = 4
    for i in range(0, 50, 10):
        copy['stream_closure']['drains'][str(i)]['watermark']['final_seq'] = 4
    verdicts(audit(copy), 45, unknown=5)
    copy = deepcopy(bundle)
    copy['stream_diagnostics']['whole_run']['events'] += 1
    check(audit(copy)['reason'] == 'invalid_report', 'whole-run count mismatch ignored')
    copy = deepcopy(bundle)
    copy['stream_diagnostics']['by_agent']['0']['subscriptions'][0] = False
    check(audit(copy)['reason'] == 'invalid_report', 'boolean identity accepted')


def cli(home, data, expected, *, file=False):
    args = [sys.executable, '-B', HERE / 'audit.py']
    if file:
        path = home / 'PRIVATE_FIXTURE.json'
        path.write_bytes(data)
        args.append(path)
        data = None
    proc = subprocess.run(args, input=data, cwd=home, capture_output=True, timeout=10)
    check(proc.returncode == expected and not proc.stderr, 'unexpected CLI exit or stderr')
    check(len(proc.stdout) < 16384 and all(s not in proc.stdout for s in
          (b'PRIVATE_FIXTURE', b'/home', str(home).encode(), b'Traceback')), 'unbounded or unsafe CLI output')
    return json.loads(proc.stdout)


async def verify(home):
    async with asyncio.timeout(20):
        good = await slow_and_skew()
        mixed = await truncation_and_timeout()
        changed = await source_changes()
        await damaged_prefix()
        await late_fence()
        await cancellation()
        run = Run(1000, 1)
        await run.begin()
        await run.stop(drop={(999, 5)})
        large = await run.finish()
    check(len(asyncio.all_tasks()) == 1, 'unfinished asyncio tasks')
    conflicting_evidence(good)
    for bundle, code in ((good, 0), (mixed, 1), (large, 1)):
        summary = cli(home, json.dumps(bundle).encode(), code, file=True)
        check(summary == audit(bundle), 'CLI diverged from library')
    verdicts(summary, 999, missing=1, lost=1)
    check(summary['omitted'] == 1000 - MAX_DETAILS and summary['by_subscription']['999']['missing'] == 1,
          'summary truncation hid a failure')
    legacy = deepcopy(good['stream_diagnostics'])
    for agent in legacy['by_agent'].values():
        del agent['source']['generation']
    verdicts(cli(home, json.dumps(legacy).encode(), 1), 0, unknown=50)
    duplicate = b'{"config":null,' + json.dumps(good).encode()[1:]
    for data in (b'{"PRIVATE_FIXTURE":', duplicate, b'{}', b' ' * (MAX_INPUT + 1)):
        check(cli(home, data, 2)['status'] == 'insufficient_evidence', 'invalid input verdict')
    return {'ok': True, 'slow_and_skew': audit(good)['counts'], 'mixed': audit(mixed)['counts'],
            'confirmed_missing_events': audit(mixed)['confirmed_missing_events'],
            'source_changes': changed, 'summary_rows': MAX_DETAILS, 'checked_at_limit': 1000}


if __name__ == '__main__':
    try:
        with tempfile.TemporaryDirectory(prefix='stream-closure-') as root:
            os.environ.update(HOME=root, PASEO_HOME=root)
            result = asyncio.run(verify(Path(root)))
    except CheckFailed as error:
        result = {'ok': False, 'check': str(error)}
    except Exception:
        result = {'ok': False, 'check': 'verification_error'}
    print(json.dumps(result, separators=(',', ':')))
    sys.exit(0 if result['ok'] else 1)
