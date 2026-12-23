#!/usr/bin/env python3
"""Run rp-6h-peer-turns against the real offline peer, without a daemon or model."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import random
import shutil
import sys
import tempfile
import time

from transcript import PAYLOAD_BYTES, Transcript, check, same

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from benchlib.integrity import atomic_epoch
from benchlib.process import isolated_env, spawn_owned, stop_child


TIMEOUT = 6
CASES = [('plain', 'abort'), ('burst', 'abort'), ('emitting', 'reject')] + [
    (phase, finish) for phase in ('waiting', 'started', 'emitting')
    for finish in ('abort', 'eof')
]


def state_file(root, rpc):
    return root / f'peer-state-{rpc.agent}.json'


def check_state(root, rpc, phase):
    state = json.loads(state_file(root, rpc).read_text())
    state.pop('updated')
    check(same(state, {
        'agent': rpc.agent, 'pid': rpc.child.pid, 'phase': phase,
        'thread_alive': phase == 'waiting', 'emitted': rpc.emitted, 'error_code': None,
    }), f'inconsistent {phase} state')


def check_final(root, rpc, phase):
    rows = [json.loads(line) for line in (root / 'peer-processes.jsonl').read_text().splitlines()]
    pid, agent = rpc.child.pid, rpc.agent
    spawn = {'kind': 'spawn', 'pid': pid}
    if phase == 'plain':
        check(same(rows, [spawn]) and not any(root.glob('peer-state-*')),
              'ordinary prompt unexpectedly started a stream')
        return
    check_state(root, rpc, 'stopped')
    check(same([row for row in rows if row['pid'] == pid], [
        spawn,
        {'kind': 'prompt', 'pid': pid, 'agent': agent},
        {'kind': 'stream_waiting', 'pid': pid, 'agent': agent},
        {'kind': 'stream_stopped', 'pid': pid, 'agent': agent,
         'emitted': rpc.emitted, 'error_code': None},
    ]), 'inconsistent process log')


async def exercise(root, rpc, phase, finish, rng):
    def requests():
        actions = ['get_state', 'get_commands', 'prompt', 'get_available_models',
                   'get_session_stats', 'prompt', 'get_state']
        rng.shuffle(actions)
        return actions

    if phase == 'plain':
        await rpc.batch('get_state', 'prompt', 'abort', 'abort')
        await rpc.batch('prompt', *requests(), 'abort', eof=True)
        return
    if phase == 'burst':
        await rpc.batch('get_state', 'stream', 'abort', *requests(), 'abort',
                        *requests(), eof=True)
        return

    await rpc.batch('get_state', 'stream', 'get_state')
    # Prompt acknowledgement alone does not prove the worker reached its gate.
    while not state_file(root, rpc).exists():
        check(rpc.child.returncode is None, 'exited before waiting barrier')
        await asyncio.sleep(0.005)
    check_state(root, rpc, 'waiting')
    if phase != 'waiting':
        # For start-only, keep the first deadline beyond the whole case timeout.
        delay = 2 * TIMEOUT if phase == 'started' else 0
        atomic_epoch(root, time.monotonic() + delay)
        await rpc.start(0 if delay else rng.randint(2, 5))

    if finish == 'eof':
        await rpc.batch(*requests(), eof=True)
    else:
        # Queue requests both sides of abort, then issue another turn only after
        # observing settled. Neither ordinary prompts nor abort restart a stream.
        await rpc.batch(*requests(), 'abort', *requests())
        check_state(root, rpc, 'stopped')
        await rpc.batch('prompt', 'get_state', 'abort', *requests(), eof=finish == 'abort')
        if finish == 'reject':
            await rpc.batch('reopen', eof=True)


def check_reaped(child):
    check(child.returncode is not None, 'missing child exit status')
    try:
        os.killpg(child.pid, 0)
    except ProcessLookupError:
        return
    raise AssertionError('owned process group still present')


async def run_peer(root, env, session, identity, agent, phase, finish, rng):
    cmd = [sys.executable, '-I', '-B', str(root / 'bench_pi_peer.py'),
           '--mode', 'rpc', '--session', str(session)]
    child = None
    try:
        # One deadline includes launch, all barriers, pipe drains, EOF and wait.
        async with asyncio.timeout(TIMEOUT):
            child = await spawn_owned(cmd, root / 'work', env, stdin=asyncio.subprocess.PIPE,
                                      stderr=asyncio.subprocess.PIPE)
            rpc = Transcript(child, agent, session, identity, f'{rng.getrandbits(48):012x}')
            await exercise(root, rpc, phase, finish, rng)
            stderr = await child.stderr.read()
            status = await child.wait()
            check_reaped(child)
            expected = (1, b'peer_rpc_failed\n') if finish == 'reject' else (0, b'')
            check((status, stderr) == expected, f'unexpected exit or stderr (status={status})')
            check_final(root, rpc, phase)
            return rpc
    except BaseException:
        if child is not None:
            child.stdin.close()
            await asyncio.wait_for(stop_child(child), timeout=3)
            check_reaped(child)
        raise


async def run_case(phase, finish, rng):
    with tempfile.TemporaryDirectory(prefix='peer-turns-') as tmp:
        root = Path(tmp).resolve()
        env = isolated_env(root)
        work = root / 'work'
        work.mkdir()
        shutil.copyfile(SCRIPTS / 'fixtures/bench_pi_peer.py', root / 'bench_pi_peer.py')
        (root / 'stream-config.json').write_text(json.dumps({
            'agents': 2, 'stream_hz': 50, 'payload_bytes': PAYLOAD_BYTES}))
        session = root / 'paseo/session.jsonl'
        identity = f'turns-{rng.getrandbits(64):016x}'
        header = json.dumps({'type': 'session', 'version': 3, 'id': identity, 'cwd': str(work)})
        session.write_text(header + '\n')
        agent = rng.randrange(2)
        turns = [await run_peer(root, env, session, identity, agent, phase, finish, rng)]
        if finish == 'reject':
            # Real next stream, same home and session, fresh process and gate.
            (root / 'stream-epoch').unlink()
            turns.append(await run_peer(root, env, session, identity, 1 - agent,
                                        'emitting', 'abort', rng))
        check(session.read_text() == header + '\n', 'session was replaced or modified')
        return turns


async def verify(seed):
    rng = random.Random(seed)
    results = []
    for phase, finish in CASES:
        try:
            results.extend(await run_case(phase, finish, rng))
        except Exception as exc:
            reason = str(exc) if isinstance(exc, AssertionError) else type(exc).__name__
            raise SystemExit(f'FAIL seed={seed} case={phase}/{finish}: {reason}') from None
    print(f'PASS rp-6h-peer-turns seed={seed} cases={len(CASES)} reaped={len(results)} '
          f'replies={sum(t.replies for t in results)} settled={sum(t.settled for t in results)} '
          f'deltas={sum(t.emitted for t in results)}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seed', type=int, default=6106)
    asyncio.run(verify(parser.parse_args().seed))
