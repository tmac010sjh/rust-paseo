#!/usr/bin/env python3
"""rp-8e: cancel a real offline Pi RPC stream on each side of pipe saturation."""
import argparse
import json
from pathlib import Path
import random
import shutil
import sys
import tempfile
import time

sys.dont_write_bytecode = True
SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from benchlib.integrity import atomic_epoch
from benchlib.process import isolated_env
from peer_turns.transcript import END, SETTLED, check, same
from raw_pipe import run_peer


# Hold both less and more than the fixture's two-second abort join.
PAUSES = {'before_full': 0.08, 'full_short': 0.08, 'full_long': 2.25}


def exercise(pipe, root, session, identity, prefix, before_resume):
    result = pipe.report
    agent = result['agent']
    payload = result['payload_bytes']
    case = result['case']

    def state(label, streaming):
        reply = pipe.send('get_state', f'{prefix}-{label}')
        pipe.expect(dict(reply, data={
            'sessionId': identity, 'sessionFile': str(session), 'model': None,
            'thinkingLevel': 'off', 'messageCount': 0, 'isStreaming': streaming,
            'isCompacting': False, 'autoCompactionEnabled': False}))

    def start(seq):
        return {'type': 'message_start', 'message': {
            'role': 'assistant', 'content': [], 'responseId': f'bench-{agent}-{seq}'}}

    def update(seq):
        frame = pipe.frame()
        check(frame is not None and frame.get('type') == 'message_update',
              f'missing update at seq={seq}')
        event = frame['assistantMessageEvent']
        event['delta'] = json.loads(event['delta'])
        check(same(frame, {'type': 'message_update', 'assistantMessageEvent': {
            'type': 'text_delta', 'contentIndex': 0, 'delta': {
                'agent': agent, 'seq': seq, 'payload': 'x' * payload}}}),
            f'wrong delta at seq={seq}')
        result['deltas'] = seq

    state('initial', False)
    prompt = pipe.send('prompt', prefix + '-stream', message=f'bench-stream:{agent}')
    pipe.expect(dict(prompt, data={'agentInvoked': True}))
    state('active', True)
    pipe.stage('reach_boundary')
    atomic_epoch(root, time.monotonic())
    pipe.expect({'type': 'agent_start'}, slow=True)
    seq = 1
    while seq < result['abort_seq']:
        pipe.expect(start(seq))
        update(seq)
        seq += 1
    pipe.expect(start(seq), slow=True)
    if case != 'next':
        pipe.pause(case != 'before_full', payload)
    reply = pipe.send('abort', prefix + '-abort')
    if case != 'next':
        pipe.hold(PAUSES[case])
        if before_resume:
            before_resume(pipe)  # Only the separate stalled-writer control.

    with pipe.draining():
        while True:
            update(seq)
            frame = pipe.frame()
            if same(frame, dict(reply, data={})):
                break
            seq += 1
            check(same(frame, start(seq)), 'invalid stream continuation or abort reply')
        pipe.expect(END)
        result['aborted'] = 1
        pipe.expect(SETTLED)
        result['settled'] = 1
    pipe.stage('follow_up')
    prompt = pipe.send('prompt', prefix + '-plain', message='plain:' + prefix)
    pipe.expect(dict(prompt, data={'agentInvoked': False}))
    state('idle', False)


def run_case(case, trials, rng, small_pipe, before_resume=None):
    with tempfile.TemporaryDirectory(prefix='rp-8e-') as tmp:
        root = Path(tmp).resolve()
        env = isolated_env(root)
        work = root / 'work'
        work.mkdir()
        shutil.copyfile(SCRIPTS / 'fixtures/bench_pi_peer.py', root / 'bench_pi_peer.py')
        identity = f'drain-{rng.getrandbits(64):016x}'
        session = root / 'paseo/session.jsonl'
        header = json.dumps({'type': 'session', 'version': 3, 'id': identity, 'cwd': str(work)})
        session.write_text(header + '\n')
        agent = rng.randrange(2)
        expected_log = []
        previous = None
        for name in (case, 'next'):
            # Each peer supports exactly one stream. Reuse the home and the
            # native session, not the process, epoch or per-agent state file.
            if name == 'next':
                (root / 'stream-epoch').unlink()
                agent = 1 - agent
            prefix = f'{name}-{rng.getrandbits(48):012x}'
            result = {'case': name, 'agent': agent, 'stage': 'launch',
                      'abort_seq': 1 if name == 'before_full' else rng.randint(2, 4)}
            trials.append(result)
            pid = run_peer(root, env, session, result, lambda pipe: exercise(
                pipe, root, session, identity, prefix, before_resume), small_pipe)
            result['stage'] = 'audit'
            state_file = root / f'peer-state-{agent}.json'
            state = json.loads(state_file.read_text())
            state.pop('updated')
            check(same(state, {'pid': pid, 'agent': agent, 'phase': 'stopped',
                               'emitted': result['deltas'], 'thread_alive': False,
                               'error_code': None}), 'final peer state mismatch')
            expected_log.extend([
                {'pid': pid, 'kind': 'spawn'},
                {'pid': pid, 'kind': 'prompt', 'agent': agent},
                {'pid': pid, 'kind': 'stream_waiting', 'agent': agent},
                {'pid': pid, 'kind': 'stream_stopped', 'agent': agent,
                 'emitted': result['deltas'], 'error_code': None}])
            log = (root / 'peer-processes.jsonl').read_text().splitlines()
            check(same(list(map(json.loads, log)), expected_log), 'peer log mismatch')
            check(session.read_text() == header + '\n', 'native session modified')
            if previous:
                path, snapshot = previous
                check(path.read_bytes() == snapshot, 'old agent state changed on reuse')
            previous = state_file, state_file.read_bytes()
            result['stage'] = 'pass'


def verify(seed, small_pipe):
    rng = random.Random(seed)
    report = {'test': 'rp-8e-abort-drain', 'seed': seed, 'single_page': small_pipe,
              'trials': [], 'result': 'PASS'}
    try:
        for case in PAUSES:
            run_case(case, report['trials'], rng, small_pipe)
    except Exception as exc:
        reason = str(exc) if isinstance(exc, AssertionError) else type(exc).__name__
        report.update(result='FAIL', case=case, reason=reason)
    print(json.dumps(report, indent=2))
    return int(report['result'] != 'PASS')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seed', type=int, default=8108)
    parser.add_argument('--single-page', action='store_true', help='shrink each stdout pipe to one page')
    args = parser.parse_args()
    sys.exit(verify(args.seed, args.single_page))
