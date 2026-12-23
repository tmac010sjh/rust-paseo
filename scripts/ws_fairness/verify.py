#!/usr/bin/env python3
"""RP-8Y: serial idle / multiplexed / split WS probes on one pinned Rust CLI."""
import argparse
import asyncio
from bisect import bisect_right
import json
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from artifact_pin.pin import pinned_cli
from benchlib.model import BenchConfig
from benchlib.real import ProbeTarget, operation_request, validate_rpc
from benchlib.release import PEER, ReleaseTarget
from benchlib.websocket import LocalWebSocket
from ws_fairness.metrics import MIN_P99, TIMEOUT_NS, Requests, Series, compare


STREAMS = (
    dict(name='long', count=112, stream_hz=32, payload_bytes=4096, window=4),
    dict(name='short', count=40, stream_hz=12, payload_bytes=96, window=2),
)
# Each tuple is the list of lanes subscribed on one socket. The last socket
# carries all measured RPCs. No extra control connection during measurement.
CASES = {'idle': ((),), 'mixed': ((0, 1),), 'split': ((0,), (1,))}
RPC_COUNT, RPC_HZ = 120, 50
DRAIN_SECONDS = 6


class Failure(Exception):
    """Fixed check names only; no paths, wire frames or child output."""


def require(condition, code):
    if not condition:
        raise Failure(code)


class Target(ReleaseTarget):
    def __init__(self, binary, case):
        super().__init__('rust', rust_executable=binary)
        self.idle = case == 'idle'
        self.credits = []

    async def create_agents(self, workspace_id):
        if not self.idle:
            return await super().create_agents(workspace_id)
        # Same two Pi agents, but no outstanding prompts in the idle baseline.
        for _ in STREAMS:
            await ProbeTarget.create_agents(self, workspace_id)
            self.agent_ids.append(self.agent_id)

    async def prepare(self):
        (self.home / 'config.json').write_text('{"daemon":{"relay":{"enabled":false}}}')
        shutil.copyfile(PEER, self.root / PEER.name)
        pi = self.root / 'pi'
        shutil.copyfile(Path(__file__).with_name('peer.py'), pi)
        pi.chmod(0o700)
        self.env.update(PATH=f'{self.root}:/usr/bin:/bin', PI_COMMAND=str(pi),
                        W42_PROVIDER_PEER=str(pi))
        (self.root / 'stream-config.json').write_text(json.dumps({
            'agents': len(STREAMS), 'streams': STREAMS,
        }))

        if not self.idle:
            for i in range(len(STREAMS)):
                path = self.root / f'credit-{i}'
                os.mkfifo(path, 0o600)
                # Linux O_RDWR keeps both startup and the final ACK nonblocking,
                # even if the emitting thread has already closed its read end.
                self.credits.append(os.open(path, os.O_RDWR | os.O_NONBLOCK))

    async def stop(self):
        try:
            await super().stop()
        finally:
            while self.credits:
                os.close(self.credits.pop())

    def check_sources(self, streams):
        if self.idle:
            require(not (self.root / 'stream-epoch').exists(), 'idle_gate_open')
            return
        for index, spec in enumerate(STREAMS):
            state = json.loads((self.root / f'peer-state-{index}.json').read_text())
            require(state['agent'] == index and state['error_code'] is None
                    and state['pid'] == self.prompt_pids[index]
                    and state['thread_alive'] is False and state['phase'] == 'stopped'
                    and state['emitted'] == spec['count'], 'source_count')
            streams[spec['name']]['peer_emitted'] = state['emitted']


class Lane(Series):
    def __init__(self, index, credit):
        self.index, self.credit = index, credit
        self.spec = STREAMS[index]
        super().__init__(self.spec['count'])
        self.sent, self.received = [], []
        self.credit_ns = 0
        self.complete = False

    def event(self, event, now):
        require(not self.complete and event['provider'] == 'pi', 'unexpected_provider_event')
        if event['type'] == 'turn_completed':
            self.complete = True
            return
        require(event['type'] == 'timeline' and event['item']['type'] == 'assistant_message',
                'unexpected_stream_event')
        data = json.loads(event['item']['text'])
        require(type(data['agent']) is int and data['agent'] == self.index
                and data['payload'] == 'x' * self.spec['payload_bytes']
                and event['item']['messageId'] == f"bench-{self.index}-{data['seq']}",
                'wrong_stream_content')
        require(type(data['credit_ns']) is int and data['credit_ns'] >= 0, 'invalid_credit_time')
        if self.observe(data['seq'], data['sent_ns'], now):
            self.sent.append(data['sent_ns'])
            self.received.append(now)
            self.credit_ns += data['credit_ns']
            require(os.write(self.credit, b'+') == 1, 'credit_write_failed')

    def report(self):
        # At each send, count sends so far minus prior first arrivals. The
        # receive list is chronological even when the sequence is not.
        sent = sorted(self.sent)
        peak = max((n - bisect_right(self.received, t)
                    for n, t in enumerate(sent, 1)), default=0)
        span = round((sent[-1] - sent[0]) / 1e6, 3) if sent else None
        return dict(super().report(), completed=self.complete, peak_inflight=peak,
                    credit_wait_ms=round(self.credit_ns / 1e6, 3), source_span_ms=span)


async def send(ws, message):
    await ws.send_text(json.dumps({'type': 'session', 'message': message}, separators=(',', ':')))


async def receive(ws):
    while True:
        text = await ws.receive_text()
        now = time.monotonic_ns()
        frame = json.loads(text)
        if frame['type'] == 'session':
            message = frame['message']
            return message['type'], message['payload'], now
        require(frame['type'] != 'hello.rejected', 'hello_rejected')


async def connect(target, number, lane_ids):
    ws = await LocalWebSocket.connect(target.endpoint)
    target.sessions.append(ws)
    await ws.send_text(json.dumps({
        'type': 'hello', 'clientId': f'fairness-{number}', 'clientType': 'cli',
        'protocolVersion': 1, 'auth': {'kind': 'localCredential', 'token': target.token},
        'capabilities': {'all_providers': True, 'selective_agent_timeline': True},
    }))
    kind, status, _ = await receive(ws)
    require(kind == 'status' and status['status'] == 'server_info', 'hello_failed')
    if not lane_ids:
        return ws, None
    await send(ws, {'type': 'agent.timeline.set_subscription.request',
                    'requestId': 'subscribe', 'agentIds': sorted(lane_ids)})
    kind, ack, _ = await receive(ws)
    sub = ack.get('subscriptionId')
    require(kind == 'agent.timeline.set_subscription.response' and ack['requestId'] == 'subscribe'
            and sorted(ack['agentIds']) == sorted(lane_ids) and isinstance(sub, str) and sub,
            'subscription_mismatch')
    return ws, sub


async def reader(ws, subscription, lanes, rpc, agent):
    # PaseoSession.request intentionally ignores duplicate/late replies. Keep a
    # single direct benchlib socket reader here so those are counted as well.
    while True:
        kind, payload, now = await receive(ws)
        if kind == 'agent_stream':
            require(payload['agentId'] in lanes and payload['subscriptionId'] == subscription,
                    'wrong_subscription')
            lanes[payload['agentId']].event(payload['event'], now)
        elif kind == 'fetch_agent_response':
            require(rpc is not None and payload.get('error') is None, 'unexpected_reply')
            validate_rpc('inspect', payload, agent)
            rpc.reply(payload['requestId'], now)
        elif kind in ('agent.timeline.error', 'agent.timeline.replacement', 'rpc_error') \
                or payload.get('requestId') is not None:
            raise Failure('unexpected_response_type')


async def offer(ws, agent, rpc):
    request = operation_request('inspect', agent)
    for i in range(RPC_COUNT):
        if i:
            await asyncio.sleep(1 / RPC_HZ)
        request_id = f'control-{i}'
        rpc.send(request_id, time.monotonic_ns())
        await send(ws, dict(request, requestId=request_id))


async def measure(target, case, report):
    layout = CASES[case]
    loaded = case != 'idle'
    lanes = [Lane(i, credit) for i, credit in enumerate(target.credits)]
    agent = target.agent_ids[1]
    rpc = Requests(RPC_COUNT)
    report['phase'] = 'subscribe'
    await target.control.close()
    sockets = []
    for number, indices in enumerate(layout):
        mapping = {target.agent_ids[i]: lanes[i] for i in indices}
        ws, sub = await connect(target, number, mapping)
        sockets.append((ws, sub, mapping))
    report['connections'] = len(sockets)
    report['subscriptions'] = [[lane.spec['name'] for lane in mapping.values()]
                               for _, _, mapping in sockets]
    report['rpc_connection'] = len(sockets) - 1
    report['phase'] = 'measure'
    async with asyncio.TaskGroup() as group:
        readers = []
        control = sockets[-1][0]
        for ws, sub, mapping in sockets:
            ledger = rpc if ws is control else None
            readers.append(group.create_task(reader(ws, sub, mapping, ledger, agent)))
        if loaded:
            await target.begin_streams()  # verifies both offline prompts, then opens the gate
            epoch = float((target.root / 'stream-epoch').read_text())
            while not all(lane.received for lane in lanes) and time.monotonic() < epoch + .5:
                await asyncio.sleep(.005)
        await offer(control, agent, rpc)
        report['phase'] = 'drain'
        # Allow late events to catch up, without moving their 1 s deadline.
        deadline = time.monotonic() + DRAIN_SECONDS
        while len(rpc.waits) < RPC_COUNT or not all(lane.complete for lane in lanes):
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(.01)
        await asyncio.sleep(.05)
        for task in readers:
            task.cancel()
    report['rpc'] = rpc.report()
    report['streams'] = {lane.spec['name']: lane.report() for lane in lanes}
    buckets = {'rpc': report['rpc'], **report['streams']}
    report['insufficient_p99'] = [key for key, b in buckets.items() if b['insufficient_samples']]
    if loaded:
        overlap = sum(all(lane.received and lane.received[0] <= issued <= lane.received[-1]
                          for lane in lanes) for _, issued in rpc.issued.values())
        report['rpc_during_both_streams'] = overlap
    target.check_sources(report['streams'])
    require(target.process.returncode is None, 'daemon_exited')
    report['passed'] = (
        all(not (b['timeouts'] or b['duplicates']) for b in buckets.values())
        and all(lane.complete and not lane.out_of_order
                and report['streams'][lane.spec['name']]['peak_inflight'] <= lane.spec['window']
                for lane in lanes)
        and (not loaded or overlap >= MIN_P99)
    )


async def run(binary, report):
    for case in CASES:
        current = {'case': case, 'phase': 'startup', 'cleanup': False}
        report['runs'].append(current)
        target = Target(binary, case)
        try:
            # Do not interrupt spawn before benchlib has registered the child.
            start = asyncio.create_task(asyncio.wait_for(
                target.start(BenchConfig(agents=2, connections=2)), 10))
            try:
                await asyncio.shield(start)
            except asyncio.CancelledError:
                await start
                raise
            async with asyncio.timeout(12):
                await measure(target, case, current)
        finally:
            closing = asyncio.create_task(asyncio.wait_for(target.stop(), 8))
            try:
                await asyncio.shield(closing)
            finally:
                await closing
                current['daemon_exit'] = target.process.returncode if target.process else None
                current['cleanup'] = (not target.root or not target.root.exists()) and (
                    target.process is None or target.process.returncode is not None)
        require(current['cleanup'] and target.process.returncode == 0, 'shutdown_failed')
        current['phase'] = 'complete'
    report['rpc_delta_ms'] = compare(report['runs'])
    require(all(run['passed'] for run in report['runs']), 'measurement_failed')


async def main(source):
    report = {'ok': False, 'runs': [], 'profile': {
        'streams': STREAMS, 'rpc': 'fetch_agent_request', 'rpc_hz': RPC_HZ,
        'rpc_count': RPC_COUNT, 'timeout_ms': TIMEOUT_NS // 1_000_000,
        'drain_limit_s': DRAIN_SECONDS, 'min_p99': MIN_P99,
    }}
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: not task.cancelling() and task.cancel())
    try:
        with pinned_cli(source, parent=Path('/tmp')) as cli:
            report['binary_sha256'] = cli.sha256
            await run(cli.path, report)
        report['ok'] = True
    except (Exception, asyncio.CancelledError) as error:
        while isinstance(error, BaseExceptionGroup):
            error = error.exceptions[0]
        report['error'] = str(error) if isinstance(error, Failure) else type(error).__name__
    print(json.dumps(report, separators=(',', ':')))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    tempfile.tempdir = '/tmp'
    sys.exit(asyncio.run(main(parser.parse_args().binary)))
