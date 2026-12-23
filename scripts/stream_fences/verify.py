#!/usr/bin/env python3
"""RP-7K: two finite offline Pi streams on an isolated Rust daemon, not a load gate."""
import argparse
import asyncio
import json
from pathlib import Path
import shutil
import signal
import sys
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.integrity import StreamIntegrity
from benchlib.model import BenchConfig
from benchlib.real import PaseoSession
from benchlib.release import PEER, ReleaseTarget
from benchlib.websocket import WebSocketError
from stream_fences.evidence import Evidence, Mismatch, require, stopped_seq


CONFIG = BenchConfig(agents=2, connections=2, stream_hz=32)
LENGTHS = (16, 24)
PAUSE_AT = 3


class Target(ReleaseTarget):
    async def prepare(self):
        # ReleaseTarget owns --home, port 0, credential, prompt jobs and cleanup.
        # Install only the offline Python peer and its small finite-stream adapter.
        self.markers = [uuid.uuid4().hex for _ in LENGTHS]
        shutil.copyfile(PEER, self.root / PEER.name)
        pi = self.root / 'pi'
        shutil.copyfile(Path(__file__).with_name('peer.py'), pi)
        pi.chmod(0o700)
        self.env.update(PATH=f'{self.root}:/usr/bin:/bin', PI_COMMAND=str(pi),
                        W42_PROVIDER_PEER=str(pi))
        (self.root / 'stream-config.json').write_text(json.dumps({
            'agents': self.config.agents, 'stream_hz': self.config.stream_hz,
            'payload_bytes': self.config.payload_bytes, 'lengths': LENGTHS,
            'markers': self.markers,
        }))

    def terminal(self, lane):
        with lane.checking('peer'):
            state = json.loads((self.root / f'peer-state-{lane.index}.json').read_text())
            return stopped_seq(state, lane.index, self.prompt_pids[lane.index], lane.length)

    async def head(self, lane, *, check_log=False):
        page = await self.control.request({
            'type': 'fetch_agent_timeline_request', 'agentId': lane.agent_id,
            'direction': 'tail', 'projection': 'canonical', 'limit': lane.length + 1,
        })
        with lane.checking('peer_to_durable'):
            head = lane.canonical(page)
            if check_log and head == lane.length + 1:
                lane.verify_log(self.home / 'timelines' / f'{lane.agent_id}.jsonl', page)
            return head


class ReadGate:
    """Stop transport reads AND demux of already buffered bytes on one socket."""
    def __init__(self, socket):
        self.socket = socket
        self.send_text, self.close = socket.send_text, socket.close
        self.transport = socket.writer.transport
        self.enabled = asyncio.Event()
        self.enabled.set()

    async def receive_text(self):
        await self.enabled.wait()
        return await self.socket.receive_text()

    def pause(self):
        self.enabled.clear()
        self.transport.pause_reading()

    def resume(self):
        self.transport.resume_reading()
        self.enabled.set()


class Subscriber(PaseoSession):
    def __init__(self, socket):
        super().__init__(ReadGate(socket))
        self.problem = None

    async def subscribe(self, lane, slow):
        self.lane, self.slow = lane, slow
        self.agent_id = lane.agent_id
        ack = await self.request({'type': 'agent.timeline.set_subscription.request',
                                  'agentIds': [self.agent_id]})
        sub = ack.get('subscriptionId')
        require(ack['agentIds'] == [self.agent_id] and isinstance(sub, str) and sub,
                'wrong_subscription_ack')
        lane.subscription = sub

    def _event(self, payload):
        try:
            self.lane.receive(payload)
            if self.slow and self.lane.count == PAUSE_AT:
                self.socket.pause()
        except Mismatch as error:
            self.problem = error
            raise WebSocketError('invalid_live_event') from None

    def check(self):
        if self.problem:
            raise self.problem
        require(not self.failed, 'subscription_failed')

    async def drain(self):
        while not self.lane.completed:
            self.check()
            await asyncio.sleep(0.005)
        # An RPC reply alone isn't a FIFO fence. Wait for turn_completed first.
        ack = await self.request({'type': 'agent.timeline.set_subscription.request',
                                  'agentIds': []})
        require(ack['agentIds'] == [], 'unsubscribe_failed')
        self.check()


async def reconcile(target, reader, fast_drained):
    lane = reader.lane
    while (peer := target.terminal(lane)) is None:
        reader.check()
        await asyncio.sleep(0.005)
    lane.record('input_stopped', peer, await target.head(lane))

    lane.report['phase'] = 'write_complete'
    while (head := await target.head(lane, check_log=True)) != peer + 1:
        reader.check()
        await asyncio.sleep(0.005)
    lane.record('write_complete', target.terminal(lane), head)

    if reader.slow:
        # Do not resume until the other original subscription has fully drained.
        await fast_drained.wait()
        sample = lane.report['stages']['write_complete']
        lag = lane.report['first_by_layer'].get('durable_to_client')
        require(not reader.socket.enabled.is_set() and not reader.socket.transport.is_reading()
                and lane.count == sample['client_events'] == PAUSE_AT
                and sample['durable_to_client'] == peer - PAUSE_AT
                and sample['durable_fence'] and not sample['client_fence']
                and lag and lag['stage'] in ('input_stopped', 'write_complete')
                and lag['first_seq'] <= PAUSE_AT + 1, 'slow_reader_not_detected')
        lane.report['slow_read_verified'] = True
        reader.socket.resume()

    lane.report['phase'] = 'subscription_drained'
    await reader.drain()
    head = await target.head(lane, check_log=True)
    lane.record('subscription_drained', target.terminal(lane), head)
    reader.check()
    if lane.index == 0:
        fast_drained.set()
    lane.report['phase'] = 'complete'


async def exercise(target, slow, report):
    await target.start(CONFIG)
    report['phase'] = 'subscribe'
    integrity = StreamIntegrity(CONFIG)
    for i, agent in enumerate(target.agent_ids):
        lane = Evidence(i, agent, LENGTHS[i], target.markers[i], integrity)
        report['agents'].append(lane.report)
        await target.head(lane)  # Lock prompt, turn and epoch before opening the gate.
        reader = await Subscriber.connect(target.endpoint, target.token)
        target.sessions.append(reader)
        await reader.subscribe(lane, slow and i == 1)
    require(len(set(target.agent_ids)) == len({s.lane.subscription for s in target.sessions})
            == CONFIG.agents, 'duplicate_identity')
    report['phase'] = 'start_streams'
    for reader in target.sessions:
        reader.lane.report['phase'] = 'input_stopped'
    await target.begin_streams()
    ready = await integrity.wait_first()
    for reader in target.sessions:
        reader.check()
    require(ready, 'startup_integrity')
    report['phase'] = 'reconcile'
    fast_drained = asyncio.Event()
    async with asyncio.TaskGroup() as group:
        for reader in target.sessions:
            group.create_task(reconcile(target, reader, fast_drained))
    for reader in target.sessions:
        reader.check()
    totals = integrity.stats.report(CONFIG)
    report['integrity'] = totals
    require(totals['events'] == sum(LENGTHS) and not totals['errors'], 'final_integrity')
    require(target.process.returncode is None, 'daemon_exited')
    report['phase'] = 'cleanup'


async def run(binary, report):
    for slow in (False, True):
        case = {'case': 'slow_reader' if slow else 'normal', 'agents': [], 'phase': 'startup'}
        report['runs'].append(case)
        target = Target('rust', rust_executable=binary)
        try:
            async with asyncio.timeout(20):
                await exercise(target, slow, case)
        finally:
            # SIGTERM may also arrive during normal teardown. Finish the bounded
            # stop (including peer PID checks) before propagating cancellation.
            closing = asyncio.create_task(asyncio.wait_for(target.stop(), 10))
            try:
                await asyncio.shield(closing)
            finally:
                await closing
                case['cleanup'] = (not target.root or not target.root.exists()) and (
                    target.process is None or target.process.returncode is not None)
        require(case['cleanup'] and target.process.returncode == 0, 'shutdown_failed')
        case['phase'] = 'complete'


def reason(error):
    if isinstance(error, BaseExceptionGroup):
        return reason(error.exceptions[0])
    if isinstance(error, Mismatch):
        return str(error)
    if isinstance(error, TimeoutError):
        return 'timeout'
    if isinstance(error, (KeyboardInterrupt, asyncio.CancelledError)):
        return 'interrupted'
    if isinstance(error, WebSocketError):
        return 'daemon_or_session_error'
    return 'invalid_evidence_or_runtime_error'


async def main(binary):
    report = {'ok': False, 'runs': []}
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await run(binary, report)
        report['ok'] = True
    except (Exception, KeyboardInterrupt, asyncio.CancelledError) as error:
        report['error'] = reason(error)
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
    print(json.dumps(report, separators=(',', ':')))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    sys.exit(asyncio.run(main(parser.parse_args().binary)))
