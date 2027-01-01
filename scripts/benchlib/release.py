"""Real release targets using the same offline Pi RPC subprocess on both daemons.

PRD rp-4b-high-concurrency-bench §12. No direct timeline injection, fake Agent
client, paid model, production home, or implicit fixture fallback.
"""
import asyncio
import hashlib
import json
import math
from pathlib import Path
import shutil
import time
import uuid

from .cpu_lifecycle import LifecycleWorkers
from .integrity import atomic_epoch
from .model import OPERATIONS
from .process import run_owned_with_lifecycle, sample_proc
from .real import PaseoSession, ProbeTarget, operation_request, validate_rpc
from .tree_clock import OwnedTreeClock
from .websocket import WebSocketError

PEER = Path(__file__).resolve().parents[1] / 'fixtures/bench_pi_peer.py'


class StreamingSession(PaseoSession):
    draining = False
    completed = False
    _end = object()

    async def next_event(self):
        event = await super().next_event()
        if event is self._end:
            raise WebSocketError('provider_stream_ended')
        return event

    def _event(self, payload):
        event = payload.get('event')
        if not isinstance(event, dict):
            raise WebSocketError('invalid_stream_event')
        if payload.get('agentId') != self.agent_id:
            # Node broadcasts thread/usage lifecycle notices independently of
            # selective timeline subscriptions. They are not business deltas.
            if event.get('type') != 'timeline':
                return
            raise WebSocketError('unexpected_stream_agent')
        if self.draining and event.get('type') == 'turn_completed':
            # Do not make the reader discard business records queued before EOF.
            # Wake this consumer independently: another subscriber can be stalled.
            if self.completed or self.events.full():
                raise WebSocketError('unexpected_provider_item')
            self.completed = True
            self.events.put_nowait(self._end)
            return
        if self.draining and event.get('type') in ('turn_failed', 'turn_canceled'):
            raise WebSocketError('unexpected_provider_item')
        if self.completed and event.get('type') == 'timeline':
            raise WebSocketError('unexpected_provider_item')
        if event.get('type') in ('turn_failed', 'turn_completed', 'turn_canceled'):
            raise WebSocketError('provider_stream_ended')
        if event.get('type') != 'timeline':
            return  # Real provider lifecycle/usage notifications are not deltas.
        item = event.get('item')
        if not isinstance(item, dict):
            raise WebSocketError('invalid_stream_item')
        if item.get('type') == 'user_message':
            return
        if item.get('type') != 'assistant_message' or event.get('provider') != 'pi':
            raise WebSocketError('unexpected_provider_item')
        try:
            # Node coalesces adjacent provider text deltas before WS fanout.
            # Decode every original business record, not one event per frame.
            text = item['text']
            decoder = json.JSONDecoder()
            offset = 0
            while offset < len(text):
                data, offset = decoder.raw_decode(text, offset)
                if not isinstance(data, dict):
                    raise ValueError('invalid_provider_record')
                self.events.put_nowait(data)
        except asyncio.QueueFull:
            raise WebSocketError('stream_queue_full') from None
        except (ValueError, KeyError, TypeError):
            raise WebSocketError('invalid_provider_delta') from None


class LoadSession:
    def __init__(self, session, agent_id, target, agent_index):
        self.session, self.agent_id = session, agent_id
        self.target, self.agent_index = target, agent_index

    async def request(self, operation, agent):
        payload = await self.session.request(operation_request(operation, self.agent_id))
        validate_load_rpc(operation, payload, self.agent_id)
        if operation == 'logs':
            validate_timeline_items([row['item'] for row in payload['entries']],
                                    self.agent_index, self.target.config.payload_bytes)
        self.target.validate_listing(operation, payload, cli=False)

    async def next_event(self):
        return await self.session.next_event()


def validate_timeline_items(items, agent, payload_bytes):
    decoder = json.JSONDecoder()
    last = None
    for item in items:
        text = item['text']
        if item['type'] == 'user_message':
            if text != f'bench-stream:{agent}':
                raise WebSocketError('wrong_timeline_prompt')
            continue
        offset = 0
        if not text:
            raise WebSocketError('empty_timeline_text')
        while offset < len(text):
            data, offset = decoder.raw_decode(text, offset)
            if (not isinstance(data, dict) or data.get('agent') != agent
                    or type(data.get('seq')) is not int or data['seq'] < 1
                    or (last is not None and data['seq'] != last + 1)
                    or data.get('payload') != 'x' * payload_bytes):
                raise WebSocketError('wrong_timeline_content')
            last = data['seq']


def validate_load_rpc(operation, payload, agent_id):
    if operation != 'logs':
        validate_rpc(operation, payload, agent_id)
        return
    entries = payload.get('entries')
    if (payload.get('agentId') != agent_id or not isinstance(entries, list)
            or len(entries) > 20 or not entries):
        raise WebSocketError('invalid_load_timeline')
    for row in entries:
        if (not isinstance(row, dict) or not isinstance(row.get('item'), dict)
                or row['item'].get('type') not in ('assistant_message', 'user_message')
                or not isinstance(row['item'].get('text'), str)):
            raise WebSocketError('invalid_load_timeline')


def validate_load_cli(operation, data, agent_id):
    if operation == 'logs':
        valid = (isinstance(data, dict) and data.get('agentId') == agent_id
                 and isinstance(data.get('items'), list) and 0 < len(data['items']) <= 20
                 and all(isinstance(row, dict) and row.get('type') in
                         ('assistant_message', 'user_message') and isinstance(row.get('text'), str)
                         for row in data['items']))
    elif operation == 'inspect':
        valid = isinstance(data, dict) and data.get('Id') == agent_id
    else:
        key = 'projectId' if operation == 'project_ls' else 'workspaceId'
        valid = (isinstance(data, list) and bool(data)
                 and all(isinstance(row, dict) and isinstance(row.get(key), str) and row[key]
                         for row in data))
    if not valid:
        raise WebSocketError('invalid_load_cli')


class ReleaseTarget(ProbeTarget):
    measurement_kind = 'paseo_release_benchmark'

    def __init__(self, backend, capture_wire=False, rust_executable=None):
        super().__init__(backend, rust_executable)
        self.diagnostics = {}
        self.source_failures = {}
        self.prompt_pids = {}
        self.require_first_events = True
        self.stop_requested = False
        self.verify_stream_tail = False
        self.config = None
        self.agent_ids = []
        self.peer_pids = []
        self.tree_clock = OwnedTreeClock()
        self.lifecycle_workers = None
        self.capture_wire = capture_wire
        self.captured = []
        self.stage = 'not_started'
        self.artifacts = {}
        self.peer_hash = None
        self.expected_projects = self.expected_workspaces = None
        self.cli_lifecycle_reports = []
        self.cli_collector_usages = []
        self.cli_lifecycle_errors = 0
        self.cold_lifecycle_reports = []
        self.cold_collector_usages = []
        self.cold_lifecycle_errors = 0

    async def prepare(self):
        self.stage = 'prepare_peer'
        peer = self.root / 'pi-bench-peer'
        shutil.copyfile(PEER, peer)
        peer.chmod(0o700)
        self.peer_hash = hashlib.sha256(peer.read_bytes()).hexdigest()
        if self.backend == 'rust':
            self.artifacts = {name: hashlib.sha256(self.rust_binary(name).read_bytes()).hexdigest()
                              for name in ('paseo-daemon', 'rust-paseo')}
        (self.root / 'stream-config.json').write_text(json.dumps({
            'agents': self.config.agents, 'stream_hz': self.config.stream_hz,
            'payload_bytes': self.config.payload_bytes}))
        self.env['W42_PROVIDER_PEER'] = self.env['PI_COMMAND'] = str(peer)
        (self.root / 'pi').symlink_to(peer)
        self.env['PATH'] = str(self.root) + ':/usr/bin:/bin'
        node = shutil.which('node')
        if node:
            (self.root / 'node').symlink_to(Path(node).resolve())

    def provider_arguments(self):
        return ['--pi-binary', str(self.root / 'pi-bench-peer')]

    async def start(self, config):
        self.config = config
        self.stage = 'start_daemon'
        await super().start()
        if self.backend == 'node':
            self.drain_task = asyncio.create_task(self._drain_stdout())
        self.stage = 'validate_directory'
        projects = await self.control.request(operation_request('project_ls', self.agent_id))
        workspaces = await self.control.request(operation_request('workspace_ls', self.agent_id))
        validate_rpc('project_ls', projects, self.agent_id)
        validate_rpc('workspace_ls', workspaces, self.agent_id)
        self.expected_projects = sorted(row['projectId'] for row in projects['projects'])
        self.expected_workspaces = sorted(row['id'] for row in workspaces['entries'])
        self.stage = 'prepare_cli_collector'
        self.lifecycle_workers = LifecycleWorkers(self.root, self.env)
        await self.lifecycle_workers.prepare()
        self.stage = 'ready'

    async def create_agents(self, workspace_id):
        self.stage = 'create_agents'
        for i in range(self.config.agents):
            agent_id = str(uuid.uuid4())
            payload = await self.control.request({
                'type': 'agent.create.request', 'agentId': agent_id,
                'config': {'provider': 'pi', 'cwd': str(self.root)}, 'labels': {},
                'workspaceId': workspace_id}, timeout=15)
            if payload.get('agent', {}).get('id') != agent_id:
                raise WebSocketError('load_agent_create_failed')
            self.agent_ids.append(agent_id)
            self.stage = f'start_provider_{i}'
            response = await self.control.request({
                'type': 'send_agent_message_request', 'agentId': agent_id,
                'text': f'bench-stream:{i}', 'messageId': f'bench-start-{i}'}, timeout=15)
            if response.get('accepted') is not True:
                raise WebSocketError('load_provider_not_started')
        self.agent_id = self.agent_ids[0]

    async def connect(self, agent):
        self.stage = 'subscribe'
        session = await StreamingSession.connect(self.endpoint, self.token)
        self.sessions.append(session)
        session.agent_id = self.agent_ids[agent]
        if self.capture_wire:
            session.wire_capture = self.captured
        response = await session.request({'type': 'agent.timeline.set_subscription.request',
                                          'agentIds': [session.agent_id]})
        if response.get('agentIds') != [session.agent_id]:
            raise WebSocketError('invalid_subscription')
        return LoadSession(session, session.agent_id, self, agent)

    async def begin_streams(self):
        self.stage = 'start_streams'
        # A real spawn AND a prompt must exist for each agent; idle/fake sessions
        # cannot pass this check even if someone injects matching timeline rows.
        rows = [json.loads(line) for line in
                (self.root / 'peer-processes.jsonl').read_text().splitlines()]
        prompts = [row for row in rows if row['kind'] == 'prompt']
        if (sorted(row['agent'] for row in prompts) != list(range(self.config.agents))
                or len({row['pid'] for row in prompts}) != self.config.agents):
            raise WebSocketError('active_provider_count_mismatch')
        self.peer_pids = [row['pid'] for row in rows if row['kind'] == 'spawn']
        if not set(row['pid'] for row in prompts).issubset(self.peer_pids):
            raise WebSocketError('active_provider_count_mismatch')
        self.prompt_pids = {row['agent']: row['pid'] for row in prompts}
        deadline = time.monotonic() + self.config.timeout
        while True:
            sources = self.source_diagnostics()
            if all(row['healthy'] and row['phase'] == 'waiting' for row in sources.values()):
                break
            if time.monotonic() >= deadline:
                raise WebSocketError('provider_thread_not_ready')
            await asyncio.sleep(0.01)
        atomic_epoch(self.root, time.monotonic() + 0.1)
        self.stage = 'first_events'

    def source_diagnostics(self):
        sources = {}
        for agent in range(self.config.agents):
            try:
                state = json.loads((self.root / f'peer-state-{agent}.json').read_text())
                if (not isinstance(state, dict) or state.get('agent') != agent
                        or state.get('pid') != self.prompt_pids.get(agent)
                        or state.get('phase') not in ('waiting', 'emitting', 'failed', 'stopped')
                        or type(state.get('thread_alive')) is not bool
                        or type(state.get('emitted')) is not int or state['emitted'] < 0
                        or type(state.get('updated')) not in (int, float)
                        or not math.isfinite(state['updated'])):
                    raise ValueError('invalid_peer_state')
                age = time.monotonic() - state['updated']
                alive = sample_proc(state['pid']) is not None
                healthy = (alive and state['thread_alive'] and 0 <= age <= max(2, self.config.timeout)
                           and state['phase'] in ('waiting', 'emitting') and not state.get('error_code'))
                error = state.get('error_code')
                row = {'phase': state['phase'], 'thread_alive': state['thread_alive'],
                       'process_alive': alive, 'emitted': state['emitted'],
                       'state_age_ms': round(age * 1000, 1), 'healthy': healthy,
                       'error_code': error if error in ('invalid_stream_epoch', 'peer_output_failed')
                       else ('peer_source_unhealthy' if not healthy else None)}
            except (OSError, ValueError, TypeError, KeyError):
                row = {'phase': 'unknown', 'healthy': None, 'emitted': None,
                       'error_code': 'peer_evidence_unavailable'}
            sources[str(agent)] = row
        return sources

    async def monitor_sources(self):
        while True:
            await asyncio.sleep(1)
            for agent, row in self.source_diagnostics().items():
                if not row['healthy'] or row.get('phase') != 'emitting':
                    self.source_failures.setdefault(agent, row['error_code'] or 'peer_not_emitting')

    async def stop_streams(self, integrity):
        self.stop_requested = True
        if self.verify_stream_tail:
            for session in self.sessions:
                session.draining = True
        temporary = self.root / '.stream-stop.tmp'
        temporary.write_text('stop\n')
        temporary.replace(self.root / 'stream-stop')
        deadline = time.monotonic() + max(5.0, self.config.timeout * 2)
        sources = {}
        drained = False
        while time.monotonic() < deadline:
            sources = self.source_diagnostics()
            stopped = all(row.get('phase') == 'stopped' and row.get('healthy') is False
                           for row in sources.values())
            delivered = stopped and all(
                integrity.last.get(index) == sources[str(index % self.config.agents)].get('emitted')
                for index in range(self.config.connections))
            if self.verify_stream_tail:
                delivered = delivered and all(
                    session.completed and not session.failed and session.events.empty()
                    for session in self.sessions)
            if delivered:
                drained = True
                break
            await asyncio.sleep(0.05)
        return {'provider_sources_stopped': all(row.get('phase') == 'stopped'
                                                for row in sources.values()),
                'all_subscription_events_drained': drained,
                'completed_subscriptions': sum(session.completed for session in self.sessions),
                'final_source_emitted': {key: row.get('emitted') for key, row in sources.items()},
                'final_subscription_seq': {str(key): value for key, value in integrity.last.items()},
                'pending_client_events': {str(i): session.events.qsize()
                    for i, session in enumerate(self.sessions)
                    if hasattr(session, 'events') and hasattr(session.events, 'qsize')}}

    async def close_subscriptions(self):
        await asyncio.gather(*(session.close() for session in self.sessions), return_exceptions=True)

    async def verify_reconnect_history(self, drain):
        """Reconnect after stream stop and replay every persisted business delta."""
        expected = drain.get('final_source_emitted', {}).get('0')
        if type(expected) is not int or expected < 1:
            raise WebSocketError('reconnect_source_count_missing')
        agent_id = self.agent_ids[0]
        session = await StreamingSession.connect(self.endpoint, self.token)
        session.agent_id = agent_id
        try:
            subscribed = await session.request({
                'type': 'agent.timeline.set_subscription.request', 'agentIds': [agent_id]})
            if subscribed.get('agentIds') != [agent_id]:
                raise WebSocketError('reconnect_subscription_failed')
            page_sequences = []
            prompts = 0
            cursor = None
            pages = 0
            while True:
                request = {'type': 'fetch_agent_timeline_request', 'agentId': agent_id,
                           'direction': 'tail' if cursor is None else 'before',
                           'limit': 256, 'projection': 'projected'}
                if cursor is not None:
                    request['cursor'] = cursor
                payload = await session.request(request)
                entries = payload.get('entries')
                if not isinstance(entries, list) or type(payload.get('hasOlder')) is not bool:
                    raise WebSocketError('reconnect_history_page_invalid')
                sequences = []
                for row in entries:
                    item = row.get('item') if isinstance(row, dict) else None
                    if not isinstance(item, dict):
                        raise WebSocketError('reconnect_history_item_invalid')
                    if item.get('type') == 'user_message':
                        if item.get('text') != 'bench-stream:0':
                            raise WebSocketError('reconnect_history_prompt_invalid')
                        prompts += 1
                        sequences.append(0)  # The prompt must precede all assistant deltas.
                        continue
                    if item.get('type') != 'assistant_message' or not isinstance(item.get('text'), str):
                        raise WebSocketError('reconnect_history_item_invalid')
                    decoder = json.JSONDecoder()
                    offset = 0
                    while offset < len(item['text']):
                        data, offset = decoder.raw_decode(item['text'], offset)
                        if (not isinstance(data, dict) or type(data.get('agent')) is not int
                                or data['agent'] != 0
                                or type(data.get('seq')) is not int
                                or data.get('payload') != 'x' * self.config.payload_bytes):
                            raise WebSocketError('reconnect_history_delta_invalid')
                        sequences.append(data['seq'])
                page_sequences.append(sequences)
                pages += 1
                if not payload['hasOlder']:
                    break
                next_cursor = payload.get('startCursor')
                if (not isinstance(next_cursor, dict) or type(next_cursor.get('seq')) is not int
                        or (cursor is not None and next_cursor['seq'] >= cursor['seq'])):
                    raise WebSocketError('reconnect_history_cursor_invalid')
                cursor = next_cursor
                # The wire byte budget can cut a 256-row page short. Bound by
                # business rows and require progress, not a guessed page size.
                if not sequences or pages > expected:
                    raise WebSocketError('reconnect_history_page_limit')
            sequences = [seq for page in reversed(page_sequences) for seq in page]
            if prompts != 1 or sequences != list(range(expected + 1)):
                raise WebSocketError('reconnect_history_incomplete')
            return {'passed': True, 'business_deltas': len(sequences) - 1, 'prompt_rows': prompts,
                    'pages': pages, 'agent': agent_id}
        finally:
            await session.close()

    async def cli(self, operation, agent):
        agent_id = self.agent_ids[agent]
        command = {
            'logs': ['logs', agent_id, '--json', '--tail', '20'],
            'inspect': ['inspect', agent_id, '--json'],
            'project_ls': ['project', 'ls', '--json'],
            'workspace_ls': ['workspace', 'ls', '--json'],
        }[operation]
        prefix = ['--host', self.endpoint] if self.backend == 'node' else ['--home', str(self.home)]
        output = await self.run_cli([str(self.cli_binary), *prefix, *command])
        data = json.loads(output)
        validate_load_cli(operation, data, agent_id)
        if operation == 'logs':
            validate_timeline_items(data['items'], agent, self.config.payload_bytes)
        self.validate_listing(operation, data, cli=True)

    async def run_cli(self, argv):
        return await run_owned_with_lifecycle(self, argv, self.root, self.env)

    def validate_listing(self, operation, data, cli):
        if operation not in ('project_ls', 'workspace_ls'):
            return
        if cli:
            rows, key = data, ('projectId' if operation == 'project_ls' else 'workspaceId')
        else:
            rows = data['projects' if operation == 'project_ls' else 'entries']
            key = 'projectId' if operation == 'project_ls' else 'id'
        expected = self.expected_projects if operation == 'project_ls' else self.expected_workspaces
        if sorted(row[key] for row in rows) != expected:
            raise WebSocketError('unexpected_directory_content')

    async def cold_start(self):
        stdout = await run_owned_with_lifecycle(
            self, [str(self.cli_binary), '--version'], self.root, self.env, kind='cold')
        expected = b'0.18.2' if self.backend == 'node' else b'rust-paseo'
        if expected not in stdout or len(stdout) > 200:
            raise WebSocketError('invalid_version_response')

    def metadata(self, *, sources=None):
        if sources is None:
            sources = self.source_diagnostics()
        return {'provider': 'pi', 'provider_driver': 'same_offline_rpc_subprocess',
                'peer_sha256': self.peer_hash,
                'release_artifacts_sha256': self.artifacts,
                'release_artifacts_unchanged': all(
                    hashlib.sha256(self.rust_binary(name).read_bytes()).hexdigest() == digest
                    for name, digest in self.artifacts.items()),
                'active_provider_processes': sum(row.get('process_alive', False) for row in sources.values()),
                'active_provider_threads': sum(row.get('thread_alive', False) for row in sources.values()),
                'provider_sources_healthy': (len(sources) == self.config.agents and
                    all(row['healthy'] and row['phase'] == 'emitting' for row in sources.values())
                    and not self.source_failures),
                'provider_source_failures': dict(self.source_failures),
                'binary_layout': 'single_file' if self.rust_executable else 'separate_release_roles',
                'direct_timeline_injection': False,
                'rust_tokio_workers': 4 if self.backend == 'rust' else None,
                'cli_version': '0.18.2' if self.backend == 'node' else 'rust-paseo release'}

    async def _stop_processes(self):
        self.tree_clock.close()
        if self.lifecycle_workers is not None:
            await self.lifecycle_workers.close()
        try:
            await super()._stop_processes()
        finally:
            # Include peers recorded during daemon shutdown. Retain previously
            # observed identities if the journal was replaced or truncated.
            peers = set(self.peer_pids)
            if self.root and (self.root / 'peer-processes.jsonl').exists():
                records = (self.root / 'peer-processes.jsonl').read_text().splitlines()
                peers.update(row['pid'] for row in map(json.loads, records) if row['kind'] == 'spawn')
            self.peer_pids = sorted(peers)
            for _ in range(100):
                if not any(Path(f'/proc/{pid}').exists() for pid in self.peer_pids):
                    break
                await asyncio.sleep(0.02)
            else:
                raise WebSocketError('provider_process_leaked')
