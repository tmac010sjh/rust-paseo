"""Offline regressions for the ade234e zero-event startup failure.

No production home, existing listener, agent SDK, or model is used.
PRD: docs/prd/rp-4e-stream-integrity.md.
"""
import asyncio
from dataclasses import replace
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from bench_high_concurrency import execute, parser
from benchlib.integrity import StreamIntegrity, atomic_epoch
from benchlib.load import run_benchmark
from benchlib.model import BenchConfig
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.real import ProbeTarget
from benchlib.release import PEER, ReleaseTarget
from benchlib.target import FixtureTarget
from benchlib.websocket import WebSocketError

spec = importlib.util.spec_from_file_location('bench_pi_peer', PEER)
peer_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(peer_module)


def record(agent, seq):
    return {'agent': agent, 'seq': seq, 'payload': 'x' * 128}


class EpochTests(unittest.TestCase):
    def test_legacy_empty_epoch_kills_output_thread_but_reports_streaming(self):
        # Exact old read/advertised-state semantics, with a deterministic pause
        # between the writer's create/truncate and its write. No probabilistic race.
        with tempfile.TemporaryDirectory() as directory:
            gate = Path(directory) / 'stream-epoch'
            errors = []
            emitted = []

            def legacy_produce():
                while not gate.exists():
                    time.sleep(0.005)
                epoch = float(gate.read_text())
                emitted.append(epoch)

            with patch('threading.excepthook', side_effect=lambda args: errors.append(args.exc_type)):
                with gate.open('w') as writer:
                    stream = threading.Thread(target=legacy_produce)
                    stream.start()
                    stream.join(2)
                    self.assertFalse(stream.is_alive())
                    writer.write(str(time.monotonic()))
            self.assertEqual(errors, [ValueError])
            self.assertEqual(emitted, [])
            self.assertTrue(stream is not None, 'legacy isStreaming remained true after thread death')

    def test_atomic_epoch_is_complete_at_the_first_visible_instant(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            value = time.monotonic()
            observed = []
            original = Path.replace

            def interleave(temporary, destination):
                self.assertFalse(destination.exists())
                self.assertEqual(float(temporary.read_text()), value)
                result = original(temporary, destination)
                observed.append(float(destination.read_text()))
                return result

            with patch.object(Path, 'replace', interleave):
                atomic_epoch(root, value)
            self.assertEqual(observed, [value])
            self.assertEqual((root / 'stream-epoch').stat().st_mode & 0o777, 0o600)
            self.assertEqual(sorted(p.name for p in root.iterdir()), ['stream-epoch'])

    def test_nonfinite_or_nonpositive_epoch_is_rejected_before_file_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for value in (float('nan'), float('inf'), 0, -1, True, '123'):
                with self.subTest(value=value), self.assertRaises(ValueError):
                    atomic_epoch(root, value)
            self.assertEqual(list(root.iterdir()), [])

    def test_failed_publish_removes_temporary_without_exposing_gate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(Path, 'replace', side_effect=OSError('not_saved')):
                with self.assertRaises(OSError):
                    atomic_epoch(root, time.monotonic())
            self.assertEqual(list(root.iterdir()), [])


class SessionPathTests(unittest.TestCase):
    def test_supplied_existing_session_is_reused_without_overwriting_history(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            supplied = root / 'session.jsonl'
            supplied.write_text(json.dumps({'type': 'session', 'version': 3,
                                           'id': 'daemon-owned', 'cwd': str(root)}) + '\n')
            before = supplied.read_bytes()
            actual = peer_module.session_path(root, ['--session', str(supplied)])
            self.assertEqual(actual, supplied)
            self.assertEqual(supplied.read_bytes(), before)
            self.assertEqual(list(root.glob('peer-session-*')), [])

    def test_empty_existing_session_is_initialized_once(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            supplied = root / 'session.jsonl'
            supplied.touch()
            peer_module.session_path(root, ['--session', str(supplied)])
            before = supplied.read_bytes()
            self.assertTrue(before)
            peer_module.session_path(root, ['--session', str(supplied)])
            self.assertEqual(supplied.read_bytes(), before)

    def test_external_relative_symlink_and_missing_session_arguments_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory)
            foreign = Path(outside) / 'session.jsonl'
            linked = root / 'linked.jsonl'
            linked.symlink_to(foreign)
            parent = root / 'linked-parent'
            parent.symlink_to(outside, target_is_directory=True)
            for argv in (['--session'], ['--session', 'relative.jsonl'],
                         ['--session', str(foreign)], ['--session', str(linked)],
                         ['--session', str(parent / 'session.jsonl')]):
                with self.subTest(argv=argv), self.assertRaises(ValueError):
                    peer_module.session_path(root, argv)
            self.assertFalse(foreign.exists())


class PeerProcessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.peer = self.root / 'pi-bench-peer'
        shutil.copyfile(PEER, self.peer)
        self.peer.chmod(0o700)
        (self.root / 'stream-config.json').write_text(json.dumps({
            'agents': 1, 'stream_hz': 20, 'payload_bytes': 128}))
        self.supplied = self.root / 'tmp/session.jsonl'
        self.child = await spawn_owned(
            [str(self.peer), '--mode', 'rpc', '--session', str(self.supplied)],
            self.root, isolated_env(self.root), stdin=asyncio.subprocess.PIPE)
        self.counter = 0

    async def asyncTearDown(self):
        await stop_child(self.child)
        self.temporary.cleanup()

    async def rpc(self, kind, **fields):
        self.counter += 1
        message = {'type': kind, 'id': str(self.counter), **fields}
        self.child.stdin.write((json.dumps(message) + '\n').encode())
        await self.child.stdin.drain()
        async with asyncio.timeout(3):
            while True:
                line = await self.child.stdout.readline()
                self.assertTrue(line, 'offline peer exited before response')
                value = json.loads(line)
                if value.get('type') == 'response' and value.get('id') == message['id']:
                    return value['data']

    async def state(self, phase):
        path = self.root / 'peer-state-0.json'
        async with asyncio.timeout(3):
            while True:
                if path.exists():
                    state = json.loads(path.read_text())
                    if state['phase'] == phase:
                        return state
                await asyncio.sleep(0.005)

    async def test_empty_published_epoch_has_fixed_error_and_truthful_thread_liveness(self):
        # Hold the old writer's empty-file window open until the output thread
        # has actually exited; the RPC input process deliberately stays alive.
        (self.root / 'stream-epoch').touch()
        await self.rpc('prompt', message='bench-stream:0')
        state = await self.state('failed')
        self.assertEqual(state['error_code'], 'invalid_stream_epoch')
        self.assertEqual(state['emitted'], 0)
        self.assertFalse(state['thread_alive'])
        async with asyncio.timeout(3):
            while (await self.rpc('get_state'))['isStreaming']:
                await asyncio.sleep(0.005)
        self.assertIsNone(self.child.returncode)
        rows = [json.loads(line) for line in (self.root / 'peer-processes.jsonl').read_text().splitlines()]
        self.assertTrue(any(row['kind'] == 'stream_failed' for row in rows))

    async def test_atomic_start_emits_sequence_one_and_abort_stops_real_thread(self):
        initial = await self.rpc('get_state')
        self.assertEqual(initial['sessionFile'], str(self.supplied))
        self.assertFalse(initial['isStreaming'])
        await self.rpc('prompt', message='bench-stream:0')
        await self.state('waiting')
        self.assertTrue((await self.rpc('get_state'))['isStreaming'])
        atomic_epoch(self.root, time.monotonic() + 0.02)
        async with asyncio.timeout(3):
            while True:
                value = json.loads(await self.child.stdout.readline())
                if value.get('type') == 'message_update':
                    self.assertEqual(json.loads(value['assistantMessageEvent']['delta']), record(0, 1))
                    break
        state = await self.state('emitting')
        self.assertTrue(state['thread_alive'])
        await self.rpc('abort')
        self.assertFalse((await self.rpc('get_state'))['isStreaming'])
        stopped = await self.state('stopped')
        self.assertFalse(stopped['thread_alive'])
        self.assertGreaterEqual(stopped['emitted'], 1)

    async def test_nonfinite_epoch_never_starts_a_busy_output_loop(self):
        (self.root / 'stream-epoch').write_text('nan')
        await self.rpc('prompt', message='bench-stream:0')
        state = await self.state('failed')
        self.assertEqual(state['error_code'], 'invalid_stream_epoch')
        self.assertEqual(state['emitted'], 0)


class SubscriptionIntegrityTests(unittest.IsolatedAsyncioTestCase):
    def config(self, **kwargs):
        return replace(BenchConfig.quick(), timeout=0.03, **kwargs)

    async def test_all_fifty_first_sequences_are_required(self):
        config = self.config()
        integrity = StreamIntegrity(config)
        for i in range(50):
            if i % 10 != 5:
                integrity.observe(i, record(i % 10, 1))
        self.assertFalse(await integrity.wait_first())
        sources = {str(i): {'healthy': True, 'phase': 'emitting', 'emitted': 20}
                   for i in range(10)}
        report = integrity.report(sources)
        self.assertEqual(report['by_agent']['5']['classification'], 'delivery_failure')
        self.assertEqual(report['by_agent']['5']['subscriptions_with_events'], 0)
        for i in (5, 15, 25, 35, 45):
            self.assertIsNone(report['by_subscription'][str(i)]['first_seq'])
            self.assertEqual(report['by_subscription'][str(i)]['error_codes'], {'first_event_timeout': 1})
        sources['5'] = {'healthy': False, 'phase': 'failed', 'emitted': 0,
                        'thread_alive': False, 'process_alive': True,
                        'error_code': 'invalid_stream_epoch'}
        self.assertEqual(integrity.report(sources)['by_agent']['5']['classification'], 'fixture_failure')
        self.assertEqual(integrity.report({})['by_agent']['5']['classification'], 'unresolved')

    async def test_bad_first_sequence_and_warmup_gap_cannot_disappear_at_measurement(self):
        config = self.config(connections=2, agents=1)
        integrity = StreamIntegrity(config)
        integrity.observe(0, record(0, 2))
        integrity.observe(1, record(0, 1))
        self.assertFalse(await integrity.wait_first())
        integrity.observe(1, record(0, 3))
        report = integrity.report({})
        self.assertEqual(report['whole_run']['gaps'], 1)
        self.assertEqual(report['by_subscription']['0']['error_codes'], {'first_sequence_not_one': 1})
        self.assertEqual(report['by_subscription']['1']['error_codes'], {'stream_gap': 1})

    async def test_invalid_payload_is_not_a_first_event_and_error_text_is_redacted(self):
        config = self.config(connections=1, agents=1)
        integrity = StreamIntegrity(config)
        integrity.observe(0, {'agent': 0, 'seq': 1, 'payload': 'secret'})
        integrity.error(0, 'token=secret; /home/private')
        self.assertFalse(await integrity.wait_first())
        text = json.dumps(integrity.report({}))
        self.assertNotIn('secret', text)
        self.assertNotIn('/home', text)
        self.assertEqual(integrity.stats.invalid, 1)

    async def test_slow_event_loop_cannot_accept_a_first_event_after_deadline(self):
        config = self.config(connections=1, agents=1)
        integrity = StreamIntegrity(config)
        integrity.started -= config.timeout + 0.1
        integrity.observe(0, record(0, 1))
        self.assertFalse(await integrity.wait_first())
        self.assertEqual(integrity.failures[0], {'first_event_timeout': 1})

    async def test_later_errors_do_not_relabel_a_successful_startup(self):
        config = self.config(connections=1, agents=1)
        integrity = StreamIntegrity(config)
        integrity.observe(0, record(0, 1))
        self.assertTrue(await integrity.wait_first())
        integrity.observe(0, record(0, 3))
        self.assertTrue(integrity.report({})['startup_ready'])
        self.assertEqual(integrity.report({})['whole_run']['gaps'], 1)

    async def test_boolean_agent_index_is_not_an_integer_identity(self):
        config = self.config(connections=1, agents=1)
        integrity = StreamIntegrity(config)
        integrity.observe(0, record(False, 1))
        self.assertFalse(await integrity.wait_first())
        self.assertEqual(integrity.stats.invalid, 1)

    async def test_healthy_source_and_five_subscriptions_per_agent_are_visible(self):
        config = self.config()
        integrity = StreamIntegrity(config)
        for seq in range(1, 4):
            for i in range(50):
                integrity.observe(i, record(i % 10, seq))
        self.assertTrue(await integrity.wait_first())
        sources = {str(i): {'healthy': True, 'emitted': 3} for i in range(10)}
        report = integrity.report(sources)
        self.assertEqual(report['whole_run']['events'], 150)
        for agent in report['by_agent'].values():
            self.assertEqual(agent['subscriptions_with_events'], 5)
            self.assertEqual(agent['classification'], 'healthy')


class SourceEvidenceTests(unittest.TestCase):
    def test_live_process_with_dead_thread_is_not_a_healthy_source(self):
        target = ReleaseTarget('node')
        target.config = replace(BenchConfig.quick(), agents=1)
        target.prompt_pids = {0: os.getpid()}
        with tempfile.TemporaryDirectory() as directory:
            target.root = Path(directory)
            path = target.root / 'peer-state-0.json'
            path.write_text(json.dumps({'agent': 0, 'pid': os.getpid(), 'phase': 'failed',
                'thread_alive': False, 'emitted': 0, 'updated': time.monotonic(),
                'error_code': 'invalid_stream_epoch'}))
            row = target.source_diagnostics()['0']
            self.assertTrue(row['process_alive'])
            self.assertFalse(row['healthy'])
            self.assertNotIn('pid', row)
            self.assertEqual(row['error_code'], 'invalid_stream_epoch')
            state = json.loads(path.read_text())
            state.update(phase='emitting', thread_alive=True, emitted=20,
                         updated=time.monotonic() - 10, error_code=None)
            path.write_text(json.dumps(state))
            self.assertFalse(target.source_diagnostics()['0']['healthy'])
            for malformed in ('[]', '{broken', '{"updated":NaN}'):
                path.write_text(malformed)
                self.assertIsNone(target.source_diagnostics()['0']['healthy'])

    def test_explicit_single_file_role_selection_never_falls_back(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'rust-paseo'
            binary.write_text('#!/bin/sh\nexit 0\n')
            binary.chmod(0o700)
            target = ProbeTarget('rust', binary)
            target.home = root / 'home'
            self.assertEqual(target.rust_binary('paseo-daemon'), binary)
            self.assertEqual(target.cli_binary, binary)
            self.assertEqual(target.daemon_arguments(), [str(binary), '--home', str(target.home),
                'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'])
            binary.unlink()
            with self.assertRaisesRegex(WebSocketError, 'rust_release_binary_missing'):
                target.rust_binary('paseo-daemon')
        args = parser().parse_args(['--backend', 'rust', '--rust-binary', '/tmp/release'])
        self.assertEqual(args.rust_binary, Path('/tmp/release'))


class FailureCheckpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_startup_failure_keeps_redacted_diagnostics_after_root_cleanup(self):
        targets = []

        class MissingStreamTarget(FixtureTarget):
            require_first_events = True
            diagnostics = {}

            async def begin_streams(self):
                pass

            async def connect(self, agent):
                session = await super().connect(agent)

                async def no_event():
                    await asyncio.Future()

                session.next_event = no_event
                return session

            def source_diagnostics(self):
                return {'0': {'phase': 'failed', 'healthy': False, 'emitted': 0,
                              'error_code': 'invalid_stream_epoch'}}

        def create(*args):
            target = MissingStreamTarget()
            targets.append(target)
            return target

        # The timeout also covers TCP subscription. Let setup finish so the
        # missing event above triggers the startup checkpoint under load.
        config = replace(BenchConfig.quick(), connections=1, agents=1,
                         cold_runs=1, idle_seconds=0.05)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'failed.json'
            with patch('bench_high_concurrency.ReleaseTarget', side_effect=create):
                with self.assertRaisesRegex(RuntimeError, 'first_stream_events_invalid'):
                    await execute(config, backend='rust', output=output)
            report = json.loads(output.read_text())
            self.assertEqual(report['failed_stage'], 'fixture')
            self.assertFalse(report['complete'])
            diagnostics = report['stream_diagnostics']
            self.assertFalse(diagnostics['startup_ready'])
            self.assertEqual(diagnostics['by_agent']['0']['classification'], 'fixture_failure')
            self.assertNotIn(str(targets[0].root), json.dumps(report))
        self.assertFalse(targets[0].root.exists())
        self.assertIsNotNone(targets[0].process.returncode)


if __name__ == '__main__':
    unittest.main()
