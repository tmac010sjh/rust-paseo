"""P3 evidence must match the measured artifact and survive failed measurements."""
import argparse
import asyncio
import copy
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bench_p3
from benchlib.model import BenchConfig, OPERATIONS


def snapshot(root):
    directory = root / 'snapshot'
    (directory / 'release').mkdir(parents=True)
    artifacts = {}
    for name in ('rust-paseo', 'paseo-daemon'):
        binary = directory / 'release' / name
        binary.write_bytes(b'synthetic unexecuted release artifact')
        binary.chmod(0o700)
        artifacts[name] = {'bytes': binary.stat().st_size,
                           'sha256': hashlib.sha256(binary.read_bytes()).hexdigest()}
    manifest = {'source': 'fixture-commit', 'profile': {'lto': 'thin'},
                'allocator': 'system', 'artifacts': artifacts, 'validation': 'passed'}
    manifest['context'] = {
        'schema_version': 1, 'source': manifest['source'], 'profile': manifest['profile'],
        'allocator': manifest['allocator'], 'cargo_version': 'fixture-cargo',
        'rustc_version': 'fixture-rustc', 'build_environment': {'RUSTFLAGS': None}}
    (directory / 'build.json').write_text(json.dumps(manifest))
    target = bench_p3.P3Target(directory, 'tcp')
    target.config = BenchConfig.quick()
    target.artifacts = {name: artifact['sha256'] for name, artifact in artifacts.items()}
    return directory, target


class CliFailureClassification(unittest.TestCase):
    def test_untrusted_stderr_cannot_escape_the_fixed_categories(self):
        def error(code, message):
            return json.dumps({'error': {'code': code, 'message': message}}).encode()

        self.assertEqual(bench_p3.classify_cli_failure(
            error('CONFLICT', 'Timeline readers are busy')), 'timeline_readers_busy')
        self.assertEqual(bench_p3.classify_cli_failure(
            error('TIMELINE_CHANGED', 'untrusted detail')), 'timeline_changed')
        for value in (b'untrusted detail', b'null', b'[]', b'{"error":[]}',
                      b'{"error":{"code":[],"message":{}}}',
                      error('untrusted detail', 'Timeline readers are busy'),
                      error('CONFLICT', 'untrusted detail')):
            self.assertEqual(bench_p3.classify_cli_failure(value), 'cli_exit_failed')


class CliFailureEvidence(unittest.IsolatedAsyncioTestCase):
    async def test_cli_busy_failure_is_counted_without_retry_or_stderr_retention(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory, target = snapshot(Path(tmp))
            target.root = Path(tmp)
            target.home = Path(tmp) / 'owned-home'
            target.env = {}
            target.agent_ids = ['owned-agent']
            child = AsyncMock()
            child.returncode = 1
            child.communicate.return_value = (b'untrusted output', json.dumps({'error': {
                'code': 'CONFLICT', 'message': 'Timeline readers are busy',
                'details': 'untrusted detail'}}).encode())
            with patch.object(bench_p3, 'spawn_owned', new=AsyncMock(return_value=child)) as spawn, \
                    patch.object(bench_p3, 'stop_child', new=AsyncMock()) as stop:
                with self.assertRaisesRegex(RuntimeError, '^child_failed$'):
                    await target.cli('logs', 0)
                spawn.assert_awaited_once_with(
                    [str(directory / 'release' / 'rust-paseo'), '--home', str(target.home),
                     'logs', 'owned-agent', '--json', '--tail', '20'], target.root, target.env,
                    stderr=asyncio.subprocess.PIPE)
                stop.assert_awaited_once_with(child)
            metadata = target.metadata()
            self.assertEqual(metadata['cli_exit_failures'], {'timeline_readers_busy': 1})
            self.assertEqual(metadata['cli_exit_failure_scope'],
                             'warmup_and_measurement; preflight_and_version_excluded')
            self.assertNotIn('untrusted', json.dumps(metadata))

    async def test_cancellation_still_reaps_cli_without_inventing_an_exit_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            _, target = snapshot(Path(tmp))
            target.root, target.env = Path(tmp), {}
            child = AsyncMock()
            child.communicate.side_effect = asyncio.CancelledError
            with patch.object(bench_p3, 'spawn_owned', new=AsyncMock(return_value=child)), \
                    patch.object(bench_p3, 'stop_child', new=AsyncMock()) as stop:
                with self.assertRaises(asyncio.CancelledError):
                    await target.run_cli(['synthetic-cli'])
                stop.assert_awaited_once_with(child)
            self.assertEqual(target.metadata()['cli_exit_failures'], {})


class ArtifactEvidence(unittest.TestCase):
    def test_manifest_is_attached_only_when_it_matches_measured_binaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory, target = snapshot(Path(tmp))
            report = target.metadata()
            self.assertTrue(report['release_artifacts_unchanged'])
            self.assertEqual(report['build'], {'source': 'fixture-commit',
                                              'profile': {'lto': 'thin'}, 'allocator': 'system'})
            # Caller-supplied snapshots without a manifest remain supported,
            # but must not invent a profile or source revision.
            (directory / 'build.json').unlink()
            self.assertIsNone(target.metadata()['build'])

    def test_replaced_binary_cannot_inherit_old_build_provenance(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory, target = snapshot(Path(tmp))
            binary = directory / 'release' / 'rust-paseo'
            binary.write_bytes(b'a different build')
            # Model prepare() hashing the replacement before measuring it.
            target.artifacts['rust-paseo'] = hashlib.sha256(binary.read_bytes()).hexdigest()
            with self.assertRaisesRegex(ValueError, 'build_manifest_artifact_mismatch'):
                target.metadata()


def measurement(variant='system', transport='tcp', round_index=1):
    bucket = {'offered': 10, 'succeeded': 10, 'errors': 0, 'timeouts': 0, 'overload': 0,
              'latency': {'p50_ms': 2.0, 'p99_ms': 4.0}}
    return {'variant': variant, 'transport': transport, 'round': round_index,
            'self_test_passed': True, 'throughput_rps': 70,
            'requests': {key: copy.deepcopy(bucket) for key in ['persistent', 'cli'] +
                         [f'{family}.{op}' for family in ('persistent', 'cli') for op in OPERATIONS]},
            'resources': {'daemon_idle': {'rss_max_mib': 20},
                          'daemon_load': {'rss_max_mib': 25}},
            'offline_startup': {'p50_ms': 3.0, 'p99_ms': 5.0},
            'acceptance': {'checks': {'no_request_failures': True, 'streams_intact': True}}}


class ComparisonSummary(unittest.TestCase):
    def test_slow_operation_is_visible_without_changing_mixed_percentile(self):
        rows = [measurement(round_index=i) for i in (1, 2, 3)]
        for row, latency in zip(rows, (60, 90, 80)):
            row['requests']['persistent.logs']['latency']['p99_ms'] = latency
        summary, = bench_p3.summarize(rows)
        self.assertEqual(summary['persistent_p99_ms'], 4)
        self.assertEqual(summary['by_operation']['persistent.logs']['p99_ms'], 80)
        self.assertEqual(summary['by_operation']['persistent.logs']['offered'], 30)
        self.assertEqual(summary['by_operation']['cli.inspect']['succeeded'], 30)
        self.assertTrue(summary['all_integrity_checks_passed'])
        self.assertEqual(summary['failed_rounds'], [])

    def test_failed_round_and_missing_samples_cannot_disappear_in_median(self):
        rows = [measurement(round_index=i) for i in (1, 2, 3)]
        failed = rows[1]
        failed['self_test_passed'] = False
        failed['acceptance']['checks']['no_request_failures'] = False
        failed['requests']['cli.logs'].update(succeeded=0, timeouts=10,
                                             latency={'p50_ms': None, 'p99_ms': None})
        failed['resources']['daemon_load']['rss_max_mib'] = None
        failed['target'] = {'cli_exit_failures': {'timeline_readers_busy': 2}}
        rows[2]['target'] = {'cli_exit_failures': {'timeline_readers_busy': 1, 'cli_exit_failed': 1}}
        summary, = bench_p3.summarize(rows)
        self.assertEqual(summary['cli_exit_failures'], {'timeline_readers_busy': 3, 'cli_exit_failed': 1})
        self.assertEqual(summary['cli_exit_failure_scope'],
                         'warmup_and_measurement; preflight_and_version_excluded')
        self.assertFalse(summary['all_integrity_checks_passed'])
        self.assertEqual(summary['failed_rounds'], [{'round': 2, 'checks': ['no_request_failures']}])
        logs = summary['by_operation']['cli.logs']
        self.assertEqual((logs['offered'], logs['succeeded'], logs['timeouts']), (30, 20, 10))
        self.assertIsNone(logs['p99_ms'])
        self.assertIsNone(summary['daemon_load_rss_mib'])
        self.assertEqual(summary['by_operation']['cli.inspect']['p99_ms'], 4)

    def test_allocator_and_transport_groups_are_kept_separate(self):
        rows = [measurement(), measurement(transport='unix'), measurement(variant='mimalloc')]
        rows[1]['requests']['cli.logs']['latency']['p99_ms'] = 12
        rows[2]['requests']['cli.logs']['latency']['p99_ms'] = 24
        summaries = {(row['variant'], row['cli_transport']): row for row in bench_p3.summarize(rows)}
        self.assertEqual(len(summaries), 3)
        self.assertEqual([summaries[key]['by_operation']['cli.logs']['p99_ms'] for key in
                          [('system', 'tcp'), ('system', 'unix'), ('mimalloc', 'tcp')]], [4, 12, 24])
        self.assertTrue(all(row['rounds'] == 1 for row in summaries.values()))


class TransportEvidence(unittest.IsolatedAsyncioTestCase):
    async def check_probe(self, transport, observed, *, other_process=False, block=False):
        with tempfile.TemporaryDirectory() as tmp:
            directory, target = snapshot(Path(tmp))
            target.transport = transport
            target.root = Path(tmp)
            target.home = Path(tmp) / 'owned-home'
            target.env = {'HOME': str(target.home)}
            target.agent_id = 'owned-agent'
            target.expected_projects = ['owned-project']
            child = AsyncMock()
            child.pid, child.returncode = 12345, 0
            child.communicate.return_value = (b'[{"projectId":"owned-project"}]', None)
            if block:
                child.communicate.side_effect = asyncio.TimeoutError
            target.control = AsyncMock()
            target.control.request.return_value = {'sessions': [{
                'deviceKey': f'client:owner:rust-cli-{54321 if other_process else child.pid}',
                'transport': observed, 'untrusted': 'do not store raw presence metadata'}]}
            with patch.object(bench_p3, 'spawn_owned', new=AsyncMock(return_value=child)) as spawn, \
                    patch.object(bench_p3, 'stop_child', new=AsyncMock()) as stop:
                if block:
                    with self.assertRaises(asyncio.TimeoutError):
                        await target.verify_cli_transport()
                    target.control.request.assert_not_awaited()
                elif other_process or observed != ('local_ipc' if transport == 'unix' else 'local'):
                    expected = 'cli_transport_evidence_missing' if other_process else 'cli_transport_mismatch'
                    with self.assertRaisesRegex(ValueError, expected):
                        await target.verify_cli_transport()
                else:
                    await target.verify_cli_transport()
                    self.assertEqual(target.cli_transport_evidence, {
                        'source': 'daemon.clients.list.response', 'scope': 'preflight_only',
                        'observed_peer_transport': observed, 'verified': True})
                    self.assertEqual(target.metadata()['cli_transport_evidence'], target.cli_transport_evidence)
                if block or other_process or observed != ('local_ipc' if transport == 'unix' else 'local'):
                    self.assertIsNone(target.cli_transport_evidence)
                spawn.assert_awaited_once_with(
                    [str(directory / 'release' / 'rust-paseo'), '--home', str(target.home),
                     'project', 'ls', '--json'], target.root, target.env)
                stop.assert_awaited_once_with(child)
                if not block:
                    target.control.request.assert_awaited_once_with({
                        'type': 'daemon.clients.list.request', 'includeInternal': True, 'observe': False})

    async def test_actual_cli_peer_transport_is_required_for_both_scenarios(self):
        for transport, observed in [('tcp', 'local'), ('unix', 'local_ipc')]:
            await self.check_probe(transport, observed)

    async def test_silent_tcp_fallback_or_another_process_cannot_count_as_uds(self):
        await self.check_probe('unix', 'local')
        await self.check_probe('unix', 'local_ipc', other_process=True)

    async def test_probe_timeout_still_reaps_the_owned_child(self):
        await self.check_probe('unix', 'local_ipc', block=True)


class ComparisonBuildEvidence(unittest.IsolatedAsyncioTestCase):
    async def test_cross_build_identity_is_required_before_any_process_starts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first, _ = snapshot(root / 'first')
            second, _ = snapshot(root / 'second')
            path = second / 'build.json'
            original = json.loads(path.read_text())
            variants = [('system', first), ('candidate', second)]
            # Profile/allocator/feature command changes are the intended independent variables.
            candidate = copy.deepcopy(original)
            candidate['allocator'] = candidate['context']['allocator'] = 'mimalloc'
            candidate['profile'] = candidate['context']['profile'] = {'lto': 'false'}
            candidate['context']['commands'] = [['build', '--features', 'mimalloc']]
            path.write_text(json.dumps(candidate))
            self.assertEqual(bench_p3.validate_comparison_builds(variants), {
                'required': True, 'verified': True, 'source': 'fixture-commit', 'variants': 2,
                'toolchain_matched': True, 'build_environment_matched': True})
            mutations = [
                ('source', 'different-source'), ('cargo_version', 'different-cargo'),
                ('rustc_version', 'different-rustc'),
                ('build_environment', {'RUSTFLAGS': '-C target-cpu=native'})]
            args = argparse.Namespace(duration=2, transport='tcp', rounds=1,
                                      startup_samples=1, output=root / 'report.json')
            for key, value in mutations:
                with self.subTest(key=key):
                    changed = copy.deepcopy(candidate)
                    changed['context'][key] = value
                    if key == 'source':
                        changed[key] = value
                    path.write_text(json.dumps(changed))
                    with patch.object(bench_p3, 'measure') as measure, \
                            patch.object(bench_p3, 'run_with_progress', new=AsyncMock()) as run:
                        with self.assertRaisesRegex(ValueError, 'comparison_build_context_mismatch'):
                            await bench_p3.compare_variants(args, variants)
                        measure.assert_not_called()
                        run.assert_not_awaited()
                    report = json.loads(args.output.read_text())
                    self.assertEqual(report['failed_stage'], 'validate_comparison_builds')
                    self.assertFalse(report['complete'])
                    self.assertEqual(report['results'], [])
                    self.assertNotIn('different-', args.output.read_text())

    async def test_missing_unvalidated_or_tampered_builds_cannot_be_compared(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first, _ = snapshot(root / 'first')
            second, _ = snapshot(root / 'second')
            path = second / 'build.json'
            original = json.loads(path.read_text())
            variants = [('system', first), ('candidate', second)]
            cases = [None, {}, dict(original, validation='failed'),
                     dict(original, source='disagrees-with-context'), dict(original, artifacts={})]
            for candidate in cases:
                with self.subTest(candidate=candidate):
                    if candidate is None:
                        path.unlink()
                    else:
                        path.write_text(json.dumps(candidate))
                    with self.assertRaises((OSError, ValueError, KeyError, TypeError)):
                        bench_p3.validate_comparison_builds(variants)
            path.write_text(json.dumps(original))
            (second / 'release' / 'rust-paseo').write_bytes(b'replaced')
            with self.assertRaisesRegex(ValueError, 'comparison_build_not_validated'):
                bench_p3.validate_comparison_builds(variants)
            # No provenance is invented for legacy single-snapshot transport runs.
            path.unlink()
            self.assertEqual(bench_p3.validate_comparison_builds([('legacy', second)]),
                             {'required': False})


class FailureCheckpoint(unittest.IsolatedAsyncioTestCase):
    async def test_failed_target_records_stage_without_raw_peer_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory, _ = snapshot(root)
            output = root / 'report.json'
            args = argparse.Namespace(duration=2, transport='tcp', rounds=1,
                                      startup_samples=1, output=output)

            async def fail(target, *_):
                target.stage = 'create_agents'
                raise RuntimeError('untrusted peer diagnostic')

            with patch.object(bench_p3, 'measure', return_value={}), \
                    patch.object(bench_p3, 'run_with_progress', new=AsyncMock(side_effect=fail)):
                with self.assertRaises(RuntimeError):
                    await bench_p3.compare_variants(args, [('system', directory)])
            report = json.loads(output.read_text())
            self.assertFalse(report['complete'])
            self.assertEqual(report['results'], [])
            self.assertEqual(report['error'], 'p3_benchmark_failed')
            self.assertEqual(report['failed_stage'], 'create_agents')
            self.assertEqual(report['failed_variant'], 'system')
            self.assertEqual(report['failed_transport'], 'tcp')
            self.assertEqual(report['failed_round'], 1)
            self.assertNotIn('untrusted peer diagnostic', output.read_text())


if __name__ == '__main__':
    unittest.main()
