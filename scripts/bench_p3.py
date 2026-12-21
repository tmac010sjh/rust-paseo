#!/usr/bin/env python3
"""Serial P3 comparisons using real release binaries and the offline Pi peer.

Build each variant into a snapshot containing release/{rust-paseo,paseo-daemon}.
Example: python3 scripts/bench_p3.py --variant system=/path/to/snapshot \
    --transport both --rounds 3 --duration 10 --output report.json
No builds, production homes, external providers or Node installation are used.
Short runs are observations, never the formal five-minute SLO acceptance.
PRD: docs/prd/perf-3-release-profile-allocator.md.
"""
import argparse
import asyncio
from collections import Counter
from dataclasses import replace
import json
import os
from pathlib import Path
import signal
import statistics
import sys
import tempfile

from build_p3 import artifacts as build_artifacts
from bench_cli_startup import measure
from bench_high_concurrency import run_with_progress, save
from benchlib.model import BenchConfig, OPERATIONS
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.release import ReleaseTarget, validate_load_cli


def classify_cli_failure(stderr):
    """Only fixed categories may escape the owned child's in-memory stderr."""
    try:
        record = json.loads(stderr)['error']
        code, message = record['code'], record['message']
    except (ValueError, KeyError, TypeError):
        return 'cli_exit_failed'
    if not isinstance(code, str):
        return 'cli_exit_failed'
    if code == 'CONFLICT' and message == 'Timeline readers are busy':
        return 'timeline_readers_busy'
    return {
        'TIMELINE_CHANGED': 'timeline_changed',
        'TIMELINE_INVALID_CURSOR': 'timeline_invalid_cursor',
        'TIMELINE_INVALID_PAGE': 'timeline_invalid_page',
        'DAEMON_CONNECTION_LOST': 'daemon_connection_lost',
        'DAEMON_REQUEST_TIMEOUT': 'daemon_request_timeout',
    }.get(code, 'cli_exit_failed')


class P3Target(ReleaseTarget):
    def __init__(self, directory, transport):
        super().__init__('rust')
        self.directory = directory
        self.transport = transport
        self.cli_transport_evidence = None
        self.cli_exit_failures = Counter()

    async def run_cli(self, argv):
        child = await spawn_owned(argv, self.root, self.env, stderr=asyncio.subprocess.PIPE)
        try:
            output, error = await child.communicate()
            if child.returncode != 0:
                self.cli_exit_failures[classify_cli_failure(error)] += 1
                raise RuntimeError('child_failed')
            return output
        finally:
            await stop_child(child)

    def rust_binary(self, name):
        binary = self.directory / 'release' / name
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise ValueError('release_binary_missing')
        return binary

    def provider_arguments(self):
        args = super().provider_arguments()
        if self.transport == 'unix':
            args += ['--unix-socket', str(self.home / 'p3.sock')]
        return args

    async def start(self, config):
        await super().start(config)
        if self.transport == 'unix':
            instance = json.loads((self.home / 'paseo.pid').read_text())
            if instance.get('unixSocket') != str(self.home / 'p3.sock'):
                raise ValueError('unix_socket_not_published')
        self.stage = 'verify_cli_transport'
        await self.verify_cli_transport()
        self.stage = 'ready'

    async def verify_cli_transport(self):
        # Presence retains the last peer for 90s after disconnect. Query before
        # load starts, using this owned child's PID rather than another client.
        self.cli_transport_evidence = None
        child = await spawn_owned([str(self.cli_binary), '--home', str(self.home),
                                   'project', 'ls', '--json'], self.root, self.env)
        try:
            async with asyncio.timeout(10):
                output, _ = await child.communicate()
                if child.returncode != 0:
                    raise ValueError('cli_transport_probe_failed')
                data = json.loads(output)
                validate_load_cli('project_ls', data, self.agent_id)
                self.validate_listing('project_ls', data, cli=True)
                payload = await self.control.request({
                    'type': 'daemon.clients.list.request', 'includeInternal': True, 'observe': False})
                sessions = payload.get('sessions')
                if not isinstance(sessions, list):
                    raise ValueError('cli_transport_evidence_missing')
                peers = [row for row in sessions if isinstance(row, dict)
                         and row.get('deviceKey') == f'client:owner:rust-cli-{child.pid}']
                if len(peers) != 1:
                    raise ValueError('cli_transport_evidence_missing')
                expected = 'local_ipc' if self.transport == 'unix' else 'local'
                if peers[0].get('transport') != expected:
                    raise ValueError('cli_transport_mismatch')
                self.cli_transport_evidence = {
                    'source': 'daemon.clients.list.response', 'scope': 'preflight_only',
                    'observed_peer_transport': expected, 'verified': True}
        finally:
            await stop_child(child)

    def metadata(self):
        build = None
        manifest_path = self.directory / 'build.json'
        if manifest_path.exists():
            manifest = json.loads(manifest_path.read_text())
            for name, digest in self.artifacts.items():
                expected = manifest['artifacts'][name]
                if (expected['sha256'] != digest or
                        expected['bytes'] != self.rust_binary(name).stat().st_size):
                    raise ValueError('build_manifest_artifact_mismatch')
            build = {key: manifest[key] for key in ('source', 'profile', 'allocator')}
        return dict(super().metadata(), cli_transport=self.transport,
                    cli_transport_evidence=self.cli_transport_evidence,
                    cli_exit_failures=dict(self.cli_exit_failures),
                    cli_exit_failure_scope='warmup_and_measurement; preflight_and_version_excluded',
                    persistent_transport='tcp', build=build,
                    artifacts={name: {'bytes': self.rust_binary(name).stat().st_size,
                                      'sha256': self.artifacts[name]}
                               for name in self.artifacts})


def summarize(rows):
    groups = {}
    for row in rows:
        groups.setdefault((row['variant'], row['transport']), []).append(row)
    summaries = []
    for (variant, transport), group in groups.items():
        def median(*path):
            values = []
            for row in group:
                value = row
                for key in path:
                    value = value[key]
                if value is None:
                    return None
                values.append(value)
            return statistics.median(values)
        by_operation = {}
        for family in ('persistent', 'cli'):
            for operation in OPERATIONS:
                bucket = f'{family}.{operation}'
                by_operation[bucket] = {
                    **{f'{percentile}_ms': median('requests', bucket, 'latency', f'{percentile}_ms')
                       for percentile in ('p50', 'p99')},
                    **{key: sum(row['requests'][bucket][key] for row in group)
                       for key in ('offered', 'succeeded', 'errors', 'timeouts', 'overload')},
                }
        exit_failures = Counter()
        for row in group:
            exit_failures.update(row.get('target', {}).get('cli_exit_failures', {}))
        summaries.append({
            'variant': variant, 'cli_transport': transport, 'rounds': len(group),
            'all_integrity_checks_passed': all(row['self_test_passed'] for row in group),
            'failed_rounds': [
                {'round': row['round'],
                 'checks': [key for key, passed in row['acceptance']['checks'].items() if not passed]}
                for row in group if not row['self_test_passed']],
            'by_operation': by_operation,
            'cli_exit_failures': dict(exit_failures),
            'cli_exit_failure_scope': 'warmup_and_measurement; preflight_and_version_excluded',
            'throughput_rps': median('throughput_rps'),
            'persistent_p99_ms': median('requests', 'persistent', 'latency', 'p99_ms'),
            'cli_p50_ms': median('requests', 'cli', 'latency', 'p50_ms'),
            'cli_p99_ms': median('requests', 'cli', 'latency', 'p99_ms'),
            'version_p50_ms': median('offline_startup', 'p50_ms'),
            'version_p99_ms': median('offline_startup', 'p99_ms'),
            'daemon_idle_rss_mib': median('resources', 'daemon_idle', 'rss_max_mib'),
            'daemon_load_rss_mib': median('resources', 'daemon_load', 'rss_max_mib'),
        })
    return summaries


def validate_comparison_builds(variants):
    """Reject cross-build attribution before starting or timing any process."""
    if len(variants) < 2:
        return {'required': False}  # Legacy single-snapshot transport probes remain supported.
    identity = None
    for _, directory in variants:
        manifest = json.loads((directory / 'build.json').read_text())
        context = manifest['context']
        if (manifest['validation'] != 'passed' or context['schema_version'] != 1
                or any(manifest[key] != context[key] for key in ('source', 'profile', 'allocator'))
                or not all(isinstance(context[key], str) and context[key]
                           for key in ('source', 'cargo_version', 'rustc_version'))
                or not isinstance(context['build_environment'], dict)
                or manifest['artifacts'] != build_artifacts(directory)):
            raise ValueError('comparison_build_not_validated')
        current = {key: context[key] for key in (
            'source', 'cargo_version', 'rustc_version', 'build_environment')}
        if identity is not None and current != identity:
            raise ValueError('comparison_build_context_mismatch')
        identity = current
    return {'required': True, 'verified': True, 'source': identity['source'],
            'variants': len(variants), 'toolchain_matched': True, 'build_environment_matched': True}


async def compare_variants(args, variants):
    config = replace(BenchConfig.quick(), duration=args.duration,
                     warmup=1.0, idle_seconds=0.5, cold_runs=10)
    transports = ('tcp', 'unix') if args.transport == 'both' else (args.transport,)
    scenarios = [(label, directory, transport)
                 for label, directory in variants for transport in transports]
    report = {'schema_version': 1, 'complete': False, 'results': [],
              'scope': 'serial real Rust daemons with offline Pi processes; '
                       '50 persistent TCP clients, 20 CLI/s, 10 streaming agents; '
                       'only CLI transport changes in unix scenarios',
              'startup_scope': 'process create/version/exit, 3 warmups; page cache not dropped',
              'comparison': 'medians of separate rounds; order reversed every other round',
              'formal_slo_acceptance': False}
    save(args.output, report)
    try:
        report['comparison_builds'] = validate_comparison_builds(variants)
    except (OSError, ValueError, TypeError, KeyError):
        report.update(error='p3_benchmark_failed', failed_stage='validate_comparison_builds')
        save(args.output, report)
        raise
    save(args.output, report)
    for index in range(args.rounds):
        order = scenarios if index % 2 == 0 else list(reversed(scenarios))
        for label, directory, transport in order:
            target = P3Target(directory, transport)
            loadavg = os.getloadavg()
            target.stage = 'offline_startup'
            try:
                with tempfile.TemporaryDirectory(prefix='p3-startup-') as tmp:
                    root = Path(tmp)
                    env = isolated_env(root)
                    startup = measure([str(target.cli_binary), '--home', str(root / 'paseo'),
                                       '--version'], env, tmp, args.startup_samples)
                row = await run_with_progress(target, config, f'{label}/{transport}', index)
            except (RuntimeError, OSError, ValueError, EOFError, TypeError, KeyError, asyncio.TimeoutError):
                report.update(error='p3_benchmark_failed', failed_variant=label,
                              failed_transport=transport, failed_round=index + 1,
                              failed_stage=target.stage)
                save(args.output, report)
                raise
            row.update(variant=label, transport=transport, round=index + 1,
                       offline_startup=startup, host_loadavg_before=loadavg)
            report['results'].append(row)
            report['summary'] = summarize(report['results'])
            save(args.output, report)
    report['complete'] = True
    save(args.output, report)
    return report


async def execute(args, variants):
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        return await compare_variants(args, variants)
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--variant', action='append', required=True, metavar='NAME=TARGET_DIR')
    parser.add_argument('--transport', choices=('tcp', 'unix', 'both'), default='tcp')
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--duration', type=float, default=10)
    parser.add_argument('--startup-samples', type=int, default=30)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 20 or not 1 <= args.startup_samples <= 1000:
        parser.error('rounds must be 1..20 and startup samples 1..1000')
    if not 2 <= args.duration <= 300:
        parser.error('duration must be 2..300 seconds')
    variants = []
    for spec in args.variant:
        name, separator, directory = spec.partition('=')
        if not name or not separator or not directory or any(name == n for n, _ in variants):
            parser.error('variants must have unique names and a target directory')
        variants.append((name, Path(directory).resolve()))
    try:
        report = asyncio.run(execute(args, variants))
    except (KeyboardInterrupt, asyncio.CancelledError):
        print(json.dumps({'error': 'interrupted', 'complete': False}), file=sys.stderr)
        return 130
    except (RuntimeError, OSError, ValueError, EOFError, TypeError, KeyError, asyncio.TimeoutError):
        print(json.dumps({'error': 'p3_benchmark_failed', 'complete': False}), file=sys.stderr)
        return 1
    print(json.dumps({'complete': report['complete'], 'summary': report['summary']}, indent=2))
    return 0 if all(row['self_test_passed'] for row in report['results']) else 1


if __name__ == '__main__':
    sys.exit(main())
