#!/usr/bin/env python3
"""Diagnose wait4 failures with a failed native archive or isolated Python children."""
import argparse
import asyncio
from collections import Counter
import json
from pathlib import Path
import sys
import tempfile

from verify import (BenchConfig, FROZEN, PROCESS_CHECKS, extract_archive, measured_failures,
                    native_target, run_benchmark, sha256, verification_guard)
from benchlib.process import isolated_env
from benchlib.release import ReleaseTarget, validate_load_cli, validate_timeline_items
from observe import DescendantError, live_executable


def require(condition):
    if not condition:
        raise ValueError('cli_control_mismatch')


def failed_archive(archive, root):
    digest, target = sha256(archive), native_target()[0]
    record, = [r for r in measured_failures() if r['archive_sha256'] == digest and r['target'] == target]
    binary, bundle, executable = extract_archive(archive, record['sha'], target, root)
    require(bundle == digest and executable == record['package_binary_sha256'])
    return binary, {k: record[k] for k in ('sha', 'target', 'archive_sha256', 'package_binary_sha256')}


def rejection(target, argv, result):
    """Inspect the very stdout the driver discards before validation. Never replay the call."""
    op = {'logs': 'logs', 'inspect': 'inspect', 'project': 'project_ls', 'workspace': 'workspace_ls'}[argv[3]]
    agent = target.agent_ids.index(argv[4]) if op in ('logs', 'inspect') else 0
    try:
        data = json.loads(result.stdout)
        validate_load_cli(op, data, target.agent_ids[agent])
        if op == 'logs':
            validate_timeline_items(data['items'], agent, target.config.payload_bytes)
        target.validate_listing(op, data, cli=True)
        valid = True
    except (KeyError, TypeError, ValueError, RuntimeError):
        valid = False
    return exit_evidence(result, op, valid)


def clean_exit(result):
    report, trace = result.report, result.trace
    return (report['root_exit_code'] == 0 and not report['timed_out'] and not report.get('cancelled')
            and not report['stdout_truncated'] and trace['all_children_reaped'] and len(trace['records']) == 1)


def exit_evidence(result, op, valid):
    report, trace = result.report, result.trace
    records = trace['records']
    # Use integer microseconds directly, before conversion to floating-point seconds.
    diff = {key: trace['children_usage_after'][key] - trace['children_usage_before'][key]
            - sum(r[key] for r in records) for key in ('user_us', 'system_us')}
    mismatch = (report['issues'] == ['kernel_usage_mismatch'] and report['kernel_usage_matches'] is False
                and any(abs(d) > len(records) for d in diff.values()))
    return {'operation': op, 'exit_code': report['root_exit_code'], 'response_valid': valid,
            'wait4_records': len(records), 'kernel_minus_wait4': diff,
            'accounting_only': bool(valid and clean_exit(result) and mismatch)}


async def python_noop(root):
    """Exercise the same collector without a daemon, socket, archive or CLI."""
    from benchlib.cpu_lifecycle import LifecycleWorkers, run_owned_tree_async

    env = isolated_env(root)
    workers = LifecycleWorkers(root, env)
    failed = clean = mismatch = 0
    examples = []
    attempts = 100
    try:
        await workers.prepare()
        for ordinal in range(1, attempts + 1):
            result = await run_owned_tree_async([sys.executable, '-B', '-c', 'pass'],
                                                cwd=root, env=env, workers=workers)
            if clean_exit(result):
                clean += 1
            if result.report['workload_successful'] is not True:
                failed += 1
                evidence = exit_evidence(result, 'python_noop', result.stdout == b'')
                if evidence['accounting_only']:
                    mismatch += 1
                    if len(examples) < 5:
                        examples.append({'ordinal': ordinal, **evidence})
    finally:
        await workers.close()
    return {'attempts': attempts, 'reaped_cleanly': clean, 'failed': failed,
            'accounting_only': mismatch, 'examples': examples}


class DiagnosticTarget(ReleaseTarget):
    async def start(self, config):
        self.rejected = []
        await super().start(config)
        _, self.live_digest = live_executable(self.pid, self.rust_executable)

    async def run_cli(self, argv):
        # Keep the same worker pool, cancellation ledger and rejection as
        # process.run_owned_with_lifecycle. Only this diagnostic sees raw traces.
        from benchlib.cpu_lifecycle import run_owned_tree_async

        recorded = False

        def record(report, usage):
            nonlocal recorded
            self.cli_lifecycle_reports.append(report)
            if usage is not None:
                self.cli_collector_usages.append(usage)
            recorded = True

        try:
            result = await run_owned_tree_async(argv, cwd=self.root, env=self.env, workers=self.lifecycle_workers,
                                                on_cancelled_ledger=record)
        except (Exception, asyncio.CancelledError):
            if not recorded:
                self.cli_lifecycle_errors += 1
            raise
        record(result.report, result.collector_usage)
        if result.report['workload_successful'] is not True:
            if self.stage == 'measuring':
                self.rejected.append(rejection(self, argv, result))
            raise RuntimeError('child_failed')
        return result.stdout


async def diagnose(binary, identity):
    target = DiagnosticTarget('rust', rust_executable=binary)
    config = BenchConfig(duration=30)
    require(config.to_dict() == dict(FROZEN, duration=30))
    async with asyncio.timeout(90):
        row = await run_benchmark(target, config)
    cli = row['requests']['cli']
    ledger = row['resources']['cli_children']
    require(row['acceptance']['eligible'] is False and row['acceptance']['passed'] is False
            and target.cleanup_completed and target.live_digest == identity['package_binary_sha256'] == sha256(binary)
            and row['target']['release_artifacts_unchanged'] is True
            and row['target']['active_provider_processes'] == 10 and len(row['streams']['by_connection']) == 50
            and row['requests']['persistent']['offered'] == 1500 and cli['offered'] == 600)
    cases = [r for r in target.rejected if r['accounting_only']]
    return {'live_binary_sha256': target.live_digest, 'config': config.to_dict(),
            'elapsed_seconds': row['elapsed_seconds'], 'lifecycle': row['lifecycle'],
            'cli': {k: cli[k] for k in ('offered', 'succeeded', 'errors', 'timeouts', 'overload')},
            'ledger': {k: ledger[k] for k in ('accounted_invocations', 'failed_invocations', 'collection_errors',
                                             'cancelled_invocations', 'kernel_usage_matches')},
            'rejected_results': len(target.rejected), 'accounting_only': len(cases),
            'accounting_only_by_operation': dict(Counter(r['operation'] for r in cases)),
            'examples': target.rejected[:8]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--archive', type=Path)
    mode.add_argument('--python-noop', action='store_true', help='run 100 isolated Python children without Paseo')
    args = parser.parse_args()
    kind = 'python_wait4_diagnostic' if args.python_noop else 'cli_wait4_diagnostic'
    result = dict(kind=kind, eligible=False, admissible=False, reproduced=False)
    if not PROCESS_CHECKS:
        result['error'] = 'wait4_driver_unavailable'
    else:
        try:
            with verification_guard(), tempfile.TemporaryDirectory(prefix='rp13e-cli-', dir='/tmp') as tmp:
                if args.python_noop:
                    result.update(asyncio.run(python_noop(Path(tmp))))
                else:
                    binary, identity = failed_archive(args.archive, Path(tmp))
                    result.update(identity)
                    result.update(asyncio.run(diagnose(binary, identity)))
                    require(sha256(args.archive) == identity['archive_sha256'])
            result.update(no_orphans=True, reproduced=result['accounting_only'] > 0)
        except (Exception, KeyboardInterrupt) as error:
            result['error'] = type(error).__name__
            if isinstance(error, DescendantError):
                result.update(no_orphans=False, orphan_counts=error.counts)
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result['reproduced'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
