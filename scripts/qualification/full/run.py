#!/usr/bin/env python3
"""Unfiltered, native, same-commit archive regression gate."""
import argparse
import json
import os
from pathlib import Path
import re
import tempfile
import uuid

import host_operator
import interop
import line_cases
import matrices
import provider_evidence
from discover import SDK_TRACES, discover, paths
from ledger import Ledger
from product import register_products
from runner import register_units
from runtime import RESTART_TEMP_DIRS, ROOT, bundle, check, checkout, git, pristine
from rust import fixture_jobs, register_rust
from scenarios import SHELL_DRIVERS, register_scenarios


def require_cases(expected, ledger):
    # A missing registration is distinct from a job that didn't return events.
    for shard, names in expected.items():
        required = tuple(shard + '#' + n for n in names)
        if ledger.want(shard) and ledger.plan.get(shard) != required:
            missing = next((key for key in required if key not in ledger.plan.get(shard, ())), None)
            ledger.fail(shard, 'missing_registration', missing)
            # A missing or corrupted registration cannot shrink the denominator
            # or dispatch an action whose identity is no longer established.
            ledger.plan[shard] = required
            ledger.jobs.pop(shard, None)
            ledger.audit_plan.pop(shard, None)
            ledger.audits.pop(shard, None)


def scenario_cases(plan):
    expected = {}
    for path, variants in plan['groups']['scenarios'].items():
        for variant in variants:
            name = variant['id']
            expected[f'scenario:{path}:{name}'] = (plan['interop'][name] if path == interop.ENTRY
                                                   else variant.get('case_ids', [name]))
    return expected


def check_registration(plan, ledger):
    # Compute mandatory names without consulting the job queue or test output.
    expected = plan['units'] | scenario_cases(plan)
    require_cases(expected, ledger)
    for shard in ('product:0.21.0', 'product:0.18.2'):
        if ledger.want(shard) and (shard not in ledger.notes or
                                   shard not in ledger.plan and shard not in ledger.audit_plan):
            ledger.fail(shard, 'missing_catalog_profile')
    for shard in ledger.plan:
        if shard.startswith(('scenario:', 'python:', 'node:')) and shard not in expected:
            ledger.fail('discovery', 'unplanned_registration')


def identity(report):
    keys = ('GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT')
    if any(k in os.environ for k in keys) or os.getenv('GITHUB_ACTIONS') == 'true':
        values = [os.getenv(k, '') for k in keys]
        check(all(re.fullmatch('[1-9][0-9]*', v) for v in values), 'invalid_actions_identity')
        report.update(run_id=values[0], run_attempt=values[1], scope='ci')


def publish(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile('w', encoding='utf-8', dir=path.parent, delete=False) as stream:
        json.dump(report, stream, sort_keys=True, ensure_ascii=False, allow_nan=False)
        stream.write(chr(10))
    os.replace(stream.name, path)


def checkpoint(path, report, ledger, stage, active=None):
    shard = 'infrastructure'
    if stage == 'executing':
        if active in ledger.plan or active in ledger.audit_plan:
            shard = active
    else:
        # Before Ledger.execute, only the registered portion of the plan is
        # known. None of its cases has produced an execution result yet.
        planned = sum(map(len, ledger.plan.values()))
        report = dict(report, total=planned, failed=planned, passed=0, skipped=0, executed=0)
    incomplete = dict(shard=shard, reason='run_incomplete', case_id=None)
    errors = [*ledger.errors, incomplete]
    publish(path, dict(report, ok=False, complete=False, stage=stage, active=active,
                       first_failure=errors[0], errors=errors, notes=ledger.notes,
                       **ledger.planned_counts()))


def install(tree, archive, digest, target, report):
    snapshot = tree.base / 'release.tar.gz'
    report['archive_sha256'] = bundle.snapshot(archive, snapshot, digest)
    folder = tree.base / 'package'
    report['binary_sha256'] = bundle.install(snapshot, report['archive_sha256'], tree.sha, target, folder)
    os.rename(folder / bundle.BINARY, tree.binary)
    tree.binary.chmod(0o500)


OFFLINE_DRIVERS = {matrices.PEER, matrices.RECOVERY, *SHELL_DRIVERS}


def scenario_replay(plan, selector):
    if not selector or not selector.startswith('scenario:'):
        return None
    shard, sep, name = selector.partition('#')
    cases = scenario_cases(plan).get(shard)
    check(cases and (not sep or name in cases), 'unknown_id')
    return shard.split(':')[1]


def prepare(tree, report, selector=None):
    plan = discover(tree.root)
    report['discovery'] = plan['summary']
    report['exclusions'] = plan['groups']['manual']
    report['ignores'] = plan['owners']
    driver = scenario_replay(plan, selector)
    if driver == interop.ENTRY:
        tree.modules(tools=False, current=False)
        tree.relocate({'tests/node_compat/harness.mjs', 'scripts/relay_bridge_harness.mjs'})
        return plan
    if driver in SDK_TRACES:
        tree.modules(tools=False, legacy=False)
        tree.relocate({driver})
        return plan
    if driver in OFFLINE_DRIVERS or driver == line_cases.QUEUE:
        if driver == line_cases.QUEUE:
            # The script uses Node's built-in WebSocket and a checked-in Python peer.
            tree.check_node()
        return plan
    if selector and selector.startswith(('python:', 'node:')):
        shard, sep, name = selector.partition('#')
        check(shard in plan['units'] and (not sep or name in plan['units'][shard]), 'unknown_id')
        path = shard.split(':', 1)[1]
        if path in RESTART_TEMP_DIRS:
            tree.relocate({path, 'scripts/restart_perf/build.py'})
            return plan
        # These diagnostic modules need no external npm packages. Avoid masking
        # a missing checkout dependency with a separate installation failure.
        if shard in {'python:scripts/tests/test_auto_deploy_preview.py',
                     'python:scripts/tests/test_acceptance_r110.py',
                     'python:scripts/tests/test_workspace_artifacts.py',
                     'python:scripts/metrics_series/test_series.py'}:
            tree.relocate({path})
            return plan
    w22 = driver == provider_evidence.W22
    tree.modules(tools=not w22)
    if selector is None or selector.startswith('scenario:' + str(host_operator.SOURCE) + '/'):
        host_operator.stage(tree, plan['files'])
    if w22:
        tree.relocate({provider_evidence.W22})
    else:
        tree.relocate(paths(tree.root, plan['files']) |
                      {p for p in plan['files'] if '/tests/' in p and p.endswith('.rs')})
    if selector is None or w22:
        oracle = tree.root / provider_evidence.W22_ORACLE
        oracle.write_bytes(provider_evidence.codex_requests(oracle.read_bytes()))
    if selector is None or selector.startswith('scenario:' + provider_evidence.W23 + ':'):
        oracle = tree.root / provider_evidence.ORACLE
        oracle.write_bytes(provider_evidence.stage_oracle(oracle.read_bytes()))
    return plan


def register(tree, plan, ledger, progress):
    selected = ledger.selector
    kind = selected.split(':', 1)[0] if selected else None
    if kind in (None, 'product'):
        progress('catalog')
        register_products(tree, ledger)
    if kind in (None, 'python', 'node'):
        register_units(ledger, tree, plan['units'])
    driver = scenario_replay(plan, selected)
    if kind in (None, 'rust', 'sdk', 'scenario', 'python') and driver not in OFFLINE_DRIVERS and driver not in SDK_TRACES:
        for name, build in fixture_jobs(tree, ledger):
            progress('fixtures', name)
            try:
                build()
            except Exception as error:
                ledger.fail(name, error)
        for label in ('rust', 'sdk'):
            if kind not in (None, label) and not (kind == 'scenario' and label == 'rust' and
                    any(p in selected for p in ('io_recovery', 'async_lifetime'))):
                continue
            try:
                progress('discovery', label)
                register_rust(tree, ledger, plan['owners'], sdk=label == 'sdk')
            except Exception as error:
                ledger.fail(label, error)
    if kind in (None, 'scenario'):
        register_scenarios(tree, ledger, plan['groups']['scenarios'])
    check_registration(plan, ledger)
    if not selected:
        for required in ('python', 'node', 'scenario', 'rust', 'sdk', 'product'):
            check(any(k.startswith(required + ':') for k in (*ledger.plan, *ledger.audit_plan)) or
                  any(e['shard'] == required for e in ledger.errors), 'missing_family')


def run(args, selector=None):
    report = dict(suite='full' if selector is None else 'full-replay', sha='', target='',
                  archive_sha256='', run_id='local-' + uuid.uuid4().hex, run_attempt='1',
                  scope='local' if selector is None else 'diagnostic', total=0, executed=0, passed=0,
                  failed=0, skipped=0, ok=False, errors=[], first_failure=None, shards=[])
    ledger = Ledger(selector)
    def progress(stage, active=None):
        checkpoint(args.out, report, ledger, stage, active)

    try:
        if selector is None:
            identity(report)
        else:
            check(selector.strip(), 'empty_selector')
        check(re.fullmatch('[0-9a-f]{40}', args.sha), 'invalid_commit')
        check(args.target in bundle.TRIPLES, 'unsupported_target')
        report.update(sha=args.sha, target=args.target)
        pristine(ROOT, args.sha, args.out)
        progress('checkout')
        with checkout(args.sha) as tree:
            install(tree, args.archive, args.archive_sha256, args.target, report)
            progress('inventory')
            plan = prepare(tree, report, selector)
            register(tree, plan, ledger, progress)
            ledger.execute(report, progress)
            check(bundle.sha256(tree.binary) == report['binary_sha256'], 'candidate_changed')
            pristine(ROOT, args.sha, args.out)
    except Exception as error:
        ledger.fail('infrastructure', error)
        report.update(first_failure=ledger.errors[0], errors=ledger.errors, ok=False)
    report.update(complete=True, **ledger.planned_counts())
    report['ok'] = bool(report['ok'] and report['total'] == report['passed'] > 0 and
                        not report['failed'] and not report['skipped'] and not report['errors'])
    if selector is not None:
        report['reproduced_pass'] = bool(not report['errors'] and (report['total'] or report.get('audits')))
    return report


def main(*, replay=False):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--sha', required=True)
    parser.add_argument('--target', required=True)
    parser.add_argument('--archive-sha256')
    parser.add_argument('--out', type=Path, required=True)
    if replay:
        parser.add_argument('--id', required=True)
    args = parser.parse_args()
    if args.out.resolve() == args.archive.resolve():
        parser.error('output would replace input')
    if args.out.resolve().is_relative_to(ROOT):
        relative = args.out.resolve().relative_to(ROOT).as_posix()
        if git(ROOT, '--literal-pathspecs', 'ls-files', '--', relative):
            parser.error('output would replace tracked source')
    report = run(args, args.id if replay else None)
    publish(args.out, report)
    print(json.dumps({k: report[k] for k in ('suite', 'scope', 'total', 'passed', 'failed', 'skipped',
                                             'first_failure', 'ok')}))
    return 0 if report.get('reproduced_pass', report['ok']) else 1


if __name__ == '__main__':
    raise SystemExit(main())
