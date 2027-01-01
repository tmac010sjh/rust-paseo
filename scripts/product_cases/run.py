#!/usr/bin/env python3
"""Strict, isolated Node v0.21.0 (or historical v0.18.2) / Rust CLI case runner."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / 'common'))
# Keep the unqualified common modules first while allowing the extensions
# package to be imported when this file is executed as a script.
if str(HERE.parents[1]) not in sys.path:
    sys.path.insert(1, str(HERE.parents[1]))
from candidate import candidate
from catalog import DOMAINS, SNAPSHOT_SHA256, VERSION, digest, load
from legacy import LEGACY_SHA256, LEGACY_VERSION, load_legacy
from cli_list import check_list_history
import agent_connections
import browser_host
import sdk
import dispatch
import obligations
import prompt_file
import restart_inspect
import schedule
import workspace_title
import workspace_watch
from process import (differences, run_cli_config, run_cli_inspect, run_cli_list,
                     run_cli_send, run_one, run_sdk)
from reverse import run_extensions


def select(plan, suite, *, focused=False):
    legacy = dispatch.validate(plan)
    items = [i for i in plan if suite == 'all' or i['domain'] == suite]
    if not items:
        raise ValueError('empty or unknown suite')
    if not focused:
        obligations.require_complete(items, legacy, suite)
    return items


OFFLINE = ('cli-config', 'cli-plugin')


def execute(items, binary, oracle):
    legacy = dispatch.validate(items, executing=True)
    manifest = json.loads((oracle[1] / 'cli/package.json').read_bytes())
    if manifest.get('version') != (LEGACY_VERSION if legacy else VERSION):
        raise ValueError('wrong CLI version for execution plan')
    cases = [c for item in items for c in item['cases']]
    runners = {'sdk': run_sdk, 'cli-list': run_cli_list, 'cli-send': run_cli_send,
               restart_inspect.DRIVER: run_cli_inspect, **dict.fromkeys(OFFLINE, run_cli_config)}
    rows = {}
    for driver, runner in runners.items():
        batch = [c for c in cases if c.get('driver') == driver]
        if batch:
            results = runner(batch, binary, oracle)
            for row in dispatch.checked_batch(batch, results):
                rows[row['case_id']] = row
    parsers = [c for c in cases if 'driver' not in c]
    for row in dispatch.checked_batch(parsers, (run_one(c, binary, oracle) for c in parsers)):
        rows[row['case_id']] = row
    return [rows[c['case_id']] for c in cases]


def check_offline_history(cases, results):
    # Reports are grouped by command, not boot order. Validate even failed
    # actions: neither peer is re-seeded between invocations in one journey.
    history = {(r['journey'], r['step']): r for r in results if r['driver'] in OFFLINE}
    for case in cases:
        if case.get('driver') not in OFFLINE:
            continue
        name, step = case['journey'], case['step']
        if step == 1:
            continue
        previous = history.get((name, step - 1))
        current = history[name, step]
        if not previous or any(previous[p]['disk_sha256'] != current[p]['before_sha256']
                               for p in ('node', 'rust')):
            raise ValueError('discontinuous offline CLI journey: ' + case['case_id'])


def run_references(items, oracle):
    legacy = dispatch.validate(items)
    cases = [c for item in items for c in item.get('reference_cases', [])]
    if not cases:
        return []
    observations = sdk.run_group(cases, oracle, None, LEGACY_VERSION if legacy else VERSION)
    return [dict({k: v for k, v in c.items() if k != 'host'}, case_sha256=digest(c), node=obs)
            for c, obs in zip(cases, observations, strict=True)]


def summarize(plan, suite, identity, results, *, legacy=False, references=(), focused=False):
    items = select(plan, suite, focused=focused)
    if any(i['behavior_id'].startswith('legacy:') != legacy for i in items):
        raise ValueError('mixed version or wrong report profile')
    cases = [c for item in items for c in item['cases']]
    results = dispatch.checked_batch(cases, results)
    positive = set()
    for case, row in zip(cases, results, strict=True):
        kind = row['kind']
        delta = differences(row['node'], row['rust'], case)
        if row['differences'] != delta or row['status'] != ('different' if delta else 'matched'):
            raise ValueError('skipped or mislabeled evidence')
        if (row['driver'] in ('sdk', 'cli-list', 'cli-send', restart_inspect.DRIVER, *OFFLINE) and kind == 'positive'
                and row['node']['success'] and row['rust']['success']):
            positive.add(row['domain'])

    check_offline_history(cases, results)
    check_list_history(cases, results)
    prompt_file.check_history(cases, results, legacy)
    restart_inspect.check_history(cases, results, legacy)
    agent_connections.check_history(results, digest)
    schedule.check_history(results, digest)
    workspace_title.check_history(results, digest)
    workspace_title.check_history(results, digest, workspace_watch.JOURNEY)
    references = list(references)
    browser_host.verify_reference(items, references, digest, sdk.validate_observation)
    unmet = obligations.report(items, results)
    unresolved = sum(r['status'] != 'matched' for r in results)
    no_positive = sorted({item['domain'] for item in items} - positive)
    return {'schema_version': 2, 'upstream_version': LEGACY_VERSION if legacy else VERSION,
            'snapshot_sha256': LEGACY_SHA256 if legacy else SNAPSHOT_SHA256,
            'suite': 'subset' if focused else suite, 'candidate': identity, 'behavior_count': len(items),
            'case_count': len(cases), 'matched': len(cases) - unresolved,
            'unresolved_differences': unresolved, 'no_dual_success': no_positive,
            'unimplemented_count': sum(len(i['unimplemented']) for i in unmet),
            'unimplemented': unmet, 'results': results, 'reference_only': references}


def write_report(path, report):
    text = json.dumps(report, indent=2, ensure_ascii=False) + '\n'
    if path is None:
        sys.stdout.write(text)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, mode='w', encoding='utf-8', delete=False) as f:
        f.write(text)
    os.replace(f.name, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--legacy', action='store_true', help='separate 0.18.2 CLI, WS, SDK and config profile')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--suite', choices=(*DOMAINS, 'extensions', 'all'))
    group.add_argument('--all', action='store_const', const='all', dest='suite')
    parser.add_argument('--binary', type=Path, help='exact candidate, otherwise queue a build of HEAD')
    parser.add_argument('--out', type=Path, help='atomic redacted JSON report (default stdout)')
    args = parser.parse_args()
    if args.legacy:
        if args.suite == 'extensions':
            parser.error('extensions are not part of the historical CLI profile')
        args.suite = args.suite or 'all'
    elif not args.suite:
        parser.error('specify --suite, --all or --legacy')
    try:
        if args.out and args.binary and args.out.resolve() == args.binary.resolve():
            raise ValueError('output must not replace the candidate')
        loader = load_legacy if args.legacy else load
        if args.suite == 'extensions':
            from scripts.product_cases.extensions.node_batch import load_in_batch
            oracle, plan = load_in_batch(loader)
        else:
            oracle, plan = loader()
        selected = select(plan, 'all' if args.suite == 'extensions' else args.suite)
        with candidate(args.binary) as (binary, identity):
            reverse = not args.legacy and args.suite in ('all', 'extensions')
            extensions = run_extensions(plan, binary) if reverse else None
            if args.suite == 'extensions':
                report = {'schema_version': 2, 'suite': 'extensions', 'candidate': identity,
                          'snapshot_sha256': SNAPSHOT_SHA256, 'upstream_version': VERSION}
            else:
                results = execute(selected, binary, oracle)
                report = summarize(plan, args.suite, identity, results, legacy=args.legacy,
                                   references=run_references(selected, oracle))
        if extensions:
            report['extensions'] = extensions
        write_report(args.out, report)
        incomplete = any(report.get(k) for k in ('unresolved_differences', 'unimplemented', 'no_dual_success'))
        return int(incomplete or bool(extensions and (extensions['failed'] or extensions['unimplemented'])))
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f'product_cases: {exc}', file=sys.stderr)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
