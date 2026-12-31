#!/usr/bin/env python3
"""Export the verified Node case index without a candidate or an execution report."""
import argparse
import errno
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import run
import dispatch
import obligations
from process import journey_info


def binding(case):
    row = dict(case_id=case['case_id'], case_sha256=run.digest(case), scenario=case['scenario'],
               related=list(case.get('related', ())), **journey_info(case))
    if case.get('reference_only'):
        row['gap'] = case['gap']
    else:
        row['driver'] = case.get('driver', 'cli')
        row['kind'] = 'rejection' if case['assertion'] == 'rejection' else 'positive'
    return row


def export_plan(plan, suite, *, legacy=False):
    # A domain export still names the *whole* reviewed plan. Do not accept a
    # filtered plan as input, even if it includes everything in this domain.
    if suite not in (*run.DOMAINS, 'all') or dispatch.validate(plan, executing=True) != legacy:
        raise ValueError('unknown export scope or incorrect profile')
    obligations.require_complete(plan, legacy, 'all')
    rows = []
    for item in plan:
        if suite not in ('all', item['domain']):
            continue
        row = {k: item[k] for k in ('behavior_id', 'domain', 'source', 'anchor') if k in item}
        row['cases'] = [binding(c) for c in item['cases']]
        row['pending_case_ids'] = dict(item.get('pending_case_ids', {}))
        row['reference_only'] = [binding(c) for c in item.get('reference_cases', ())]
        rows.append(row)
    return dict(document='product-case-plan', schema_version=1, suite=suite,
                upstream_version=run.LEGACY_VERSION if legacy else run.VERSION,
                snapshot_sha256=run.LEGACY_SHA256 if legacy else run.SNAPSHOT_SHA256,
                plan_sha256=run.digest(plan), behavior_count=len(rows),
                case_count=sum(len(r['cases']) for r in rows),
                unimplemented_count=sum(len(r['pending_case_ids']) for r in rows),
                reference_count=sum(len(r['reference_only']) for r in rows), behaviors=rows)


def io_failure(exc):
    """Report fixed labels only, including for errors carrying arbitrary filenames."""
    cause = {errno.ENOENT: 'missing', errno.EACCES: 'denied', errno.EPERM: 'denied',
             errno.ENOTEMPTY: 'not_empty', errno.EMFILE: 'files', errno.ENFILE: 'files',
             errno.ENOSPC: 'space', errno.EDQUOT: 'space', errno.ENOMEM: 'memory',
             errno.EAGAIN: 'busy', errno.EPIPE: 'pipe', errno.E2BIG: 'size',
             errno.ENAMETOOLONG: 'length', errno.ETXTBSY: 'executable_busy',
             errno.EIO: 'device'}.get(exc.errno, 'other')
    stages = {'verify_sources': 'snapshot', 'resolve_oracle': 'package', 'package_digest': 'package',
              'export_registration': 'registration', '_execute_child': 'launch',
              '_rmtree': 'cleanup', 'sources': 'history', 'write_report': 'output'}
    stage = 'catalog'
    frame = exc.__traceback__
    while frame:
        stage = stages.get(frame.tb_frame.f_code.co_name, stage)
        frame = frame.tb_next
    return f'io_{stage}_{cause}'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--legacy', action='store_true', help='use only the 0.18.2 profile')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--suite', choices=run.DOMAINS)
    group.add_argument('--all', dest='suite', action='store_const', const='all')
    args = parser.parse_args()
    try:
        _, plan = run.load_legacy() if args.legacy else run.load()
        run.write_report(None, export_plan(plan, args.suite, legacy=args.legacy))
    except OSError as exc:
        print(f'catalog export failed, {io_failure(exc)}', file=sys.stderr)
        return 2
    except (ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f'catalog export failed, {exc}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
