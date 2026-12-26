#!/usr/bin/env python3
"""Recheck a saved run against a caller-selected scope, candidate and live catalog."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import run
from candidate import candidate, revision
from reverse import summarize_extensions


class ReportError(ValueError):
    """Only fixed, redacted diagnostics may cross the CLI boundary."""


def decode_report(raw):
    def unique(pairs):
        obj = dict(pairs)
        if len(pairs) != len(obj):
            raise ReportError('duplicate report field')
        return obj

    def reject_number(_):
        # Schema 2 has integral counts and codes. Fractional CLI inputs are strings.
        raise ReportError('non-integer report number')

    return json.loads(raw, object_pairs_hook=unique, parse_constant=reject_number, parse_float=reject_number)


def audit_report(plan, suite, identity, report, *, legacy=False):
    """Rebuild the report and return its strict exit code. A valid run can have gaps."""
    if suite not in (*run.DOMAINS, 'all', 'extensions') or (legacy and suite == 'extensions'):
        raise ReportError('unknown or incompatible report scope')
    header = dict(schema_version=2, suite=suite, candidate=identity,
                  upstream_version=run.LEGACY_VERSION if legacy else run.VERSION,
                  snapshot_sha256=run.LEGACY_SHA256 if legacy else run.SNAPSHOT_SHA256)
    if not isinstance(report, dict):
        raise ReportError('expected a report object')
    for key, value in header.items():
        if run.digest(report.get(key)) != run.digest(value):
            raise ReportError('missing or mismatched ' + key)
    try:
        if suite == 'extensions':
            run.select(plan, 'all')
            expected = header
        else:
            expected = run.summarize(plan, suite, identity, report['results'], legacy=legacy,
                                     references=report['reference_only'])
        if not legacy and suite in ('all', 'extensions'):
            ext = report['extensions']
            expected['extensions'] = summarize_extensions(ext['inventory'], ext['results'])
    except (KeyError, IndexError, AttributeError, TypeError, StopIteration, ValueError) as exc:
        raise ReportError('invalid, incomplete or misassociated evidence') from exc
    # Equality on Python containers silently treats True, 1 and 1.0 as identical.
    if run.digest(expected) != run.digest(report):
        raise ReportError('altered report totals, fields or open obligations')
    ext = expected.get('extensions', {})
    gaps = any(expected.get(k) for k in ('unresolved_differences', 'unimplemented', 'no_dual_success'))
    return int(gaps or bool(ext.get('failed') or ext.get('unimplemented')))


def print_summary(report, status):
    if 'results' in report:
        print('domain       dual cases  differences  open checks  dual success')
        for domain in run.DOMAINS:
            if report['suite'] not in ('all', domain):
                continue
            rows = [r for r in report['results'] if r['domain'] == domain]
            gaps = sum(len(r['unimplemented']) for r in report['unimplemented'] if r['domain'] == domain)
            delta = sum(r['status'] != 'matched' for r in rows)
            success = 'no' if domain in report['no_dual_success'] else 'yes'
            print(f'{domain:12} {len(rows):10} {delta:12} {gaps:12}  {success}')
    if 'extensions' in report:
        ext = report['extensions']
        print(f'{len(ext["results"])} Rust extension cases, {len(ext["failed"])} failed, '
              f'{len(ext["unimplemented"])} open checks')
    print(f'verified {report["upstream_version"]} {report["suite"]} report, strict exit {status}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--binary', type=Path, required=True, help='retained executable used by the run')
    parser.add_argument('--queued', action='store_true', help='require a local build of the current clean HEAD')
    parser.add_argument('--legacy', action='store_true')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--suite', choices=(*run.DOMAINS, 'extensions', 'all'))
    group.add_argument('--all', dest='suite', action='store_const', const='all')
    args = parser.parse_args()
    try:
        report = decode_report(args.report.read_bytes())
        with candidate(args.binary) as (_, identity):
            if args.queued:
                identity.update(source='queued', git_sha=revision())
            _, plan = run.load_legacy() if args.legacy else run.load()
            status = audit_report(plan, args.suite, identity, report, legacy=args.legacy)
    except ReportError as exc:
        print(f'report rejected, {exc}', file=sys.stderr)
        return 2
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        # The input may contain unreviewed keys, paths and child output.
        print('report rejected; check JSON, scope, candidate, catalog pins and evidence', file=sys.stderr)
        return 2
    print_summary(report, status)
    return status


if __name__ == '__main__':
    raise SystemExit(main())
