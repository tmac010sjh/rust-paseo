#!/usr/bin/env python3
"""Offline RSS series analysis. Never attaches to or starts a daemon."""

import argparse
import csv
import json
from pathlib import Path
import sys
import tempfile

from benchlib.rss import MAX_LINE_BYTES, MAX_SAMPLES, RssPolicy, analyze_series

CANDIDATE_LINE_BYTES = 64 * 1024 * 1024


def reject_constant(_):
    raise ValueError('nonfinite_json')


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate_json_key')
        result[key] = value
    return result


def decode(text):
    return json.loads(text, parse_constant=reject_constant, object_pairs_hook=unique_object)


def read_policy(path):
    with path.open('rb') as stream:
        data = stream.read(MAX_LINE_BYTES + 1)
    if len(data) > MAX_LINE_BYTES:
        raise ValueError('rss_policy_limit')
    return RssPolicy(**decode(data))


def bounded_lines(stream):
    while line := stream.readline(MAX_LINE_BYTES + 1):
        if len(line) > MAX_LINE_BYTES:
            raise ValueError('rss_input_limit')
        yield line.decode('utf-8')


def read_jsonl(path):
    samples = []
    with path.open('rb') as stream:
        while line := stream.readline(MAX_LINE_BYTES + 1):
            if len(line) > MAX_LINE_BYTES or len(samples) >= MAX_SAMPLES:
                raise ValueError('rss_input_limit')
            samples.append(decode(line))
    return samples


def read_legacy_csv(path, backend, round_index):
    if backend not in ('rust', 'node') or type(round_index) is not int or round_index < 1:
        raise ValueError('invalid_legacy_group')
    samples = []
    with path.open('rb') as stream:
        reader = csv.DictReader(bounded_lines(stream), strict=True)
        required = {'round', 'backend', 'daemon_age_s', 'rss_mib', 'hwm_mib', 'anon_mib'}
        if (not reader.fieldnames or not required <= set(reader.fieldnames)
                or len(set(reader.fieldnames)) != len(reader.fieldnames)):
            raise ValueError('invalid_legacy_header')
        for index, row in enumerate(reader):
            if index >= MAX_SAMPLES:
                raise ValueError('rss_input_limit')
            if None in row or any(row[key] is None for key in required):
                raise ValueError('invalid_legacy_row')
            if row['backend'] != backend or row['round'] != str(round_index):
                continue
            if len(samples) >= MAX_SAMPLES:
                raise ValueError('rss_input_limit')
            samples.append({'t_seconds': float(row['daemon_age_s']), 'phase': 'load',
                            'pid': None, 'start_ticks': None,
                            'rss_mib': float(row['rss_mib']),
                            'hwm_mib': float(row['hwm_mib']), 'anon_mib': float(row['anon_mib'])})
    if not samples:
        raise ValueError('legacy_group_missing')
    return samples


def save(path, report):
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                         prefix=f'.{path.name}.', suffix='.tmp', delete=False) as stream:
            temporary = Path(stream.name)
            json.dump(report, stream, indent=2, allow_nan=False)
            stream.write('\n')
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def candidate():
    while line := sys.stdin.buffer.readline(CANDIDATE_LINE_BYTES + 1):
        if len(line) > CANDIDATE_LINE_BYTES:
            raise ValueError('candidate_input_limit')
        case = decode(line)
        if (not isinstance(case, dict) or set(case) - {'id', 'samples', 'policy'}
                or not isinstance(case.get('id'), str) or not case['id']):
            raise ValueError('invalid_rss_case')
        report = analyze_series(case['samples'], RssPolicy(**case.get('policy', {})))
        print(json.dumps({'id': case['id'], 'report': report}, allow_nan=False), flush=True)
    return 0


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    sub = result.add_subparsers(dest='command', required=True)
    analyze = sub.add_parser('analyze', help='analyse one offline daemon series')
    analyze.add_argument('--input', type=Path, required=True)
    analyze.add_argument('--format', choices=('jsonl', 'legacy-csv'), default='jsonl')
    analyze.add_argument('--backend', choices=('rust', 'node'), default='rust')
    analyze.add_argument('--round', type=int, dest='round_index')
    analyze.add_argument('--policy', type=Path)
    analyze.add_argument('--output', type=Path)
    analyze.add_argument('--require-complete', action='store_true',
                         help='exit 1 unless complete memory diagnostics pass; never workload acceptance')
    sub.add_parser('candidate', help='offline JSONL numeric Oracle adapter')
    return result


def main():
    args = parser().parse_args()
    try:
        if args.command == 'candidate':
            return candidate()
        policy = read_policy(args.policy) if args.policy else RssPolicy()
        if args.format == 'legacy-csv':
            samples = read_legacy_csv(args.input, args.backend, args.round_index)
        else:
            if args.round_index is not None:
                raise ValueError('round_requires_legacy_csv')
            samples = read_jsonl(args.input)
        report = analyze_series(samples, policy)
        save(args.output, report)
        print(json.dumps(report, indent=2, allow_nan=False))
        return 1 if args.require_complete and not report['assessment']['passed'] else 0
    except (OSError, ValueError, TypeError, KeyError, OverflowError, UnicodeError, RecursionError, csv.Error):
        print(json.dumps({'schema_version': 1, 'error': 'rss_analysis_failed'}))
        return 1


if __name__ == '__main__':
    sys.exit(main())
