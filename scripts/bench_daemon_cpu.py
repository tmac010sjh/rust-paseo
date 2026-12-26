#!/usr/bin/env python3
"""Offline CPU accounting and historical diagnostics (PRD rp-4g-daemon-cpu).

No live daemon attachment, real providers, production home or network access.
"""

import argparse
import json
from pathlib import Path
import sys

from benchlib.cpu import account_trace
from benchlib.cpu_report import summarize_benchmark

MAX_INPUT_BYTES = 32 * 1024 * 1024
MAX_CANDIDATE_LINE = 1024 * 1024


def load_json(path):
    with path.open('rb') as handle:
        raw = handle.read(MAX_INPUT_BYTES + 1)
    if len(raw) > MAX_INPUT_BYTES:
        raise ValueError('cpu_input_too_large')
    return json.loads(raw)


def emit(report, output=None):
    text = json.dumps(report, indent=2, allow_nan=False) + '\n'
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        temporary = output.with_suffix(output.suffix + '.tmp')
        temporary.write_text(text)
        temporary.replace(output)
    sys.stdout.write(text)


def candidate():
    while True:
        line = sys.stdin.buffer.readline(MAX_CANDIDATE_LINE + 1)
        if not line:
            return
        if len(line) > MAX_CANDIDATE_LINE:
            raise ValueError('cpu_line_too_large')
        row = json.loads(line)
        if not isinstance(row.get('id'), str) or not 1 <= len(row['id']) <= 80:
            raise ValueError('invalid_cpu_case_id')
        report = account_trace(row['trace'])
        print(json.dumps({'id': row['id'], 'report': report}, allow_nan=False), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    for name in ('replay', 'summarize'):
        command = commands.add_parser(name)
        command.add_argument('--input', type=Path, required=True)
        command.add_argument('--output', type=Path)
    commands.add_parser('candidate')
    args = parser.parse_args(argv)
    try:
        if args.command == 'candidate':
            candidate()
        else:
            source = load_json(args.input)
            report = account_trace(source) if args.command == 'replay' else summarize_benchmark(source)
            emit(report, args.output)
        return 0
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError, OverflowError):
        # Never expose raw proc stat, local paths, report contents or exception text.
        print(json.dumps({'error': 'invalid_cpu_input_or_io'}), file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
