#!/usr/bin/env python3
"""Offline P99 intervals over saved measurement windows (rp-8d)."""

import argparse
from dataclasses import fields
import json
import math
from pathlib import Path
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.model import BenchConfig, OPERATIONS

if __package__:
    from .quantiles import Campaign, Evidence, Invalid, MAX_WINDOWS, require, uint
else:
    from quantiles import Campaign, Evidence, Invalid, MAX_WINDOWS, require, uint


MAX_BYTES = 32 * 1024 * 1024
TARGETS = ('node', 'rust')
BACKENDS = (*TARGETS, 'fixture')
FAMILIES = ('cli', 'persistent')
LEAVES = tuple(f'{family}.{op}' for family in FAMILIES for op in OPERATIONS) + ('cold_start',)
LOAD_FIELDS = {f.name for f in fields(BenchConfig)}


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), 'duplicate_json_key')
    return obj


def finite(text):
    value = float(text)
    require(math.isfinite(value), 'non_finite_number')
    return value


def read_file(path, reader):
    lines = path.suffix == '.jsonl'
    with path.open('rb') as stream:
        read = stream.readline if lines else stream.read
        data = read(MAX_BYTES + 1)
        require(data, 'empty_file')
        while data:
            require(len(data) <= MAX_BYTES, 'document_too_large')
            reader.consume(json.loads(data.decode('utf-8'), object_pairs_hook=unique,
                                      parse_float=finite, parse_constant=finite))
            if not lines:
                break
            data = read(MAX_BYTES + 1)


def check_v1(row):
    require(isinstance(row, dict) and type(row.get('schema_version')) is int
            and row['schema_version'] == 1, 'unsupported_schema')
    require('error' not in row and row.get('complete', True) is True, 'incomplete_report')


class Reader:
    def __init__(self, expected):
        self.campaign = Campaign(expected)
        self.profile = None

    def match(self, source, load=None):
        if self.profile is None:
            self.profile = (source, load)
        require(self.profile == (source, load), 'mixed_sources_or_loads')

    def consume(self, doc):
        require(isinstance(doc, dict), 'invalid_document')
        if doc.get('schema') == 'soak-window-v1':
            self.window(doc)
        elif type(doc.get('schema')) is int and doc['schema'] == 1:
            self.w22(doc)
        else:
            check_v1(doc)
            if 'results' not in doc:
                self.benchmark(doc, BACKENDS, single=True)
                return
            require(doc.get('complete') is True and 'requests' not in doc, 'invalid_envelope')
            backend = doc.get('backend')
            require(backend in (*BACKENDS, 'compare'), 'invalid_backend')
            targets = TARGETS if backend == 'compare' else (backend,)
            for target in targets:
                self.campaign.expect(target, LEAVES)
            require(isinstance(doc['results'], list) and doc['results'], 'missing_runs')
            for row in doc['results']:
                self.benchmark(row, targets, single=False)

    def benchmark(self, row, targets, single):
        check_v1(row)
        backend, kind = row.get('backend'), row.get('measurement_kind')
        require(backend in targets, 'invalid_backend')
        kinds = (('fixture_self_test',) if backend == 'fixture' else
                 ('paseo_release_benchmark', 'paseo_adapter_probe'))
        require(kind in kinds, 'invalid_measurement_kind')
        load = row.get('config')
        require(isinstance(load, dict) and load.keys() == LOAD_FIELDS and
                all(type(v) in (float, int) for v in load.values()), 'invalid_load')
        try:
            config = BenchConfig(**load)
        except (ValueError, OverflowError):
            raise Invalid('invalid_load') from None
        self.match(kind, config)
        window = row.get('round', 1 if single else None)
        requests = row.get('requests')
        require(isinstance(requests, dict) and requests.keys() <= set(LEAVES + FAMILIES),
                'invalid_requests')
        require(requests.keys() & set(LEAVES), 'operation_samples_required')
        self.campaign.expect(backend, LEAVES)
        for op in LEAVES:
            if op in requests:
                self.campaign.add(backend, op, window, Evidence.request(requests[op]))

    def w22(self, doc):
        rounds = uint(doc.get('rounds'), 1, MAX_WINDOWS)
        turns = uint(doc.get('turns_per_process'), 1)
        self.match('w22_turn_replay', turns)
        require(self.campaign.expected in (None, rounds), 'window_count_conflict')
        self.campaign.expected = rounds
        for target in TARGETS:
            self.campaign.expect(target, ('claude.turn', 'codex.turn'))
        rows = doc.get('records')
        require(isinstance(rows, list) and rows, 'missing_runs')
        for row in rows:
            require(isinstance(row, dict) and row.get('implementation') in TARGETS
                    and row.get('provider') in ('claude', 'codex'), 'invalid_turn_record')
            require(uint(row.get('turns')) == turns, 'turn_count_mismatch')
            values = row.get('latencies_ms')
            require(isinstance(values, list), 'raw_turns_required')
            self.campaign.add(row['implementation'], row['provider'] + '.turn', row.get('round'),
                              Evidence(turns, values))

    def window(self, doc):
        self.match('soak-window-v1')
        require(doc.keys() <= {'schema', 'backend', 'operation', 'window', 'shard', 'shards', 'bucket'},
                'invalid_window')
        require(doc.get('backend') in BACKENDS and doc.get('operation') in LEAVES,
                'invalid_operation')
        self.campaign.add(doc['backend'], doc['operation'], doc.get('window'),
                          Evidence.request(doc.get('bucket')), doc.get('shard', 1),
                          doc.get('shards', 1))

    def report(self):
        report = self.campaign.report()
        return {'schema_version': 1, 'source': self.profile[0],
                'population': 'observed_successes', **report}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expect-windows', type=int, metavar='N',
                        help='planned last window (1..N); otherwise declared or last seen')
    parser.add_argument('files', nargs='+', type=Path, metavar='FILE')
    args = parser.parse_args()
    try:
        reader = Reader(args.expect_windows)
        for path in args.files:
            read_file(path, reader)
        report = reader.report()
    except Invalid as exc:
        report = {'error': str(exc)}
    except OSError:
        report = {'error': 'unreadable_input'}
    except (ValueError, OverflowError, RecursionError):
        report = {'error': 'invalid_json'}
    json.dump(report, sys.stdout, allow_nan=False, separators=(',', ':'))
    print()
    if 'error' in report:
        return 2
    return 0 if report['coverage_complete'] else 1


if __name__ == '__main__':
    sys.exit(main())
