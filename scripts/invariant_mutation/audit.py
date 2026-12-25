#!/usr/bin/env python3
"""Independently reconcile a completed RP-12J report with the recorded commit.

For review only. This never supplies verdicts to verify.py, and deliberately
imports neither its runner, its Cargo helpers nor its scoring implementation.
"""

import argparse
from copy import deepcopy
import hashlib
import io
import json
import math
from pathlib import Path
import re
import subprocess
import tarfile

from panel import CASES

HERE = Path(__file__).resolve().parent


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def snapshot(commit):
    require(re.fullmatch('[0-9a-f]{40}', commit), 'invalid revision')
    panel = 'scripts/invariant_mutation/panel.py'
    archive = subprocess.check_output(['git', 'archive', '--format=tar', commit, 'Cargo.lock',
                                       'Cargo.toml', 'crates', 'vendor', panel], cwd=HERE.parents[1])
    wanted = {p for case in CASES for p in (case.path, case.test_path)}
    files, source = {}, {}
    with tarfile.open(fileobj=io.BytesIO(archive)) as tree:
        for entry in tree:
            if entry.isfile():
                data = tree.extractfile(entry).read()
                files[entry.name] = sha(data)
                if entry.name in wanted:
                    source[entry.name] = data
    frozen = files.pop(panel)
    require(frozen == sha((HERE / 'panel.py').read_bytes()), 'different panel at recorded SHA')
    fingerprint = sha(json.dumps(files, sort_keys=True).encode())
    return frozen, fingerprint, source


def measured(stats, code):
    require(stats['exit'] == code and math.isfinite(stats['ms']) and stats['ms'] > 0
            and type(stats['rss_kib']) is int and stats['rss_kib'] > 0, 'missing or failed run')


def audit(header, rows, source):
    frozen, fingerprint, files = source
    require(header['panel'] == frozen and header['source'] == fingerprint, 'source drift')
    require(header['stage'] == 'verdict' and header['restored'] is True
            and 'failure' not in header, 'incomplete run')
    require(95 <= header['threshold'] <= 100, 'threshold')
    require(header['test'] == ['rp12j_meter', '$binary', '--color=never', '--test-threads=1',
                               '--exact', '$test'], 'wrong test invocation')
    ids = [c.key for c in CASES]
    require(sorted(ids) == [k + str(i) for k in 'ACDPR' for i in range(1, 6)]
            and [r['id'] for r in rows] == ids, 'missing or duplicate sample')
    packages = ('providers', 'storage')
    variants = [f'paseo-{c.package}-rp12j-{c.key.lower()}' for c in CASES]
    binaries = set()
    for phase in ('before', 'mutants', 'after'):
        batch = header['batches'][phase]
        selected = variants if phase == 'mutants' else ['paseo-' + p for p in packages]
        expected = ['cargo', 'test', '--offline', '--locked', '--no-run', '--no-fail-fast',
                    '--target-dir', '$SHARED_DEV', '--message-format=json', '--features',
                    'rp12j-isolated', *(arg for p in selected for arg in ('-p', p)),
                    '--test', 'invariant_provider', '--test', 'invariant_storage']
        if phase == 'before':
            expected.extend(['--test', 'rp12j_meter'])
        require(batch['exit'] == 0 and math.isfinite(batch['ms']) and batch['ms'] > 0
                and batch['command'] == expected, phase + ': build')
        if phase != 'mutants':
            for package in packages:
                orig = header[phase][package]
                measured(orig['run'], 0)
                require(orig['build']['exit'] == 0 and orig['build']['package'] == 'paseo-' + package
                        and re.fullmatch('[0-9a-f]{64}', orig['build']['binary'])
                        and orig['tests'] == sorted({c.test for c in CASES if c.package == package}),
                        phase + ': incomplete baseline')
                binaries.add(orig['build']['binary'])
    for c, row, name in zip(CASES, rows, variants, strict=True):
        module = files[c.path]
        require(header['modules'][c.path] == sha(module) and module.count(c.old.encode()) == 1
                and row['mutation'] == sha(module.replace(c.old.encode(), c.new.encode()))
                and row['mutation'] != sha(module), c.key + ': mutation')
        binary = row['build']['binary']
        require(row['build']['exit'] == 0 and row['build']['package'] == name
                and re.fullmatch('[0-9a-f]{64}', binary) and binary not in binaries,
                c.key + ': artifact')
        binaries.add(binary)
        require(row['test'] == c.test and row['restored'] is True and row['status'] == 'killed'
                and 'error' not in row and len(row['pairs']) == 3, c.key + ': incomplete replay')
        # Locate the unique assertion in Git, not in the current checkout.
        lines = files[c.test_path].decode().splitlines()
        marker, = [i for i, line in enumerate(lines) if f'"INV:{c.key}"' in line]
        line = max(i + 1 for i in range(marker + 1) if 'assert_eq!(' in lines[i])
        for pair in row['pairs']:
            measured(pair['original'], 0)
            mutant = pair['mutant']
            measured(mutant, 101)
            require((mutant['line'], mutant['left'], mutant['right']) == (line, c.observed, c.expected),
                    c.key + ': wrong counterexample')
    require(len(header['passes']) == 3, 'wrong number of passes')
    for i, totals in enumerate(header['passes']):
        for side in ('original', 'mutant'):
            measurements = [r['pairs'][i][side] for r in rows]
            require(totals[side] == dict(ms=round(sum(m['ms'] for m in measurements), 3),
                                         rss_kib=max(m['rss_kib'] for m in measurements)), 'totals')
    summary = header['summary']
    counts = dict(killed=len(rows), survived=0, equivalent=0, compile_error=0, timeout=0,
                  environment=0, unexpected_failure=0, missed=0, restore_error=0)
    require(summary['passed'] is True and summary['score'] == 100 and summary['counts'] == counts
            and summary['effective'] == len(rows) and summary['remaining'] == [], 'inconsistent score')


def negative_controls(header, rows, source):
    # Damage one field at a time; never alter the archived run or its source.
    for key, corrupt in (
        ('missing', lambda h, r: r.pop()),
        ('wrong-line', lambda h, r: r[0]['pairs'][1]['mutant'].update(line=0)),
        ('wrong-value', lambda h, r: r[0]['pairs'][2]['mutant'].update(left=CASES[0].expected)),
        ('missing-pass', lambda h, r: r[1]['pairs'].pop()),
        ('no-restore', lambda h, r: r[2].update(restored=False)),
        ('failed-original', lambda h, r: r[3]['pairs'][2]['original'].update(exit=101)),
        ('failed-after', lambda h, r: h['after']['storage']['run'].update(exit=101)),
        ('wrong-target', lambda h, r: h['batches']['mutants']['command'].pop()),
        ('not-exact', lambda h, r: h['test'].remove('--exact')),
        ('reused-binary', lambda h, r: r[1]['build'].update(binary=r[0]['build']['binary'])),
        ('missing-category', lambda h, r: h['summary']['counts'].pop('timeout')),
        ('wrong-total', lambda h, r: h['passes'][1]['mutant'].update(rss_kib=0)),
    ):
        candidate, damaged = deepcopy((header, rows))
        corrupt(candidate, damaged)
        try:
            audit(candidate, damaged, source)
        except ValueError as error:
            print(f'rejected {key}: {error}')
        else:
            raise ValueError('accepted ' + key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('file', type=Path, nargs='?', default=HERE / 'evidence.jsonl')
    parser.add_argument('--self-test', action='store_true', help='also reject corrupted copies in RAM')
    args = parser.parse_args()
    header, *rows = map(json.loads, args.file.read_text().splitlines())
    source = snapshot(header['git'])
    audit(header, rows, source)
    print(f"{header['git']}: {len(rows)} counterexamples x 3 reconciled")
    if args.self_test:
        negative_controls(header, rows, source)


if __name__ == '__main__':
    main()
