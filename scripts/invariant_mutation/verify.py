#!/usr/bin/env python3
"""Rebuild the entire RP-12J panel. No cached verdicts or case filters."""

import argparse
import hashlib
import json
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import NamedTemporaryFile, TemporaryDirectory
import time

from batch import artifact, changed_file, compile_batch, copies
from oracle import PANEL_SHA, classify, preflight, suite, verdict
from panel import CASES
from runner import (HARNESS, ROOT, SUITES, Failure, check, digest,
                    elapsed, inputs, prepare, test)

HERE = Path(__file__).resolve().parent


def fingerprint(files):
    return hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()


def originals(work, phase, report):
    report['stage'] = phase
    report[phase] = {}
    stats = report['batches'][phase] = {}
    messages = compile_batch(work, phase, stats)
    for package, case in SUITES.items():
        tag = f'{phase}-{package}'
        row = report[phase][package] = {'build': {}, 'run': {}, 'tests': suite(case)}
        exe = artifact(work, phase, case, row['build'], messages)
        log = test(exe, row['run'])
        check(classify(log, row['run'], case, full=True) == 'passed', f'{tag} failed')
        print(f'{tag}: {len(row["tests"])} passed', flush=True)
    check(stats['exit'] == 0, f'{phase} batch failed')


def compile_mutants(work, clean, rows, stats):
    source = work / 'source'
    expected = dict(clean)
    undo = {}
    try:
        for case, row in zip(CASES, rows, strict=True):
            path = source / changed_file(case)
            old = path.read_text()
            check(digest(path) == clean[case.path] and old.count(case.old) == 1,
                  f'{case.key}: anchor drift')
            undo[path] = old
            path.write_text(old.replace(case.old, case.new, 1))
            row['mutation'] = digest(path)
            check(row['mutation'] != clean[case.path], f'{case.key}: no-op')
            expected[str(changed_file(case))] = row['mutation']
        check(inputs(source) == expected, 'unexpected mutation delta')
        try:
            messages = compile_batch(work, 'mutants', stats)
        except Failure as error:
            print('mutants:', error.kind, error, flush=True)
            for row in rows:
                row.update(status=error.kind, error=str(error))
            return
        check(inputs(source) == expected, 'unexpected source delta during build')
        for case, row in zip(CASES, rows, strict=True):
            try:
                artifact(work, 'mutants', case, row['build'], messages)
            except Failure as error:
                row.update(status=error.kind, error=str(error))
                print(case.key, error.kind, error, flush=True)
    finally:
        try:
            for path, old in undo.items():
                path.write_text(old)
            restored = inputs(source)
        except OSError as error:
            raise Failure('restore_error', f'errno {error.errno}') from None
        for case, row in zip(CASES, rows, strict=True):
            row['restored'] = restored.get(str(changed_file(case))) == clean[case.path]
        if restored != clean:
            raise Failure('restore_error', 'scratch workspace drift')


def compare(work, case, row, original):
    pair = {'original': {}, 'mutant': {}}
    row['pairs'].append(pair)
    base, mutant = work / f'before-{case.package}', work / case.key
    check(digest(base) == original and digest(mutant) == row['build']['binary'] != original,
          'identical or replaced executable')
    log = test(base, pair['original'], case)
    check(classify(log, pair['original'], case) == 'passed', 'exact original did not pass')
    log = test(mutant, pair['mutant'], case)
    status = classify(log, pair['mutant'], case, mutant=True)
    if status == 'passed':
        status = 'survived'
    if row.get('status', status) != status:
        raise Failure('unexpected_failure', 'inconsistent repeat')
    row['status'] = status


def run(work, report, threshold):
    preflight()
    original, baseline = prepare(work)
    clean = copies(work / 'source', baseline)
    report.update(source=fingerprint(original), scratch=fingerprint(clean), panel=PANEL_SHA,
                  modules={c.path: original[c.path] for c in CASES},
                  batches={},
                  test=['rp12j_meter', '$binary', *HARNESS, '--exact', '$test'])
    originals(work, 'before', report)
    rows = report['samples'] = [dict(id=c.key, test=c.test, build={}, pairs=[], restored=False)
                                for c in CASES]
    report['stage'] = 'mutants'
    stats = report['batches']['mutants'] = {}
    compile_mutants(work, clean, rows, stats)
    for iteration in range(3):
        report['stage'] = f'pair-{iteration + 1}'
        print(f'paired pass {iteration + 1}/3', flush=True)
        for case, row in zip(CASES, rows, strict=True):
            if 'error' in row:
                continue
            try:
                compare(work, case, row, report['before'][case.package]['build']['binary'])
            except Failure as error:
                row.update(status=error.kind, error=str(error))
                if error.kind == 'restore_error':
                    raise
            except OSError as error:
                row.update(status='environment', error=f'errno {error.errno}')
            print(case.key, row['status'], row.get('error', ''), flush=True)
    check(inputs(work / 'source') == clean, 'copy not restored')
    originals(work, 'after', report)
    report['stage'] = 'verdict'
    check(inputs(ROOT) == original and inputs(work / 'source') == clean, 'source changed')
    report['restored'] = True
    report['summary'] = verdict(rows, threshold)
    if stats.get('exit') != 0:
        report['summary']['passed'] = False
    if report['summary']['passed']:
        report['passes'] = [
            {side: {'ms': round(sum(row['pairs'][i][side]['ms'] for row in rows), 3),
                    'rss_kib': max(row['pairs'][i][side]['rss_kib'] for row in rows)}
             for side in ('original', 'mutant')} for i in range(3)]


def save(report, archive):
    rows = report.pop('samples', [])
    content = ''.join(json.dumps(item, separators=(',', ':')) + '\n' for item in [report, *rows])
    destinations = [HERE / '.run']
    if archive and report['summary']['passed']:
        destinations.append(HERE)
    for directory in destinations:
        directory.mkdir(exist_ok=True)
        with NamedTemporaryFile(mode='w', dir=directory, delete=False) as temp:
            temp.write(content)
        Path(temp.name).replace(directory / 'evidence.jsonl')


def interrupt(signum, frame):
    # Let execute() stop its process group and compile_mutants() restore the
    # cloned packages. A second TERM must not interrupt those finally blocks.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--min-score', type=float, default=95)
    parser.add_argument('--record', action='store_true', help='save sanitized JSONL in this directory')
    args = parser.parse_args()
    if not 95 <= args.min_score <= 100:
        parser.error('min-score must be in [95,100]')
    start = time.monotonic()
    sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
    report = dict(git=sha, threshold=args.min_score, restored=False, stage='preflight')
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGINT, interrupt)
    try:
        with TemporaryDirectory(prefix='.rp12j-', dir=HERE) as tmp:
            run(Path(tmp), report, args.min_score)
    except Failure as error:
        report['failure'] = dict(kind=error.kind, detail=str(error))
    except KeyboardInterrupt:
        report['failure'] = dict(kind='interrupted')
    except (OSError, ValueError) as error:
        # Never serialize command output, user-specific paths or environment.
        report['failure'] = dict(kind='environment', detail=type(error).__name__)
    if 'failure' in report:
        report['summary'] = dict(passed=False)
        print(f'FAIL {report["stage"]}: {report["failure"]}', file=sys.stderr)
    report['wall_ms'] = elapsed(start)
    print(json.dumps({k: report[k] for k in ('summary', 'passes', 'wall_ms') if k in report}))
    save(report, args.record)
    return 0 if report['summary']['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
