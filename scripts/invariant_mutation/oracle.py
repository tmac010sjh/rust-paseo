"""Fail-closed libtest oracle. Neither an exit code nor a panic alone is a kill."""

from collections import Counter
from pathlib import Path
import re

from batch import test_file
from panel import CASES
from runner import Failure, ROOT, check, digest

PANEL_SHA = '533ab95b3c6594bde0e3813bb078b107ad67e5decc29f5efa7d0512a4e28a87f'
STATUSES = ('killed', 'survived', 'equivalent', 'compile_error', 'timeout', 'environment',
            'unexpected_failure', 'missed', 'restore_error')


def suite(case):
    return sorted({c.test for c in CASES if c.package == case.package})


def assertion_line(case):
    source = (ROOT / case.test_path).read_text()
    marker = f'"INV:{case.key}"'
    check(source.count(marker) == 1, f'{case.key}: missing or duplicated assertion')
    start = source.rfind('assert_eq!(', 0, source.index(marker))
    check(start >= 0, f'{case.key}: no assert_eq! for marker')
    return source.count('\n', 0, start) + 1


def preflight():
    check(digest(Path(__file__).with_name('panel.py')) == PANEL_SHA, 'panel changed')
    check(Counter(c.key for c in CASES) == Counter(f'{k}{i}' for k in 'ACDPR' for i in range(1, 6)),
          'missing or duplicated critical case')
    check(len({(c.path, c.old) for c in CASES}) == len(CASES), 'duplicated site')
    for c in CASES:
        check((ROOT / c.path).read_text().count(c.old) == 1 and c.old != c.new,
              f'{c.key}: anchor not unique or no-op')
        assertion_line(c)


def classify(log, stats, case, full=False, mutant=False):
    names = suite(case) if full else [case.test]
    total = len(names)
    filtered = len(suite(case)) - total
    results = re.findall(r'^test (\w+) \.\.\. (\w+)$', log, re.M)
    if sorted(name for name, _ in results) != names or log.count('test result:') != 1:
        raise Failure('missed', 'wrong set of executed tests')
    tail = f'0 ignored; 0 measured; {filtered} filtered out;'
    if (stats['exit'] == 0 and all(status == 'ok' for _, status in results)
            and f'test result: ok. {total} passed; 0 failed; {tail}' in log
            and 'panicked at' not in log and 'INV:' not in log):
        return 'passed'
    if mutant and not full and stats['exit'] == 101 and results == [(case.test, 'FAILED')]:
        marker = (f'assertion `left == right` failed: INV:{case.key}\n'
                  f'  left: {case.observed}\n right: {case.expected}\n')
        # The harness prints the exact integration-test source location. Do not
        # accept another panic that quotes the marker, a backtrace or another test.
        site = re.search(rf"^thread '{case.test}'(?: \(\d+\))? panicked at "
                         rf"{re.escape(str(test_file(case, True)))}:(\d+):\d+:\n{re.escape(marker)}", log, re.M)
        if (site and int(site[1]) == assertion_line(case)
                and log.count('panicked at') == log.count('INV:') == 1
                and f'test result: FAILED. 0 passed; 1 failed; {tail}' in log):
            stats.update(line=int(site[1]), left=case.observed, right=case.expected)
            return 'killed'
    raise Failure('unexpected_failure', f'wrong panic or exit {stats["exit"]}')


def verdict(rows, threshold):
    check([row['id'] for row in rows] == [case.key for case in CASES], 'incomplete panel')
    counts = Counter({key: 0 for key in STATUSES})
    for case, row in zip(CASES, rows, strict=True):
        status = row['status']
        check(status in STATUSES and status != 'equivalent', 'unreviewed classification')
        if status in ('killed', 'survived'):
            check(row['restored'] and row['build']['exit'] == 0 and len(row['pairs']) == 3,
                  f'{case.key}: missing build, measurement or restoration')
            for pair in row['pairs']:
                result = pair['mutant']
                check(pair['original']['exit'] == 0, 'original failed')
                if status == 'killed':
                    check(result['exit'] == 101 and result['left'] == case.observed
                          and result['right'] == case.expected and result['line'] == assertion_line(case),
                          'kill lacks counterexample')
                else:
                    check(result['exit'] == 0, 'invalid survivor')
        counts[status] += 1
    effective = counts['killed'] + counts['survived']
    score = 100 * counts['killed'] / effective if effective else 0
    return dict(counts=dict(counts), effective=effective, score=score,
                remaining=[row['id'] for row in rows if row['status'] != 'killed'],
                passed=effective == len(CASES) and effective >= 20 and score >= threshold
                and counts['survived'] == 0)
