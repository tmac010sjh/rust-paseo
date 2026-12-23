"""Verify LLVM branch sensitivity with real profiles before measuring any crate."""

import json
import os

from common import FLAGS, HERE, Tools, counts, require, run, workspace
from measure import parse_show

SOURCE = HERE / 'probe.rs'
CASES = {'choice': 'if/else', 'matching': 'match', 'question': '?', 'binding': 'if let',
         'looping': 'while', 'conjunction': '&&', 'disjunction': '||'}


def outcomes(tools, exe, profiles, label):
    merged = exe.parent / (label + '.profdata')
    tools.merge(profiles, merged)
    data = json.loads(run(tools.cov, 'export', exe, f'-instr-profile={merged}',
                          '--skip-functions', strict=True))['data']
    require(len(data) == len(data[0]['files']) == 1, 'wrong probe scope')
    file = data[0]['files'][0]
    require(file['filename'] == str(SOURCE), 'stale probe source')
    # A single-file `show` omits the filename. Bind it only after the
    # independent export above has verified the sole exact source path.
    view = run(tools.cov, 'show', '--show-branches=count', '--show-instantiations=false',
               '--use-color=false', exe, f'--instr-profile={merged}', strict=True)
    parsed = parse_show(f'{SOURCE}:\n{view}', HERE)[SOURCE]
    summary = file['summary']
    for metric, hits in [('lines', parsed.lines), ('branches', parsed.outcomes)]:
        require((sum(hits.values()), len(hits)) == (summary[metric]['covered'], summary[metric]['count']),
                f'probe {metric} mismatch between show and export')
    lines = SOURCE.read_text().splitlines()
    result = {}
    for fn, label in CASES.items():
        line, = [n for n, text in enumerate(lines, 1) if f'fn {fn}(' in text]
        sides = [v for b in file['branches'] if b[0] == line for v in b[4:6]]
        hits = [v for (n, _, _), v in parsed.outcomes.items() if n == line]
        result[label] = counts(sum(hits), len(hits))
        require(result[label] == counts(sum(n > 0 for n in sides), len(sides)),
                'probe outcome mismatch at ' + label)
    require(sum(c['total'] for c in result.values()) == file['summary']['branches']['count'],
            'unaccounted or folded probe branch')
    return result


def sensitivity(one, both):
    require(one == counts(1, 2) and both == counts(2, 2),
            'insensitive branch instrumentation: expected 1/2 -> 2/2')


def probe(tools, directory):
    result = {}
    for mode, flags in [('default', FLAGS[:1]), ('branch', FLAGS)]:
        exe = directory / mode
        env = dict(os.environ, RUSTC_BOOTSTRAP='coverage_probe')
        run(tools.rustc, '--crate-name', 'coverage_probe', '--edition=2024', SOURCE,
            *flags, '-o', exe, env=env, cwd=directory, strict=True)
        runs = []
        for label, args in [('one', []), ('both', ['other'])]:
            raw = directory / f'{mode}-{label}.profraw'
            require(not raw.exists(), 'stale probe data')
            pattern = str(raw) + ('%c' if mode == 'branch' else '')
            run(exe, *args, env={'LLVM_PROFILE_FILE': pattern}, cwd=directory, strict=True)
            runs.append(raw)
            result[f'{mode}_{label}'] = outcomes(tools, exe, runs, f'{mode}-{label}')
    sensitivity(result['branch_one']['if/else'], result['branch_both']['if/else'])
    result['unmapped_constructs'] = [label for label, value in result['branch_both'].items()
                                     if not value['total']]
    return result


if __name__ == '__main__':
    with workspace() as tmp:
        tools = Tools()
        print(json.dumps({'tools': tools.versions, 'probe': probe(tools, tmp)}, indent=2))
