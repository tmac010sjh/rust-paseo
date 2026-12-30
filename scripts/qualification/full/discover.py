"""Read the review ledger and independently inventory all tracked source paths."""
import ast
import hashlib
from pathlib import Path
import re
import subprocess

import host_operator
import interop
import line_cases
import matrices
from runtime import ROOT, check, decode

FULL = Path('scripts/qualification/full')
SCRIPT = {'.py', '.pyw', '.js', '.ts', '.cjs', '.mjs', '.mts', '.cts', '.tsx', '.sh', '.bash', '.jsx', '.fish', '.zsh'}
NON_TEST_FUNCTIONS = {'scripts/coverage95/execute.py': ['test_package'],
                      'scripts/invariant_mutation/batch.py': ['test_file'],
                      'scripts/invariant_mutation/panel.py': ['Case.test_path']}


def tracked(root):
    data = subprocess.check_output(['git', 'ls-files', '-z'], cwd=root)
    return sorted(p.decode() for p in data.split(b'\0') if p)


def python_ids(path):
    tree = ast.parse(path.read_bytes())
    defs = (ast.FunctionDef, ast.AsyncFunctionDef)
    ids = []
    for cls in tree.body:
        if not isinstance(cls, ast.ClassDef):
            continue
        methods = list(cls.body)
        # Require the process-scope tests on qualifying hosts. A missing
        # runtime capability must fail reconciliation rather than shrink it.
        for node in cls.body:
            if (isinstance(node, ast.If) and isinstance(node.test, ast.Name)
                    and node.test.id == 'PROCESS_CHECKS'):
                methods.extend(node.body)
        ids.extend(f'{cls.name}.{fn.name}' for fn in methods
                   if isinstance(fn, defs) and fn.name.startswith('test'))
    ids += [fn.name for fn in tree.body if isinstance(fn, defs) and fn.name.startswith('test_')]
    if path.name == 'test_parity_lists.py':
        # Lines 29 and 51 are identical. Give both declarations a real unittest invocation.
        duplicate = 'DesignTests.test_age_is_volatile_but_not_presence'
        if ids.count(duplicate) == 2:
            ids[ids.index(duplicate)] += '_first'
    return sorted(ids)


def lifecycle_ids(before, token):
    # Only expand the two literal loop forms used by the SDK lifecycle tests.
    # sdk_rename computes its skip flag between the loop and the declaration.
    loop = re.search(r"^for \(const (mode|interrupt) of \[([^\]\n]+)\]\) \{\n"
                     r"(?:  const skip = [^;\n]+;\n)?\Z", before, re.M)
    title = re.fullmatch(r"`([^`$\\]*)\$\{([^{}]+)\}`", token)
    check(loop and title, 'unregistered_node_title')
    variable, values = loop.groups()
    prefix, expression = title.groups()
    if variable == 'mode':
        check(expression == 'mode' and re.fullmatch(r"'[a-z-]+'(?:,\s*'[a-z-]+')*", values),
              'unregistered_node_modes')
        labels = re.findall(r"'([a-z-]+)'", values)
    else:
        branches = re.fullmatch(r"interrupt \? '([A-Za-z ]+)' : '([A-Za-z ]+)'", expression)
        check(values == 'true, false' and branches, 'unregistered_node_modes')
        labels = branches.groups()
    return [prefix + label for label in labels]


# Node counts a test with only options as a pass, and never iterates a
# generator callback. Recognize the reviewed inline forms independently of
# the event stream. An unknown form still contributes its ID to the plan.
NODE_TITLE = re.compile(r"""(?:'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|`[^`\n]*`)(?=\s*[,)])""")
NODE_OPTIONS = re.compile(r'\s*,\s*\{[^{};\n]*\}')
NODE_CALLBACK = re.compile(r'\s*,\s*(?:async\s+)?'
                           r'(?:function(?:\s+[\w$]+)?\s*\(|(?:[\w$]+|\(\s*[\w$]*\s*\))\s*=>)')
BOUNDED_TEST = 'const boundedTest = (name, operation) => test(name, { timeout: 10000 }, operation);'


def node_declarations(path):
    source = path.read_text()
    forwards = BOUNDED_TEST in source.splitlines()
    for call in re.finditer(r'(?m)^\s*(test|boundedTest|it)(?:\.\w+)?\(\s*', source):
        title = NODE_TITLE.match(source, call.end())
        check(title, 'unregistered_node_title')
        if title[0].startswith('`'):
            names = lifecycle_ids(source[:call.start()], title[0])
        else:
            names = [ast.literal_eval(title[0])]
        bounded = call[1] == 'boundedTest'
        start = title.end()
        if not bounded and (options := NODE_OPTIONS.match(source, start)):
            start = options.end()
        verified = (not bounded or forwards) and NODE_CALLBACK.match(source, start) is not None
        for name in names:
            yield name, verified


def node_ids(path):
    return sorted(name for name, _ in node_declarations(path))


def rust_inventory(root, files):
    declarations, ignores = [], {}
    for file in files:
        if not file.endswith('.rs'):
            continue
        src = (root / file).read_text()
        # This index catches new, removed and unreferenced source files. Native
        # libtest lists provide the module-qualified names, including macros.
        tests = re.findall(r'#\s*\[\s*(?:\w+::)*test\b[^]]*\]\s*'
                           r'(?:(?:#\s*\[[^]]*\]|//[^\n]*)\s*)*(?:async\s+)?fn\s+(\w+)', src)
        declarations.append((file, sorted(tests)))
        matched = re.findall(r'#\s*\[\s*ignore\s*=\s*"([^"\n]+)"\s*\]\s*(?:async\s+)?fn\s+(\w+)', src)
        check(len(matched) == len(re.findall(r'#\s*\[\s*ignore\b', src)), 'unexplained_ignore')
        conditional = re.findall(r'#\s*\[\s*cfg_attr\s*\(([^]]*\bignore\b[^]]*)\)\s*\]', src)
        check(not conditional, 'unexplained_ignore')
        for reason, name in matched:
            key = file + '#' + name
            check(key not in ignores, 'duplicate_ignore')
            ignores[key] = reason
    return declarations, ignores


def signature(values):
    import json
    return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()


def paths(root, files):
    return {file for file in files if Path(file).suffix.lower() in SCRIPT or
            Path(file).name == '_rust-paseo' or (not Path(file).suffix and (root / file).read_bytes().startswith(b'#!'))}


def discover(root=ROOT):
    files = tracked(root)
    review = decode((root / FULL / 'inventory.json').read_bytes())
    groups = dict(review['groups'], scenarios=review['groups']['scenarios'].copy())
    listed = [key for group in groups.values() for key in group]
    check(len(listed) == len(set(listed)), 'duplicate_path')
    check(set(listed) == paths(root, files), 'unreviewed_or_missing_path')
    check(set(groups) == {'python', 'node', 'scenarios', 'manual', 'helpers', 'aggregate'}, 'unknown_group')
    for category in ('manual', 'aggregate'):
        check(all(groups[category].values()), 'missing_owner')
    diagnostic = review['manual_python']
    check(diagnostic.keys() <= groups['manual'].keys() and all(diagnostic.values()), 'missing_diagnostic_owner')
    units = {}
    for kind, reader in [('python', python_ids), ('node', node_ids)]:
        for file, pin in groups[kind].items():
            ids = reader(root / file)
            check(ids and len(ids) == len(set(ids)), 'empty_or_duplicate_declarations')
            check(pin == [len(ids), signature(ids)], 'unreviewed_declarations')
            units[kind + ':' + file] = ids
    for file in set(listed) - set(groups['python']) - set(groups['node']):
        src = (root / file).read_text()
        if file.endswith(('.py', '.pyw')):
            check(python_ids(root / file) == diagnostic.get(file, NON_TEST_FUNCTIONS.get(file, [])),
                  'unclassified_python_tests')
        elif file.endswith(('.js', '.mjs', '.ts', '.cjs', '.mts', '.cts', '.tsx', '.jsx')):
            check('node:test' not in src, 'unclassified_node_tests')
    decl, ignores = rust_inventory(root, files)
    check(ignores == review['ignored'] and set(ignores) == set(review['owners']), 'unreviewed_ignore')
    check(signature(decl) == review['rust_declarations'], 'unreviewed_rust_sources')
    check(all(groups[k] for k in groups), 'empty_category')
    check(all(isinstance(a, list) and a for a in groups['scenarios'].values()), 'missing_matrix')
    matrix = groups['scenarios']
    check(review['matrix_sha256'] == signature(matrix), 'unreviewed_scenario_matrix')
    for variants in matrix.values():
        check(len({v['id'] for v in variants}) == len(variants), 'duplicate_scenario_id')
        check(all('case_ids' not in v for v in variants), 'embedded_case_override')
    host_operator.declared(root, files, review['host_operator_sources'], matrix)
    line_cases.declared(root, review['line_sources'], matrix)
    expanded = matrices.declared(root, review['matrix_sources'])
    check({p: [len(ids), signature(ids)] for p, ids in expanded.items()} == review['matrix_cases'],
          'unreviewed_matrix_cases')
    for path, ids in expanded.items():
        check(len(matrix[path]) == 1 and ids and len(set(ids)) == len(ids), 'matrix_cases_invalid')
        check(matrix[path][0]['proof'] == 'matrix', 'matrix_proof_required')
        matrix[path] = [dict(matrix[path][0], case_ids=ids)]
    checks = interop.declared(root)
    check({k: [len(v), signature(sorted(v))] for k, v in checks.items()} == review['interop_checks'] and
          all(len(v) == len(set(v)) for v in checks.values()), 'unreviewed_interop_checks')
    variants = matrix[interop.ENTRY]
    check({v['id'] for v in variants} == checks.keys() - {'oracle'} and
          all(v['proof'] == 'interop' for v in variants), 'missing_interop_mode')
    journeys = sum(map(len, matrix.values()))
    scenarios = journeys + sum(len(checks[v['id']]) - 1 for v in variants)
    scenarios += sum(len(v['case_ids']) - 1 for group in matrix.values() for v in group if 'case_ids' in v)
    owners = dict(review['owners'].values())
    check(len(owners) == len(ignores) and all(k and v for k, v in owners.items()), 'missing_ignore_owner')
    return dict(groups=groups, units=units, owners=owners, files=files, interop=checks,
                summary=dict(paths=len(listed), rust_sources=len(decl), ignored=len(ignores),
                             groups={k: len(v) for k, v in groups.items()},
                             unit_cases=sum(map(len, units.values())), scenario_cases=scenarios,
                             scenario_journeys=journeys,
                             inventory_sha256=signature(review)))


if __name__ == '__main__':
    import json
    data = discover()
    print(json.dumps({'summary': data['summary'], 'units': data['units'],
                      'scenarios': data['groups']['scenarios']}, sort_keys=True))
