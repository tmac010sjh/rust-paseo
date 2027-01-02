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
import web_evidence
from ledger import DeclarationMismatch
from runtime import ROOT, check, decode

FULL = Path('scripts/qualification/full')
SDK_TRACES = {'scripts/sdk_order/verify.mjs': str(FULL / 'sdk-order.json'),
              'scripts/sdk_inflight/verify.mjs': 'scripts/sdk_inflight/expected.json'}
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


def valid_digest(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def valid_pin(pin):
    # Validate the JSON shape before indexing.  JSON true and 1.0 compare equal
    # to integers in Python, so the type check must remain strict.
    return (isinstance(pin, list) and len(pin) == 2 and
            type(pin[0]) is int and pin[0] > 0 and valid_digest(pin[1]))


def matches_pin(pin, count, digest):
    return valid_pin(pin) and pin == [count, digest]


def check_declarations(file, ids, pin):
    check(ids and len(ids) == len(set(ids)), 'empty_or_duplicate_declarations')
    digest = signature(ids)
    if not matches_pin(pin, len(ids), digest):
        raise DeclarationMismatch(file, len(ids), digest)


def check_case_pins(cases, pins, reason):
    check(isinstance(cases, dict) and cases and isinstance(pins, dict) and cases.keys() == pins.keys() and
          all(isinstance(ids, list) and all(isinstance(name, str) and name for name in ids) and
              len(ids) == len(set(ids)) and matches_pin(pins[key], len(ids), signature(ids))
              for key, ids in cases.items()), reason)


def sdk_traces(root, files, sources, matrix):
    # Both scenarios use sdk_order/peer. Freeze the expected JSON before
    # relocating the SDK paths or giving any child access to the fixtures.
    required = {*SDK_TRACES, *SDK_TRACES.values(), 'scripts/sdk_order/peer.mjs',
                'scripts/sdk_order/replay.mjs', 'scripts/sdk_inflight/scenario.mjs'}
    check(required == sources.keys() and required.issubset(files), 'sdk_trace_source_drift')
    expected = {}
    for name in required:
        path = root / name
        check(not path.is_symlink() and path.is_file(), 'sdk_trace_source_drift')
        content = path.read_bytes()
        check(hashlib.sha256(content).hexdigest() == sources[name], 'sdk_trace_source_drift')
        if name in SDK_TRACES.values():
            expected[name] = signature(decode(content))
    actual = {p for p, variants in matrix.items() if any(v['proof'] == 'sdk-trace' for v in variants)}
    check(actual == SDK_TRACES.keys(), 'sdk_trace_matrix_drift')
    for path, fixture in SDK_TRACES.items():
        check(matrix[path] == [dict(id='default', args=[], proof='sdk-trace')], 'sdk_trace_matrix_drift')
        matrix[path] = [dict(matrix[path][0], trace_sha256=expected[fixture])]


def paths(root, files):
    return {file for file in files if Path(file).suffix.lower() in SCRIPT or
            Path(file).name == '_rust-paseo' or (not Path(file).suffix and (root / file).read_bytes().startswith(b'#!'))}


def read_inventory(root):
    review = decode((root / FULL / 'inventory.json').read_bytes())
    check(isinstance(review, dict), 'invalid_inventory')
    return review


def discover_units(root, files, groups):
    """Audit every registered unit without importing or executing its source."""
    tracked_files = set(files)
    units = {}
    for kind, reader in [('python', python_ids), ('node', node_ids)]:
        for file, pin in groups[kind].items():
            path = root / file
            check(file in tracked_files and not path.is_symlink() and path.is_file(), 'unreviewed_or_missing_path')
            ids = reader(path)
            check_declarations(file, ids, pin)
            units[kind + ':' + file] = ids
    return units


def discover_scripts(root, files, review):
    """Audit tracked scripts and static declarations without executing any scenario code."""
    groups = review.get('groups')
    expected = {'python', 'node', 'scenarios', 'manual', 'helpers', 'aggregate'}
    check(isinstance(groups, dict) and groups.keys() == expected, 'unknown_group')
    check(isinstance(groups['helpers'], list) and all(isinstance(p, str) for p in groups['helpers']) and
          all(isinstance(groups[k], dict) for k in expected - {'helpers'}), 'invalid_group')
    listed = [key for group in groups.values() for key in group]
    check(len(listed) == len(set(listed)), 'duplicate_path')
    check(set(listed) == paths(root, files), 'unreviewed_or_missing_path')
    for category in ('manual', 'aggregate'):
        check(all(groups[category].values()), 'missing_owner')
    diagnostic = review.get('manual_python')
    check(isinstance(diagnostic, dict) and diagnostic.keys() <= groups['manual'].keys() and
          all(diagnostic.values()), 'missing_diagnostic_owner')
    units = discover_units(root, files, groups)
    for file in sorted(set(listed) - set(groups['python']) - set(groups['node'])):
        path = root / file
        check(not path.is_symlink() and path.is_file(), 'unreviewed_or_missing_path')
        if file.endswith(('.py', '.pyw')):
            check(python_ids(path) == diagnostic.get(file, NON_TEST_FUNCTIONS.get(file, [])),
                  'unclassified_python_tests')
        elif file.endswith(('.js', '.mjs', '.ts', '.cjs', '.mts', '.cts', '.tsx', '.jsx')):
            check('node:test' not in path.read_text(), 'unclassified_node_tests')
    check(all(groups.values()), 'empty_category')
    return groups, units, check_scenario_inventory(root, review)


def check_scenario_inventory(root, review):
    matrix = review['groups']['scenarios']
    check(all(isinstance(a, list) and a for a in matrix.values()), 'missing_matrix')
    check(review.get('matrix_sha256') == signature(matrix), 'unreviewed_scenario_matrix')
    checks = interop.declared(root)
    interop.require_modes(matrix.get(interop.ENTRY), checks)
    check_case_pins({k: sorted(v) for k, v in checks.items()}, review.get('interop_checks'),
                    'unreviewed_interop_checks')
    # Bind each path to its reviewed count and digest without running drivers.
    # discover() still checks the ordered IDs from the isolated enumerator.
    matrix_paths = set()
    for path, variants in matrix.items():
        for v in variants:
            check(isinstance(v, dict) and isinstance(v.get('id'), str) and v['id'] and
                  isinstance(v.get('proof'), str) and v['proof'] and isinstance(v.get('args'), list) and
                  all(isinstance(arg, str) for arg in v['args']), 'invalid_scenario')
            check(not v['proof'].startswith('marker:'), 'unverified_scenario_marker')
            check('case_ids' not in v, 'embedded_case_override')
            if v['proof'] == 'matrix':
                check(len(variants) == 1, 'matrix_cases_invalid')
                matrix_paths.add(path)
        check(len({v['id'] for v in variants}) == len(variants), 'duplicate_scenario_id')
    pins = review.get('matrix_cases')
    check(matrix_paths and isinstance(pins, dict) and pins.keys() == matrix_paths and
          all(valid_pin(pin) for pin in pins.values()) and review.get('matrix_cases_sha256') == signature(pins),
          'unreviewed_matrix_cases')
    # Focused tests may run after fixture relocation. Leave byte comparison
    # to matrices.declared(), which runs before relocation.
    sources = review.get('matrix_sources')
    check(isinstance(sources, dict) and sources.keys() == set(matrices.SOURCES) and
          all(valid_digest(digest) for digest in sources.values()), 'matrix_source_drift')
    return checks


def discover(root=ROOT):
    files = tracked(root)
    review = read_inventory(root)
    groups, units, checks = discover_scripts(root, files, review)
    groups = dict(groups, scenarios=groups['scenarios'].copy())
    decl, ignores = rust_inventory(root, files)
    check(ignores == review['ignored'] and set(ignores) == set(review['owners']), 'unreviewed_ignore')
    check(signature(decl) == review['rust_declarations'], 'unreviewed_rust_sources')
    matrix = groups['scenarios']
    host_operator.declared(root, files, review['host_operator_sources'], matrix)
    sdk_traces(root, files, review['sdk_trace_sources'], matrix)
    web_evidence.declared(root, review['web_sources'], matrix)
    line_cases.declared(root, review['line_sources'], matrix)
    expanded = matrices.declared(root, review['matrix_sources'])
    check_case_pins(expanded, review.get('matrix_cases'), 'unreviewed_matrix_cases')
    for path, ids in expanded.items():
        matrix[path] = [dict(matrix[path][0], case_ids=ids)]
    journeys = sum(map(len, matrix.values()))
    scenarios = journeys + sum(len(ids) - 1 for ids in checks.values())
    scenarios += sum(len(v['case_ids']) - 1 for group in matrix.values() for v in group if 'case_ids' in v)
    owners = dict(review['owners'].values())
    check(len(owners) == len(ignores) and all(k and v for k, v in owners.items()), 'missing_ignore_owner')
    return dict(groups=groups, units=units, owners=owners, files=files, interop=checks,
                summary=dict(paths=sum(map(len, groups.values())), rust_sources=len(decl), ignored=len(ignores),
                             groups={k: len(v) for k, v in groups.items()},
                             unit_cases=sum(map(len, units.values())), scenario_cases=scenarios,
                             scenario_journeys=journeys,
                             inventory_sha256=signature(review)))


if __name__ == '__main__':
    import json
    data = discover()
    print(json.dumps({'summary': data['summary'], 'units': data['units'],
                      'scenarios': data['groups']['scenarios']}, sort_keys=True))
