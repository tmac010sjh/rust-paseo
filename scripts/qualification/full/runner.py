"""Execute each module in a new interpreter with a framework-owned counter."""
from functools import partial
import os
from pathlib import Path
import re
import tempfile

from discover import FULL, node_declarations
from ledger import Evidence
from runtime import PY, bundle, decode, git, pristine


def unsupported_output(output):
    # Match declarations, not mentions in diagnostics or nested fixture data.
    for raw in output.splitlines():
        line = raw.strip()
        if re.match(rb'(?:unsupported|not\s+supported)(?:$|[\s:])', line, re.I):
            return True
        if not line.startswith(b'{'):
            continue
        try:
            data = decode(line)
        except (ValueError, RecursionError):
            continue
        if data.get('unsupported') or any(str(data.get(key)).lower() == 'unsupported'
                                          for key in ('status', 'verdict')):
            return True
    return False


def python_leaf(tree, path):
    with tempfile.TemporaryDirectory(dir=tree.base) as work:
        record = Path(work) / 'events'
        extra = {}
        if str(path).startswith('scripts/coverage95/'):
            extra = tree.rust_env()
            # Some hosts already have this exact compiler under stable.
            # Prefer the separately installed coverage toolchain when present.
            # Tools() still verifies the rustc commit and both LLVM versions.
            pinned = '1.100.1-' + os.uname().machine + '-unknown-linux-gnu'
            if (Path(extra['RUSTUP_HOME']) / 'toolchains' / pinned).is_dir():
                extra['RUSTUP_TOOLCHAIN'] = pinned
        elif str(path) == 'scripts/tests/test_workspace_artifacts.py':
            extra = tree.rust_env()
        if str(path).startswith('scripts/product_cases/extensions/'):
            # These suites only enable their live checks when the caller
            # supplies the candidate and its sibling Cargo fixtures.
            extra.update(RP13L_TEST_CLI=str(tree.binary), RP13L_ORDER_CLI=str(tree.binary),
                         RP13L_CONTROL_DIR=str(tree.debug), RP13L_PLACEMENT_DIR=str(tree.debug),
                         RP13L_STATUS_DIR=str(tree.debug))
        if str(path).startswith('scripts/restart_perf/'):
            extra.update(RESTART_TEST_CLI=str(tree.binary), RESTART_TEST_SHA256=bundle.sha256(tree.binary))
        cwd = tree.root
        if str(path) in ('tests/test_cutover_live.py', 'scripts/tests/test_parity_matrix.py'):
            # The controller permits only its own mkdtemp children directly
            # below /tmp. Directory search also treats the parent as data.
            extra['TMPDIR'] = '/tmp'
        if str(path) in ('scripts/tests/test_parity_matrix.py', 'scripts/qualification/load/test_package.py'):
            # Relocation edits Rust fixture sources. Both negative build
            # tests must see the unmodified commit before checking the queue.
            cwd = Path(work) / 'src'
            git(tree.root, 'clone', '-q', '--local', '--no-checkout', '--no-hardlinks', str(tree.root), str(cwd))
            git(cwd, 'checkout', '-q', '--detach', tree.sha)
            pristine(cwd, tree.sha)
            if str(path) == 'scripts/tests/test_parity_matrix.py':
                source = 'scripts/parity/matrix.py'
                (cwd / source).write_bytes((tree.root / source).read_bytes())
                (cwd / 'node_modules').symlink_to(tree.current)
                latest = cwd / 'target/upstream-ref/latest'
                latest.mkdir(parents=True)
                (latest / 'node_modules').symlink_to(tree.current)
        result = tree.run([*PY, FULL / 'python_leaf.py', tree.sha, cwd / path, tree.binary, record],
                          seconds=1200, extra=extra, cwd=cwd, capture=True, capture_stderr=True)
        if not record.is_file():
            return Evidence(result.returncode, 0, [], 'python_record_missing').with_process(result)
        try:
            data = decode(record.read_bytes())
            error = data.get('error', '')
            if error not in ('', 'missing_queue_fixture', 'missing_preview_fixture', 'missing_cross_fixture', 'restart_projection_mismatch'):
                return Evidence(result.returncode, 0, [], 'invalid_fixture_error').with_process(result)
            unsupported = unsupported_output(result.stdout) or unsupported_output(result.stderr)
            rejected = {name: 'python_body_not_run' for name in data['unexecuted']}
            return Evidence(result.returncode, data['count'], data['rows'], error,
                            rejected_cases=rejected,
                            pass_rejection='python_unsupported' if unsupported else '').with_process(result)
        except (ValueError, KeyError, AttributeError, TypeError):
            return Evidence(result.returncode, 0, [], 'python_record_invalid').with_process(result)


def node_leaf(tree, path):
    reporter = tree.root / FULL / 'reporter.mjs'
    rejected = {name: 'node_callback_unverified' for name, verified in node_declarations(tree.root / path)
                if not verified}
    result = tree.run(['node', '--test', '--test-reporter=' + str(reporter), path], seconds=600, capture=True)
    evidence = node_evidence(result)
    evidence.rejected_cases.update(rejected)
    return evidence


def node_evidence(result):
    try:
        records = [decode(line) for line in result.stdout.splitlines()]
    except ValueError:
        return Evidence(result.returncode, 0, [], 'node_event_invalid').with_process(result)
    if not records or not isinstance(records[-1], dict) or 'count' not in records[-1]:
        return Evidence(result.returncode, 0, [], 'node_summary_missing').with_process(result)
    summary = records.pop()
    rejection = ''
    if summary.get('consistent') is not True or type(summary.get('unsupportedOutput')) is not bool:
        rejection = 'node_summary_mismatch'
    elif summary['unsupportedOutput']:
        rejection = 'node_unsupported'
    return Evidence(result.returncode, summary['count'], records, pass_rejection=rejection).with_process(result)


def register_units(ledger, tree, units):
    for shard, ids in units.items():
        kind, path = shard.split(':', 1)
        action = {'python': python_leaf, 'node': node_leaf}[kind]
        ledger.add(shard, ids, partial(action, tree, path))
