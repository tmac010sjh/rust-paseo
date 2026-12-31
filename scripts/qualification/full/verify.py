#!/usr/bin/env python3
"""Exercise the release adapters and rejection paths, never issue release evidence."""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import replace
from functools import partial
from pathlib import Path
import json
import os
import subprocess
import sys
import tempfile

from adapt import async_replay
import browser
import host_operator
import interop
import line_cases
import matrices
from discover import FULL, discover, node_declarations, node_ids, python_ids, rust_inventory
from ledger import Evidence, Ledger, error_fields
from product import extension_ids, register_products, review_history
from python_leaf import public_fixture
from run import check_registration, install, prepare, require_cases
from runner import node_leaf, python_leaf, register_units
from runtime import (CAT, CLI_CRASH, FOLDER_COPY, FOLDER_IMPORTERS, FOLDER_TREE, PY, RESTART_TEMP_DIRS, ROOT,
                     SmokeError, bundle, cargo_diagnostic, cargo_location, check, checkout, decode,
                     folder_import, git, lifecycle_owners, pristine, restart_tempdirs, sdk_interrupt, tool)
from rust import (DOC_EVENT, FORMAT, LOAD_CASE, LOAD_GUARD, LOAD_SHARD, PROGRESS_SHARD, auth_profile,
                  binaries, cargo_lists, check_lists, check_load_lists, check_sources, doc_command,
                  doc_id, fixture_jobs, list_artifacts, listed, native_evidence, observed, pin,
                  probe_libraries, publish_libraries, register_docs, register_target, register_targets,
                  require_registered, scope_args, sdk_example, take_pinned)
from scenarios import failure_reason, proof, register_scenarios


def reject(code, action):
    try:
        action()
    except SmokeError as error:
        if str(error) == code:
            return
        raise
    raise SmokeError('negative_control_accepted')


def drift_controls(tree):
    root = tree.root
    # This diagnostic needs the Node runtime but no installed packages.
    key = line_cases.QUEUE_SHARD + '#reconnect'
    queue = prepare(tree, {}, key)
    check(not any(p.exists() for p in (tree.current, tree.legacy, tree.tools)), 'queue_replay_installed_modules')
    ledger = Ledger(key)
    register_scenarios(tree, ledger, queue['groups']['scenarios'])
    check_registration(queue, ledger)
    check(not ledger.errors and ledger.plan == {line_cases.QUEUE_SHARD: (key,)}, 'wrong_queue_registration')
    reject('unknown_id', lambda: prepare(tree, {}, line_cases.QUEUE_SHARD + '#unknown'))
    for path, (_, methods) in CLI_CRASH.items():
        original = (root / path).read_bytes()
        adapted = lifecycle_owners(path, original)
        check(adapted.count(b'    reap();') == len(methods), 'missing_crash_check')
        for drift in (original + b'// drift', adapted):
            reject('cli_crash_fixture_drift', lambda: lifecycle_owners(path, drift))
    shared = root / FOLDER_TREE
    original = shared.read_bytes()
    try:
        for invalid in (original.replace(b'const baseline =', b'const changed ='), original + original):
            shared.write_bytes(invalid)
            reject('folder_baseline_drift', lambda: tree.relocate({FOLDER_TREE}))
    finally:
        shared.write_bytes(original)
    for path in FOLDER_IMPORTERS:
        source = (root / path).read_bytes()
        for invalid in (source + source, folder_import(source)):
            reject('folder_import_drift', lambda: folder_import(invalid))
    # Change only the source declarations. No npm install or driver launch
    # should be necessary to detect even a same-count substitution.
    for sdk, old, new, failure in [
        ('merge_base', "'side-drift']", "'side-drift', 'extra']", 'unreviewed_declarations'),
        ('rename', "'early-exit',", "'extra',", 'unreviewed_declarations'),
        ('trees', "'timeout', 'interrupt']", "'timeout']", 'unreviewed_declarations'),
        ('trees', "'timeout', 'interrupt']", "'timeout', 'timeout']", 'empty_or_duplicate_declarations'),
        ('merge_base', "'side-drift']", "chooseMode()]", 'unregistered_node_modes'),
        ('trees', '${mode}`', '${mode} extra`', 'unregistered_node_title'),
        ('folder', '[true, false]', '[true, true]', 'unregistered_node_modes'),
        ('folder', "'a stalled daemon'", "'another daemon'", 'unreviewed_declarations'),
    ]:
        src = root / f'scripts/sdk_{sdk}/lifecycle.test.mjs'
        original = src.read_text()
        check(original.count(old) == 1, 'lifecycle_fixture_drift')
        try:
            src.write_text(original.replace(old, new))
            reject(failure, lambda: discover(root))
        finally:
            src.write_text(original)
    for sdk, failure, anchor, readiness in [
        ('merge_base', 'merge_interrupt_drift', b'mkdirSync(dir);', b'await children(child, marker)'),
        ('trees', 'trees_interrupt_drift', b'const original = add(', b'!root || !existsSync('),
    ]:
        for name, marker in [('lifecycle.test.mjs', b"child.kill('SIGTERM');"),
                             ('lifecycle.test.mjs', readiness),
                             ('verify.mjs', b'worker = launch('), ('git.mjs', anchor)]:
            path = f'scripts/sdk_{sdk}/{name}'
            original = (root / path).read_bytes()
            # Never silently move or duplicate the interrupt.
            adapted = sdk_interrupt(path, original)
            for invalid in (original.replace(marker, b''), original + original, adapted):
                reject(failure, lambda: sdk_interrupt(path, invalid))
    added = root / 'tests/new-entry.mjs'
    added.write_text("throw Error('must not launch unknown drivers')\n")
    git(root, 'add', '-f', str(added))
    reject('unreviewed_or_missing_path', lambda: discover(root))
    git(root, 'rm', '-q', '-f', str(added))
    for path, change, failure in [
        ('scripts/qualification/full/reporter.mjs', b"\nimport test from 'node:test';\ntest('new', () => {});\n",
         'unclassified_node_tests'),
        ('tests/node_compat/relay.mjs', b"\ncheck(report, 'new-check', () => {});\n", 'unreviewed_interop_checks'),
        (host_operator.PROBE, b'\n// new mode\n', 'host_operator_source_drift'),
        (line_cases.QUEUE, b'\n// changed journey\n', 'line_source_drift'),
        ('scripts/ws_fragments/verify.py', b'\nprint(\"PASS new\")\n', 'line_source_drift'),
        ('scripts/io_recovery/matrix.py', b'\nraise RuntimeError("must not import")\n', 'matrix_source_drift'),
        (matrices.PEER, b'\nCASES.clear()\n', 'matrix_source_drift'),
        (matrices.RECOVERY, b'\nBASELINES.clear()\n', 'matrix_source_drift'),
        ('scripts/metrics_series/test_series.py', b'\ndef test_new(): pass\n', 'unreviewed_declarations'),
        ('scripts/restart_perf/test_profile_reads.py', b'\ndef test_extra(): pass\n', 'unclassified_python_tests'),
        ('crates/paseo-relay/tests/channels.rs', b'\n#[test]\nfn extra() {}\n', 'unreviewed_rust_sources'),
        ('crates/paseo-relay/tests/channels.rs', b'\n#[test]\n#[ignore]\nfn extra() {}\n', 'unexplained_ignore'),
    ]:
        src = root / path
        original = src.read_bytes()
        try:
            src.write_bytes(original + change)
            reject(failure, lambda: discover(root))
        finally:
            src.write_bytes(original)
    pristine(root, tree.sha)


def negative_processes(tree):
    # Real subprocesses. An independently parsed method can be omitted by load_tests.
    sample = tree.base / 'omission.py'
    source = ('import unittest\nclass Probe(unittest.TestCase):\n'
              '    def test_a(self): pass\n    def test_b(self): pass\n')
    sample.write_text(source)
    ids = python_ids(sample)
    hook = '\ndef load_tests(loader, tests, pattern):\n    return unittest.TestSuite([{}])\n'
    action = partial(python_leaf, tree, sample)
    secret = 'UNTRUSTED_DIAGNOSTIC_MARKER'

    def rejected(names, job, code, count, rc):
        ledger = Ledger()
        ledger.add('probe', names, job)
        data = {}
        ledger.execute(data)
        row, = data['shards']
        check(not data['ok'] and data['first_failure']['reason'] == code and
              row['executed'] == count and row['exit_code'] == rc and secret not in json.dumps(data),
              'invalid_negative_evidence')

    for body, count, code in [("Probe('test_a')", 1, 'missing_id'), ('', 0, 'invalid_count'),
                              ("Probe('test_a'), Probe('test_a')", 2, 'duplicate_id')]:
        sample.write_text(source + hook.format(body))
        rejected(ids, action, code, count, 0)
    sample.write_text(source.replace('pass', f'raise AssertionError("{secret}")', 1))
    rejected(ids, action, 'process_exit', 2, 1)
    sample.write_text('import os\nos._exit(23)\n' + source)
    rejected(ids, action, 'python_record_missing', 0, 23)
    for bad in (True, -1, secret, [secret]):
        rejected(ids, lambda: Evidence(0, bad, []), 'invalid_count', 0, 0)
    rejected(ids, lambda: Evidence(17, 1, [([secret], 'failed')]), 'invalid_events', 1, 17)
    ledger = Ledger()
    ledger.add('probe', ids, action)
    ledger.jobs.clear()
    data = {}
    ledger.execute(data)
    check(not data['ok'] and data['first_failure']['reason'] == 'missing_shard' and data['failed'] == 2,
          'lost_job_accepted')
    node = tree.base / 'empty.test.mjs'
    node.write_text("import test from 'node:test'; test.skip('real', () => {});\n")
    rejected(['real'], partial(node_leaf, tree, node), 'not_passed', 1, 0)
    node.write_text(f"console.log('unsupported {secret}')\n")
    rejected(['real'], partial(node_leaf, tree, node), 'unexpected_id', 1, 0)
    check(not proof(b'{"status":"unsupported","compatible":true}', 'sdk') and
          not proof(b'{"ok":true,"executed":0}', 'ok=true') and
          not proof(b'{"compatible":true,"comparisons":0}', 'sdk-file'), 'placeholder_accepted')
    for output, expected in [(b'unsupported', 'scenario_unsupported'),
                             (b'{"compatible":false,"verdict":"unsupported"}', 'scenario_unsupported'),
                             (b'{"compatible":true,"status":"mismatch"}', 'scenario_incompatible'),
                             (b'{"compatible":false,"verdict":"partial"}', 'scenario_partial'),
                             (b'{"passed":false}', 'scenario_failed')]:
        check(not proof(output, 'sdk') and failure_reason(0, output) == expected, 'scenario_reason_lost')
    check(failure_reason(23, secret.encode()) == 'scenario_exit' and
          failure_reason(0, b'') == 'scenario_evidence_missing', 'invalid_failure_reason')
    for fields in (dict(total=3, executed=2), dict(executed=True), dict(failed=1), dict(executed=-1),
                   dict(cases='0'), dict(status='UNSUPPORTED'), dict(verification_complete=False)):
        sample_output = b'PASS journey\n' + json.dumps(dict(ok=True, **fields)).encode()
        for key in ('ok=true', 'marker:PASS journey'):
            check(not proof(sample_output, key), 'invalid_scenario_evidence')

    # Exercise the bounded drain with real children, including an unrelated
    # non-zero exit and a child that is still alive after the grace period.
    probe = '''
import os, signal, sys, time
from python_leaf import drain_watchdog
pid = os.fork()
if not pid:
    if sys.argv[1] == 'killed':
        os.kill(os.getpid(), signal.SIGKILL)
    if sys.argv[1] == 'live':
        time.sleep(10)
    os._exit(23)
try:
    drain_watchdog()
except RuntimeError as error:
    print(str(error))
finally:
    if sys.argv[1] == 'live':
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
'''
    for mode, message in [('killed', b''), ('error', b'unexpected_watchdog_exit'),
                          ('live', b'watchdog_child_alive')]:
        result = tree.run([*PY, '-c', probe, mode], cwd=tree.root / FULL, seconds=15)
        check(result.returncode == 0 and result.stdout.strip() == message, 'watchdog_control_failed')


PYTHON_FIXTURES = {
    'python:scripts/tests/test_release_cross_build.py': ('scripts/qualification/support/cross_build.py',
                                                        'missing_cross_fixture'),
    'python:scripts/tests/test_auto_deploy_preview.py': ('scripts/qualification/support/auto_deploy_preview.py',
                                                        'missing_preview_fixture'),
    'python:scripts/tests/test_acceptance_r110.py': ('scripts/qualification/support/cargo_queue.py', 'missing_queue_fixture'),
    'python:scripts/tests/test_workspace_artifacts.py': ('scripts/qualification/support/cargo_queue.py', 'missing_queue_fixture'),
}


def check_missing_fixture(data, shard, ids, reason):
    status = 'AcceptanceQueueTests.test_missing_or_malformed_stage_is_not_success'
    expected = int(shard == 'python:scripts/tests/test_acceptance_r110.py')
    cases = {shard + '#' + name: 'passed' if expected and name == status else 'failed' for name in ids}
    first = next(key for key, outcome in cases.items() if outcome == 'failed')
    row, = data['shards']
    check(not data['ok'] and data['errors'] == [dict(shard=shard, case_id=first, reason=reason)]
          and row['cases'] == cases and row['exit_code'] == 2 and data['skipped'] == 0
          and row['events'] == data['executed'] == data['passed'] == expected
          and data['failed'] == len(ids) - expected, 'missing_fixture_accepted')


def python_fixture_controls(tree, plan):
    # Even a link to an exact copy of a tracked file is not a regular input.
    relative = FULL / 'test_reconcile.py'
    src = tree.root / relative
    saved = tree.base / 'reviewed.py'
    check(public_fixture(tree.root, tree.sha, relative), 'public_fixture_rejected')
    src.rename(saved)
    try:
        src.write_bytes(saved.read_bytes() + b'\n')
        check(not public_fixture(tree.root, tree.sha, relative), 'changed_fixture_accepted')
        src.unlink()
        src.symlink_to(saved)
        check(not public_fixture(tree.root, tree.sha, relative), 'linked_fixture_accepted')
    finally:
        saved.replace(src)

    marker = tree.base / 'UNTRUSTED_FIXTURE_MARKER'
    probe = tree.base / 'unreviewed.py'
    probe.write_text(f'from pathlib import Path\nPath({str(marker)!r}).touch()\nraise RuntimeError\n')
    for shard, (fixture, reason) in PYTHON_FIXTURES.items():
        if fixture in plan['files']:
            continue
        path = tree.root / fixture
        check(not path.is_symlink() and not path.exists(), 'unexpected_private_fixture')
        ids = plan['units'][shard]
        for link in (False, True):
            if link:
                path.symlink_to(probe)
            else:
                path.write_bytes(probe.read_bytes())
            try:
                check(not public_fixture(tree.root, tree.sha, fixture), 'untracked_fixture_accepted')
                ledger = Ledger()
                register_units(ledger, tree, {shard: ids})
                data = {}
                ledger.execute(data)
                check(not marker.exists() and marker.name not in json.dumps(data), 'private_fixture_used')
                check_missing_fixture(data, shard, ids, reason)
            finally:
                path.unlink()


def python_body_controls(tree):
    # Same IDs and event count in every run. A side effect independently
    # distinguishes entering the method from simply creating its return object.
    src = tree.base / 'body.py'
    entered = src.with_suffix('.entered')
    marker = 'UNTRUSTED_DIAGNOSTIC_MARKER'
    for base, method, body, reason in [
        ('IsolatedAsyncioTestCase', 'async def', 'pass', ''),
        ('IsolatedAsyncioTestCase', 'async def', f'self.fail("{marker}")', 'process_exit'),
        ('TestCase', 'async def', f'self.fail("{marker}")', 'python_body_not_run'),
        ('TestCase', 'def', 'yield 1', 'python_body_not_run'),
        ('IsolatedAsyncioTestCase', 'async def', 'yield 1', 'python_body_not_run'),
    ]:
        entered.unlink(missing_ok=True)
        src.write_text(f"""from pathlib import Path
import unittest
class Probe(unittest.{base}):
    def test_other(self): pass
    {method} test_body(self):
        Path(__file__).with_suffix('.entered').touch()
        {body}
""")
        ledger = Ledger()
        ledger.add('probe', python_ids(src), partial(python_leaf, tree, src))
        data = {}
        ledger.execute(data)
        row, = data['shards']
        errors = [dict(shard='probe', case_id='probe#Probe.test_body', reason=reason)] if reason else []
        check(entered.exists() == (reason != 'python_body_not_run') and data['ok'] == (not reason)
              and row['exit_code'] == int(reason == 'process_exit') and row['events'] == data['executed'] == 2
              and row['cases'] == {'probe#Probe.test_other': 'passed',
                                   'probe#Probe.test_body': 'failed' if reason else 'passed'}
              and data['errors'] == errors and marker not in json.dumps(data), 'python_body_miscounted')


def node_body_controls(tree, plan):
    for path in plan['groups']['node']:
        verified = sorted(name for name, valid in node_declarations(tree.root / path) if valid)
        check(verified == plan['units']['node:' + path], 'unverified_node_callback')

    src = tree.base / 'callback.test.mjs'
    entered = tree.base / 'callback.entered'
    marker = 'UNTRUSTED_CALLBACK_MARKER'
    body = f'writeFileSync({json.dumps(str(entered))}, "entered"); throw Error("{marker}");'
    wrapper = 'const boundedTest = (name, operation) => test(name, { timeout: 10000 }, operation);'
    missing = 'node_callback_unverified'
    for declaration, reason in [
        ("test('body', async function () {});", ''),
        (f"test('body', () => {{ {body} }});", 'process_exit'),
        ("test('body');", missing),
        ("test('body', { timeout: 1000 });", missing),
        ("test('body', undefined);", missing),
        (f"test('body', function* () {{ {body} }});", missing),
        (f"test('body', async function* () {{ {body} }});", missing),
        (wrapper + f"\nboundedTest('body', () => {{ {body} }});", 'process_exit'),
        (wrapper.replace(', operation);', ');') + f"\nboundedTest('body', () => {{ {body} }});", missing),
        ("test.skip('body');", 'not_passed'),
    ]:
        entered.unlink(missing_ok=True)
        src.write_text("import test from 'node:test';\nimport { writeFileSync } from 'node:fs';\n"
                       "test('other', { timeout: 1000 },\n  async t => {});\n" + declaration + '\n')
        ledger = Ledger()
        ledger.add('probe', node_ids(src), partial(node_leaf, tree, src))
        data = {}
        ledger.execute(data)
        row, = data['shards']
        errors = [dict(shard='probe', case_id='probe#body', reason=reason)] if reason else []
        state = 'skipped' if reason == 'not_passed' else 'failed' if reason else 'passed'
        check(entered.exists() == (reason == 'process_exit') and data['ok'] == (not reason)
              and row['exit_code'] == int(reason == 'process_exit') and row['events'] == data['executed'] == 2
              and row['cases'] == {'probe#other': 'passed', 'probe#body': state}
              and data['errors'] == errors and marker not in json.dumps(data), 'node_body_miscounted')


def python_output_controls(tree):
    src = tree.base / 'test_output.py'
    marker = 'UNTRUSTED_DIAGNOSTIC_MARKER'
    shard = 'python:probe'
    rejection = dict(shard=shard, case_id=shard + '#Probe.test_output', reason='python_unsupported')

    def probe(body, extra='', rc=0):
        src.write_text('import os, sys, unittest\nclass Probe(unittest.TestCase):\n'
                       f'    def test_output(self): {body}\n' + extra)
        names = python_ids(src)
        ledger = Ledger()
        ledger.add(shard, names, partial(python_leaf, tree, src))
        data = {}
        ledger.execute(data)
        row, = data['shards']
        check(row['exit_code'] == rc and row['events'] == row['executed'] == len(names)
              and marker not in json.dumps(data), 'python_output_evidence_lost')
        return data

    for body in [f'print("unsupported {marker}")',
                 f'print("NOT SUPPORTED: {marker}", file=sys.stderr)',
                 'os.write(2, b"unsup"); os.write(2, b"ported")',
                 """print('{"status":"unsupported"}')""",
                 """print('{"verdict":"UNSUPPORTED"}', file=sys.stderr)""",
                 """print('{"unsupported":true}'); print("done")"""]:
        data = probe(body)
        check(not data['ok'] and data['errors'] == [rejection] and data['failed'] == 1
              and data['passed'] == 0, 'python_unsupported_accepted')
    data = probe('print("unsupported")', '    def test_other(self): pass\n')
    check(not data['ok'] and data['errors'] == [dict(rejection, case_id=None)]
          and data['failed'] == 2 and data['passed'] == 0, 'python_output_misattributed')
    data = probe(f'print("unsupported"); self.fail("{marker}")', rc=1)
    check(data['errors'] == [dict(rejection, reason='process_exit'), rejection], 'python_failure_hidden')
    data = probe('print("handles unsupported requests", flush=True); os.write(1, b"unsup"); os.write(2, b"ported")')
    check(data['ok'] and data['passed'] == 1, 'python_output_false_positive')


def background_signal_controls(tree):
    # Change dispositions only in the disposable parent, never in verify.py.
    source = """import os, signal
from runtime import check, supervise
for sig in (signal.SIGINT, signal.SIGQUIT):
    signal.signal(sig, signal.SIG_IGN)
    name = sig.name[3:]
    for trap, code in [('exit 42', 42), ('', 17)]:
        script = f'test "$PATH" = "$1" || exit 2; trap "{trap}" {name}; kill -{name} $$; exit 17'
        result = supervise(['sh', '-c', script, 'sh', os.environ['PATH']],
                           cwd=os.getcwd(), env=os.environ, timeout=5)
        check(not result.errors and result.returncode == code, 'incorrect_child_signal')
        check(signal.getsignal(sig) == signal.SIG_IGN, 'parent_signal_changed')
"""
    with tempfile.TemporaryDirectory(dir=tree.base) as tools:
        # Offline replays may expose sh without the supervisor's GNU env.
        (Path(tools) / 'sh').symlink_to(tool('sh'))
        for path in (tree.env['PATH'], tools):
            result = tree.run([*PY, '-c', source], cwd=tree.root / FULL, seconds=30, extra={'PATH': path})
            check(result.returncode == 0, 'background_signal_inherited')


def supervisor_controls(tree):
    # The forked child closes the pipe so its exit is observable independently
    # of the framework's direct subprocess status and completed events.
    src = tree.base / 'descendants.py'
    src.write_text("""import os
import unittest
class Probe(unittest.TestCase):
    def test_completed(self):
        if os.fork() == 0:
            os.close(1)
            os._exit(37)
    def test_outcome(self):
        self.assertNotEqual(os.environ['QUALIFICATION_CONTROL'], 'failed', 'UNTRUSTED_OUTPUT')
    def test_tail(self):
        pass
""")
    failures = dict(shard='probe', case_id=None, reason='orphaned_descendant')
    for mode, code in [('passed', 0), ('failed', 1)]:
        scoped = tree.env
        tree.env = scoped | {'QUALIFICATION_CONTROL': mode}
        try:
            ledger = Ledger()
            ledger.add('probe', python_ids(src), partial(python_leaf, tree, src))
            data = {}
            ledger.execute(data)
        finally:
            tree.env = scoped
        row, = data['shards']
        expected = [failures] if not code else [
            dict(shard='probe', case_id='probe#Probe.test_outcome', reason='process_exit'), failures]
        check(not data['ok'] and data['errors'] == expected and row['exit_code'] == code
              and row['executed'] == row['events'] == 3 and row['extra_events'] == 0
              and data['failed'] == code and data['passed'] == 3 - code
              and 'UNTRUSTED_OUTPUT' not in json.dumps(data), 'descendant_evidence_lost')

    # Exercise the same Node reporter and accounting as the SDK lifecycle test.
    # The helper exits cleanly while its own child dies by signal.
    node = tree.base / 'signalled.test.mjs'
    node.write_text("""import test from 'node:test';
import { execFileSync } from 'node:child_process';
test('interrupt', () => {
  execFileSync('python3', ['-IB', '-c',
    'import os, signal; os._exit(0) if os.fork() else os.kill(os.getpid(), signal.SIGTERM)']);
});
""")
    ledger = Ledger()
    ledger.add('probe', ['interrupt'], partial(node_leaf, tree, node))
    data = {}
    ledger.execute(data)
    row, = data['shards']
    check(not data['ok'] and data['errors'] == [failures] and data['first_failure'] == failures
          and row['exit_code'] == 0 and row['executed'] == row['events'] == data['passed'] == 1
          and row['cases'] == {'probe#interrupt': 'passed'}, 'signalled_descendant_accepted')

    audit_program = "import os; os._exit(0) if os.fork() else os._exit(37)"
    timeout_program = "import time; print('UNTRUSTED_OUTPUT', flush=True); time.sleep(20)"
    audit = tree.run([*PY, '-c', audit_program], capture=True)
    deadline = tree.run([*PY, '-c', timeout_program], seconds=0.5, capture=True)
    check(audit.returncode == 0 and audit.errors == ('orphaned_descendant',) and
          deadline.returncode == -15 and deadline.errors == ('process_deadline',) and
          b'UNTRUSTED_OUTPUT' in deadline.stdout, 'unexpected_supervisor_outcome')
    ledger = Ledger()
    ledger.audit('empty', lambda: Evidence(audit.returncode, 0, []).with_process(audit))
    ledger.add('deadline', ['case'], lambda: Evidence(deadline.returncode, 0, []).with_process(deadline))
    data = {}
    ledger.execute(data)
    check(not data['ok'] and data['audits'] == [dict(shard='empty', exit_code=0, executed=0)]
          and data['shards'][0]['exit_code'] == -15 and data['failed'] == 1
          and data['errors'][:2] == [dict(shard='empty', case_id=None, reason='orphaned_descendant'),
                                    dict(shard='deadline', case_id=None, reason='process_deadline')]
          and 'UNTRUSTED_OUTPUT' not in json.dumps(data), 'supervisor_failure_hidden')


def interrupted_control(tree):
    output = tree.base / 'interrupted.json'
    probe = '''
import os, sys
from pathlib import Path
from functools import partial
from ledger import Evidence, Ledger
from run import checkpoint
ledger = Ledger()
mode = sys.argv[2]
ledger.audit("empty", lambda: os._exit(29) if mode == "audit" else Evidence(0, 0, []))
ledger.add("first", ["one"], lambda: Evidence(0, 1, [("one", "passed")]))
ledger.add("second", ["two"], lambda: os._exit(29))
report = dict(ok=False, total=0, passed=0, executed=0, failed=0, skipped=0, shards=[])
progress = partial(checkpoint, Path(sys.argv[1]), report, ledger)
if mode == "discovery":
    ledger.fail("product:0.21.0", "catalog_export_failed")
    progress("discovery", "sdk")
    os._exit(29)
ledger.execute(report, progress)
'''
    for mode, active, owner, passed in [('discovery', 'sdk', 'infrastructure', 0),
                                        ('audit', 'empty', 'empty', 0),
                                        ('test', 'second', 'second', 1)]:
        output.write_text('{"ok":true}')
        result = tree.run([*PY, '-c', probe, output, mode], cwd=tree.root / FULL)
        data = decode(output.read_bytes())
        errors = [dict(shard=owner, reason='run_incomplete', case_id=None)]
        if mode == 'discovery':
            errors.insert(0, dict(shard='product:0.21.0', reason='catalog_export_failed', case_id=None))
        check(result.returncode == 29 and not data['ok'] and not data['complete']
              and data['errors'] == errors and data['first_failure'] == errors[0] and data['active'] == active
              and data['planned_shards'] == 2 and data['planned_audits'] == 1
              and data['total'] == 2 and data['executed'] == data['passed'] == passed
              and data['failed'] == 2 - passed and data['skipped'] == 0, 'interrupted_run_accepted')
        if mode == 'test':
            check(data['audits'] == [dict(shard='empty', executed=0, exit_code=0)]
                  and len(data['shards']) == 1 and data['shards'][0]['cases'] == {'first#one': 'passed'},
                  'completed_results_lost')
        else:
            check(not data.get('audits') and not data['shards'], 'unfinished_shard_credited')


def registration_controls(tree, plan):
    # Drop a registered ID before scheduling. Discovery must remain independent.
    shard = 'scenario:' + interop.ENTRY + ':default'
    ledger = Ledger(shard)
    register_scenarios(tree, ledger, {interop.ENTRY: plan['groups']['scenarios'][interop.ENTRY]})
    check_registration(plan, ledger)
    check(not ledger.errors and len(ledger.plan[shard]) > 1, 'invalid_interop_plan')
    required = ledger.plan[shard]
    ledger.plan[shard] = required[1:]
    check_registration(plan, ledger)
    check(ledger.errors and ledger.errors[0]['reason'] == 'missing_registration', 'lost_registration_accepted')
    data = {}
    ledger.execute(data)
    check(data['failed'] == data['total'] == len(required) and not data['executed']
          and data['first_failure']['case_id'] == required[0], 'lost_registration_hidden')
    catalog = Ledger('product:0.21.0')
    catalog.notes[catalog.selector] = {}
    check_registration(plan, catalog)
    check(catalog.errors and catalog.errors[0]['reason'] == 'missing_catalog_profile', 'lost_catalog_accepted')
    reject('missing_native_registration', lambda: require_registered(Ledger(), {'sdk:paseo-client:test:daemon'}))
    # A real passing file must not hide a completely unregistered sibling.
    shard = 'node:scripts/sdk_folder/lifecycle.test.mjs'
    sibling = 'node:scripts/sdk_trees/compare.test.mjs'
    expected = {key: plan['units'][key] for key in (shard, sibling)}
    omitted = Ledger()
    register_units(omitted, tree, {sibling: expected[sibling]})
    require_cases(expected, omitted)
    data = {}
    omitted.execute(data)
    key = shard + '#' + expected[shard][0]
    check(data['first_failure'] == dict(shard=shard, reason='missing_registration', case_id=key)
          and not data['ok'] and data['passed'] == data['executed'] == len(expected[sibling])
          and data['failed'] == len(expected[shard]) and not data['skipped'],
          'lost_node_registration_hidden')


def folder_fixture_controls(tree):
    digest = bundle.sha256(tree.root / FOLDER_TREE)
    for path in ('snapshot.json', 'legacy/snapshot.json'):
        snapshot = decode((tree.root / CAT / path).read_bytes())
        check(snapshot['files']['../../sdk_folder/tree.mjs'] == digest, 'folder_catalog_source_changed')
    for path in FOLDER_IMPORTERS:
        data = (tree.root / path).read_bytes()
        check(data.count(f"from '../../{FOLDER_COPY}';".encode()) == 1 and b'./tree.mjs' not in data,
              'folder_import_drift')
    script = """
import assert from 'node:assert/strict';
import {join} from 'node:path';
import {manifest, loadOracle} from './target/fixtures/sdk_folder/tree.mjs';
for (const pkg of ['client', 'protocol', 'server']) {
  assert.equal(manifest(pkg), join(process.env.PASEO_QUALIFICATION_NODE_MODULES, '@getpaseo', pkg, 'package.json'));
}
assert.equal(typeof await loadOracle(), 'function');
"""
    result = tree.run(['node', '--input-type=module', '-e', script], seconds=30)
    check(result.returncode == 0, 'folder_loader_failed')


def node_package_controls(tree, plan, digest):
    # The SDK lifecycle tests launch the CLI through the relocated verifier.
    # Only run them after the archive round trip, with no build-cache fallback.
    check(bundle.sha256(tree.binary) == digest, 'candidate_changed')
    ledger = Ledger()
    units = {key: ids for key, ids in plan['units'].items() if key.startswith('node:')}
    for sdk in ('sdk_trees', 'sdk_merge_base'):
        path = f'scripts/{sdk}/lifecycle.test.mjs'
        check(node_ids(tree.root / path) == units['node:' + path], 'relocated_node_titles_changed')
    register_units(ledger, tree, units)
    expected = {'node:' + path: plan['units']['node:' + path] for path in plan['groups']['node']}
    require_cases(expected, ledger)
    check(ledger.plan.keys() == expected.keys(), 'unplanned_node_registration')
    data = {}
    ledger.execute(data)
    summary = {k: data[k] for k in ('total', 'executed', 'passed', 'failed', 'skipped', 'first_failure')}
    print(json.dumps(dict(node_controls=summary, shards=len(data['shards']), release_evidence=False)), flush=True)
    check(data['ok'] and data['executed'] == data['passed'] == data['total'] > 0, 'node_controls_failed')
    check(bundle.sha256(tree.binary) == digest, 'candidate_changed')
    return data


def line_controls(tree, plan):
    path = 'scripts/ws_fragments/verify.py'
    spec, = plan['groups']['scenarios'][path]
    names = spec['case_ids']
    result = tree.run([*PY, path], seconds=60)
    lines = result.stdout.splitlines()
    check(len(lines) == len(names) == 4 and not result.returncode, 'line_driver_incomplete')

    def observe(output, code=0):
        ledger = Ledger()
        ledger.add('fragment', names, partial(line_cases.observed, path, 'default', code, b'\n'.join(output)))
        data = {}
        ledger.execute(data)
        return data

    check(observe(lines)['ok'], 'line_driver_mismatch')
    for sample, reason in [(lines[:-1], 'missing_id'), (lines[:-1] + lines[:1], 'duplicate_id'),
                           ([], 'invalid_count'), (lines + [b'SKIP untrusted'], 'incomplete_line_scenario'),
                           (lines[:-1] + [b'PASS untrusted'], 'unexpected_id')]:
        report = observe(sample)
        check(not report['ok'] and report['first_failure']['reason'] == reason
              and 'untrusted' not in json.dumps(report), 'invalid_line_accepted')
    check(not observe(lines, 7)['ok'], 'line_exit_accepted')
    shell = line_cases.observed('scripts/shell_context/verify.py', 'default', 1,
                                b'FAIL shell-context zsh\nPASS fish: 196 complete -C candidate sets')
    check(shell.exit_code == 1 and shell.count == 2 and shell.error == 'shell_context_failed' and
          shell.rows == [('zsh', 'failed'), ('fish', 'passed')], 'lost_shell_result')


def queue_controls(tree, plan):
    # Keep all RPC assertions in the real offline journey. Change only the
    # final evidence after discovery, restoring the source before the next run.
    path = line_cases.QUEUE
    shard = line_cases.QUEUE_SHARD
    key = shard + '#reconnect'
    src = tree.root / path
    original = src.read_text()
    receipt = f"console.log('{line_cases.CHECKS[path]['reconnect']}');"
    check(original.count(receipt) == 1, 'queue_receipt_drift')
    marker = 'UNTRUSTED_QUEUE_MARKER'
    for replacement, reason, count, code in [
        (receipt, '', 1, 0),
        ('', 'invalid_count', 0, 0),
        (receipt * 2, 'duplicate_id', 2, 0),
        (receipt.replace('passed', 'passed ' + marker), 'scenario_evidence_missing', 0, 0),
        (f"console.log('unsupported: {marker}');", 'incomplete_line_scenario', 0, 0),
        (receipt + f"console.error('unsupported: {marker}');", 'scenario_unsupported', 1, 0),
        (receipt + 'process.exitCode = 23;', 'scenario_exit', 1, 23),
    ]:
        ledger = Ledger()
        register_scenarios(tree, ledger, {path: plan['groups']['scenarios'][path]})
        data = {}
        try:
            src.write_text(original.replace(receipt, replacement))
            ledger.execute(data)
        finally:
            src.write_text(original)
        row, = data['shards']
        errors = [dict(shard=shard, case_id=key, reason=reason)] if reason else []
        check(data['ok'] == (not reason) and data['errors'] == errors and row['exit_code'] == code
              and row['events'] == data['executed'] == count and data['total'] == 1
              and row['cases'] == {key: 'failed' if reason else 'passed'} and marker not in json.dumps(data),
              'queue_evidence_mismatch')


def scenario_output_controls(tree, plan):
    # Exercise the original offline drivers with additional diagnostics in
    # the disposable checkout. Keep their own assertions and success output.
    marker = 'UNTRUSTED_DIAGNOSTIC_MARKER'

    def probe(driver, prefix, *, suffix='', count=1, rc=0):
        path = f'scripts/{driver}/verify.py'
        shard = f'scenario:{path}:default'
        src = tree.root / path
        original = src.read_bytes()
        ledger = Ledger()
        register_scenarios(tree, ledger, {path: plan['groups']['scenarios'][path]})
        data = {}
        try:
            src.write_bytes((prefix + '\n').encode() + original + ('\n' + suffix).encode())
            ledger.execute(data)
        finally:
            src.write_bytes(original)
        row, = data['shards']
        check(data['ok'] == (not data['errors']) and row['exit_code'] == rc
              and row['events'] == row['executed'] == count
              and marker not in json.dumps(data), 'scenario_output_evidence_lost')
        if data['ok']:
            check(data['passed'] == data['total'] == count, 'scenario_pass_count')
        else:
            check(data['failed'] == data['total'] and data['passed'] == 0, 'scenario_pass_not_revoked')
        return data['errors']

    shard = 'scenario:scripts/verify_preflight/verify.py:default'
    rejection = dict(shard=shard, case_id=shard + '#default', reason='scenario_unsupported')
    for prefix in ["""print('{"verdict":"unsupported"}', flush=True)""",
                   f'import os; os.write(2, b"NOT SUP"); os.write(2, b"PORTED: {marker}")']:
        check(probe('verify_preflight', prefix) == [rejection], 'scenario_unsupported_accepted')
    for message, reason in [('unsupported', 'scenario_unsupported'), ('{"result":"ok"}', 'scenario_evidence_missing')]:
        prefix = f'import sys; print({message!r}, file=sys.stderr); sys.exit(0)'
        check(probe('verify_preflight', prefix, count=0) == [dict(rejection, reason=reason)],
              'scenario_stderr_misclassified')

    rejection = dict(shard='scenario:scripts/ws_fragments/verify.py:default',
                     case_id=None, reason='scenario_unsupported')
    warning = """import os; os.write(2, b'{"unsupported":true}')"""
    check(probe('ws_fragments', warning, count=4) == [rejection], 'scenario_output_misattributed')
    check(probe('ws_fragments', warning, count=4, suffix='sys.exit(23)', rc=23) ==
          [dict(rejection, reason='scenario_exit'), rejection], 'scenario_failure_hidden')
    normal = 'import os; os.write(2, b"handles unsupported requests\\nunsup"); os.write(1, b"ported\\n")'
    check(not probe('ws_fragments', normal, count=4), 'scenario_output_false_positive')


def matrix_controls(tree, plan):
    # Parser counterexamples only. The release gate still requires both actual
    # drivers with live libtest harnesses and independently validated exits.
    for path in (matrices.IO, matrices.ASYNC):
        spec, = plan['groups']['scenarios'][path]
        names = spec['case_ids']
        shard = f'scenario:{path}:default'
        digest = 'a' * 64

        def observe(events, sha, code=0):
            if path == matrices.IO:
                lines = ['PASS ' + name for name in events]
                lines.append(json.dumps(dict(source=sha, binary=digest, counts=Counter(
                    name.split('/')[0] for name in events), processes=len(events) * 2, sigkill=1,
                    rejected=['lost event', 'duplicate event', 'false success'])))
            else:
                lines = ['RP-12b SHA=' + sha]
                lines += ['test ' + n.replace(' seed=', ' ... seed=') for n in events]
                lines.append(f'PASS: {len(events)} required schedules; 5 checker negative controls')
            job = partial(matrices.observed, path, code, '\n'.join(lines).encode(), tree.sha, digest)
            ledger = Ledger()
            ledger.add(shard, names, job)
            data = {}
            ledger.execute(data)
            return data

        check(observe(names, tree.sha)['ok'], 'matrix_control_invalid')
        for changed in (names[:-1], names[1:] + names[-1:], ['untrusted'] + names[1:], []):
            result = observe(changed, tree.sha)
            check(not result['ok'] and result['failed'] and 'untrusted' not in json.dumps(result),
                  'matrix_omission_accepted')
        check(not observe(names, 'stale')['ok'] and not observe(names, tree.sha, 2)['ok'],
              'matrix_run_mismatch_accepted')


def matrix_probe(tree, plan, path):
    shard = f'scenario:{path}:default'
    variants = plan['groups']['scenarios'][path]
    names = variants[0]['case_ids']

    def probe(file, content, executed, passed, reason=None, key=None, rc=0):
        ledger = Ledger()
        register_scenarios(tree, ledger, {path: variants})
        data = {}
        original = file.read_bytes()
        try:
            file.write_bytes(content)
            ledger.execute(data)
        finally:
            file.write_bytes(original)
        row, = data['shards']
        failure = dict(shard=shard, reason=reason, case_id=shard + '#' + key if key else None)
        check(data['ok'] == (reason is None) and data['first_failure'] == (failure if reason else None)
              and data['total'] == len(names) and data['passed'] == passed and not data['skipped']
              and row['executed'] == row['events'] == executed and row['exit_code'] == rc
              and 'UNTRUSTED' not in json.dumps(data), 'offline_matrix_mismatch')
        return data

    return names, probe


def recovery_controls(tree, plan):
    path = matrices.RECOVERY
    names, probe = matrix_probe(tree, plan, path)
    source = tree.root / path
    original = source.read_bytes()
    # The complete driver runs in replay_controls. For negative controls
    # change the loop input after discovery, keeping real crashes and retries.
    loop = b'for operation in BASELINES:\n            for row in checkpoints(operation):'
    check(len(names) == 50 and original.count(loop) == 1, 'recovery_loop_drift')
    first = b'for operation in ("first",):\n            for row in list(checkpoints(operation))[:1]'
    sample = original.replace(loop, first + b':')
    probe(source, original.replace(loop, first + b' * 0:'), 0, 0, 'invalid_count', names[0])
    probe(source, sample, 1, 1, 'missing_id', names[1])
    probe(source, original.replace(loop, first + b' * 2:'), 2, 0, 'duplicate_id', names[0])
    inflated = probe(source, sample.replace(b'counts[operation] += 1', b'counts[operation] += 2'),
                     1, 0, 'missing_id', names[1])
    check(inflated['errors'][-1]['reason'] == 'matrix_summary_mismatch', 'recovery_summary_accepted')
    probe(source, sample.replace(b'{point:25}', b'audit.unknown'), 1, 0, 'unexpected_id', names[0])
    probe(source, sample.replace(b'result = exercise(', b'sys.exit(23)\n                    result = exercise('),
          0, 0, 'scenario_exit', names[0], rc=23)
    probe(source, b'print("PASS: 50 confirmed child SIGKILLs UNTRUSTED; service=None")',
          0, 0, 'invalid_count', names[0])


def peer_controls(tree, plan):
    path = matrices.PEER
    names, probe = matrix_probe(tree, plan, path)
    source = tree.root / path
    peer = tree.root / 'scripts/fixtures/bench_pi_peer.py'
    raw = source.read_bytes()
    check(len(names) == 9, 'peer_matrix_drift')
    probe(source, raw, 9, 9)
    # Change the loop input only after discovery. Keep verify() and its
    # original summary, even when the shortened loop still exits zero.
    anchor = b'async def verify(seed):'
    for change, count, passed, reason, key in [
        (b'CASES.clear()', 0, 0, 'invalid_count', names[0]),
        (b'CASES.pop()', 8, 8, 'missing_id', names[-1]),
        (b'CASES[-1] = CASES[0]', 9, 7, 'duplicate_id', names[0]),
    ]:
        probe(source, raw.replace(anchor, change + b'\n' + anchor), count, passed, reason, key)
    probe(source, raw.replace(b'reaped={len(results)}', b'reaped={len(CASES)}'),
          9, 0, 'matrix_summary_mismatch')
    probe(peer, peer.read_bytes() + b'\nprint("UNTRUSTED", file=sys.stderr)\nraise SystemExit(23)\n',
          1, 0, 'scenario_exit', names[0], rc=1)


def interop_controls(tree, plan):
    # No candidate involved here. This independent CLI baseline exercises the
    # same parser and golden used for the Rust differential and full journey.
    result = tree.run(['node', interop.ENTRY, '--oracle'], seconds=600)
    ids = plan['interop']['oracle']

    def observe(output, variant='oracle'):
        ledger = Ledger()
        ledger.add('oracle', ids, partial(interop.observed, result.returncode, output, variant))
        report = {}
        ledger.execute(report)
        return report

    original = observe(result.stdout)
    check(original['ok'] and original['executed'] == len(ids) > 0, 'interop_baseline_failed')
    check(not observe(result.stdout, 'differential')['ok'], 'wrong_interop_mode_accepted')
    data = decode(result.stdout)
    for code, rows in [('missing_id', data['checks'][:-1]),
                       ('duplicate_id', data['checks'][:-1] + data['checks'][:1]), ('invalid_count', [])]:
        output = json.dumps(dict(data, checks=rows, summary=dict(passed=len(rows), failed=0)))
        report = observe(output)
        check(not report['ok'] and report['first_failure']['reason'] == code, 'incorrect_interop_count')
    return original['passed']


def browser_controls(tree):
    # A cache hit must not bypass the digest check, even at the right size.
    cache = tree.base / 'damaged-cache'
    cache.mkdir()
    _, size, digest = browser.ARCHIVES[os.uname().machine]
    with (cache / (digest + '.zip')).open('xb') as stream:
        stream.truncate(size)
    dest = tree.base / 'rejected-browser'
    result = tree.run([*PY, '-I', '-S', FULL / 'browser.py', cache, dest])
    check(result.returncode == 1 and not dest.exists(), 'corrupt_browser_accepted')
    tree.prepare_browser()
    script = """
const { chromium } = require('playwright');
(async () => {
  const instance = await chromium.launch({ headless: true, args: ['--disable-dev-shm-usage'],
    executablePath: process.env.PASEO_TEST_CHROMIUM });
  try {
    const context = await instance.newContext();
    try {
      const page = await context.newPage();
      const url = await page.evaluate(() => document.URL);
      console.log(JSON.stringify([instance.version(), url]));
    } finally { await context.close(); }
  } finally { await instance.close(); }
})();
"""
    result = tree.run(['node', '-e', script], cwd=tree.tools.parent, extra=tree.browser(), seconds=60)
    check(result.returncode == 0, 'browser_launch_failed')
    version, url = decode(result.stdout)
    managed = (tree.base / 'browser/headless_shell').exists()
    check(url == 'about:blank' and version and (not managed or version == browser.VERSION), 'browser_drift')
    return 'locked' if managed else 'path'


def control_root(tree):
    # The fixture checkout is modified by relocate(). Use a second checkout
    # pinned to its pristine commit, including for each nested CLI invocation.
    root = tree.base / 'controls'
    if not root.exists():
        git(tree.root, 'clone', '-q', '--local', '--no-checkout', '--no-hardlinks', str(tree.root), str(root))
        git(root, 'checkout', '-q', '--detach', tree.sha)
    pristine(root, tree.sha)
    return root


def archive_controls(tree, archive, triple):
    output = tree.base / 'negative.json'
    options = ['--archive', archive, '--sha', tree.sha, '--target', triple, '--out', output]
    command = [*PY, FULL / 'run.py', *options]
    # Stale successes must not survive rejection.
    root = control_root(tree)
    output.write_text('{"ok":true}')
    ci = dict(PATH=os.environ['PATH'], GITHUB_RUN_ID='321', GITHUB_RUN_ATTEMPT='2')
    result = tree.run([*command, '--archive-sha256', '0' * 64], cwd=root, extra=ci)
    data = decode(output.read_bytes())
    check(result.returncode == 1 and data['ok'] is False and data['complete'] and data['suite'] == 'full'
          and data['first_failure']['reason'] == 'archive_sha256_mismatch'
          and (data['run_id'], data['run_attempt'], data['scope']) == ('321', '2', 'ci'),
          'archive_rejection_failed')
    check(tree.run([*command, '--id', 'node'], cwd=root).returncode == 2, 'release_filter_accepted')
    result = tree.run([*PY, FULL / 'replay.py', *options, '--id', '', '--archive-sha256', '0' * 64],
                      cwd=root, extra=ci)
    data = decode(output.read_bytes())
    check(result.returncode == 1 and not data['ok'] and data['scope'] == 'diagnostic' and
          data['run_id'].startswith('local-') and data['first_failure']['reason'] == 'empty_selector',
          'replay_promoted')


def replay_controls(tree, archive, triple, plan):
    # Use complete IDs from actual records. Replay cannot acquire CI scope.
    output = tree.base / 'replay.json'
    root = control_root(tree)
    digest = bundle.sha256(archive)

    def replay(key, expected_exit):
        result = tree.run([*PY, FULL / 'replay.py', '--archive', archive, '--sha', tree.sha,
                           '--target', triple, '--out', output, '--id', key], cwd=root,
                          extra=dict(PATH=os.environ['PATH'], GITHUB_RUN_ID='999', GITHUB_RUN_ATTEMPT='1'))
        data = decode(output.read_bytes())
        check(result.returncode == expected_exit and data['suite'] == 'full-replay' and not data['ok']
              and data['scope'] == 'diagnostic' and data['run_id'].startswith('local-')
              and data['archive_sha256'] == digest and data['sha'] == tree.sha
              and data['reproduced_pass'] == (expected_exit == 0), 'replay_mismatch')
        return data

    checks = [('python:scripts/metrics_series/test_series.py', '')]
    checks.extend((shard, reason) for shard, (fixture, reason) in PYTHON_FIXTURES.items()
                  if fixture not in plan['files'])
    outcomes = {}
    for shard, error in checks:
        ids = plan['units'][shard]
        ledger = Ledger()
        register_units(ledger, tree, {shard: ids})
        original = {}
        ledger.execute(original)
        failure = original['first_failure']
        if error:
            check_missing_fixture(original, shard, ids, error)
        else:
            check(original['ok'], 'replay_source_failed')
        data = replay(failure['case_id'] if failure else ledger.plan[shard][0], int(bool(error)))
        check(data['first_failure'] == failure and data['shards'] == original['shards'], 'wrong_replay_events')
        outcomes[shard] = dict(exit_code=data['shards'][0]['exit_code'], executed=data['executed'],
                               cases=len(ids), reason=error)
    denied = replay(checks[0][0] + '#unknown', 1)
    check(denied['first_failure']['reason'] == 'unknown_id' and not denied['shards'], 'unknown_id_run')
    for path in (matrices.PEER, matrices.RECOVERY):
        shard = f'scenario:{path}:default'
        names = plan['groups']['scenarios'][path][0]['case_ids']
        data = replay(shard + '#' + names[-1], 0)
        row, = data['shards']
        check(row['shard'] == shard and row['exit_code'] == 0 and row['events'] == data['executed'] == len(names)
              and row['cases'] == {shard + '#' + name: 'passed' for name in names}, 'wrong_matrix_replay')
        outcomes[shard] = dict(exit_code=row['exit_code'], executed=data['executed'], cases=len(names), reason='')
    return outcomes


def restart_directory_controls(tree):
    for path, count in RESTART_TEMP_DIRS.items():
        src = (tree.root / path).read_bytes()
        check(src.count(b'tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"])') == count,
              'restart_tempdir_not_relocated')
        reject('restart_tempdir_drift', lambda: restart_tempdirs(path, src))
    extra = {'RESTART_TEST_CLI': str(tree.binary)}
    cwd = tree.root / 'scripts/restart_perf'
    reject('restart_inside_repository', lambda: tree.run(
        [*PY, '-c', 'pass'], extra=dict(extra, TMPDIR=str(cwd))))
    missing = tree.base / 'missing-restart-root'
    reject('restart_tempdir_unavailable', lambda: tree.run(
        [*PY, '-c', 'pass'], extra=dict(extra, TMPDIR=str(missing))))
    regular = tree.base / 'restart-root-file'
    regular.write_bytes(b'fixture')
    reject('restart_tempdir_not_directory', lambda: tree.run(
        [*PY, '-c', 'pass'], extra=dict(extra, TMPDIR=str(regular))))
    probe = '''
import os, subprocess, tempfile
from pathlib import Path
from measure import Trial
with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as tmp:
    trial = Trial(Path(os.environ["RESTART_TEST_CLI"]), Path(tmp))
    env = trial.options["env"].copy()
    del env["GIT_CEILING_DIRECTORIES"]
    result = subprocess.run(["git", "rev-parse", "--show-toplevel"], cwd=trial.work,
                            env=env, capture_output=True, timeout=5)
    print(result.returncode)
'''
    result = tree.run([*PY, '-c', probe], cwd=cwd, extra=extra)
    check(not result.returncode and result.stdout.strip() == b'128', 'restart_repository_visible')


def restart_controls(tree, plan):
    # A real legacy assertion conflicts with the newer bounded timeline window.
    # Never turn its failure into a release pass, or accept a different failure.
    name = 'python:scripts/restart_perf/test_audit.py'
    ledger = Ledger()
    register_units(ledger, tree, {name: plan['units'][name]})
    data = {}
    ledger.execute(data)
    row, = data['shards']
    check(row['events'] == row['executed'] == row['expected'] == len(plan['units'][name]) and
          row['extra_events'] == data['skipped'] == 0, 'restart_count_mismatch')
    if not data['ok']:
        key = name + '#RealTrial.test_raw_trial_requires_both_projection_rejections'
        expected = [dict(shard=name, case_id=key, reason='restart_projection_mismatch')]
        if (data['errors'] != expected or row['exit_code'] != 1 or
                row['cases'][key] != 'failed' or data['failed'] != 1):
            print(json.dumps(dict(exit_code=row['exit_code'], errors=data['errors'])), flush=True)
            raise SmokeError('restart_controls_failed')
        # Check the actual behavior independently of the historical expectation.
        probe = '''
import sys, tempfile
from pathlib import Path
from measure import Trial, LOGS, LS, seed
from fixture import tail
with tempfile.TemporaryDirectory() as work:
    trial = Trial(Path(sys.argv[1]), Path(work))
    seed(trial.home, trial.work, 1, 10000, False)
    for _ in range(2):
        with trial.daemon():
            trial.cli(LS)
            print(len(tail(trial.cli(LOGS), 0, 10000)))
'''
        result = tree.run([*PY, '-c', probe, tree.binary], cwd=tree.root / 'scripts/restart_perf')
        check(not result.returncode and result.stdout.splitlines() == [b'50', b'50'], 'restart_drift_unconfirmed')
    return dict(executed=row['executed'], passed=data['passed'], failed=data['failed'],
                exit_code=row['exit_code'], first_failure=data['first_failure'])


def extension_drift_controls(tree):
    path = tree.root / FULL / 'extension_plan.py'
    original = path.read_text()
    anchor = 'for probe in extensions.PROBES:'
    check(original.count(anchor) == original.count('def names():') == 1, 'extension_fixture_drift')
    extra = "('root', 'unreviewed', [], 'version')"
    try:
        path.write_text(original.replace('def names():', 'def names():\n    return'))
        reject('bad_extension_plan', lambda: extension_ids(tree))
        for suffix, error in [
            (' + extensions.PROBES[:1]', 'bad_extension_plan'),
            ('[1:]', 'unreviewed_extensions'),
            (f' + [{extra}]', 'unreviewed_extensions'),
            (f'[1:] + [{extra}]', 'unreviewed_extensions'),
        ]:
            path.write_text(original.replace(anchor, f'for probe in extensions.PROBES{suffix}:'))
            reject(error, lambda: extension_ids(tree))
    finally:
        path.write_text(original)


def check_catalog_rejection(data, shard, expected):
    note = data['notes'][shard]
    reasons = [e['reason'] for e in data['errors'] if e['shard'] == shard]
    check(not data['ok'] and note.get('export_exit') == note.get('exit_code') == 2
          and note.get('export_failure') == note.get('run_failure') == expected
          and reasons == [expected, 'catalog_unavailable'], 'catalog_rejection_mismatch')
    if shard == 'product:0.21.0':
        row, = (row for row in data['shards'] if row['shard'] == shard)
        check(row['expected'] == len(row['cases']) == note['extensions'] > 0
              and row['exit_code'] == 2 and row['executed'] == row['events'] == 0
              and set(row['cases'].values()) == {'failed'}, 'lost_extension_cases')
    else:
        check(dict(shard=shard, exit_code=2, executed=0) in data['audits'], 'lost_legacy_audit')


def history_change_controls(tree):
    # Exercise both diagnostic branches independently of the live catalog's
    # current drift. Keep the reviewed sources and their pins untouched.
    root = tree.base / 'history'
    docs = root / 'docs/prd'
    docs.mkdir(parents=True)
    (root / CAT).mkdir(parents=True)
    changed = docs / 'bug-20261201-ab1234-private-description.md'
    missing = docs / 'bug-20261202-de5678.md'
    changed.write_bytes(b'original')
    missing.write_bytes(b'original')
    archive = tree.root / CAT / 'archived-sources.json'
    (root / CAT / archive.name).write_bytes(archive.read_bytes())
    pins = json.loads(archive.read_bytes())
    pins.update({p.name: bundle.sha256(p) for p in (changed, missing)})
    (root / CAT / 'history.json').write_text(json.dumps(dict(sources_sha256=pins)))
    clean = review_history(root)
    check(not clean.failure and clean.drift == [] and clean.note()['history_changes'] ==
          {k: dict(count=0, ids=[]) for k in ('added', 'missing', 'changed')}, 'unexpected_history_drift')

    changed.write_bytes(b'revised')
    review = review_history(root)
    check(review.failure == 'historical_prd_drift' and review.diagnostic ==
          f'review changed historical PRDs against catalog/history.json: {[changed.name]}',
          'history_digest_diagnostic_lost')
    missing.unlink()
    added = ['bug-20261203-abcdef-first.md', 'bug-20261203-abcdef-second.md', 'bug-UNTRUSTED_MARKER.md']
    for name in added:
        (docs / name).touch()
    review = review_history(root)
    check(review.failure == 'historical_prd_drift' and review.diagnostic ==
          f'historical PRD drift: new={sorted(added)}, missing={[missing.name]}'
          and review.note() == dict(history_drift_count=5, history_drift=[missing.name], history_changes={
              'added': dict(count=3, ids=['bug-20261203-abcdef']),
              'missing': dict(count=1, ids=['bug-20261202-de5678']),
              'changed': dict(count=1, ids=['bug-20261201-ab1234']),
          }), 'history_drift_misreported')


def catalog_source_controls(tree, plan):
    marker = 'UNTRUSTED_HISTORY_MARKER'
    path = tree.root / 'docs/prd' / f'bug-{marker}.md'
    expected = 'invalid_historical_source'
    check(review_history(tree.base).failure == 'history_unavailable', 'missing_history_accepted')
    path.symlink_to('rp-13c-full-regression.md')
    try:
        check(review_history(tree.root).failure == expected, 'history_link_followed')
    finally:
        path.unlink()

    path.symlink_to('missing-' + marker)
    try:
        ledger = Ledger()
        register_products(tree, ledger)
        units = {k: plan['units'][k] for k in ('python:scripts/metrics_series/test_series.py',
                                               'node:scripts/sdk_trees/compare.test.mjs')}
        register_units(ledger, tree, units)
        data = {}
        ledger.execute(data)
        check(data['first_failure']['reason'] == expected and marker not in json.dumps(data)
              and not any(error['shard'] in units for error in data['errors'])
              and data['executed'] == data['passed'] == sum(map(len, units.values()))
              and data['failed'] == len(ledger.plan['product:0.21.0']) and not data['skipped'],
              'history_failure_not_isolated')
        for shard in ('product:0.21.0', 'product:0.18.2'):
            check_catalog_rejection(data, shard, expected)
            note = data['notes'][shard]
            check(note['history_failure'] == expected and note['history_drift_count'] is None
                  and note['history_changes'] is None and not note['history_drift'],
                  'invalid_history_reported_as_drift')
        return data
    finally:
        path.unlink()


def catalog_snapshot_controls(tree):
    # Both the exporter and the runner reject a modified snapshot before
    # reaching history. Their exit codes alone cannot distinguish the two.
    current = 'product:0.21.0'
    keys = tuple(current + '#' + key for key in extension_ids(tree))
    originals = {path: path.read_bytes() for path in (tree.root / CAT / 'snapshot.json',
                                                      tree.root / CAT / 'legacy/snapshot.json')}
    try:
        for path, raw in originals.items():
            path.write_bytes(raw + b'\n')
        ledger = Ledger()
        register_products(tree, ledger)
        check(ledger.plan == {current: keys} and set(ledger.audits) == {'product:0.18.2'},
              'damaged_snapshot_planned')
        data = {}
        ledger.execute(data)
        check(data['first_failure']['reason'] == 'catalog_snapshot_rejected'
              and data['total'] == data['failed'] == len(keys) and data['executed'] == 0,
              'catalog_first_failure_lost')
        for shard in ledger.notes:
            check_catalog_rejection(data, shard, 'catalog_snapshot_rejected')
            reject('catalog_rejection_mismatch', lambda: check_catalog_rejection(data, shard, 'historical_prd_drift'))
        replay = Ledger(keys[-1])
        register_products(tree, replay)
        repeated = {}
        replay.execute(repeated)
        check(repeated['shards'] == data['shards'] and not repeated['audits']
              and repeated['first_failure'] == data['first_failure'], 'lost_extension_replay')
        check_catalog_rejection(repeated, current, 'catalog_snapshot_rejected')
    finally:
        for path, raw in originals.items():
            path.write_bytes(raw)


def catalog_controls(tree):
    ledger = Ledger()
    register_products(tree, ledger)
    data = {}
    ledger.execute(data)
    profiles = ledger.notes
    check(set(profiles) == {'product:0.18.2', 'product:0.21.0'} and profiles['product:0.21.0'].get('extensions'),
          'catalog_discovery_incomplete')
    for shard, note in profiles.items():
        check(note['history_drift_count'] is not None, note.get('history_failure', 'history_unavailable'))
        check(sum(group['count'] for group in note['history_changes'].values()) == note['history_drift_count'],
              'history_drift_count_mismatch')
        if note['history_drift_count']:
            check_catalog_rejection(data, shard, 'historical_prd_drift')
        else:
            check(note.get('export_exit') == 0 and note.get('audit_exit') == note.get('exit_code') in (0, 1)
                  and shard in ledger.plan, 'catalog_execution_incomplete')
            if note.get('pending') or note.get('open_extensions'):
                check(not data['ok'] and note['exit_code'] == 1, 'open_catalog_accepted')
    return {k: {n: v for n, v in note.items() if n != 'pending'} for k, note in profiles.items()}


def doc_controls(tree):
    # Check the nonempty path even when the selected crates have no doctests.
    roots = [tree.base / 'doc-one', tree.base / 'doc-two']
    expected = None
    for root in roots:
        root.mkdir()
        source = root / 'lib.rs'
        source.write_text('/// ~~~rust\n/// assert_eq!(1 + 1, 2);\n/// ~~~\npub fn sample() {}\n')
        cmd = ['rustdoc', '--edition=2024', '--test', source, '--test-args']
        env = tree.rust_env()
        listing = tree.run([*cmd, '--list'], cwd=root, extra=env)
        ids = [doc_id(root, key) for key in listed(listing.stdout.decode())]
        check(not listing.returncode and len(ids) == 1 and ids[0].startswith('lib.rs - sample ')
              and (expected is None or expected == ids), 'unstable_doc_id')
        expected = ids
        run = tree.run([*cmd, '--test-threads=1'], cwd=root, extra=env)
        rows = observed(run.returncode, run.stdout.decode())
        check(not rows.error and not run.returncode and rows.count == 1 and
              [(doc_id(root, key), state) for key, state in rows.rows] == [(ids[0], 'passed')],
              'doctest_control_failed')
    reject('foreign_doctest_path', lambda: doc_id(roots[0], str(roots[1] / ids[0])))
    source.write_text('pub fn empty() {}\n')
    listing = tree.run([*cmd, '--list'], cwd=root, extra=env)
    run = tree.run([*cmd, '--test-threads=1'], cwd=root, extra=env)
    evidence = observed(run.returncode, run.stdout.decode())
    check(not listing.returncode and listed(listing.stdout.decode()) == [] and not run.returncode
          and not evidence.rows and not evidence.error and evidence.count == 0, 'empty_doctest_credited')


def doc_workspace(tree, directory, sources):
    root = tree.root / 'target' / directory
    root.mkdir(parents=True)
    (root / 'Cargo.toml').write_text('[workspace]\nresolver="2"\nmembers=' + json.dumps(list(sources)) + '\n')
    lock = 'version = 4\n'
    packages = {name: f'fixture-{name}' for name in sources}
    for name, (edition, source) in sources.items():
        folder = root / name
        folder.mkdir()
        package = f'name = "{packages[name]}"\nversion = "0.1.0"\n'
        lock += '\n[[package]]\n' + package
        (folder / 'Cargo.toml').write_text('[package]\n' + package +
                                          f'edition = "{edition}"\n[lib]\nname = "{name}"\npath = "lib.rs"\n')
        (folder / 'lib.rs').write_text(source)
    (root / 'Cargo.lock').write_text(lock)
    return root, ['--manifest-path', root / 'Cargo.toml', '--workspace'], packages


def doc_runtool_controls(tree):
    # Identical test names, different unsupported cases across targets.
    sample = '''/// ~~~rust
/// std::fs::File::create_new("once").unwrap();
/// println!("FIRST: UNTRUSTED_OUTPUT");
/// ~~~
pub fn stdout_case() {}
/// ~~~rust
/// eprintln!("SECOND: UNTRUSTED_OUTPUT");
/// ~~~
pub fn stderr_case() {}
/// ~~~rust
/// println!("handles unsupported requests");
/// ~~~
pub fn normal() {}
/// ~~~should_panic
/// panic!("unsupported: expected UNTRUSTED_OUTPUT");
/// ~~~
pub fn expected_panic() {}
/// ~~~no_run
/// panic!("must not run");
/// ~~~
pub fn compile_only() {}
/// ~~~compile_fail
/// let _: i32 = "UNTRUSTED_OUTPUT";
/// ~~~
pub fn compile_error() {}
'''
    members = {'full_doc_2021': (2021, sample.replace('FIRST', 'unsupported').replace('SECOND', 'normal')),
               'full_doc_2024': (2024, sample.replace('FIRST', 'normal').replace('SECOND', 'NOT SUPPORTED'))}
    root, scope, packages = doc_workspace(tree, 'doc-controls', members)
    sources = doc_command(tree, scope, listing=True)
    result = doc_command(tree, scope, listing=False).require_clean()
    check(not result.returncode and all((root / member / 'once').is_file() for member in members),
          'doc_runtool_summary_failed')
    text = result.stdout.decode(errors='replace')
    check(Counter(DOC_EVENT.findall(text)) == {('0', '1', '0'): 1, ('0', '0', '1'): 1,
                                               ('0', '0', '0'): 4, ('101', '0', '1'): 2},
          'doc_runtool_output_mismatch')

    def report(output, cargo_code=result.returncode):
        ledger = Ledger()
        register_docs(tree, ledger, 'rust', scope, packages,
                      prepared=(sources, replace(result, stdout=output.encode(), returncode=cargo_code)))
        data = {}
        ledger.execute(data)
        check(not data['ok'] and data['total'] == data['executed'] == 12 and not data['skipped']
              and data['notes']['rust:doc']['cargo_exit_code'] == cargo_code
              and all(row['events'] == 6 and row['exit_code'] == 0 for row in data['shards'])
              and 'UNTRUSTED_OUTPUT' not in json.dumps(data) and str(tree.base) not in json.dumps(data),
              'doc_evidence_invalid')
        return data

    data = report(text)
    check(data['passed'] == 10 and data['failed'] == len(data['errors']) == 2 and
          all(e['reason'] == 'rust_unsupported' for e in data['errors']), 'doc_unsupported_accepted')
    for member, case in zip(members, ('stdout_case', 'stderr_case'), strict=True):
        error, = [e for e in data['errors'] if e['shard'] == 'rust:doc:' + member]
        check(' - ' + case + ' (line ' in error['case_id'], 'doc_output_misattributed')

    # Damage real records without changing the libtest summary. An event
    # attached to a compile-only example cannot replace a missing one.
    event = '[full-doc:0:0:0]'
    missing = text.replace(event, '', 1)
    duplicate = text.replace(event, event * 2, 1)
    shifted = missing.replace(' - compile ... ok', ' - compile ... ' + event + 'ok', 1)
    for output, reason in [(missing, 'doc_event_missing'), (duplicate, 'doc_event_mismatch'),
                           (shifted, 'doc_event_mismatch')]:
        damaged = report(output)
        check(damaged['failed'] > 2 and any(e['reason'] == reason for e in damaged['errors']),
              'doc_event_drift_accepted')

    # The two successful rustdoc exits cannot explain a failing Cargo
    # invocation. Neither a missing nor a repeated exit is sufficient.
    receipt = '[full-doc-exit:0]'
    for output, code in [(text.replace(receipt, '', 1), 0),
                         (text.replace(receipt, receipt + '\n' + receipt, 1), 0), (text, 101)]:
        damaged = report(output, code)
        check(any(e['reason'] == 'doc_exit_mismatch' for e in damaged['errors']),
              'doc_exit_drift_accepted')


def doc_failure_control(tree):
    # Exercise the release path, including the audit that runs before the
    # nonempty shards. A shared Cargo failure must not blame this audit.
    good = '''/// ~~~rust
/// std::fs::File::create_new("once").unwrap();
/// ~~~
pub fn second() {}
'''
    bad = '''/// ~~~rust
/// println!("unsupported");
/// ~~~
pub fn first() {}
/// ~~~rust
/// panic!("UNTRUSTED_OUTPUT");
/// ~~~
pub fn second() {}
'''
    members = {'full_doc_empty': (2021, 'pub fn empty() {}\n'),
               'full_doc_good': (2024, good), 'full_doc_panic': (2024, bad)}
    root, scope, packages = doc_workspace(tree, 'doc-failure', members)
    ledger = Ledger()
    register_docs(tree, ledger, 'rust', scope, packages)
    once = root / 'full_doc_good' / 'once'
    check(not once.exists(), 'doc_ran_during_discovery')
    data = {}
    ledger.execute(data)
    shard = 'rust:doc:full_doc_panic'
    first, second = ledger.plan[shard]
    errors = [dict(shard=shard, case_id=second, reason='process_exit'),
              dict(shard=shard, case_id=first, reason='rust_unsupported')]
    codes = {row['shard']: row['exit_code'] for row in data['shards']}
    check(once.is_file() and not data['ok'] and data['total'] == data['executed'] == 3
          and data['passed'] == 1 and data['failed'] == 2 and not data['skipped']
          and first.endswith(' - first (line 1)') and second.endswith(' - second (line 5)')
          and data['first_failure'] == errors[0] and data['errors'] == errors
          and data['audits'] == [dict(shard='rust:doc:full_doc_empty', exit_code=0, executed=0)]
          and codes == {'rust:doc:full_doc_good': 0, shard: 101}
          and data['notes']['rust:doc']['cargo_exit_code'] == 101
          and 'UNTRUSTED_OUTPUT' not in json.dumps(data) and str(tree.base) not in json.dumps(data),
          'doc_failure_hidden')

    # Discard only the fixture's side-effect marker. An accidental workspace
    # replay would recreate it even though the other shard is not reported.
    once.unlink()
    replay = Ledger(data['first_failure']['case_id'])
    register_docs(tree, replay, 'rust', scope, packages)
    diagnostic = {}
    replay.execute(diagnostic)
    check(not once.exists() and not diagnostic['ok'] and not diagnostic['audits']
          and diagnostic['total'] == diagnostic['executed'] == diagnostic['failed'] == 2
          and diagnostic['shards'] == [row for row in data['shards'] if row['shard'] == shard]
          and diagnostic['notes'] == data['notes'] and diagnostic['errors'] == errors
          and diagnostic['first_failure'] == errors[0], 'doc_replay_mismatch')


def pin_controls(tree, binary, names):
    cache, stage = tree.base / 'control-cache', tree.base / 'control-stage'
    cache.mkdir()
    stage.mkdir()
    source = cache / binary.name
    source.hardlink_to(binary)
    runner = [*PY, ROOT / FULL / 'rust.py', cache, stage]
    check(tree.run([*runner, binary, '--list']).returncode != 0 and
          tree.run([*runner, source, '--ignored']).returncode != 0 and not any(stage.iterdir()),
          'invalid_listing_accepted')
    listed_once = tree.run([*runner, source, '--list'])
    check(not listed_once.returncode and listed(listed_once.stdout.decode()) == names,
          'pinned_list_failed')
    check(tree.run([*runner, source, '--list']).returncode != 0, 'duplicate_pin_accepted')
    source.unlink()
    source.write_text('#!/bin/sh\nexit 23\n')
    source.chmod(0o700)
    dest = tree.base / 'saved-control'
    reject('listing_source_mismatch', lambda: take_pinned(stage, str(binary), dest))
    take_pinned(stage, str(source), dest)
    check(not any(stage.iterdir()) and dest.samefile(binary) and not dest.samefile(source),
          'wrong_pin_retained')
    source.unlink()
    repeat = tree.run([dest, '--list'])
    check(not repeat.returncode and listed(repeat.stdout.decode()) == names, 'pinned_relist_failed')
    reject('listing_source_mismatch', lambda: take_pinned(stage, str(source), dest))
    dest.unlink()


def source_controls(root):
    declarations = [('crates/paseo-daemon/src/provider_startup_tests.rs', ['case'])]
    names = ['provider_startup_tests::case']
    shards = {'rust:paseo-daemon:lib:paseo_daemon': names, 'rust:paseo-daemon:test:provider_startup': names}
    check_sources(declarations, shards, sdk=False)
    reject('provider_startup_target_missing', lambda: check_sources(declarations, dict(list(shards.items())[:1]), sdk=False))
    extra = declarations + [('crates/paseo-daemon/src/unused.rs', ['missing'])]
    reject('rust_declaration_mismatch', lambda: check_sources(extra, shards, sdk=False))
    swapped = shards | {'rust:paseo-daemon:test:other': ['unexpected']}
    reject('rust_declaration_mismatch', lambda: check_sources(extra, swapped, sdk=False))

    # Swapping two real entry-point methods preserves both crate and shard
    # counts. The split timeout case must still belong to its own executable.
    sources = {f'crates/paseo-cli/tests/{name}.rs': f'rust:paseo-cli:test:{name}'
               for name in ('onboard', 'onboard_timeout')}
    declarations, _ = rust_inventory(root, sources)
    shards = {sources[file]: list(names) for file, names in declarations}
    onboard, timeout = shards.values()
    pairing = 'missing_pairing_offer_returns_a_stable_error'
    deadline = 'onboard_times_out_before_readiness_and_reaps_the_stopped_daemon'
    check(pairing in onboard and deadline in timeout, 'onboard_split_drift')
    validate = partial(check_sources, declarations, shards, sdk=False, test_sources=sources)
    validate()
    onboard[onboard.index(pairing)], timeout[timeout.index(deadline)] = deadline, pairing
    reject('integration_target_mismatch', validate)


def list_controls(tree):
    source = tree.base / 'control.rs'
    binary = tree.base / 'control'
    source.write_text('#[test] fn normal() {}\n#[test] #[ignore = "fixture"] fn extra() {}\n')
    built = tree.run(['rustc', '--test', source, '-o', binary], extra=tree.rust_env())
    check(not built.returncode, 'control_build_failed')
    listing = tree.run([binary, '--list'])
    ignore = tree.run([binary, '--list', '--ignored'])
    check(not listing.returncode and not ignore.returncode, 'control_listing_failed')
    names, ignored = listed(listing.stdout.decode()), listed(ignore.stdout.decode())
    check(sorted(names) == ['extra', 'normal'] and ignored == ['extra'], 'control_cases_missing')
    pin_controls(tree, binary, names)
    source_controls(tree.root)
    first = f'     Running unittests control.rs ({binary})\n' + listing.stdout.decode()
    second = '     Running unittests empty.rs (target/debug/deps/empty)\n0 tests, 0 benchmarks\n'
    blocks = cargo_lists(first + second)
    check(blocks == {'control': names, 'empty': []}, 'bad_cargo_listing')
    reject('duplicate_cargo_listing', lambda: cargo_lists(first + first))
    reject('truncated_cargo_listing', lambda: cargo_lists(first + second.split('0 tests')[0]))
    load_names = [LOAD_GUARD, LOAD_CASE]
    check_load_lists('aarch64', load_names, [LOAD_CASE])
    check_load_lists('x86_64', [], [])
    for cases, manual in [(load_names, []), (load_names, [LOAD_GUARD]), (load_names, load_names),
                          ([LOAD_CASE], [LOAD_CASE]), ([], []), (load_names + ['extra'], [LOAD_CASE])]:
        reject('load_driver_drift', lambda: check_load_lists('aarch64', cases, manual))
    reject('load_driver_drift', lambda: check_load_lists('x86_64', load_names, [LOAD_CASE]))
    unsafe = Ledger()
    unsafe.notes[LOAD_SHARD] = dict(manual=[LOAD_CASE])
    unsafe.add(LOAD_SHARD, [LOAD_CASE], None)
    reject('unsafe_load_registration', lambda: require_registered(unsafe, {LOAD_SHARD}))
    reviewed = {'probe#extra': 'run'}
    check_lists('probe', reviewed, blocks['control'], names, ignored)
    reject('rust_list_mismatch', lambda: check_lists('probe', reviewed, ['extra', 'swapped'], names, ignored))
    reject('rust_ignore_mismatch', lambda: check_lists('probe', reviewed, names, names, []))
    reject('missing_reviewed_test', lambda: check_lists('probe', reviewed, ['normal'], ['normal'], []))
    result = tree.run([binary, '--include-ignored', '--test-threads=1'])
    evidence = observed(result.returncode, result.stdout.decode())
    check(not result.returncode and not evidence.error and evidence.count == 2 and
          dict(evidence.rows) == dict.fromkeys(names, 'passed'), 'ignored_fixture_not_run')
    source.write_text('#[test] fn first() {}\n#[test] fn second() { std::process::exit(23); }\n')
    built = tree.run(['rustc', '--test', source, '-o', binary], extra=tree.rust_env())
    check(not built.returncode, 'partial_control_build_failed')
    result = tree.run([binary, '--test-threads=1', '--format=pretty'])
    evidence = observed(result.returncode, result.stdout.decode())
    check(evidence.exit_code == 23 and evidence.error == 'rust_summary_missing' and
          evidence.count == 0 and evidence.rows == [('first', 'passed')], 'partial_rust_events_lost')
    ledger = Ledger()
    ledger.add('partial', ['first', 'second'], lambda: evidence)
    data = {}
    ledger.execute(data)
    check(not data['ok'] and data['passed'] == data['failed'] == 1 and
          data['first_failure']['case_id'] == 'partial#second' and data['shards'][0]['events'] == 1
          and data['executed'] == 0, 'partial_rust_accepted')


def async_selection_controls(tree):
    # The new sibling uses the same substring in both binaries. Running it
    # would change the historical summary and leave a marker on disk.
    fixture = tree.base / 'async-selection'
    fixture.mkdir()
    source = fixture / 'probe.rs'
    source.write_text(r'''
mod session { pub mod async_lifetime {
    #[test] fn audited() { println!("audited providers"); }
    #[test] fn sibling() { std::fs::write("unexpected", b"provider").unwrap(); }
}}
mod daemon { pub mod async_lifetime {
    #[test] fn audited() { println!("audited daemon"); }
    #[test] fn sibling() { std::fs::write("unexpected", b"daemon").unwrap(); }
    #[test] fn fails() { panic!("UNTRUSTED_OUTPUT"); }
}}
''')
    for crate in ('daemon', 'providers'):
        binary = fixture / f'rust:paseo-{crate}:lib:paseo_{crate}'
        built = tree.run(['rustc', '--test', source, '-o', binary], extra=tree.rust_env())
        check(not built.returncode, 'async_selection_build_failed')
    daemon = 'daemon::async_lifetime::audited'
    providers = 'session::async_lifetime::audited'
    cases = {i: (name, '', None) for i, name in enumerate((daemon, providers), 1)}
    # Call the adapter in an isolated directory so even a mistaken selection
    # cannot leave fixture files in the checkout.
    script = '''
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from adapt import async_replay
print(async_replay(json.loads(sys.argv[3]), Path(sys.argv[2]), dict()))
'''
    def run(selected):
        return tree.run([*PY, '-c', script, tree.root / FULL, fixture, json.dumps(selected)],
                        cwd=fixture, capture=True, capture_stderr=True)
    selected = run(cases)
    check(not selected.returncode and selected.stdout.count(b'test result: ok. 1 passed;') == 2 and
          b'audited providers' in selected.stdout and b'audited daemon' in selected.stdout and
          not (fixture / 'unexpected').exists(), 'async_selection_mismatch')
    failed = run(dict(cases, failure=('daemon::async_lifetime::fails', '', None)))
    check(failed.returncode == 1 and not failed.stdout and
          b'CalledProcessError' in failed.stderr and b'UNTRUSTED_OUTPUT' not in failed.stderr,
          'async_selection_failed_child_accepted')


def rust_serial_controls(tree):
    source, binary = tree.base / 'serial.rs', tree.base / 'serial'
    source.write_text(r'''
use std::io::Write;
#[test] fn direct() { writeln!(std::io::stdout(), "[]").unwrap(); }
#[test] fn nested() {
    if std::env::var_os("FULL_CHILD").is_none() {
        assert!(std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "nested"]).env("FULL_CHILD", "1").status().unwrap().success());
    }
}
#[test] fn raw() { writeln!(std::io::stderr(), "unsupported: UNTRUSTED_OUTPUT").unwrap(); }
''')
    built = tree.run(['rustc', '--test', source, '-o', binary], extra=tree.rust_env())
    check(not built.returncode, 'serial_control_build_failed')
    result = tree.run(['sh', '-c', 'exec "$@" 2>&1', 'libtest', binary,
                       '--test-threads=1', '--format=pretty', '--show-output'])
    text = result.stdout.decode()
    evidence = native_evidence(result.returncode, text, [])
    check(not result.returncode and not evidence.error and evidence.count == 3 and
          evidence.rows == [(name, 'passed') for name in ('direct', 'nested', 'raw')] and
          evidence.rejected_cases == {'raw': 'rust_unsupported'}, 'serial_event_lost')
    ledger = Ledger()
    ledger.add('serial', ['direct', 'nested', 'raw'], lambda: evidence)
    data = {}
    ledger.execute(data)
    check(not data['ok'] and data['passed'] == 2 and data['executed'] == 3 and
          data['errors'] == [dict(shard='serial', case_id='serial#raw', reason='rust_unsupported')]
          and 'UNTRUSTED_OUTPUT' not in json.dumps(data), 'serial_unsupported_accepted')
    for before, after in [('[]\nok', '[]'), ('[]\nok', '[]\nok\nok'),
                          ('    direct\n', ''), ('    direct\n', '    nested\n'),
                          ('test nested ... ok', 'test direct ... ok'),
                          ('test nested ... ok', 'test nested ... FAILED'),
                          ('2 filtered out', '0 filtered out'), ('\nok\ntest raw', '\ntest raw'),
                          ('running 3 tests', 'running 2 tests'),
                          ('3 passed', '0 passed'), ('test result: ok. 3', 'missing 3')]:
        check(text.count(before) == 1 and native_evidence(0, text.replace(before, after), []).error,
              'serial_corruption_accepted')


def rust_output_controls(tree):
    source, binary = tree.base / 'outputs.rs', tree.base / 'outputs'
    source.write_text(r'''
#[test] fn machine() { println!("{{\"verdict\":\"unsupported\"}}"); }
#[test] fn split() { print!("unsup"); print!("ported"); }
#[test] fn stderr() { eprintln!("NOT SUPPORTED: UNTRUSTED_OUTPUT"); }
#[test] fn unsupported() { println!("handles unsupported requests"); }
#[test] #[ignore = "negative control"] fn z_failure() { panic!("UNTRUSTED_OUTPUT"); }
''')
    built = tree.run(['rustc', '--test', source, '-o', binary], extra=tree.rust_env())
    check(not built.returncode, 'output_control_build_failed')
    shard = 'rust:probe'
    rejected = ['machine', 'split', 'stderr']
    failure_id = shard + '#z_failure'
    for owner, code in [('negative control', 0), ('run', 101)]:
        ledger = Ledger()
        register_target(tree, ledger, {failure_id: owner}, shard, binary, tree.root, 'test', False,
                        rejected + ['unsupported', 'z_failure'])
        data = {}
        ledger.execute(data)
        row, = data['shards']
        cases = {shard + '#' + name: 'failed' for name in rejected}
        errors = [dict(shard=shard, case_id=key, reason='rust_unsupported') for key in cases]
        cases[shard + '#unsupported'] = 'passed'
        if code:
            cases[failure_id] = 'failed'
            errors.insert(0, dict(shard=shard, case_id=failure_id, reason='process_exit'))
        check(not data['ok'] and data['errors'] == errors and data['first_failure'] == errors[0]
              and data['passed'] == 1 and data['failed'] == len(errors) and not data['skipped']
              and row['cases'] == cases and row['exit_code'] == code
              and row['events'] == row['executed'] == data['total'] == len(cases)
              and 'UNTRUSTED_OUTPUT' not in json.dumps(data), 'rust_output_mismatch')


def stream_controls(tree):
    # The writer waits for retention before replacing the original path.
    # No sleeps or assumptions about how the kernel fragments the pipe.
    directory = tree.base / 'stream'
    directory.mkdir()
    src = directory / 'program'
    saved = directory / 'saved'
    source = tree.base / 'control'
    src.hardlink_to(source)
    script = """
import os, sys, time
from pathlib import Path
src, saved = map(Path, sys.argv[1:])
sys.stdout.buffer.write(b'x' * 131072 + b'\\nready\\n')
sys.stdout.flush()
while not saved.exists():
    time.sleep(0.005)
src.unlink()
src.write_bytes(b'replaced')
print('done', flush=True)
sys.exit(23)
"""
    lines = []

    def receive(line):
        if line == b'ready':
            pin(src, saved, directory)
        lines.append(line)

    result = tree.run([*PY, '-c', script, src, saved], on_line=receive, seconds=10)
    check(lines == [b'x' * 131072, b'ready', b'done'] and result.returncode == 23 and
          result.stdout == b'\n'.join(lines) + b'\n' and saved.samefile(source) and
          not saved.samefile(src), 'stream_artifact_lost')
    lines.clear()
    result = tree.run([*PY, '-c', 'import time; print("partial", end="", flush=True); time.sleep(20)'],
                      seconds=0.5, on_line=receive, capture=True)
    check(result.errors == ('process_deadline',) and not lines and result.stdout == b'partial',
          'stream_deadline_lost')
    missing = directory / 'missing'
    reject('cargo_artifact_path', lambda: pin(missing, saved, directory, library=True))
    missing.symlink_to(saved)
    reject('cargo_artifact_path', lambda: pin(missing, saved, directory, library=True))
    reject('cargo_artifact_path', lambda: pin(source, saved, directory, library=True))


def cargo_failure_controls(tree):
    marker = 'UNTRUSTED_DIAGNOSTIC_MARKER'
    args = ('metadata', '--no-deps', '--format-version', '1', '--manifest-path',
            tree.base / marker / 'Cargo.toml')
    raw = tree.cargo(*args, strict=False).require_clean()
    check(raw.returncode != 0 and marker.encode() in raw.stdout, 'missing_cargo_negative_control')
    with ProcessPoolExecutor(max_workers=1) as workers:
        error = workers.submit(tree.cargo, *args).exception()
    expected = dict(reason='cargo_metadata_failed', exit_code=raw.returncode, diagnostic='missing_manifest')
    check(error_fields(error) == expected, 'cargo_worker_evidence_lost')
    ledger = Ledger()
    ledger.fail('rust', error)
    data = {}
    ledger.execute(data)
    check(not data['ok'] and data['first_failure'] == dict(shard='rust', case_id=None, **expected)
          and marker not in json.dumps(data), 'cargo_failure_hidden')
    for output, code in [(b'error[E0308]: private\nerror[E0001]: later', 'E0308'),
                         (b'error: linking with `cc` failed', 'linker_failed'),
                         (b'error: No space left on device (os error 28)', 'disk_full'),
                         (b"  process didn't exit successfully: ... (signal: 9, SIGKILL: kill)", 'sigkill'),
                         (b'error[E12345]: private', 'unknown')]:
        check(cargo_diagnostic(output) == code, 'incorrect_cargo_diagnostic')


def cargo_location_controls(tree):
    # Use a dependency-free package in the disposable second checkout. Keep a
    # tracked path but never expose the deliberately invalid import itself.
    root = control_root(tree)
    path = 'crates/paseo-cli/src/lib.rs'
    package = 'name = "full-location-control"\nversion = "0.1.0"\n'
    files = {'Cargo.toml': '[workspace]\n[package]\n' + package + f'edition = "2024"\n[lib]\npath = "{path}"\n',
             'Cargo.lock': 'version = 4\n\n[[package]]\n' + package,
             path: 'use UNTRUSTED_IMPORT_MARKER;\n'}
    originals = {root / name: (root / name).read_bytes() for name in files}
    try:
        for name, content in files.items():
            (root / name).write_text(content)
        with ProcessPoolExecutor(max_workers=1) as workers:
            failure = workers.submit(tree.cargo, 'build', FORMAT, '--offline', cwd=root)
    finally:
        for source, original in originals.items():
            source.write_bytes(original)
    pristine(root, tree.sha)
    expected = dict(reason='cargo_build_failed', exit_code=101, diagnostic='E0432', location=path + ':1:5')
    check(error_fields(failure.exception()) == expected, 'cargo_location_lost')
    ledger = Ledger()
    ledger.audit('rust:empty', failure.result)
    ledger.add('rust:probe', ['one'], failure.result)
    data = {}
    ledger.execute(data)
    errors = [dict(shard='rust:empty', case_id=None, **expected),
              dict(shard='rust:probe', case_id='rust:probe#one', **expected)]
    check(not data['ok'] and data['total'] == data['failed'] == 1 and not data['executed']
          and data['first_failure'] == errors[0] and data['errors'] == errors
          and 'UNTRUSTED_IMPORT_MARKER' not in json.dumps(data) and str(root) not in json.dumps(data),
          'cargo_location_hidden')

    header = b'error[E0432]: private\n'
    sdk = b'sdk/rust/src/lib.rs:12:9'
    later = header + b' --> ' + sdk
    check(cargo_location(later, root, tree.sha) == sdk.decode(), 'sdk_location_lost')
    check(cargo_location(later, root, '0' * 40) is None, 'unverified_cargo_location')
    for invalid in (b'', b'/private/' + sdk, b'crates/paseo-cli/../' + sdk,
                    b'sdk/rust/src/UNTRACKED.rs:1:2', sdk + b' private', b'sdk/rust/src/lib.rs:0:1'):
        check(cargo_location(b'progress\r' + header + b' --> ' + invalid + b'\n' + later, root, tree.sha) is None,
              'untrusted_cargo_location')


def fixture_controls(tree):
    libraries = probe_libraries(tree.root)
    check({'serde', 'serde_json', 'serde_core', 'ryu_js'} <= libraries and
          'paseo_daemon' not in libraries, 'unexpected_probe_dependencies')
    staging = tree.base / 'missing-libraries'
    staging.mkdir()
    reject('missing_probe_library', lambda: publish_libraries(tree, staging))
    for name in ('libserde-a.rlib', 'libserde-b.rlib'):
        (staging / name).touch()
    reject('ambiguous_probe_library', lambda: publish_libraries(tree, staging))
    check(not (tree.debug / 'deps').exists(), 'partial_probe_published')
    queue = Ledger(line_cases.QUEUE_SHARD + '#reconnect')
    jobs = dict(fixture_jobs(tree, queue))
    check(list(jobs) == ['fixtures:workspace'] and
          jobs['fixtures:workspace'].args[2] == {'paseo-daemon': tree.daemon}, 'wrong_queue_fixtures')
    for selector, probe, sdk in [(None, True, True), (PROGRESS_SHARD + '#default', True, False),
                                 ('sdk:paseo-client:test:daemon', False, True),
                                 ('rust:paseo-relay:lib:paseo_relay', False, False)]:
        jobs = dict(fixture_jobs(tree, Ledger(selector)))
        check(jobs['fixtures:workspace'].keywords['probe'] == probe and
              ('fixtures:sdk' in jobs) == sdk, 'wrong_fixtures')


def native_plan(tree, owners, sdk, package):
    part = Ledger()
    details = register_targets(tree, part, owners, sdk=sdk, package=package)
    return part, details


def guard_plan(tree, owners):
    # Exercise the mixed target with its real Cargo runner. Never supply a
    # historical package or request execution of an ignored test.
    stage = tree.base / 'listed-guard'
    lifecycle = 'rust:paseo-cli:test:lifecycle'
    targets = {'release_load_diag': LOAD_SHARD, 'lifecycle': lifecycle}
    rows, listings = list_artifacts(tree, stage, '-p', 'paseo-daemon', '-p', 'paseo-cli',
                                   '--test', 'release_load_diag', '--test', 'lifecycle', *auth_profile())
    part = Ledger()
    for row in rows:
        if not row['profile']['test']:
            continue
        name = row['target']['name']
        check(name in targets, 'wrong_guard_target')
        shard = targets.pop(name)
        cwd = tree.root / 'crates' / shard.split(':')[1]
        check(row['manifest_path'] == str(cwd / 'Cargo.toml') and row['target']['kind'] == ['test'] and
              row['target']['src_path'] == str(cwd / 'tests' / (name + '.rs')), 'wrong_guard_target')
        binary = tree.base / 'tests' / shard
        take_pinned(stage, row['executable'], binary)
        executable = os.path.basename(row['executable'])
        register_target(tree, part, owners, shard, binary, cwd, 'test', False, listings.pop(executable))
    check(not targets and not listings and not any(stage.iterdir()), 'guard_listing_mismatch')
    require_registered(part, {LOAD_SHARD, lifecycle})
    names = {key.partition('#')[2].split('::')[-1] for key in part.plan[lifecycle]}
    check(all(method in names
              for _, methods in CLI_CRASH.values() for method in methods), 'missing_crash_case')
    return part, None


def compile_checks(tree, owners, ledger):
    # These independent commands share one queue ticket per worktree. Separate
    # supervisors own each child's descriptors, timeouts and descendant cleanup.
    # Only the verifier can overlap these checks. The release path freezes all
    # plans, including rustdoc, before running any test.
    with ProcessPoolExecutor(max_workers=8) as workers:
        jobs = {'binaries': workers.submit(binaries, tree, local=True),
                'guard': workers.submit(guard_plan, tree, owners),
                'status': workers.submit(sdk_example, tree)}
        for label, sdk, package in [('sdk', True, None), ('rust', False, 'paseo-relay')]:
            scope = scope_args(sdk, package)
            jobs[label] = workers.submit(native_plan, tree, owners, sdk, package)
            for mode in ('list', 'run'):
                jobs[label + mode] = workers.submit(doc_command, tree, scope, listing=mode == 'list')
        names = {future: name for name, future in jobs.items()}
        for future in as_completed(names):
            error = future.exception()
            print(names[future], json.dumps(error_fields(error)) if error else 'completed', flush=True)
    for name in ('binaries', 'status'):
        jobs[name].result()
    for label in ('sdk', 'rust', 'guard'):
        part, details = jobs[label].result()
        check(not part.errors and not (set(part.plan) & set(ledger.plan)), 'native_plan_collision')
        ledger.plan.update(part.plan)
        ledger.jobs.update(part.jobs)
        ledger.audits.update(part.audits)
        ledger.notes.update(part.notes)
        if details is not None:
            register_docs(tree, ledger, *details, prepared=(jobs[label + 'list'].result(), jobs[label + 'run'].result()))


def run_checks():
    sha = git(ROOT, 'rev-parse', 'HEAD')
    pristine(ROOT, sha)
    triple = bundle.native()
    with checkout(sha) as tree:
        print(f'Checking infrastructure at {sha}: inventory and isolated process failures', flush=True)
        drift_controls(tree)
        extension_drift_controls(tree)
        history_change_controls(tree)
        plan = prepare(tree, {})
        folder_fixture_controls(tree)
        restart_directory_controls(tree)
        negative_processes(tree)
        python_fixture_controls(tree, plan)
        python_body_controls(tree)
        python_output_controls(tree)
        node_body_controls(tree, plan)
        background_signal_controls(tree)
        supervisor_controls(tree)
        interrupted_control(tree)
        registration_controls(tree, plan)
        matrix_controls(tree, plan)
        peer_controls(tree, plan)
        recovery_controls(tree, plan)
        line_controls(tree, plan)
        scenario_output_controls(tree, plan)
        for sample in (b'[]', b'{"unsupported":true}', b'[{"operation":"durable-restart"}]'):
            check(not host_operator.proof('routed-restart', sample), 'host_operator_missing_proof')
        list_controls(tree)
        async_selection_controls(tree)
        rust_serial_controls(tree)
        rust_output_controls(tree)
        stream_controls(tree)
        cargo_failure_controls(tree)
        cargo_location_controls(tree)
        fixture_controls(tree)
        doc_controls(tree)
        doc_failure_control(tree)
        doc_runtool_controls(tree)
        print('Checking independent Node CLI and SDK baseline', flush=True)
        oracle_checks = interop_controls(tree, plan)
        print('Checking the isolated headless browser and damaged cache rejection', flush=True)
        browser_source = browser_controls(tree)
        print('Checking native fixtures, SDK and paseo-relay targets and docs through Cargo', flush=True)
        ledger = Ledger()
        compile_checks(tree, plan['owners'], ledger)
        queue_controls(tree, plan)
        archive = tree.base / 'native.tar.gz'
        original = bundle.sha256(tree.binary)
        bundle.package(tree.binary, archive, sha, triple)
        tree.binary.unlink()
        info = {}
        install(tree, archive, bundle.sha256(archive), triple, info)
        check(info['binary_sha256'] == original, 'candidate_roundtrip')
        print('Checking all Node unit tests with the unpacked executable', flush=True)
        node = node_package_controls(tree, plan, original)
        archive_controls(tree, archive, triple)
        print('Checking diagnostic replay against the same archive', flush=True)
        replay = replay_controls(tree, archive, triple, plan)
        print('Checking both catalog profiles with the unpacked executable', flush=True)
        catalog_snapshot_controls(tree)
        catalog_source_controls(tree, plan)
        profiles = catalog_controls(tree)
        for shard in ('python:scripts/metrics_series/test_series.py',
                      'python:scripts/restart_perf/test_recovery.py',
                      'python:scripts/coverage95/test_build_timeout.py',
                      'python:scripts/qualification/full/test_reconcile.py'):
            register_units(ledger, tree, {shard: plan['units'][shard]})
        for name in (host_operator.DELIVERY, 'scripts/rp-3h-child-events-oracle.mjs', 'scripts/rp-3h-task-progress-repro.py',
                     'scripts/metrics_contract/verify.py',
                     'scripts/test_logs_timeline_readonly.mjs',
                     'scripts/verify_preflight/verify.py'):
            register_scenarios(tree, ledger, {name: plan['groups']['scenarios'][name]})
        data = {}
        ledger.execute(data)
        if data['errors']:
            print(json.dumps(data['errors'][:8]), flush=True)
        check(data['ok'] and data['passed'] == data['total'] and not data['skipped'], 'positive_control_failed')
        counts = Counter(node=node['passed'])
        for shard, ids in ledger.plan.items():
            counts[shard.split(':')[0]] += len(ids)
        check(set(counts) == {'rust', 'sdk', 'python', 'node', 'scenario'} and
              'sdk:paseo-client:test:daemon' in ledger.plan and
              len(ledger.plan['rust:paseo-relay:test:node_interop']) >= 2, 'missing_acceptance_family')
        print(json.dumps(dict(positive_controls=counts, audits=len(data['audits']),
                              oracle_checks=oracle_checks, release_evidence=False)), flush=True)
        print('Checking restart audit events and any historical projection rejection', flush=True)
        restart = restart_controls(tree, plan)
        pristine(control_root(tree), sha)
        return dict(verification='passed', sha=sha, scope='infrastructure', release_evidence=False,
                    discovery=plan['summary'], checked=counts, audits=len(data['audits']), profiles=profiles,
                    replay=replay, oracle_checks=oracle_checks, browser=browser_source, restart=restart)


if __name__ == '__main__':
    try:
        print(json.dumps(run_checks(), sort_keys=True))
    except Exception as error:
        print(json.dumps(dict(verification='failed', **error_fields(error))))
        sys.exit(1)
