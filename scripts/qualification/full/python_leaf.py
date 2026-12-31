"""One module per interpreter, including verify.py files with unittest classes."""
import ctypes
import importlib.util
import inspect
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import unittest


WATCHDOGS = {
    'scripts/coverage95/test_timeout.py': 'SuiteTimeout.test_output_without_progress_kills_group_and_redacts',
    'scripts/tests/test_release_cross_build.py':
        'CrossBuildTests.test_timeout_terminates_cargo_descendants_as_a_process_group',
    'scripts/tests/test_bench_cpu_profile.py':
        'AttachTests.test_ignored_sigint_is_force_killed_and_capture_rejected',
}


def subreaper(enabled):
    if ctypes.CDLL(None).prctl(36, int(enabled), 0, 0, 0):
        raise RuntimeError('subreaper_unavailable')


def drain_watchdog():
    # The group leader can be reaped before SIGKILL takes effect on its
    # children. Never signal them here or wait without a common deadline.
    deadline = time.monotonic() + 0.5
    children = Path('/proc/thread-self/children')
    while pending := children.read_text().split():
        for pid in pending:
            done, status = os.waitpid(int(pid), os.WNOHANG)
            # Git can also finish background maintenance during fixture setup.
            if done and os.waitstatus_to_exitcode(status) not in (0, -signal.SIGKILL):
                raise RuntimeError('unexpected_watchdog_exit')
        if children.read_text().strip():
            if time.monotonic() >= deadline:
                raise RuntimeError('watchdog_child_alive')
            time.sleep(0.005)


class Events(unittest.TestResult):
    def __init__(self, path):
        super().__init__()
        self.rows = []
        self.unexecuted = []
        self.path = path
        self.error = ''
        self._outcome = {}
        self.watchdog = next((key for file, key in WATCHDOGS.items() if path == Path.cwd() / file), None)

    def startTest(self, test):
        if test.id().split('.', 1)[-1] == self.watchdog:
            subreaper(True)
        super().startTest(test)

    def stopTest(self, test):
        key = test.id().split('.', 1)[-1]
        if key == self.watchdog:
            # Only this test deliberately kills a group including grandchildren.
            # Do not consume or forgive a live helper or an unrelated crash.
            try:
                drain_watchdog()
            finally:
                subreaper(False)
        state = self._outcome.get(test, 'failed')
        if state == 'passed':
            # unittest can report success after creating a coroutine or
            # generator without ever entering its body. Keep the original
            # event and framework count for per-ID rejection by the parent.
            method = getattr(test, test._testMethodName)
            if (inspect.isgeneratorfunction(method) or inspect.isasyncgenfunction(method) or
                    inspect.iscoroutinefunction(method) and not isinstance(test, unittest.IsolatedAsyncioTestCase)):
                self.unexecuted.append(key)
        self.rows.append((key, state))
        super().stopTest(test)

    def addSubTest(self, test, subtest, err):
        if err:
            self._outcome[test] = 'failed'
        super().addSubTest(test, subtest, err)

    def addSuccess(self, test):
        self._outcome[test] = 'passed'
        super().addSuccess(test)

    def addFailure(self, test, err):
        self._outcome[test] = 'failed'
        super().addFailure(test, err)

    def addError(self, test, err):
        self._outcome[test] = 'failed'
        if (self.path == Path.cwd() / 'scripts/restart_perf/test_audit.py' and
                test.id().endswith('.RealTrial.test_raw_trial_requires_both_projection_rejections') and
                (err[0].__module__, err[0].__name__) == ('fixture', 'Failure') and
                str(err[1]) == 'unexpected over-budget CLI result'):
            self.error = 'restart_projection_mismatch'
        super().addError(test, err)

    def addSkip(self, test, reason):
        self._outcome[test] = 'skipped'
        super().addSkip(test, reason)

    def addExpectedFailure(self, test, err):
        self._outcome[test] = 'failed'
        super().addExpectedFailure(test, err)

    def addUnexpectedSuccess(self, test):
        self._outcome[test] = 'failed'
        super().addUnexpectedSuccess(test)


def public_fixture(root, sha, relative):
    # A clean status or a staged copy proves
    # nothing about the contents of the commit being qualified.
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=root, stderr=subprocess.DEVNULL, timeout=30)

    try:
        entry = git('ls-tree', sha, '--', relative)
        if not entry.startswith((b'100644 blob ', b'100755 blob ')):
            return False
        path = root
        for part in Path(relative).parts:
            path /= part
            if path.is_symlink():
                return False
        return path.is_file() and git('hash-object', '--no-filters', '--', relative).strip() == entry.split()[2]
    except (OSError, subprocess.SubprocessError):
        return False


def main():
    sha = sys.argv[1]
    path, binary, record = map(Path, sys.argv[2:])
    scripts = Path.cwd() / 'scripts'
    # Both queue consumers must use a committed driver. The artifact test
    # uses the same reviewed driver as the FIFO acceptance tests.
    r110 = scripts / 'tests/test_acceptance_r110.py'
    artifacts = scripts / 'tests/test_workspace_artifacts.py'
    missing_queue = (path in (r110, artifacts)
                     and not public_fixture(Path.cwd(), sha, 'scripts/qualification/support/cargo_queue.py'))
    missing_preview = (path == scripts / 'tests/test_auto_deploy_preview.py'
                       and not public_fixture(Path.cwd(), sha, 'scripts/qualification/support/auto_deploy_preview.py'))
    missing_cross = (path == scripts / 'tests/test_release_cross_build.py'
                     and not public_fixture(Path.cwd(), sha, 'scripts/qualification/support/cross_build.py'))
    if missing_cross or missing_preview or (missing_queue and path == artifacts):
        error = 'missing_preview_fixture' if missing_preview else 'missing_queue_fixture'
        if missing_cross:
            error = 'missing_cross_fixture'
        with record.open('x') as stream:
            json.dump(dict(count=0, rows=[], unexecuted=[], error=error), stream)
        return 2
    sys.path[:0] = [str(path.parent), str(Path.cwd()), str(Path.cwd() / 'scripts')]
    sys.argv = [str(path)]
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[path.stem] = module
    spec.loader.exec_module(module)
    if path.parent.name in ('release_abi', 'install_prefix'):
        module.SAMPLE = binary
    if path.stem == 'test_inspect_persisted_home':
        module.BINARY = binary
    if path.stem == 'test_restart_inspect_startup':
        module.RestartInspectStartup.binary = binary
    suite = unittest.defaultTestLoader.loadTestsFromModule(module)
    if missing_queue:
        # The --status checks consume only the tracked shell driver. Do not
        # launch either of the FIFO exercises without the reviewed queue.
        suite = unittest.TestSuite([module.AcceptanceQueueTests(
            'test_missing_or_malformed_stage_is_not_success')])
    result = Events(path)
    suite.run(result)
    record.parent.mkdir(parents=True, exist_ok=True)
    error = 'missing_queue_fixture' if missing_queue and result.wasSuccessful() else result.error
    with record.open('x') as stream:
        json.dump(dict(count=result.testsRun, rows=result.rows, error=error,
                       unexecuted=result.unexecuted,
                       failures=len(result.failures) + len(result.errors)), stream)
    return 2 if error == 'missing_queue_fixture' else int(not result.wasSuccessful())


if __name__ == '__main__':
    sys.exit(main())
