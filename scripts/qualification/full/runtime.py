"""Isolated source, tool and process boundaries for the full suite."""
from contextlib import contextmanager
import ctypes
import hashlib
from dataclasses import dataclass
import json
import os
from pathlib import Path
import selectors
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import re

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
_paths = sys.path[:]
try:
    sys.path.insert(0, str(HERE.parent / 'smoke'))
    import bundle
    from supervise import SmokeError, check, children, descriptors, reap_orphans
finally:
    # smoke and release also have a run.py. Never dispatch to a sibling gate.
    sys.path[:] = _paths

PY = [sys.executable, '-B']
CAT = Path('scripts/product_cases/catalog')
FULL = Path('scripts/qualification/full')
RESTART_TEMP_DIRS = {'scripts/restart_perf/test_audit.py': 5, 'scripts/restart_perf/test_recovery.py': 1}
FOLDER_TREE = 'scripts/sdk_folder/tree.mjs'
FOLDER_COPY = 'target/fixtures/sdk_folder/tree.mjs'
FOLDER_IMPORTERS = ('scripts/sdk_folder/tree.test.mjs', 'scripts/sdk_folder/scenario.mjs')


# Only these two sources intentionally kill a daemon started by the test.
CLI_CRASH = {
    'crates/paseo-cli/tests/lifecycle.rs': (
        '03360f988a35d9ca70ae2d452a7951725e5fb504e28ae72630d717fbdad4a126',
        ('cli_sigkill_recovery_commits_owner_error_before_ready_and_preserves_history',
         'concurrent_cli_starts_share_one_owner_and_stop_requires_force_after_timeout')),
    'crates/paseo-cli/tests/lifecycle/agent_identity.rs': (
        '2b97bdc0412da5c1e83d20468b0a2a09d13d6243b2830e6d74e84e125b5f8582',
        ('agent_identity_is_queryable_immediately_after_graceful_and_crash_recovery',)),
}


def lifecycle_owners(path, data):
    digest, methods = CLI_CRASH[path]
    check(hashlib.sha256(data).hexdigest() == digest, 'cli_crash_fixture_drift')
    for method in methods:
        start = data.index(f'fn {method}() {{'.encode())
        end = data.index(b'\n}', start)
        body = data[start:end]
        peer = b'libc::SIGKILL' in body
        signal = b'libc::SIGKILL' if peer else b'libc::SIGSTOP'
        before = b'    assert_eq!(unsafe { libc::kill(pid as i32, ' + signal
        check(body.count(before) == body.count(b'wait_dead(pid);') == 1, 'cli_crash_fixture_drift')
        capture = b'    let reap = crate::owned::capture(f.home(), pid, ' + (b'true' if peer else b'false') + b');\n'
        body = body.replace(b'{\n', b'{\n    crate::owned::adopt();\n', 1)
        data = data[:start] + body.replace(before, capture + before) + b'\n    reap();' + data[end:]
    if path.endswith('/lifecycle.rs'):
        data += b'\n#[path = "../../../scripts/qualification/full/lifecycle.rs"]\nmod owned;\n'
    return data


def folder_import(data):
    old = b"from './tree.mjs';"
    check(data.count(old) == data.count(b'./tree.mjs') == 1, 'folder_import_drift')
    return data.replace(old, f"from '../../{FOLDER_COPY}';".encode())


def sdk_interrupt(path, data):
    # In these two fixtures, directory creation can race a Git subprocess.
    # Stop the worker between synchronous commands before signalling its group.
    folder, _, name = path.rpartition('/')
    if (folder not in ('scripts/sdk_merge_base', 'scripts/sdk_trees')
            or name not in ('lifecycle.test.mjs', 'verify.mjs', 'git.mjs')):
        return data
    trees = folder == 'scripts/sdk_trees'
    drift = 'trees_interrupt_drift' if trees else 'merge_interrupt_drift'
    check(b'FULL_SDK_INTERRUPT' not in data, drift)

    def change(before, after):
        nonlocal data
        check(data.count(before) == 1, drift)
        data = data.replace(before, after)

    if name == 'lifecycle.test.mjs':
        args = b'[verify, source]' if trees else b'[verify, binary]'
        change(args + b', { stdio:',
               args + b", { env: mode === 'interrupt' ? "
               b"{ ...process.env, FULL_SDK_INTERRUPT: '1' } : process.env, stdio:")
        if trees:
            waiting = "!root || !existsSync(join(root, '功能 工作树'))".encode()
            change(waiting, waiting + b" || (mode === 'interrupt' && !existsSync(join(root, 'interrupt-ready')))")
        else:
            change(b'await children(child, marker);',
                   b"await children(child, mode === 'interrupt' ? join(marker, 'interrupt-ready') : marker);")
        change(b"else child.kill('SIGTERM');", b"else assert.ok(child.kill('SIGTERM'));")
        report = b'const result = JSON.parse(output);'
        change(report, report + b"\n      if (mode === 'interrupt') assert.equal(result.phase, 'scenario');")
    elif name == 'verify.mjs':
        launch = b'worker = launch(process.execPath, [scenario, listen], options, true);'
        change(launch, b"if (process.env.FULL_SDK_INTERRUPT === '1') "
                       b"options.env.FULL_SDK_INTERRUPT = '1';\n    " + launch)
    elif name == 'git.mjs':
        # Bound the wait by the driver's original readiness budget. Never
        # resume the command sequence if the interrupt fails to arrive.
        if trees:
            before = "const original = add('source', source, 'feature/原始', commits[1]);".encode()
            after = b"yield stage('initial', original);"
            condition, directory, timeout = b'', b'root', b'20000'
        else:
            before = b'mkdirSync(dir);'
            after = b"const main = join(dir, 'main');"
            condition, directory, timeout = b"role === 'sdk' && name === 'synced' && ", b'dir', b'45000'
        change(before + b'\n  ' + after, before + b"""
  if (%sprocess.env.FULL_SDK_INTERRUPT === '1') {
    writeFileSync(join(%s, 'interrupt-ready'), '', { flag: 'wx' });
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, %s);
    throw new Error('missing supervisor interrupt');
  }
  """ % (condition, directory, timeout) + after)
    return data


def restart_tempdirs(path, data):
    # The daemon searches ancestors for .git even with GIT_CEILING_DIRECTORIES
    # set. Only move scratch directories. HERE still locates pinned evidence.
    old = b'tempfile.TemporaryDirectory(dir=HERE)'
    check(data.count(old) == data.count(b'tempfile.TemporaryDirectory(') == RESTART_TEMP_DIRS[path],
          'restart_tempdir_drift')
    return data.replace(old, b'tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"])')


def check_restart_root(directory):
    try:
        root = Path(directory).resolve(strict=True)
    except (OSError, RuntimeError) as error:
        raise SmokeError('restart_tempdir_unavailable') from error
    check(root.is_dir(), 'restart_tempdir_not_directory')
    check(not any(os.path.lexists(p / '.git') for p in (root, *root.parents)), 'restart_inside_repository')


@dataclass(frozen=True)
class ProcessResult:
    returncode: int
    stdout: bytes
    errors: tuple[str, ...]
    stderr: bytes = b''

    def require_clean(self):
        if self.errors:
            raise SmokeError(self.errors[0])
        return self


RUST_ERROR = re.compile(rb'^error\[(E[0-9]{4})\]:')


def cargo_diagnostic(output):
    # Cargo renders rustc diagnostics alongside the JSON artifact stream.
    # Never forward arbitrary text, including source snippets and paths.
    for line in output.splitlines():
        if match := RUST_ERROR.match(line):
            return match[1].decode('ascii')
        if line.startswith(b'error: manifest path ') and line.endswith(b' does not exist'):
            return 'missing_manifest'
        if line.startswith(b'error: linking with '):
            return 'linker_failed'
        if line.startswith(b'error:') and b'No space left on device' in line:
            return 'disk_full'
        if line.lstrip().startswith(b"process didn't exit successfully:") and b'(signal: 9, SIGKILL' in line:
            return 'sigkill'
    return 'unknown'


def cargo_location(output, root, sha):
    # Use the same line boundaries as cargo_diagnostic, including bare CRs.
    # Searching for the first valid arrow could blame a later error.
    lines = iter(output.splitlines())
    if not any(RUST_ERROR.match(line) for line in lines):
        return None
    match = re.fullmatch(rb'[ \t]*--> ((?:crates/paseo-[a-z-]+|sdk/rust)/(?:[\w-]+/)*[\w-]+\.rs)'
                         rb'(:[1-9][0-9]{0,8}:[1-9][0-9]{0,8})', next(lines, b''))
    if not match:
        return None
    # Only disclose a name from the specified commit. Never put a candidate
    # from untrusted compiler output on the Git command line.
    try:
        files = git(root, 'ls-tree', '-rz', '--name-only', sha, '--', 'crates', 'sdk/rust')
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    path = match[1].decode('ascii')
    if path in files.split('\0'):
        return path + match[2].decode('ascii')
    return None


class CargoFailure(SmokeError):
    @classmethod
    def from_result(cls, command, result, root, sha):
        # ProcessPoolExecutor serializes the exception. Keep the process
        # buffers out of both its arguments and its attributes.
        error = cls(f'cargo_{command}_failed')
        error.exit_code = result.returncode
        error.diagnostic = cargo_diagnostic(result.stdout)
        error.location = cargo_location(result.stdout, root, sha) if error.diagnostic.startswith('E') else None
        return error


def read_output(proc, timeout, on_line):
    # Retain Cargo artifacts as soon as the queue forwards each record.
    # A partial line must not block the deadline or be treated as a record.
    deadline = time.monotonic() + timeout
    output = bytearray()
    start = 0
    with selectors.DefaultSelector() as poll:
        poll.register(proc.stdout, selectors.EVENT_READ)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not poll.select(remaining):
                raise subprocess.TimeoutExpired(proc.args, timeout, output=bytes(output))
            chunk = os.read(proc.stdout.fileno(), 65536)
            if not chunk:
                break
            offset = len(output)
            output.extend(chunk)
            while (end := output.find(b'\n', offset)) >= 0:
                on_line(bytes(output[start:end]))
                start = offset = end + 1
    try:
        proc.wait(timeout=max(0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired:
        raise subprocess.TimeoutExpired(proc.args, timeout, output=bytes(output)) from None
    return bytes(output)


def supervise(command, *, cwd, env, timeout, on_line=None, capture_stderr=False):
    """Keep direct process evidence even when its descendants fail cleanup."""
    check(not capture_stderr or on_line is None, 'streaming_stderr_unsupported')
    check(not children(), 'unexpected_existing_child')
    # Background shells ignore INT and QUIT. setsid and Popen's restore_signals
    # leave these dispositions in place, so nested shell traps cannot fire.
    # GNU env execs in place, preserving the child's PID and exit status.
    ignored = [sig.name[3:] for sig in (signal.SIGINT, signal.SIGQUIT)
               if signal.getsignal(sig) == signal.SIG_IGN]
    if ignored:
        # Resolve the supervisor's helper without widening the replay's PATH.
        helper = shutil.which('env', path=os.defpath)
        check(helper, 'missing_env')
        command = [helper, '--default-signal=' + ','.join(ignored), '--', *command]
    before = descriptors()
    libc = ctypes.CDLL(None, use_errno=True)
    original = ctypes.c_int()
    check(libc.prctl(37, ctypes.byref(original), 0, 0, 0) == 0 and
          libc.prctl(36, 1, 0, 0, 0) == 0, 'subreaper_unavailable')
    errors = []
    try:
        with subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE if capture_stderr else subprocess.DEVNULL,
                              start_new_session=True) as proc:
            try:
                if on_line is None:
                    stdout, stderr = proc.communicate(timeout=timeout)
                else:
                    stdout, stderr = read_output(proc, timeout, on_line), None
            except BaseException as error:
                # Give the queue time to forward TERM and release its slot.
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                if not isinstance(error, subprocess.TimeoutExpired):
                    raise
                errors.append('process_deadline')
                stdout = error.output or b''
                stderr = error.stderr
            code = proc.returncode
    finally:
        try:
            # Git and compiler helpers may finish just after their parent. The
            # same bounded drain still rejects nonzero and lingering descendants.
            if reap_orphans(build=True):
                errors.append('orphaned_descendant')
        except SmokeError:
            errors.append('descendant_cleanup_timeout')
        finally:
            if descriptors() != before:
                errors.append('verifier_fd_leak')
            if libc.prctl(36, original.value, 0, 0, 0) != 0:
                errors.append('subreaper_restore')
    return ProcessResult(code, stdout, tuple(errors), stderr or b'')


def git(root, *args):
    return subprocess.check_output(['git', *args], cwd=root, stderr=subprocess.DEVNULL,
                                   timeout=120, text=True).strip()


def pristine(root, sha, output=None):
    check(git(root, 'rev-parse', 'HEAD') == sha, 'sha_mismatch')
    status = git(root, 'status', '--porcelain', '--untracked-files=all', '-z')
    if output and output.resolve().is_relative_to(root):
        relative = output.resolve().relative_to(root).as_posix()
        if status == '?? ' + relative + '\0':
            return
    check(not status, 'dirty_tree')


def checkout_commit(source, dest, sha):
    # A local clone copies every loose object, pack and ref, including
    # unrelated private history. Fetch just the requested snapshot, even
    # when the source is already shallow or has a detached HEAD.
    check(re.fullmatch('[0-9a-f]{40}', sha), 'invalid_commit')
    check(not os.path.lexists(dest), 'checkout_destination_exists')
    dest.mkdir(mode=0o700)
    git(dest, 'init', '-q')
    git(dest, '-c', 'protocol.allow=never', '-c', 'protocol.file.allow=always',
        'fetch', '-q', '--depth=1', '--no-tags', '--no-recurse-submodules',
        '--no-write-fetch-head', str(source.resolve(strict=True)), sha)
    git(dest, 'checkout', '-q', '--detach', sha)
    pristine(dest, sha)


def tool(name):
    found = shutil.which(name)
    check(found, 'missing_' + name)
    return Path(found)


def locked_node_version(root):
    """Return the one Node version accepted by all checked-in public locks."""
    lock_dir = Path(root) / FULL
    version_file = lock_dir / '.node-version'
    check(version_file.is_file() and not version_file.is_symlink(), 'node_version_lock_missing')
    version = version_file.read_text(encoding='utf-8').strip()
    check(re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+', version), 'node_version_lock_invalid')
    manifest = decode((lock_dir / 'package.json').read_bytes())
    package_lock = decode((lock_dir / 'package-lock.json').read_bytes())
    expected = {'node': version}
    check(manifest.get('engines') == expected, 'node_version_manifest_drift')
    root_package = package_lock.get('packages', {}).get('')
    check(isinstance(root_package, dict) and root_package.get('engines') == expected,
          'node_version_lock_drift')
    return version


class Tree:
    def __init__(self, base, sha):
        self.base = base
        self.root = base / 'src'
        self.sha = sha
        checkout_commit(ROOT, self.root, sha)
        self.bin = base / 'tools'
        self.bin.mkdir()
        for name in ('node', 'python3', 'git'):
            (self.bin / name).symlink_to(tool(name).resolve())
        self.shells = base / 'shells'
        self.shells.mkdir()
        for name in ('bash', 'fish', 'zsh'):
            if found := shutil.which(name):
                (self.shells / name).symlink_to(Path(found).absolute())
        self.target = base / 'wt-rp-3h-latest-v021-compat'
        self.debug = self.target / 'debug'
        self.debug.mkdir(parents=True)
        self.binary = self.debug / bundle.BINARY
        self.daemon = self.debug / 'paseo-daemon'
        self.interop = self.debug / 'paseo-relay-interop'
        self.current, self.legacy = [self.root / CAT / k / 'node_modules' for k in ('oracle', 'legacy')]
        self.tools = self.root / 'scripts/qualification/full/node_modules'
        self.browser_env = None
        arch = {'aarch64': 'arm64', 'x86_64': 'x64'}[os.uname().machine]
        self.claude = self.current / f'@anthropic-ai/claude-agent-sdk-linux-{arch}/claude'
        self.env = dict(PATH=f'{self.bin}:/usr/bin:/bin', LANG='C.UTF-8', TZ='UTC',
                        GIT_CONFIG_NOSYSTEM='1', GIT_TERMINAL_PROMPT='0', PYTHONDONTWRITEBYTECODE='1',
                        PRODUCT_CASES_ORACLE='npm', CARGO_TARGET_DIR=str(self.target),
                        PASEO_NODE_CLI_ROOT=str(self.legacy / '@getpaseo/cli'),
                        PASEO_NODE_SERVER_ROOT=str(self.legacy / '@getpaseo/server'),
                        PASEO_RELAY_DIST=str(self.legacy / '@getpaseo/relay/dist'),
                        PASEO_RELAY_V021_DIST=str(self.current / '@getpaseo/relay/dist'))
        # Only the compiler uses the shared target. Pin its JSON artifacts before use.
        repo = Path(git(ROOT, 'rev-parse', '--path-format=absolute', '--git-common-dir')).parent
        self.cache = repo / 'target/shared-dev'
        self.cache.mkdir(exist_ok=True, parents=True)
        managed = ROOT / 'scripts/cargo-queued'
        self.cargo_tool = managed if managed.is_file() else tool('cargo')
        for name in ('rustc', 'rustdoc'):
            (self.bin / name).symlink_to(tool(name))
        # A queue shim searches PATH for Cargo, excluding its own directory.
        # Aliasing the shim as tools/cargo recurses into the shim indefinitely.
        if self.cargo_tool.parent.name == 'build-queue':
            self.env['PATH'] = f"{self.cargo_tool.parent}:{self.env['PATH']}"
            backend = next((p for entry in os.get_exec_path() if (p := Path(entry) / 'cargo').is_file()
                            and os.access(p, os.X_OK) and not p.samefile(self.cargo_tool)
                            and 'build-queue' not in p.resolve().parts), None)
            check(backend, 'missing_cargo_backend')
            self.env['RUST_PASEO_REAL_CARGO'] = str(backend)
        else:
            # Public checkouts do not ship the host queue. Serialize their Cargo
            # calls across concurrent full invocations sharing this target.
            wrapper = self.bin / 'build-queue/cargo'
            wrapper.parent.mkdir()
            command = shlex.join([str(tool('flock')), str(self.cache / '.full.lock'), str(self.cargo_tool)])
            wrapper.write_text('#!/bin/sh\nexec ' + command + ' "$@"\n')
            wrapper.chmod(0o700)
            self.cargo_tool = wrapper
            self.env['PATH'] = f"{wrapper.parent}:{self.env['PATH']}"
        self.env.update(GIT_CONFIG_GLOBAL='/dev/null', NO_COLOR='1', TERM='dumb', PI_OFFLINE='1',
                        RP3H_CLAUDE_BINARY=str(self.claude), PASEO_TEST_BINARY=str(self.binary),
                        PASEO_QUALIFICATION_NODE_MODULES=str(self.current),
                        RUST_PASEO_FORCE_LOCAL='1', RUST_PASEO_OFFLOAD='0', RUST_PASEO_DISABLE_SCCACHE='1')

    def rust_env(self):
        return {key: os.environ.get(key, str(Path.home() / ('.' + key[:-5].lower())))
                for key in ('CARGO_HOME', 'RUSTUP_HOME')}

    def run(self, args, *, seconds=300, cwd=None, extra=None, build=False, capture=False, on_line=None,
            capture_stderr=False):
        # Short HOME is important for Unix-domain socket paths. No provider or login PATH.
        with tempfile.TemporaryDirectory(prefix='full-', dir='/tmp') as tmp:
            env = dict(self.env, HOME=tmp, PASEO_HOME=tmp + '/daemon', TMPDIR=tmp)
            if extra and 'RESTART_TEST_CLI' in extra:
                check_restart_root(extra.get('TMPDIR', tmp))
            if build:
                env.update(self.rust_env())
                env.update(PATH=os.environ['PATH'], CARGO_INCREMENTAL='1', CARGO_BUILD_JOBS='3',
                           RUST_PASEO_SPLIT_TEST='0',
                           RUST_PASEO_OFFLOAD='0', RUST_PASEO_DISABLE_SCCACHE='1',
                           RUST_PASEO_ISOLATE_HEAVY_WORKTREES='0', CARGO_TARGET_DIR=str(self.cache))
            result = supervise(args, cwd=cwd or self.root, env=env | (extra or {}), timeout=seconds,
                               on_line=on_line, capture_stderr=capture_stderr)
            return result if capture else result.require_clean()

    def cargo(self, *args, cwd=None, strict=True, on_line=None):
        check(not any(os.getenv(k) == '1' for k in ('RUST_PASEO_QUEUE_BYPASS', 'RUST_PASEO_QUEUE_ACTIVE')),
              'nested_queue')
        cmd = ['sh', '-c', 'exec "$@" 2>&1', 'cargo', self.cargo_tool, args[0], '--locked', *args[1:]]
        result = self.run(cmd, cwd=cwd, seconds=9600, build=True, capture=not strict, on_line=on_line)
        if not strict:
            return result
        if result.returncode:
            raise CargoFailure.from_result(args[0], result, cwd or self.root, self.sha)
        return result.stdout.decode(errors='replace')

    def check_node(self):
        version = locked_node_version(self.root)
        check(self.run(['node', '--version']).stdout.strip() == ('v' + version).encode(), 'node_version')

    def modules(self, *, tools=True, legacy=True, current=True):
        self.check_node()
        for modules, needed in ((self.current, current), (self.legacy, legacy), (self.tools, tools)):
            if not needed:
                continue
            result = self.run([tool('npm'), 'ci', '--ignore-scripts', '--no-audit', '--no-fund',
                               '--fetch-retries=1', '--prefer-offline', '--registry=https://registry.npmjs.org/'],
                              seconds=600, cwd=modules.parent, extra={'npm_config_cache': str(ROOT / 'target/full-npm-cache')})
            check(not result.returncode, 'npm_ci_failed')
            if modules == self.tools:
                check((modules / '.bin/pi').is_file() and (modules / 'playwright/index.mjs').is_file(),
                      'tool_install_failed')
                continue
            version = '0.21.0' if modules == self.current else '0.18.2'
            check((modules / 'ws/package.json').is_file(), 'missing_ws')
            for name in ('cli', 'server', 'protocol', 'client', 'relay'):
                pkg = decode((modules / '@getpaseo' / name / 'package.json').read_bytes())
                check(pkg['version'] == version, 'fixture_version')
            # npm ci hoists packages. Older drivers resolve via cli/node_modules.
            if modules == self.current:
                continue
            nested = modules / '@getpaseo/cli/node_modules'
            nested.mkdir(exist_ok=True)
            for name in ('@getpaseo', 'ws'):
                if not (nested / name).exists():
                    (nested / name).symlink_to(modules / name)
        (self.root / 'target').mkdir(exist_ok=True)
        if current:
            (self.root / 'node_modules').symlink_to(self.current)
            latest = self.root / 'target/upstream-ref/latest'
            latest.mkdir(parents=True, exist_ok=True)
            (latest / 'node_modules').symlink_to(self.current)
        (self.root / 'target/shared-dev').symlink_to(self.target)
        (self.root / 'target/debug').symlink_to(self.debug)

    def opencode_env(self):
        # Keep the executable off PATH, including for the missing-provider case.
        cpu, machine = {'aarch64': ('arm64', 183), 'x86_64': ('x64', 62)}[os.uname().machine]
        package = self.tools / f'opencode-linux-{cpu}'
        binary = package / 'bin/opencode'
        check(binary.is_file() and os.access(binary, os.X_OK) and binary.resolve() == binary,
              'opencode_unavailable')
        with binary.open('rb') as stream:
            header = stream.read(20)
        check(header[:6] == b'\x7fELF\x02\x01' and int.from_bytes(header[18:20], 'little') == machine,
              'opencode_architecture')
        version = decode((package / 'package.json').read_bytes())['version']
        check(version == '1.19.6', 'opencode_version')
        probe = self.run([binary, '--version'], seconds=30,
                         extra={'OPENCODE_DISABLE_MODELS_FETCH': '1', 'OPENCODE_DISABLE_AUTOUPDATE': '1',
                                'OPENCODE_DISABLE_DEFAULT_PLUGINS': '1'})
        check(not probe.returncode and probe.stdout.strip() == version.encode(), 'opencode_version')
        return {'OPENCODE_BIN': str(binary), 'PASEO_SDK_MODULES': str(self.current)}

    def prepare_browser(self):
        from browser import VERSION

        self.browser_env = {}
        # A newer Chrome on PATH can close the official client's loopback
        # WebSocket before the handshake. Replays need the same build as CI.
        folder = self.base / 'browser'
        result = self.run([*PY, '-I', '-S', self.tools.parent / 'browser.py',
                           ROOT / 'target/full-playwright', folder], seconds=600)
        if result.returncode:
            return
        browser = str(folder / 'headless_shell')
        version = self.run([browser, '--version'], seconds=30)
        check(version.returncode == 0 and version.stdout.strip() == f'Chromium {VERSION}'.encode(),
              'browser_drift')
        self.browser_env = dict(PASEO_TEST_CHROMIUM=browser, CHROMIUM_EXECUTABLE=browser)

    def browser(self):
        check(self.browser_env, 'chromium_unavailable')
        return self.browser_env

    def relocate(self, files):
        """Change installation prefixes only in disposable test/fixture sources."""
        host = '/home/ubuntu/ws/project/'
        old = host + '.tools/node/lib/node_modules'
        repo = host + 'rust-paseo/'
        changes = [(old + '/@getpaseo/cli/node_modules', self.legacy), (old, self.legacy),
                   ('/home/ubuntu/.local/bin/pi', self.tools / '.bin/pi'),
                   ('/home/ubuntu/.local/bin/claude', self.claude),
                   (repo + 'target/upstream-ref/paseo-0.21.0/node_modules', self.current),
                   (repo + 'target/wt-rp-4c-cutover-readiness-pack', self.target),
                   (repo + 'target/upstream-ref/latest/node_modules', self.current),
                   (repo + 'target/shared-dev', self.target), (repo + 'target/wt-rp-3h-latest-v021-compat', self.target),
                   (repo + 'scripts/cargo-queued', self.cargo_tool),
                   (repo + 'target/upstream-ref/latest', self.root / 'target/upstream-ref/latest'),
                   ('/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core', self.cache)]
        for path in files:
            if path.startswith(('scripts/qualification/', 'scripts/product_cases/', 'scripts/verify_preflight/')):
                continue
            src = self.root / path
            check(not src.is_symlink(), 'fixture_symlink')
            data = original = src.read_bytes()
            if path == FOLDER_TREE:
                # Both product catalogs pin the original bytes. Only the SDK
                # tests use the loader, so give them a private, relocated copy.
                old = f"const baseline = '{repo}target/upstream-ref/latest/node_modules/@getpaseo';".encode()
                check(data.count(old) == 1, 'folder_baseline_drift')
                baseline = json.dumps(str(self.current / '@getpaseo'))
                dest = self.root / FOLDER_COPY
                dest.parent.mkdir(parents=True, exist_ok=True)
                with dest.open('xb') as stream:
                    stream.write(data.replace(old, f'const baseline = {baseline};'.encode()))
                continue
            if path in FOLDER_IMPORTERS:
                data = folder_import(data)
            if path == 'scripts/restart_perf/build.py':
                # The absolute target here is literal build metadata compared by
                # pin_metadata. No benchmark or historical build is dispatched.
                src.write_bytes(self.restart_metadata(data))
                continue
            if path in RESTART_TEMP_DIRS:
                data = restart_tempdirs(path, data)
            if path in CLI_CRASH:
                data = lifecycle_owners(path, data)
            data = sdk_interrupt(path, data)
            if path == 'scripts/restart_perf/test_recovery.py':
                # Only the setUp fixture changes. Keep copy_pin's real digest
                # and file checks, and exercise recovery on this run's package.
                before = b'copy_pin(PIN, self.binary, pin_metadata(source(BASE)))'
                check(data.count(before) == 1, 'restart_setup_drift')
                data = b'import os\n' + data.replace(before,
                    b'copy_pin(Path(os.environ["RESTART_TEST_CLI"]), self.binary, '
                    b'{"sha256": os.environ["RESTART_TEST_SHA256"]})')
            for prefix, replacement in changes:
                data = data.replace(prefix.encode(), os.fsencode(replacement))
            if path.endswith('.rs') and '/tests/' in path:
                # Cargo's embedded CARGO_BIN_EXE_* points into a writable shared
                # cache. Bind integration fixtures to this invocation only.
                for binary in (self.binary, self.daemon, self.interop):
                    reference = f'env!("CARGO_BIN_EXE_{binary.name}")'.encode()
                    data = data.replace(reference, json.dumps(str(binary), ensure_ascii=False).encode())
                check(b'CARGO_BIN_EXE_' not in data, 'unknown_native_fixture')
            if path == 'tests/web-permission-modes.mjs':
                # This older client used route.continue to retrieve the hosted app.
                # Serve the exact same pinned package as web-workspace-sessions.
                route = b'new URL(r.request().url()).origin === origin ? r.continue() : r.abort()'
                check(data.count(route) == 1, 'browser_route_drift')
                data = data.replace(route, b'''{
                    const url = new URL(r.request().url());
                    if (url.origin !== origin || r.request().method() !== 'GET') return r.abort();
                    const assets = resolve('node_modules/@getpaseo/server/dist/server/web-ui');
                    const file = resolve(assets, '.' + decodeURIComponent(url.pathname));
                    if (file !== assets && !file.startsWith(assets + '/')) return r.abort();
                    return r.fulfill({path: file === assets ? assets + '/index.html' : file})
                      .catch(() => r.abort());
                }''')
                data = data.replace(b'await browser.newContext({', b'await browser.newContext({ serviceWorkers: "block",')
                start, end = data.index(b'const hash = execFileSync('), data.index(b'writeFileSync(\n  home')
                data = (b'import {resolve} from "node:path";\nimport bcrypt from "bcryptjs";\n'
                        + data[:start] + b'const hash = await bcrypt.hash(password, 4);\n' + data[end:])
                check(b'.continue(' not in data and b'serviceWorkers: "block"' in data, 'external_browser_route')
            if path == 'scripts/rp-3h-upstream-inventory.mjs':
                data = data.replace(b"resolve(oldRoot, '../..')", b"resolve(oldRoot, 'cli')")
            if path == 'scripts/tests/test_parity_lists.py':
                method = b'def test_age_is_volatile_but_not_presence('
                if data.count(method) == 2:
                    data = data.replace(method, method[:-1] + b'_first(', 1)
            # These Node oracles normally launch Cargo again. Use the already
            # pinned probe from this very build, preserving stdin and checks.
            if path in ('scripts/rp-3a-daemon-oracle.mjs', 'scripts/relay_bridge_oracle.mjs'):
                name = 'hello_probe' if '3a' in path else 'relay_bridge_probe'
                start = data.index(b'spawnSync(', data.index(b'const rust = '))
                end = data.index(b'], {', start)
                binary = json.dumps(str(self.debug / 'examples' / name)).encode()
                data = data[:start] + b'spawnSync(' + binary + b', [' + data[end:]
            if data != original:
                src.write_bytes(data)

    def restart_metadata(self, data):
        # Both commits of the historical A/A trial have identical build inputs.
        # Recreate just their ls-tree projection in the disposable object store.
        # Neither commit needs to be reachable from a public shallow checkout.
        record = self.root / 'scripts/restart_perf/evidence/round4.json'
        check(bundle.sha256(record) == 'c5ab70acdd4cf5b0926509a0876aafcf55ff0282a282d49ba555326036b80ddd',
              'restart_record_drift')
        products = decode(record.read_bytes())['products']
        listing = self.root / 'scripts/qualification/full/restart-inputs.ls-tree'
        check(products['inputs'] == dict.fromkeys('AB', bundle.sha256(listing)), 'restart_inputs_drift')
        tree = subprocess.check_output(['git', 'mktree', '--missing'], cwd=self.root,
                                       input=listing.read_bytes(), stderr=subprocess.DEVNULL, timeout=10).strip()
        old = b'e6c5d871bda0c6e77bf67b490b521b0c53846158'
        lookup = b'git("ls-tree", rev, "--", *INPUTS)'
        check(data.count(old) == data.count(lookup) == 1, 'restart_metadata_drift')
        revisions = repr((products['base'], products['head'])).encode()
        return data.replace(old, self.sha.encode()).replace(lookup,
            b'git("ls-tree", "' + tree + b'" if rev in ' + revisions + b' else rev, "--", *INPUTS)')


@contextmanager
def checkout(sha):
    (ROOT / 'target').mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=ROOT / 'target', prefix='full-') as tmp:
        yield Tree(Path(tmp), sha)


def unique(pairs):
    data = dict(pairs)
    check(len(data) == len(pairs), 'duplicate_key')
    return data


def decode(data):
    return json.loads(data, object_pairs_hook=unique)
