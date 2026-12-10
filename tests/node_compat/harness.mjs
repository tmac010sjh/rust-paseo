import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

export const ROOT = fileURLToPath(new URL('../../', import.meta.url));
export const BASELINE = '0.18.2';
const DEFAULT_CLI_ROOT = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli';

export class CompatFailure extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

// Resolve from the installed CLI: client/protocol are commonly nested dependencies.
// Never install packages or write to the reference installation.
export async function loadReference(cliRoot = process.env.PASEO_NODE_CLI_ROOT ?? DEFAULT_CLI_ROOT) {
  const cliPath = path.resolve(cliRoot);
  const cliPackage = JSON.parse(await readFile(path.join(cliPath, 'package.json'), 'utf8'));
  const require = createRequire(path.join(cliPath, 'package.json'));
  const clientEntry = require.resolve('@getpaseo/client/node');
  const clientRoot = path.resolve(path.dirname(clientEntry), '../..');
  const protocolEntry = require.resolve('@getpaseo/protocol/messages');
  const protocolRoot = path.resolve(path.dirname(protocolEntry), '..');
  const versions = {
    cli: cliPackage.version,
    client: JSON.parse(await readFile(path.join(clientRoot, 'package.json'), 'utf8')).version,
    protocol: JSON.parse(await readFile(path.join(protocolRoot, 'package.json'), 'utf8')).version,
  };
  for (const [name, version] of Object.entries(versions)) {
    if (version !== BASELINE) {
      throw new CompatFailure('BASELINE_MISMATCH', `${name} must be ${BASELINE}, found ${version}`);
    }
  }
  const [client, protocol, ws] = await Promise.all([
    import(pathToFileURL(clientEntry).href),
    import(pathToFileURL(protocolEntry).href),
    import(pathToFileURL(require.resolve('ws')).href),
  ]);
  return { client, protocol, ws: ws.default ?? ws, versions, cliEntry: path.join(cliPath, 'bin/paseo') };
}

export async function makeSandbox() {
  const base = path.join(ROOT, 'target/node-compat/tmp');
  await mkdir(base, { recursive: true, mode: 0o700 });
  const root = await mkdtemp(path.join(base, 'case-'));
  for (const name of ['home', 'paseo', 'config', 'cache', 'data', 'state', 'tmp', 'project']) {
    await mkdir(path.join(root, name), { mode: 0o700 });
  }
  const env = isolatedEnv(root);
  return { root, env, cleanup: () => rm(root, { recursive: true, force: true }) };
}

export function isolatedEnv(root, inherited = process.env) {
  // Deliberate allowlist: no credentials, PASEO_HOST, NODE_OPTIONS or production config.
  return {
    PATH: inherited.PATH ?? '/usr/bin:/bin',
    LANG: 'C.UTF-8',
    LC_ALL: 'C.UTF-8',
    TZ: 'UTC',
    TERM: 'dumb',
    NO_COLOR: '1',
    HOME: path.join(root, 'home'),
    PASEO_HOME: path.join(root, 'paseo'),
    XDG_CONFIG_HOME: path.join(root, 'config'),
    XDG_CACHE_HOME: path.join(root, 'cache'),
    XDG_DATA_HOME: path.join(root, 'data'),
    XDG_STATE_HOME: path.join(root, 'state'),
    TMPDIR: path.join(root, 'tmp'),
  };
}

export function assertEndpoint(endpoint) {
  // No implicit default, DNS, URL auth, proxies, TLS or production endpoint in this harness.
  const match = /^127\.0\.0\.1:([1-9][0-9]{0,4})$/.exec(endpoint);
  const port = match && Number(match[1]);
  if (!port || port > 65535 || port === 6767) {
    throw new CompatFailure('UNSAFE_ENDPOINT', 'Expected an explicit ephemeral 127.0.0.1 endpoint other than 6767');
  }
  return endpoint;
}

export function assertCliArgs(args) {
  if (!Array.isArray(args) || args.length === 0 || args.some((arg) => typeof arg !== 'string')) {
    throw new CompatFailure('INVALID_COMMAND', 'Expected a nonempty CLI argument array');
  }
  // The research runner must never dispatch an agent session, including via an alias.
  const allowed = new Set(['status', 'project', 'workspace', 'ls', 'inspect', 'logs', 'send', 'stop', 'archive']);
  if (!allowed.has(args[0]) || args.some((arg) => arg === '--' || /^--(?:host|home)(?:=|$)/.test(arg))) {
    throw new CompatFailure('UNSAFE_COMMAND', 'Command must be an allowed compatibility vector without target overrides');
  }
}

export async function runProcess(command, args, { sandbox, timeoutMs = 8000, maxBytes = 1024 * 1024 } = {}) {
  assert(sandbox?.root && sandbox?.env, 'runProcess requires an isolated sandbox');
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd: path.join(sandbox.root, 'project'), env: sandbox.env,
      shell: false, detached: process.platform !== 'win32', stdio: ['ignore', 'pipe', 'pipe'],
    });
    const stdout = [];
    const stderr = [];
    let byteCount = 0;
    let failure;
    let escalation;
    const signal = (name) => {
      try {
        if (process.platform === 'win32') child.kill(name);
        else process.kill(-child.pid, name);
      } catch (error) {
        if (error.code !== 'ESRCH') failure ??= new CompatFailure('CLEANUP_FAILED', 'Could not terminate test process');
      }
    };
    const terminate = (code, message) => {
      if (failure) return;
      failure = new CompatFailure(code, message);
      signal('SIGTERM');
      escalation = setTimeout(() => signal('SIGKILL'), 300);
    };
    const timer = setTimeout(() => terminate('PROCESS_TIMEOUT', 'Compatibility command exceeded its deadline'), timeoutMs);
    const receive = (stream) => (chunk) => {
      byteCount += chunk.length;
      if (byteCount > maxBytes) {
        terminate('OUTPUT_LIMIT', 'Compatibility command exceeded its output limit');
        return;
      }
      if (stream === 'stdout') stdout.push(chunk);
      else stderr.push(chunk);
    };
    child.stdout.on('data', receive('stdout'));
    child.stderr.on('data', receive('stderr'));
    child.once('error', () => {
      failure ??= new CompatFailure('SPAWN_FAILED', 'Could not start compatibility command');
    });
    child.once('close', (code, exitSignal) => {
      clearTimeout(timer);
      clearTimeout(escalation);
      if (failure) reject(failure);
      else resolve({ code, signal: exitSignal, stdout: Buffer.concat(stdout).toString('utf8'), stderr: Buffer.concat(stderr).toString('utf8') });
    });
  });
}

export async function withinDeadline(operation, timeoutMs = 2000, operationId) {
  // Labels are static operation names, never request input or child diagnostics.
  assert(operationId === undefined || /^[a-z][a-z0-9.-]{0,79}$/.test(operationId));
  let timer;
  try {
    return await Promise.race([
      operation,
      new Promise((_, reject) => {
        timer = setTimeout(() => {
          const error = new CompatFailure('OPERATION_TIMEOUT', 'SDK operation exceeded its deadline');
          error.deadline = { timeoutMs, ...(operationId ? { operation: operationId } : {}) };
          reject(error);
        }, timeoutMs);
      }),
    ]);
  } finally { clearTimeout(timer); }
}

export async function runCli(reference, endpoint, args, sandbox, rustCli) {
  assertEndpoint(endpoint);
  assertCliArgs(args);
  const command = rustCli ?? process.execPath;
  const argv = rustCli ? [] : [reference.cliEntry];
  const result = await runProcess(command, [...argv, ...args, '--host', endpoint, '--json'], { sandbox });
  if (result.signal || result.code === null) {
    throw new CompatFailure('PROCESS_SIGNAL', 'CLI terminated without a normal exit code');
  }
  const channel = result.code === 0 ? 'stdout' : 'stderr';
  if (channel === 'stderr' && result.stdout.trim()) {
    throw new CompatFailure('CLI_WRONG_CHANNEL', 'Failed Node CLI commands must leave stdout empty');
  }
  let data;
  try {
    data = JSON.parse(result[channel]);
  } catch {
    // Do not leak arbitrary child output (which may include future auth diagnostics).
    throw new CompatFailure('CLI_INVALID_JSON', `CLI ${channel} must contain exactly one JSON document`);
  }
  return { code: result.code, channel, data };
}

export function normalize(value, replacements = []) {
  if (typeof value === 'string') {
    for (const [from, to] of replacements) value = value.replaceAll(from, to);
    return value;
  }
  if (Array.isArray(value)) return value.map((item) => normalize(item, replacements));
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [
      key, /^(authorization|auth|cookie|set-cookie|token|password|secret|localCredential|api[_-]?key)$/i.test(key)
        ? '<redacted>' : normalize(item, replacements),
    ]));
  }
  return value;
}

export function normalizeCli(value, replacements = []) {
  const normalized = normalize(value, replacements);
  if (Array.isArray(normalized?.data)) {
    for (const item of normalized.data) {
      if (item && Object.hasOwn(item, 'created')) {
        if (typeof item.created !== 'string' || !/^(just now|\d+ (second|minute|hour|day|week|month|year)s? ago)$/.test(item.created)) {
          throw new CompatFailure('INVALID_RELATIVE_AGE', 'ls.created must be a Node relative-age string');
        }
        item.created = '<relative-age>';
      }
    }
  }
  return normalized;
}

export function compareJson(actual, expected) {
  // deepStrictEqual preserves array order, missing vs null, and scalar types.
  try {
    assert.deepStrictEqual(actual, expected);
  } catch {
    throw new CompatFailure('CLI_CONTRACT_MISMATCH', 'Structured CLI output differs from the Node Oracle');
  }
}

export function newReport(mode) {
  return {
    schemaVersion: 1, baselineVersion: BASELINE, mode, status: 'passed', fullInterop: false,
    checks: [], pending: ['node-client-to-rust-daemon', 'node-cli-to-rust-daemon', 'rust-cli-to-node-daemon'],
    summary: { passed: 0, failed: 0 },
    metrics: { performanceComparison: null, memoryComparison: null },
  };
}

export async function check(report, id, operation) {
  const start = performance.now();
  try {
    const result = await operation();
    report.checks.push({ id, status: 'passed', durationMs: Math.round(performance.now() - start) });
    report.summary.passed++;
    return result;
  } catch (error) {
    report.checks.push({
      id, status: 'failed', durationMs: Math.round(performance.now() - start),
      code: error instanceof CompatFailure ? error.code : 'ASSERTION_FAILED',
      ...(error instanceof CompatFailure && error.code === 'OPERATION_TIMEOUT' ? { deadline: error.deadline } : {}),
      ...(error?.code === 'ERR_ASSERTION' ? { assertion: {
        operator: error.operator,
        // Only field/key shape; never store assertion values or third-party error messages.
        actualType: error.actual === null ? 'null' : typeof error.actual,
        expectedType: error.expected === null ? 'null' : typeof error.expected,
      } } : {}),
    });
    report.summary.failed++;
    report.status = 'failed';
    throw error;
  }
}

export async function writeReport(reportPath, report) {
  const target = path.resolve(ROOT, reportPath);
  const relative = path.relative(await realpath(ROOT), target);
  if (relative.startsWith('..') || path.isAbsolute(relative) || !relative) {
    throw new CompatFailure('UNSAFE_REPORT_PATH', 'Report must be inside this worktree');
  }
  // Resolve the existing parent too, so a symlink cannot redirect a report outside the worktree.
  // Report parents must exist; callers create only their own target directory.
  const parent = await realpath(path.dirname(target));
  const parentRelative = path.relative(await realpath(ROOT), parent);
  if (parentRelative.startsWith('..') || path.isAbsolute(parentRelative)) {
    throw new CompatFailure('UNSAFE_REPORT_PATH', 'Report parent resolves outside this worktree');
  }
  await writeFile(target, `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600, flag: 'wx' });
}
