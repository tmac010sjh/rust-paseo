#!/usr/bin/env node
// Real CLI help only. Every process receives an explicit temporary --home;
// never executes an action, starts a daemon or consumes model quota.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
const exec = promisify(execFile);
const repo = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const mode = process.argv[2];
assert(process.argv.length === 3 && ['--write', '--check'].includes(mode), 'usage: rp-3h-cli-help-oracle.mjs --write|--check');
const roots = {
  '0.18.2': process.env.PASEO_CLI_V018_ROOT ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli',
  '0.21.0': process.env.PASEO_CLI_V021_ROOT ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/cli',
};
const coreCommands = new Set(['agent', 'archive', 'attach', 'daemon', 'host', 'import', 'inspect', 'logs', 'ls', 'project', 'provider', 'run', 'send', 'status', 'stop', 'wait', 'workspace', 'worktree']);
const versions = {};
for (const [version, root] of Object.entries(roots)) {
  assert.equal(JSON.parse(await readFile(join(root, 'package.json'), 'utf8')).version, version);
  const home = await mkdtemp(join(tmpdir(), 'rp-3h-cli-help-'));
  try {
    const help = {};
    const pending = [[]];
    while (pending.length) {
      assert(Object.keys(help).length < 160, 'unexpected command tree size');
      const command = pending.shift();
      const { stdout } = await exec(process.execPath, [join(root, 'dist/index.js'), '--home', home, ...command, '--help'], {
        cwd: home,
        env: { ...process.env, HOME: home, PASEO_HOME: home, XDG_CONFIG_HOME: home, CI: '1', NO_COLOR: '1', DO_NOT_TRACK: '1', COLUMNS: '90' },
        timeout: 20000, maxBuffer: 256 * 1024,
      });
      assert(stdout.startsWith('Usage: paseo'), 'CLI help did not complete');
      const text = stdout.replaceAll(home, '<isolated-home>').replaceAll(root, '<read-only-cli>');
      const key = command.join(' ') || '<root>';
      help[key] = text;
      const section = text.split('\nCommands:\n')[1] ?? '';
      for (const line of section.split('\n')) {
        const match = /^  ([a-z][a-z0-9-]*)(?:\|[a-z][a-z0-9-]*)?(?=\s|$)/.exec(line);
        if (!match || match[1] === 'help' || (!command.length && !coreCommands.has(match[1]))) continue;
        pending.push([...command, match[1]]);
      }
    }
    versions[version] = Object.fromEntries(Object.entries(help).sort(([a], [b]) => a.localeCompare(b)));
  } finally {
    await rm(home, { recursive: true, force: true });
  }
}
const old = versions['0.18.2'], latest = versions['0.21.0'];
const result = {
  format: 1,
  scope: 'Actual core CLI help tree only; actions, authentication and RPCs are not executed or claimed.',
  versions,
  added: Object.keys(latest).filter(key => !(key in old)),
  removed: Object.keys(old).filter(key => !(key in latest)),
  changed: Object.keys(latest).filter(key => key in old && latest[key] !== old[key]),
  isolation: { temporary_explicit_home: true, actions_executed: false, production_access: false },
};
const file = join(repo, 'tests/fixtures/rp-3h-v021/cli-help.json');
const output = JSON.stringify(result, null, 2) + '\n';
if (mode === '--check') assert.equal(await readFile(file, 'utf8'), output, 'CLI help contract drifted');
else await writeFile(file, output);
console.log(JSON.stringify({ ok: true, mode, help_commands: Object.fromEntries(Object.entries(versions).map(([v, help]) => [v, Object.keys(help).length])), added: result.added, removed: result.removed, changed: result.changed, production_access: false }));
