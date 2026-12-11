// Real Node server transport/model reader and real Claude SDK initialization,
// with explicit offline executables only. Imported by rp-3i-node-catalog.mjs.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { quiet } from '../scripts/relay_bridge_harness.mjs';

export async function nativeOracle(reference, sandbox, cwd) {
  const root = path.join(sandbox.root, 'native-oracle');
  await mkdir(root, { recursive: true });
  const fixture = await readFile(new URL('./rp-3i-provider-fixture.py', import.meta.url));
  const env = { PATH: '/usr/bin:/bin', HOME: root, CLAUDE_CONFIG_DIR: path.join(root, '.claude'), CODEX_HOME: path.join(root, '.codex'), RP3I_FIXTURE_ROOT: root };
  for (const role of ['claude', 'codex']) await writeFile(path.join(root, `${role}-catalog`), fixture, { mode: 0o700 });
  const children = new Set();
  const launch = (binary, args) => {
    const child = spawn(binary, args, { cwd, env, stdio: ['pipe', 'pipe', 'pipe'] });
    children.add(child);
    child.once('exit', () => children.delete(child));
    return child;
  };
  try {
  const { CodexAppServerClient } = await import(pathToFileURL(path.join(reference.root, 'server/dist/server/server/agent/providers/codex/app-server-transport.js')).href);
  const { CodexAppServerAgentClient } = await import(pathToFileURL(path.join(reference.root, 'server/dist/server/server/agent/providers/codex-app-server-agent.js')).href);
  const codex = new CodexAppServerAgentClient(quiet);
  let disposed = 0;
  codex.startAppServer = async () => {
    const child = launch(path.join(root, 'codex-catalog'), ['app-server']);
    const client = new CodexAppServerClient(child, quiet);
    await client.request('initialize', { clientInfo: { name: 'codex_app_server_daemon', title: 'Codex App Server Daemon', version: '0.0.0' }, capabilities: { experimentalApi: true } });
    client.notify('initialized', {});
    const dispose = client.dispose.bind(client);
    client.dispose = async () => { disposed++; await dispose(); };
    return client;
  };
  const codexModels = await codex.fetchModelsFromAppServer();
  assert.equal(disposed, 1);
  assert.equal(codexModels[0].id, `fixture-${path.basename(cwd)}`);

  const { discoverClaudeModels } = await import(pathToFileURL(path.join(reference.root, 'server/dist/server/server/agent/providers/claude/model-discovery.js')).href);
  const require = createRequire(path.join(reference.root, 'server/package.json'));
  const { query } = await import(pathToFileURL(require.resolve('@anthropic-ai/claude-agent-sdk')).href);
  let claudeClosed;
  const claudeExit = new Promise(resolve => { claudeClosed = resolve; });
  const claudeModels = await discoverClaudeModels({ resolveBinary: async () => path.join(root, 'claude-catalog'), env }, (input, context) => {
    assert.equal(input.options.persistSession, false);
    assert.deepEqual(input.options.tools, []);
    assert.deepEqual(input.options.mcpServers, {});
    assert.equal(input.options.strictMcpConfig, true);
    assert.deepEqual(input.options.settings, { disableAllHooks: true });
    return query({ ...input, options: { ...input.options, cwd, env,
      spawnClaudeCodeProcess(options) {
        const child = launch(path.join(root, 'claude-catalog'), options.args);
        context.onChildProcess(child);
        child.once('exit', () => claudeClosed());
        return child;
      },
    } });
  });
  await claudeExit;
  assert.equal(claudeModels[0].value, `fixture-${path.basename(cwd)}`);
  return { claude: { id: claudeModels[0].value, label: claudeModels[0].displayName }, codex: codexModels[0] };
  } finally {
    await Promise.all([...children].map(child => new Promise(resolve => {
      child.once('exit', resolve);
      child.kill('SIGKILL');
    })));
  }
}

export async function checkNative(client, cwd, expected) {
  for (const provider of ['claude', 'codex']) {
    const rows = await Promise.all(Array.from({ length: 12 }, (_, i) => i % 2 ? client.listProviderModes(provider, { cwd }) : client.listProviderModels(provider, { cwd })));
    assert(rows.every(p => p.error === null));
    assert.equal(rows[0].models.length, 1);
    for (const field of ['id', 'label']) assert.equal(rows[0].models[0][field], expected[provider][field]);
    assert.equal(rows[0].models[0].provider, provider);
    assert.equal(rows[0].models[0].thinkingOptions, undefined, 'execution codecs do not apply effort options yet');
    assert.deepEqual(rows[1].modes.map(m => m.id), provider === 'claude' ? ['plan', 'default', 'acceptEdits', 'bypassPermissions'] : ['auto']);
  }
  const snapshot = await client.getProvidersSnapshot({ cwd });
  for (const provider of ['claude', 'codex']) assert(snapshot.entries.some(e => e.provider === provider && e.status === 'ready' && e.models[0].id === expected[provider].id));
  const availability = await client.listAvailableProviders();
  assert(availability.providers.filter(e => ['claude', 'codex'].includes(e.provider)).every(e => e.available));
}
