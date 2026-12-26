// Run from the repository root with Node 24+, Playwright Chromium and Pillow:
// node tests/web-workspace-sessions.mjs /path/to/playwright/index.mjs /path/to/paseo-daemon
import assert from 'node:assert/strict';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createReadStream } from 'node:fs';
import { mkdir, readFile, unlink, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { createConnection, createServer } from 'node:net';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { ROOT, makeSandbox, runProcess } from './node_compat/harness.mjs';
import { startControlledRust, prepareProject, until } from './node_compat/integration.mjs';
import { connectClient } from './node_compat/oracle.mjs';

const { chromium } = await import(process.argv[2] ?? 'playwright');
const binary = path.resolve(process.argv[3] ?? 'target/debug/paseo-daemon');
const baseline = process.env.PASEO_UPSTREAM_REF ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest';
const server = path.join(baseline, 'node_modules/@getpaseo/server');
const assets = path.join(server, 'dist/server/web-ui');
const origin = 'https://app.paseo.sh';
const upstream = createRequire(path.join(server, 'package.json'));
const reference = { client: await import(upstream.resolve('@getpaseo/client/node')) };
const output = path.join(ROOT, 'target/web-workspace-sessions');
const sandbox = await makeSandbox();
sandbox.env.PATH = '/usr/bin:/bin';
const cwd = path.join(sandbox.root, 'project');
const password = randomBytes(24).toString('base64url');
let daemon, observer, browser, page, stage = 'setup';
const report = {
  web: JSON.parse(await readFile(path.join(server, 'package.json'))).version,
  observer: JSON.parse(await readFile(path.join(baseline, 'node_modules/@getpaseo/client/package.json'))).version,
  provider: 'controlled-provider.py',
};

async function start(mcpEndpoint) {
  daemon = await startControlledRust(binary, sandbox, { mcpEndpoint });
  observer = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
}

async function restart(mcpEndpoint) {
  stage = 'restart';
  await page.context().close();
  await observer.close();
  await daemon.close();
  await start(mcpEndpoint);
}

// The daemon's ready record only advertises the WebSocket address.
async function loopbackPort() {
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  await new Promise(resolve => server.close(resolve));
  return port;
}

async function checkMcp(port, ids) {
  stage = 'MCP directory creation after restart';
  const socket = createConnection({ host: '127.0.0.1', port });
  socket.setTimeout(10000, () => socket.destroy());
  try {
    await once(socket, 'connect');
    const lines = createInterface({ input: socket })[Symbol.asyncIterator]();
    const send = message => socket.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\n');
    async function request(method, params) {
      const id = randomUUID();
      send({ id, method, params });
      const response = JSON.parse((await lines.next()).value);
      assert.equal(response.id, id);
      assert(response.result);
      return response.result;
    }
    async function tool(name, args) {
      const result = await request('tools/call', { name, arguments: args });
      assert.equal(result.isError, false);
      return result.structuredContent;
    }
    const auth = await request('paseo/authenticate', { token: daemon.clientOptions.localCredential() });
    assert.equal(auth.authorized, true);
    await request('initialize', { protocolVersion: '2025-06-18', capabilities: {},
      clientInfo: { name: 'workspace-check', version: '1' } });
    send({ method: 'notifications/initialized' });
    const expected = new Map(ids.map(([workspace, agent]) => [agent, workspace]));
    for (const title of mcpTitles) {
      const agent = await tool('create_agent', { provider: 'pi', cwd, title, initialPrompt: title });
      assert.equal(agent.workspaceId, ids[0][0]);
      assert.equal(agent.cwd, cwd);
      assert(!expected.has(agent.agentId));
      expected.set(agent.agentId, agent.workspaceId);
    }
    const { agents } = await tool('list_agents', { cwd });
    assert.deepEqual(new Map(agents.map(a => [a.agentId, a.workspaceId])), expected);
    assert.equal((await observer.fetchWorkspaces()).entries.length, ids.length);
    return expected;
  } finally { socket.destroy(); }
}

async function pair() {
  stage = 'pair';
  const context = await browser.newContext({
    viewport: { width: 1340, height: 860 }, serviceWorkers: 'block', locale: 'en-US'
  });
  context.setDefaultTimeout(20000);
  await context.grantPermissions(['local-network-access'], { origin });
  await context.routeWebSocket('**', ws => {
    const url = new URL(ws.url());
    if (url.protocol === 'ws:' && url.host === daemon.endpoint) ws.connectToServer();
    else ws.close();
  });
  // Use the unmodified official bundle. No HTTP request leaves Chromium.
  await context.route('**/*', async route => {
    const url = new URL(route.request().url());
    const file = path.resolve(assets, '.' + decodeURIComponent(url.pathname));
    if (url.origin !== origin || (!file.startsWith(assets + '/') && file !== assets))
      return route.abort();
    await route.fulfill({ path: file === assets ? path.join(assets, 'index.html') : file })
      .catch(() => route.abort());
  });
  page = await context.newPage();
  await page.goto(origin, { waitUntil: 'domcontentloaded' });
  await page.getByText('Direct connection', { exact: true }).click();
  for (const [label, value] of [['localhost', '127.0.0.1'], ['6767', daemon.endpoint.split(':')[1]], ['Optional', password]]) {
    const input = page.getByPlaceholder(label, { exact: true });
    await input.fill(value);
    await input.press('Tab');
  }
  await page.getByText('Connect', { exact: true }).last().click();
  await page.getByText('project', { exact: true }).filter({ visible: true }).first().waitFor();
}

async function capture(name) {
  const png = path.join(sandbox.root, 'page.png');
  try {
    await page.mouse.move(900, 500);
    await page.getByText(/^srv_/).first().waitFor({ state: 'hidden' });
    await page.screenshot({ path: png, mask: [page.locator('input, textarea').filter({ visible: true }), page.getByText(/^srv_/).filter({ visible: true })] });
    const result = await runProcess('python3', ['-c',
      'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2], quality=72)',
      png, path.join(output, name + '.webp')], { sandbox });
    assert.equal(result.code, 0);
  } finally { await unlink(png).catch(() => {}); }
}

const titles = ['Amber session', 'Indigo session'];
const mcpTitles = ['MCP A', 'MCP B'];
const reply = title => page.getByText('compat-reply:' + title, { exact: true }).filter({ visible: true }).first();
const composer = () => page.getByLabel('Message agent...').filter({ visible: true }).last();

async function create(title) {
  stage = 'compose ' + title;
  await page.getByTestId('workspace-create-submit').waitFor();
  await composer().waitFor();
  const model = page.getByText('Select model', { exact: true }).filter({ visible: true }).first();
  const selected = page.getByText('Offline Pi', { exact: true }).filter({ visible: true }).first();
  await model.or(selected).first().waitFor();
  if (await model.isVisible()) {
    await model.click();
    await selected.click();
  }
  await selected.waitFor();
  await composer().fill(title);
  await page.getByTestId('workspace-create-submit').click();
  stage = 'reply ' + title;
  await reply(title).waitFor();
}

async function switchTo(title) {
  stage = 'switch ' + title;
  await page.getByRole('button', { name: new RegExp(title) }).first().click();
  await reply(title).waitFor();
  for (const other of titles.filter(t => t !== title))
    await reply(other).waitFor({ state: 'hidden' });
}

async function checkRecords(projectId, expected) {
  stage = 'inspect ownership and history';
  const { projects } = await observer.listProjects();
  assert.deepEqual(projects.map(p => p.projectId), [projectId]);
  const { entries } = await observer.fetchWorkspaces();
  assert.equal(entries.length, titles.length);
  const allTitles = expected ? [...titles, ...mcpTitles] : [...titles];
  const { entries: agents } = await until(() => observer.fetchAgents(),
    p => p.entries.length === allTitles.length && p.entries.every(e => e.agent.status === 'idle'), 15000);
  if (expected) {
    assert.deepEqual(new Map(agents.map(({ agent }) => [agent.id, agent.workspaceId])), expected);
  }
  assert.deepEqual(agents.map(e => e.agent.title).sort(), allTitles.sort());
  for (const { agent } of agents) {
    assert.equal(agent.cwd, cwd);
    const timeline = await observer.fetchAgentTimeline(agent.id);
    const messages = timeline.entries.map(e => e.item)
      .filter(item => ['user_message', 'assistant_message'].includes(item.type));
    assert.deepEqual(messages.map(m => [m.type, m.text]), [
      ['user_message', agent.title], ['assistant_message', 'compat-reply:' + agent.title],
    ]);
  }
  const ids = [];
  for (const title of titles) {
    const workspace = entries.find(w => w.name === title);
    assert(workspace);
    assert.equal(workspace.projectId, projectId);
    assert.equal(workspace.workspaceDirectory, cwd);
    const members = agents.filter(e => e.agent.workspaceId === workspace.id);
    const matches = members.filter(e => e.agent.title === title);
    assert.equal(matches.length, 1);
    const { agent } = matches[0];
    const scoped = await observer.fetchAgents({ filter: { workspaceId: workspace.id } });
    assert.deepEqual(scoped.entries.map(e => e.agent.id).sort(), members.map(e => e.agent.id).sort());
    ids.push([workspace.id, agent.id]);
  }
  assert.notEqual(ids[0][0], ids[1][0]);
  assert.notEqual(ids[0][1], ids[1][1]);
  return ids;
}

try {
  await mkdir(output, { recursive: true });
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(binary)) hash.update(chunk);
  report.daemonSha256 = hash.digest('hex');
  await prepareProject(sandbox);
  const bcrypt = upstream('bcryptjs');
  const auth = { mode: 'nodeCompatible', password: await bcrypt.hash(password, 4) };
  await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'),
    JSON.stringify({ daemon: { auth, relay: { enabled: false } } }), { mode: 0o600 });
  await start();
  const { project, error } = await observer.addProject(cwd);
  assert.equal(error, null);
  browser = await chromium.launch({ headless: true, executablePath: process.env.PASEO_TEST_CHROMIUM,
    args: ['--disable-dev-shm-usage'], env: sandbox.env });
  await pair();
  await create(titles[0]);
  stage = 'second draft';
  await page.getByLabel('Create a new workspace for project', { exact: true }).click();
  await create(titles[1]);
  const ids = await checkRecords(project.projectId);
  await switchTo(titles[0]);
  await capture('before-restart');
  await switchTo(titles[1]);

  const port = await loopbackPort();
  await restart('127.0.0.1:' + port);
  assert.deepEqual(await checkRecords(project.projectId), ids);
  await pair();
  await switchTo(titles[0]);
  await switchTo(titles[1]);
  await capture('after-restart');
  Object.assign(report, { browser: browser.version(), projects: 1, visibleWorkspaces: ids.length,
    webAgents: ids.length, distinctIds: true, historyIsolated: true, restart: true });

  // Exercise the SDK's unkeyed fallback after both modern drafts exist.
  stage = 'explicit legacy background workspace';
  const source = { kind: 'directory', path: cwd };
  const { workspace: hidden } = await observer.createLegacyWorkspace({ source, background: true }, randomUUID());
  report.backgroundSeparate = !ids.some(([id]) => id === hidden.id);
  assert.equal(hidden.background, true);
  assert(report.backgroundSeparate);
  stage = 'legacy path-only lookup';
  const { workspace: reused } = await observer.createLegacyWorkspace({ source }, randomUUID());
  assert.equal(reused.id, ids[0][0]);
  assert.deepEqual(await checkRecords(project.projectId), ids);
  const expected = await checkMcp(port, ids);
  assert.deepEqual(await checkRecords(project.projectId, expected), ids);
  await restart();
  assert.deepEqual(await checkRecords(project.projectId, expected), ids);
  Object.assign(report, { legacyReuse: true, mcpAgents: expected.size - ids.length,
    mcpDirectoryReuse: true, restoredAgentsAfterMcp: expected.size, restoredHistories: expected.size });
  await writeFile(path.join(output, 'result.json'), JSON.stringify(report, null, 2) + '\n');
  console.log('PASS', report);
} catch (e) {
  // A transport error may contain authentication data. Log only the stage and error type.
  await writeFile(path.join(output, 'result.json'), JSON.stringify({ ...report, failedStage: stage }, null, 2) + '\n');
  console.error('FAIL', stage, e.name, e.code);
  process.exitCode = 1;
} finally {
  await browser?.close();
  await observer?.close();
  await daemon?.close();
  await sandbox.cleanup();
}
