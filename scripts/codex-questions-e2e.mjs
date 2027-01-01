#!/usr/bin/env node
// Official web bundle with a real isolated Rust daemon and an offline Codex peer.
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { chmod, copyFile, mkdir, stat, unlink, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { makeSandbox, ROOT, runProcess } from '../tests/node_compat/harness.mjs';
import { startRustDaemon } from '../tests/node_compat/daemon.mjs';
import { prepareProject, until } from '../tests/node_compat/integration.mjs';
import { connectClient } from '../tests/node_compat/oracle.mjs';

const [binary, upstream, playwright] = process.argv.slice(2);
assert([binary, upstream, playwright].every(value => value && path.isAbsolute(value)),
  'Pass absolute paths to paseo-daemon, the upstream @getpaseo directory and Playwright index.mjs');
const require = createRequire(path.join(upstream, 'cli/package.json'));
const reference = { client: await import(pathToFileURL(require.resolve('@getpaseo/client/node'))) };
const bcrypt = createRequire(path.join(upstream, 'server/package.json'))('bcryptjs');
const { chromium } = await import(pathToFileURL(playwright));
const web = path.join(upstream, 'server/dist/server/web-ui');
const origin = 'https://app.paseo.sh';
const sandbox = await makeSandbox();
sandbox.env.PATH = '/usr/bin:/bin';
const output = path.join(ROOT, 'target/codex-questions-e2e');
let daemon, client, browser, context;
let sockets = 0;
let stage = 'isolated setup';
try {
  await prepareProject(sandbox);
  const cwd = path.join(sandbox.root, 'project');
  const peer = path.join(sandbox.root, 'codex-peer');
  const absent = path.join(sandbox.root, 'unused-provider');
  await copyFile(path.join(ROOT, 'crates/paseo-daemon/tests/fixtures/provider_peer.py'), peer);
  await chmod(peer, 0o700);
  const password = randomBytes(24).toString('base64url');
  // Keep debug builds inside the real handshake deadline on busy test hosts.
  // This low-cost hash exists only in the temporary daemon's private config.
  const auth = {mode: 'nodeCompatible', password: await bcrypt.hash(password, 4)};
  await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'),
    JSON.stringify({daemon: {auth, relay: {enabled: false}}}), {mode: 0o600});
  daemon = await startRustDaemon(binary, sandbox, ['--codex-binary', peer, '--pi-binary', absent, '--claude-binary', absent]);
  client = await connectClient(reference, daemon.endpoint, { ...daemon.clientOptions, clientType: 'browser', connectTimeoutMs: 10000 });
  stage = 'add project';
  await client.addProject(cwd);
  stage = 'create workspace';
  const { workspace } = await client.createWorkspace({ source: {kind: 'directory', path: cwd}, title: 'Offline questions' });
  stage = 'create agent';
  const agent = await client.createAgent({provider: 'codex', cwd, workspaceId: workspace.id, title: 'Offline Codex'});
  // Keep Chromium's Unix socket path below sun_path even in deep worktrees.
  const tmp = path.join('/proc', String(process.pid), 'cwd', path.relative(process.cwd(), sandbox.env.TMPDIR));
  stage = 'launch Chromium';
  // Let the shell own GPU shutdown. A separate GPU helper can otherwise
  // receive SIGTERM after the last page closes, failing process supervision.
  browser = await chromium.launch({
    headless: true, executablePath: process.env.CHROMIUM_EXECUTABLE,
    args: ['--disable-dev-shm-usage', '--in-process-gpu'], env: {...sandbox.env, TMPDIR: tmp},
  });
  stage = 'prepare browser';
  context = await browser.newContext({serviceWorkers: 'block', viewport: {width: 1280, height: 880}});
  await context.grantPermissions(['local-network-access'], {origin});
  // The Web client normalizes stored loopback addresses to localhost on reload.
  // Keep its independent default-daemon probe outside the isolated allowlist.
  const daemonPort = daemon.endpoint.split(':')[1];
  const allowedOrigins = new Set(['ws://' + daemon.endpoint, 'ws://localhost:' + daemonPort]);
  await context.routeWebSocket('**', socket => {
    const url = new URL(socket.url());
    if (allowedOrigins.has(url.origin) && url.pathname === '/ws') {
      sockets++;
      socket.connectToServer();
    } else socket.close();
  });
  await context.route('**/*', async route => {
    const url = new URL(route.request().url());
    if (url.origin !== origin || route.request().method() !== 'GET') return route.abort();
    const asset = path.resolve(web, '.' + decodeURIComponent(url.pathname));
    if (asset !== web && !asset.startsWith(web + path.sep)) return route.abort();
    const file = (await stat(asset).catch(() => null))?.isFile() ? asset :
      (!path.extname(asset) ? path.join(web, 'index.html') : null);
    return file ? route.fulfill({path: file}) : route.fulfill({status: 404});
  });
  const page = await context.newPage();
  page.setDefaultTimeout(45000);
  stage = 'open official Web bundle';
  await page.goto(origin, {waitUntil: 'networkidle'});
  stage = 'pair offline browser';
  await page.getByText('Direct connection', {exact: true}).click();
  await page.getByPlaceholder('localhost', {exact: true}).fill('127.0.0.1');
  const port = page.getByPlaceholder('6767', {exact: true});
  await port.fill(daemonPort);
  await port.press('Tab');
  assert.equal(await port.inputValue(), daemonPort);
  const passwordInput = page.getByPlaceholder('Optional', {exact: true});
  await passwordInput.fill(password);
  await passwordInput.press('Tab');
  assert(await passwordInput.inputValue() === password);
  await page.getByText('Connect', {exact: true}).last().click();
  stage = 'open test workspace';
  await page.getByRole('button', {name: /Offline questions/}).first().click();
  stage = 'find seeded agent';
  await page.getByText('Offline Codex', {exact: true}).first().waitFor();
  stage = 'load composer';
  await page.getByLabel('Message agent...').waitFor();
  assert(sockets > 0);
  stage = 'request native question';
  await client.sendMessage(agent.id, 'question');
  stage = 'render native question';
  const card = page.getByTestId('question-form-card');
  const primary = card.getByTestId('question-form-primary-action');
  const title = card.getByTestId('question-form-current-question');
  const idle = () => until(() => client.fetchAgent(agent.id), ({agent: snapshot}) =>
    snapshot.status === 'idle' && snapshot.pendingPermissions.length === 0, 10000);
  const continued = async text => {
    await page.getByText(text, {exact: true}).first().waitFor();
    await idle();
    await card.waitFor({state: 'hidden'});
  };
  await title.getByText('Which offline color?', {exact: true}).waitFor();
  await mkdir(output, {recursive: true});
  const png = path.join(sandbox.root, 'question.png');
  try {
    await page.screenshot({path: png, mask: [page.locator('input,textarea,[contenteditable="true"]')]});
    const converted = await runProcess('/usr/bin/python3', ['-c',
      'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2],quality=72)',
      png, path.join(output, 'question.webp')], {sandbox});
    assert.equal(converted.code, 0);
  } finally {
    await unlink(png).catch(() => {});
  }
  stage = 'select answer';
  await card.getByRole('radio', {name: 'Blue'}).click();
  await primary.click();
  stage = 'submit free text';
  await title.getByText('Add an offline note', {exact: true}).waitFor();
  await card.getByPlaceholder('Type your answer...', {exact: true}).fill('synthetic note');
  await primary.click();
  stage = 'provider continuation';
  await continued('Offline answer accepted');
  assert.equal(await page.getByText('synthetic note', {exact: false}).count(), 0);

  stage = 'legacy multi-select';
  await client.sendMessage(agent.id, 'question-multi');
  await title.getByText('Choose both colors', {exact: true}).waitFor();
  for (const name of ['Red', 'Blue']) await card.getByRole('checkbox', {name}).click();
  await primary.click();
  await continued('Offline multi-select accepted');

  stage = 'dismiss question';
  await client.sendMessage(agent.id, 'question-deny');
  await card.getByTestId('question-form-dismiss').click();
  await continued('Offline question dismissed');

  stage = 'MCP elicitation';
  await client.sendMessage(agent.id, 'question-elicitation');
  await page.getByTestId('permission-request-accept').click();
  await continued('Offline approval accepted');

  stage = 'async answer in the active turn';
  await client.sendMessage(agent.id, 'question-async-active');
  await title.getByText('Which offline async color?', {exact: true}).waitFor();
  await card.getByRole('radio', {name: 'Blue'}).click();
  await primary.click();
  await continued('Offline steer accepted');

  stage = 'async question after turn completion';
  await client.sendMessage(agent.id, 'question-async');
  await until(() => client.fetchAgent(agent.id), ({agent: snapshot}) =>
    snapshot.status === 'idle' && snapshot.pendingPermissions.length === 1, 10000);
  await title.getByText('Which offline async color?', {exact: true}).waitFor();
  stage = 'restore pending question on reconnect';
  const previousSockets = sockets;
  await page.reload({waitUntil: 'domcontentloaded'});
  await title.getByText('Which offline async color?', {exact: true}).waitFor();
  assert(sockets > previousSockets);
  stage = 'submit async follow-up';
  await card.getByRole('radio', {name: 'Blue'}).click();
  await primary.click();
  await continued('Offline async answer accepted');
  const checks = ['choice', 'free text', 'hidden secret', 'multi-select', 'dismiss', 'MCP approval',
    'active turn steer', 'reconnect', 'async follow-up'];
  await writeFile(path.join(output, 'result.json'), JSON.stringify({passed: true, browser: browser.version(), offline: true, checks}, null, 2) + '\n');
  console.log('Official Web client passed', checks.join(', '));
} catch (error) {
  // Playwright call logs can include credentials, so retain only the failing step.
  throw new Error('Browser check failed during ' + stage + ' (' + error.name + ', loopback sockets=' + sockets + ')');
} finally {
  try {
    try { await context?.close(); } finally { await browser?.close(); }
  } finally {
    try { await client?.close(); } finally {
      try { await daemon?.close(); } finally { await sandbox.cleanup(); }
    }
  }
}
