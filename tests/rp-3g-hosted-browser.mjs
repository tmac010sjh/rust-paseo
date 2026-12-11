#!/usr/bin/env node
// rp-3g isolated real Chromium + unmodified hosted page. No traces or raw frames.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { createHash, randomBytes } from 'node:crypto';
import { mkdir, writeFile, unlink } from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { ROOT, assertEndpoint, loadReference, makeSandbox, runProcess } from './node_compat/harness.mjs';
import { startControlledRust, prepareProject } from './node_compat/integration.mjs';
import { connectClient } from './node_compat/oracle.mjs';

const ORIGIN = 'https://app.paseo.sh';
const target = process.env.CARGO_TARGET_DIR;
assert(target && ['wt-rp-3g-hosted-client-compat', 'wt-merge-integration-main'].includes(path.basename(target)), 'explicit task or integration target required');
const outputRoot = path.resolve(process.env.RP3G_EVIDENCE_DIR ?? path.join(ROOT, 'docs/validation'));
assert(outputRoot.startsWith(`${path.resolve(ROOT)}${path.sep}`), 'evidence must stay inside the current worktree');
await mkdir(outputRoot, { recursive: true });
const output = path.join(outputRoot, 'rp-3g-browser-round1.json');
const evidenceDir = path.join(outputRoot, 'rp-3g-browser');
const { chromium } = await import(pathToFileURL(process.argv[2] ?? '/tmp/rust-atool-playwright/node_modules/playwright/index.mjs').href);
const reference = await loadReference();
const sandbox = await makeSandbox();
let daemon, browser, page;
let step = 'setup';
const report = { schema_version: 1, status: 'failed', scope: 'rp-3g-direct-and-project-add', ready_for_production: false,
  checks: [], excluded: ['relay', 'agent lifecycle', 'cutover', 'production endpoints'], network: { denied_websockets: 0, allowed_websockets: 0 },
  credentials: 'fresh synthetic password and local credential; never stored in evidence' };
const assetTasks = [];
async function capturePage() {
  await mkdir(evidenceDir, { recursive: true });
  const png = path.join(sandbox.root, 'masked-page.png');
  try {
    await page.screenshot({ path: png, mask: [page.locator('input, textarea')] });
    const conversion = await runProcess('python3', ['-c', 'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2], "WEBP", quality=72)', png, path.join(evidenceDir, 'project-add.webp')], { sandbox });
    assert.equal(conversion.code, 0);
    report.screenshot = path.relative(ROOT, path.join(evidenceDir, 'project-add.webp'));
  } finally { await unlink(png).catch(() => {}); }
}
try {
  const password = randomBytes(24).toString('base64url');
  const require = createRequire(path.join(path.dirname(path.dirname(reference.cliEntry)), 'package.json'));
  const hash = await require('bcryptjs').hash(password, 4);
  await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'), JSON.stringify({ daemon: { auth: { mode: 'nodeCompatible', password: hash }, relay: { enabled: false } } }), { mode: 0o600 });
  await prepareProject(sandbox);
  step = 'start-isolated-daemon';
  daemon = await startControlledRust(path.join(target, 'debug/paseo-daemon'), sandbox);
  assertEndpoint(daemon.endpoint);
  step = 'launch-browser';
  browser = await chromium.launch({ headless: true, executablePath: process.env.RP3G_CHROMIUM ?? '/home/ubuntu/.cache/ms-playwright/chromium-1255/chrome-linux-arm64/chrome' });
  report.browser_version = browser.version();
  // A blank page has no application networking. These strict WebSocket probes
  // bypass routeWebSocket so Chromium itself enforces the Upgrade response.
  const strict = await browser.newContext();
  const probe = await strict.newPage();
  for (const [label, auth, expected] of [
    ['missing-hello-auth', null, 'password_required'],
    ['incorrect-hello-auth', { kind: 'password', password: 'synthetic-wrong' }, 'incorrect_password'],
    ['correct-hello-auth', { kind: 'password', password }, 'server_info'],
  ]) {
    step = label;
    const observed = await probe.evaluate(async ({ endpoint, auth, password }) => {
      const protocol = `paseo.bearer.${password}`;
      return await new Promise(resolve => {
        let opened = false, selected = false;
        const ws = new WebSocket(`ws://${endpoint}/ws`, [protocol]);
        const finish = outcome => { clearTimeout(timer); ws.close(); resolve({ opened, selected, outcome }); };
        const timer = setTimeout(() => finish('timeout'), 5000);
        ws.onopen = () => {
          opened = true; selected = ws.protocol === protocol;
          ws.send(JSON.stringify({ type: 'hello', clientId: 'rp-3g-browser', clientType: 'browser', protocolVersion: 1, ...(auth ? { auth } : {}) }));
        };
        ws.onmessage = event => {
          const value = JSON.parse(event.data);
          const status = value.type === 'hello.rejected' ? value.reason : value.message?.payload?.status;
          if (['password_required', 'incorrect_password', 'server_info'].includes(status)) finish(status);
        };
        ws.onerror = () => finish('error');
      });
    }, { endpoint: daemon.endpoint, auth, password });
    assert(observed.opened && observed.selected && observed.outcome === expected, label);
    report.checks.push(label);
  }
  await strict.close();
  step = 'official-page';
  const context = await browser.newContext({ viewport: { width: 1280, height: 900 } });
  context.setDefaultTimeout(12000);
  // Every hosted-page WebSocket is denied except this invocation's endpoint.
  await context.routeWebSocket('**', socket => {
    const url = new URL(socket.url());
    if (url.hostname === '127.0.0.1' && url.port === daemon.endpoint.split(':')[1] && url.port !== '6767') {
      report.network.allowed_websockets++; socket.connectToServer();
    } else { report.network.denied_websockets++; socket.close(); }
  });
  await context.route('**/*', route => new URL(route.request().url()).origin === ORIGIN ? route.continue() : route.abort());
  await context.grantPermissions(['local-network-access'], { origin: ORIGIN });
  page = await context.newPage();
  page.on('response', response => {
    const url = new URL(response.url());
    if (url.origin === ORIGIN && /\/web\/index-[a-f0-9]+\.js$/.test(url.pathname)) {
      assetTasks.push(response.body().then(async body => {
        report.hosted_bundle_sha256 = createHash('sha256').update(body).digest('hex');
        // Public static bundle is kept only in ignored target for contract review.
        await writeFile(path.join(ROOT, 'target/rp-3g/official-bundle.js'), body);
      }).catch(() => {}));
    }
  });
  await page.goto(ORIGIN, { waitUntil: 'networkidle', timeout: 40000 });
  await page.getByText('Direct connection', { exact: true }).waitFor();
  report.hosted_version = /v\d+\.\d+\.\d+/.exec(await page.locator('body').innerText())?.[0] ?? 'unknown';
  await page.getByText('Direct connection', { exact: true }).click();
  await page.getByPlaceholder('localhost', { exact: true }).fill('127.0.0.1');
  await page.getByPlaceholder('6767', { exact: true }).fill(daemon.endpoint.split(':')[1]);
  await page.getByPlaceholder('6767', { exact: true }).press('Tab');
  await page.getByPlaceholder('Optional', { exact: true }).fill(password);
  await page.getByPlaceholder('Optional', { exact: true }).press('Tab');
  await page.getByText('Connect', { exact: true }).last().click();
  step = 'official-authenticated';
  await page.getByText(/^(New agent|New session|Create agent|New workspace)$/i).first().waitFor({ timeout: 15000 });
  report.checks.push('official-direct-authenticated');
  step = 'official-add-project-entry';
  await page.getByText('Choose project', { exact: true }).click();
  await page.getByText('Add project', { exact: true }).last().click();
  await page.getByText('Open project', { exact: true }).waitFor();
  assert(!await page.getByText('Update the host to add projects', { exact: true }).isVisible());
  report.checks.push('official-add-project-entry');
  // The exact controls are intentionally page driven; no injected RPC/state.
  step = 'official-add-project-submit';
  const input = page.getByPlaceholder('Search folders or enter a path', { exact: true });
  assert(await input.isEditable());
  await input.fill(path.join(sandbox.root, 'project'));
  await input.press('Tab');
  await page.getByText('Open project', { exact: true }).last().click();
  await page.getByText('project', { exact: true }).first().waitFor();
  report.checks.push('official-project-submitted');
  step = 'official-project-verified-on-server';
  let observer = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
  let projectId;
  try {
    const info = observer.getLastServerInfoMessage();
    assert(info.features.projectAdd === true && info.features.stableProjectIdentity === true);
    const projects = (await observer.listProjects()).projects;
    assert.equal(projects.length, 1);
    assert.equal(projects[0].projectRootPath, path.join(sandbox.root, 'project'));
    projectId = projects[0].projectId;
    assert.equal((await observer.fetchWorkspaces()).entries.length, 0);
    report.checks.push('official-add-created-real-project-without-workspace');
  } finally { await observer.close(); }
  step = 'official-project-reopen';
  await capturePage();
  await context.close();
  page = null;
  await daemon.close(); daemon = null;
  daemon = await startControlledRust(path.join(target, 'debug/paseo-daemon'), sandbox);
  observer = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
  try {
    assert.equal((await observer.listProjects()).projects[0].projectId, projectId);
    report.checks.push('official-project-survives-daemon-reopen');
  } finally { await observer.close(); }
  report.status = 'passed';
} catch (error) {
  report.failed_step = step;
  report.error_code = error.name === 'TimeoutError' ? 'BROWSER_TIMEOUT' : 'BROWSER_CONTRACT_FAILED';
  if (/^[A-Z_]{1,80}$/.test(error.code ?? '')) report.detail_code = error.code;
  // Only known static status labels leave the browser; never exception text.
  if (page) {
    const body = await page.locator('body').innerText().catch(() => '');
    report.visible_status = ['Incorrect password', 'Password required', 'Workspaces', 'Open project', 'Update the host to add projects', 'Transport closed (code 1006)'].filter(label => body.includes(label));
  }
} finally {
  await Promise.allSettled(assetTasks);
  if (page) await capturePage();
  await browser?.close();
  try { await daemon?.close(); } finally { await sandbox.cleanup(); }
}
await writeFile(output, `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600 });
console.log(JSON.stringify(report));
if (report.status !== 'passed') process.exitCode = 1;
