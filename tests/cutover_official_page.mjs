#!/usr/bin/env node
// Official hosted page rehearsal. Fresh identity, password and browser context;
// only this invocation's loopback sockets are reachable from the page.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { createHash, randomBytes } from 'node:crypto';
import { mkdir, unlink, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { ROOT, loadReference, makeSandbox, runProcess, writeReport } from './node_compat/harness.mjs';
import { connectClient } from './node_compat/oracle.mjs';
import { prepareProject, startControlledRust } from './node_compat/integration.mjs';
import { DAEMON } from './cutover_relay.mjs';

class PageBlocker extends Error {
  constructor(code) { super(code); this.code = code; }
}
const ORIGIN = 'https://app.paseo.sh';
const LOOPBACK = new Set(['127.0.0.1', 'localhost', '[::1]']);
const LIFECYCLE = ['project-add', 'agent-create', 'send-stream', 'terminal-input-resize', 'stop-archive', 'reconnect'];

export async function officialPage(playwrightModule, mode = 'direct') {
  assert(['direct', 'relay'].includes(mode));
  const { chromium } = await import(pathToFileURL(playwrightModule).href);
  const reference = await loadReference();
  const sandbox = await makeSandbox();
  let daemon, browser, relay, page;
  const report = { schema_version: 1, status: 'failed', scope: 'official_hosted_page',
    origin: ORIGIN, mode, ready_for_production: false, checks: [], remaining: [...LIFECYCLE],
    wire_types: { sent: [], received: [] } };
  let step = 'initialization';
  const assetTasks = [];
  try {
    // A browser Password field speaks password auth, never localCredential auth.
    const require = createRequire(path.join(path.dirname(path.dirname(reference.cliEntry)), 'package.json'));
    const password = randomBytes(24).toString('base64url');
    const auth = { mode: 'nodeCompatible', password: await require('bcryptjs').hash(password, 4) };
    report.authentication = 'fresh random test password; bcrypt cost 4; explicit nodeCompatible mode';
    await prepareProject(sandbox);
    let publicKey;
    const config = { daemon: { auth, relay: { enabled: false } } };
    if (mode === 'relay') {
      const harness = await import('../scripts/relay_bridge_harness.mjs');
      relay = new harness.MockRelay();
      await relay.start();
      const keys = harness.crypto.generateKeyPair();
      publicKey = harness.crypto.exportPublicKey(keys.publicKey);
      await writeFile(path.join(sandbox.env.PASEO_HOME, 'server-id'), 'loopback-oracle\n', { mode: 0o600 });
      await writeFile(path.join(sandbox.env.PASEO_HOME, 'daemon-keypair.json'), JSON.stringify({
        v: 2, publicKeyB64: publicKey, secretKeyB64: harness.crypto.exportSecretKey(keys.secretKey),
      }), { mode: 0o600 });
      config.daemon.relay = { enabled: true, endpoint: relay.endpoint, useTls: false,
        publicEndpoint: relay.endpoint, publicUseTls: false, requireProtectedSecurity: true };
    }
    await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'), JSON.stringify(config), { mode: 0o600 });
    daemon = await startControlledRust(DAEMON, sandbox);
    if (relay) {
      relay.token = daemon.clientOptions.localCredential();
      relay.secrets = [password];
      await relay.controls.take();
    }
    const observer = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    try {
      const features = observer.getLastServerInfoMessage().features;
      report.candidate_features = Object.fromEntries(['projectAdd', 'stableProjectIdentity', 'workspaceMultiplicity',
        'creationLifecycle', 'terminalCollection'].map(name => [name, features?.[name] === true]));
    } finally { await observer.close(); }
    browser = await chromium.launch({ headless: true,
      executablePath: process.env.CUTOVER_CHROMIUM ?? '/home/ubuntu/.cache/ms-playwright/chromium-1255/chrome-linux-arm64/chrome' });
    report.browser_version = browser.version();
    const context = await browser.newContext({ viewport: { width: 1280, height: 900 } });
    context.setDefaultTimeout(10000);
    const allowedPorts = new Set([daemon.endpoint.split(':')[1], ...(relay ? [relay.endpoint.split(':')[1]] : [])]);
    report.network_boundary = 'all websocket targets denied except this invocation loopback ports; static HTTP only app.paseo.sh';
    report.blocked_websocket_attempts = 0;
    report.allowed_websocket_attempts = 0;
    report.blocked_websocket_classes = [];
    await context.routeWebSocket('**', socket => {
      const target = new URL(socket.url());
      if (LOOPBACK.has(target.hostname) && allowedPorts.has(target.port)) {
        report.allowed_websocket_attempts++;
        socket.connectToServer();
      } else {
        report.blocked_websocket_attempts++;
        report.blocked_websocket_classes.push({ loopback: LOOPBACK.has(target.hostname),
          expected_port: allowedPorts.has(target.port), production_port: target.port === '6767', tls: target.protocol === 'wss:' });
        socket.close();
      }
    });
    await context.route('**/*', async route => {
      if (new URL(route.request().url()).origin === ORIGIN) await route.continue();
      else await route.abort();
    });
    await context.grantPermissions(['local-network-access'], { origin: ORIGIN });
    report.browser_permission = 'local-network-access granted to hosted origin for loopback-only test';
    page = await context.newPage();
    const issues = { page_errors: 0, failed_requests: 0, response_4xx: 0, response_5xx: 0 };
    page.on('pageerror', () => { issues.page_errors++; });
    page.on('requestfailed', () => { issues.failed_requests++; });
    page.on('response', response => {
      if (response.status() >= 500) issues.response_5xx++;
      else if (response.status() >= 400) issues.response_4xx++;
      const url = new URL(response.url());
      if (url.origin === ORIGIN && /\/web\/index-[a-f0-9]+\.js$/.test(url.pathname)) {
        assetTasks.push(response.body().then(body => {
          report.hosted_bundle_sha256 = createHash('sha256').update(body).digest('hex');
        }).catch(() => {}));
      }
    });
    report.page_issues = issues;
    // Only type names leave this process. Ciphertext remains opaque; no URLs,
    // pairing offers, credential values, raw frames, traces or storage exports.
    page.on('websocket', ws => {
      for (const [event, group] of [['framesent', 'sent'], ['framereceived', 'received']]) {
        ws.on(event, ({ payload }) => {
          try {
            const data = JSON.parse(typeof payload === 'string' ? payload : payload.toString());
            const label = data.type === 'session' ? data.message?.type : data.type;
            if (typeof label === 'string' && /^[a-zA-Z0-9_.-]{1,80}$/.test(label)) report.wire_types[group].push(label);
          } catch { /* no ciphertext capture */ }
        });
      }
    });
    step = 'open-hosted-page';
    await page.goto(ORIGIN, { waitUntil: 'networkidle', timeout: 30000 });
    await page.getByText('Direct connection', { exact: true }).waitFor();
    report.hosted_version = /v\d+\.\d+\.\d+/.exec(await page.locator('body').innerText())?.[0] ?? 'unknown';
    report.checks.push('hosted-page-loaded');
    step = 'pair-isolated-daemon';
    if (mode === 'direct') {
      await page.getByText('Direct connection', { exact: true }).click();
      await page.getByPlaceholder('localhost', { exact: true }).fill('127.0.0.1');
      const portInput = page.getByPlaceholder('6767', { exact: true });
      await portInput.fill(daemon.endpoint.split(':')[1]);
      await portInput.press('Tab');
      report.port_field_matches_isolated_endpoint = (await portInput.inputValue()) === daemon.endpoint.split(':')[1];
      assert(report.port_field_matches_isolated_endpoint);
      await page.getByPlaceholder('Optional', { exact: true }).fill(password);
      await page.getByPlaceholder('Optional', { exact: true }).press('Tab');
      await page.getByText('Connect', { exact: true }).last().click();
    } else {
      const offer = { v: 2, serverId: 'loopback-oracle', daemonPublicKeyB64: publicKey,
        relay: { endpoint: relay.endpoint, useTls: false }, minimumSecurityMode: 'protected' };
      await page.getByText('Paste pairing link', { exact: true }).click();
      await page.locator('textarea, input').first().fill(`${ORIGIN}/#offer=${Buffer.from(JSON.stringify(offer)).toString('base64url')}`);
      await page.getByText(/^(Connect|Pair|Add computer|Continue)$/).last().click();
      await page.getByText('Connect to this host?', { exact: true }).waitFor();
      await page.getByText('Connect', { exact: true }).last().click();
      step = 'relay-enter-host-password';
      await page.getByText('Password required', { exact: true }).waitFor();
      await page.locator('input[type="password"]').last().fill(password);
      report.checks.push('relay-password-refusal-shown');
      await page.getByText(/^(Pair|Connect)$/).last().click();
    }
    step = 'wait-workspace-ui';
    await page.getByText(/^(New agent|New session|Create agent|New workspace)$/i).first().waitFor({ timeout: 15000 });
    report.checks.push('workspace-ui-after-auth');
    step = 'choose-isolated-project';
    await page.getByText('Choose project', { exact: true }).click();
    await page.getByText('Add project', { exact: true }).last().click();
    await page.getByText('Open project', { exact: true }).waitFor();
    const unsupported = await page.getByText('Update the host to add projects', { exact: true }).isVisible();
    report.project_add_update_required = unsupported;
    if (unsupported) {
      // Known paired capability-error view has no secret fields. Mask all
      // editable controls; convert and delete the temporary PNG immediately.
      const evidenceDir = path.join(ROOT, 'target/cutover-official');
      await mkdir(evidenceDir, { recursive: true, mode: 0o700 });
      const png = path.join(sandbox.root, 'paired.png');
      await page.screenshot({ path: png, mask: [page.locator('input, textarea')] });
      try {
        const converted = await runProcess('python3', ['-c',
          'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2], "WEBP", quality=72)',
          png, path.join(evidenceDir, `${mode}.webp`)], { sandbox });
        assert.equal(converted.code, 0);
      } finally { await unlink(png); }
      report.screenshot = `target/cutover-official/${mode}.webp`;
      throw new PageBlocker('HOSTED_PROJECT_CAPABILITY_UNAVAILABLE');
    }
    const projectInput = page.getByPlaceholder('Search folders or enter a path', { exact: true });
    await projectInput.fill(path.join(sandbox.root, 'project'));
    await projectInput.press('Tab');
    await page.getByText('Open project', { exact: true }).last().click();
    await page.getByText('project', { exact: true }).first().waitFor();
    const projectObserver = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    try {
      const projects = (await projectObserver.listProjects()).projects;
      assert.equal(projects.length, 1);
      assert.equal(projects[0].projectRootPath, path.join(sandbox.root, 'project'));
      assert.equal((await projectObserver.fetchWorkspaces()).entries.length, 0);
    } finally { await projectObserver.close(); }
    report.checks.push('project-add');
    report.remaining = report.remaining.filter(item => item !== 'project-add');
    step = 'create-offline-agent-ui';
    const providerObserver = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    try {
      try {
        await providerObserver.listProviderModels('claude', { cwd: path.join(sandbox.root, 'project') });
        report.provider_catalog_probe = 'responded';
      } catch {
        // The SDK error object is deliberately not retained; it can contain RPC data.
        report.provider_catalog_probe = 'rejected';
      }
    } finally { await providerObserver.close(); }
    await page.waitForTimeout(2500);
    const body = await page.locator('body').innerText();
    report.provider_selector_still_loading = body.includes('Loading...');
    report.provider_catalog_empty_state = [
      'No available providers on the selected host', 'No model is available for the selected provider',
    ].filter(label => body.includes(label));
    throw new PageBlocker('HOSTED_PROVIDER_CATALOG_UNAVAILABLE');
  } catch (error) {
    report.failed_step = step;
    report.status = error instanceof PageBlocker ? 'blocked' : 'failed';
    report.error_code = error instanceof PageBlocker ? error.code
      : error.name === 'TimeoutError' ? 'HOSTED_UI_TIMEOUT' : 'HOSTED_UI_FAILED';
    if (page) {
      const text = await page.locator('body').innerText();
      report.visible_status = ['Transport closed (code 1006)', 'Incorrect password', 'Password required',
        'Welcome to Paseo', 'Workspaces', 'Disconnected', 'Update the host to add projects',
        'No available providers on the selected host', 'No model is available for the selected provider', 'Loading...']
        .filter(label => text.includes(label));
    }
    // Playwright exceptions can contain filled input/URLs and are never emitted.
  } finally {
    if (page && report.checks.includes('workspace-ui-after-auth')) {
      const evidenceDir = path.join(ROOT, 'target/cutover-official');
      await mkdir(evidenceDir, { recursive: true, mode: 0o700 });
      const png = path.join(sandbox.root, 'lifecycle.png');
      try {
        await page.screenshot({ path: png, mask: [page.locator('input, textarea, [contenteditable="true"]')] });
        const converted = await runProcess('python3', ['-c',
          'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2], "WEBP", quality=72)',
          png, path.join(evidenceDir, `${mode}.webp`)], { sandbox });
        assert.equal(converted.code, 0);
        report.screenshot = `target/cutover-official/${mode}.webp`;
      } finally { await unlink(png).catch(() => {}); }
    }
    await Promise.allSettled(assetTasks);
    if (browser) await browser.close();
    try { await daemon?.close(); }
    finally { try { if (relay) await relay.stop(); } finally { await sandbox.cleanup(); } }
  }
  for (const group of ['sent', 'received']) report.wire_types[group] = [...new Set(report.wire_types[group])];
  return report;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  let report;
  try { report = await officialPage(process.argv[2], process.argv[3] ?? 'direct'); }
  catch { report = { status: 'failed', error_code: 'HOSTED_PAGE_SETUP_FAILED', ready_for_production: false }; }
  if (process.argv[4] === '--report' && process.argv[5]) await writeReport(process.argv[5], report);
  process.stdout.write(`${JSON.stringify(report)}\n`);
  if (report.status !== 'passed') process.exitCode = 2;
}
