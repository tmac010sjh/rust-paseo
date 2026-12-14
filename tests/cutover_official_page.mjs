#!/usr/bin/env node
// Official hosted page rehearsal. Fresh identity, password and browser context;
// only this invocation's loopback sockets are reachable from the page.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { createHash, randomBytes } from 'node:crypto';
import { mkdir, readFile, unlink, writeFile } from 'node:fs/promises';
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

export async function officialPage(playwrightModule, mode = 'direct', sidebar = false) {
  assert(['direct', 'relay'].includes(mode));
  const { chromium } = await import(pathToFileURL(playwrightModule).href);
  const reference = await loadReference();
  const sandbox = await makeSandbox();
  let daemon, browser, relay, page;
  const report = { schema_version: 1, status: 'failed', scope: 'official_hosted_page',
    origin: ORIGIN, mode, ready_for_production: false, checks: [], remaining: [...LIFECYCLE],
    wire_types: { sent: [], received: [] } };
  if (sidebar) {
    report.scope = 'rp-3j-preexisting-directory';
    report.remaining = ['preexisting-workspace', 'preexisting-agent', 'live-create', 'live-running', 'live-idle', 'live-rename', 'live-archive', 'return-to-existing', 'no-rpc-errors'];
  }
  let step = 'initialization';
  const cwd = path.join(sandbox.root, 'project');
  const seed = async (client, name) => {
    const directory = name === 'Existing' ? cwd : path.join(sandbox.root, 'incoming');
    if (directory !== cwd) await mkdir(directory, { mode: 0o700 });
    const { workspace } = await client.createWorkspace({ source: { kind: 'directory', path: directory }, title: `${name} workspace` });
    const agent = await client.createAgent({ provider: 'pi', cwd: directory, workspaceId: workspace.id, title: `${name} session` });
    assert.equal(agent.workspaceId, workspace.id);
    return { workspace, agent };
  };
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
    const binary = sidebar ? path.resolve(process.env.CARGO_TARGET_DIR, 'debug/paseo-daemon') : DAEMON;
    daemon = await startControlledRust(binary, sandbox);
    if (relay) {
      relay.token = daemon.clientOptions.localCredential();
      relay.secrets = [password];
      await relay.controls.take();
    }
    const observer = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    try {
      if (sidebar) {
        step = 'seed-isolated-project';
        assert.equal((await observer.addProject(cwd)).error, null);
        await seed(observer, 'Existing');
        assert.equal((await observer.fetchWorkspaces()).entries.length, 1);
        assert.equal((await observer.fetchAgents()).entries.length, 1);
        report.checks.push('seeded-before-browser-launch');
      }
      const features = observer.getLastServerInfoMessage().features;
      report.candidate_features = Object.fromEntries(['projectAdd', 'stableProjectIdentity', 'workspaceMultiplicity',
        'creationLifecycle', 'terminalCollection', 'workspaceTerminals', 'terminal-restore-modes',
        'providersSnapshot', 'providersSnapshotCwd', 'providerSwitching', 'agentMessageQueue', 'connectedClients',
        'workspaceArchiveList', 'archivedAgentsFilter', 'ownedSubscriptions', 'daemonPasswordManagement']
        .map(name => [name, features?.[name] === true]));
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
      else {
        if (sidebar) report.blocked_http_requests = (report.blocked_http_requests ?? 0) + 1;
        await route.abort();
      }
    });
    await context.grantPermissions(['local-network-access'], { origin: ORIGIN });
    report.browser_permission = 'local-network-access granted to hosted origin for loopback-only test';
    if (sidebar) {
      // Record only protocol names/codes after the browser decodes its own messages.
      // Relay ciphertext and application payloads are never recorded.
      await context.addInitScript(() => {
        const parse = JSON.parse;
        const counts = Object.create(null);
        window.directoryCounts = counts;
        JSON.parse = function (...args) {
          const data = parse.apply(this, args);
          const message = data?.type === 'session' ? data.message : data;
          const valid = value => typeof value === 'string' && /^[a-zA-Z0-9_./-]{1,80}$/.test(value);
          let key;
          if (message?.type === 'rpc_error') {
            const { requestType, code } = message.payload ?? {};
            key = `rpc_error:${valid(requestType) ? requestType : 'unknown'}:${valid(code) ? code : 'unknown'}`;
          } else if (['fetch_agents_response', 'fetch_workspaces_response', 'agent_update', 'workspace_update'].includes(message?.type)) {
            key = message.type;
          }
          if (key) counts[key] = (counts[key] ?? 0) + 1;
          return data;
        };
      });
    }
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
            if (typeof label === 'string' && /^[a-zA-Z0-9_./-]{1,80}$/.test(label)) report.wire_types[group].push(label);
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
    if (sidebar) {
      const mark = check => {
        report.checks.push(check);
        report.remaining = report.remaining.filter(item => item !== check);
      };
      step = 'preexisting-workspace';
      const row = name => page.getByRole('button', { name: new RegExp(name, 'i') }).first();
      await row('Existing workspace').waitFor();
      mark(step);
      step = 'preexisting-agent';
      await row('Existing workspace').click();
      await page.getByText('Existing session', { exact: true }).first().waitFor();
      mark(step);
      const writer = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
      try {
        step = 'live-create';
        const { workspace, agent } = await seed(writer, 'Incoming');
        await row('Incoming workspace').waitFor();
        await row('Incoming workspace').click();
        await page.getByText('Incoming session', { exact: true }).first().waitFor();
        mark(step);
        step = 'live-running';
        await writer.sendMessage(agent.id, 'compat-hold');
        const interrupt = page.getByRole('button', { name: /Interrupt agent|Stop agent/i });
        await interrupt.waitFor();
        mark(step);
        step = 'live-idle';
        await writer.cancelAgent(agent.id);
        await interrupt.waitFor({ state: 'hidden' });
        mark(step);
        step = 'live-rename';
        await writer.updateAgent(agent.id, { name: 'Renamed session' });
        await page.getByText('Renamed session', { exact: true }).first().waitFor();
        await writer.setWorkspaceTitle(workspace.id, 'Renamed workspace');
        await row('Renamed workspace').waitFor();
        mark(step);
        step = 'live-archive';
        await writer.archiveWorkspace(workspace.id);
        await row('Renamed workspace').waitFor({ state: 'hidden' });
        await row('Existing workspace').waitFor();
        mark(step);
      } finally { await writer.close(); }
      step = 'return-to-existing';
      await row('Existing workspace').click();
      await page.getByText('Existing session', { exact: true }).first().waitFor();
      await page.getByLabel('Message agent...').waitFor();
      await page.mouse.move(1100, 450);
      mark(step);
      step = 'no-rpc-errors';
      const counts = await page.evaluate(() => window.directoryCounts);
      for (const kind of ['fetch_agents_response', 'fetch_workspaces_response', 'agent_update', 'workspace_update']) assert(counts[kind] > 0);
      assert(!Object.keys(counts).some(key => key.startsWith('rpc_error:')));
      assert(!report.wire_types.received.includes('rpc_error'));
      assert.equal(issues.page_errors, 0);
      assert.equal(issues.response_5xx, 0);
      mark(step);
      assert.deepEqual(report.remaining, []);
      report.status = 'passed';
      return report;
    }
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
      const models = await providerObserver.listProviderModels('pi', { cwd: path.join(sandbox.root, 'project') });
      report.provider_catalog_probe = models?.models?.length ? 'responded' : 'empty';
      assert(models?.models?.length > 0, 'provider catalog must return offline models');
    } finally { await providerObserver.close(); }

    await page.getByRole('button', { name: /Select model/i }).click();
    await page.getByText('Offline Pi', { exact: true }).first().click();
    await page.getByLabel('Message agent...').fill('hello-official-ui-turn1');
    await page.getByTestId('workspace-create-submit').click();
    step = 'send-stream-ui';
    await page.getByText('compat-reply:hello-official-ui-turn1').waitFor({ timeout: 15000 });
    const agentObserver = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    let createdAgentId, createdWorkspaceId;
    try {
      const agents = (await agentObserver.fetchAgents()).entries;
      assert.equal(agents.length, 1);
      createdAgentId = agents[0].agent?.id ?? agents[0].id;
      const workspaces = (await agentObserver.fetchWorkspaces()).entries;
      assert.equal(workspaces.length, 1);
      createdWorkspaceId = workspaces[0].id;
    } finally { await agentObserver.close(); }
    report.checks.push('agent-create', 'send-stream');
    report.remaining = report.remaining.filter(item => item !== 'agent-create' && item !== 'send-stream');

    step = 'terminal-input-resize';
    await page.getByRole('button', { name: 'New tab' }).click();
    await page.getByRole('menuitem', { name: /Terminal/i }).first().click();
    const termInput = page.getByLabel('Terminal input');
    await termInput.waitFor({ timeout: 10000 });
    await page.waitForTimeout(800);
    const termBody = await page.locator('body').innerText();
    assert(!termBody.includes('Update the host to view terminals'), 'hosted UI must render terminal without update-host error');
    const termObserver = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    try {
      const listed = await termObserver.listTerminals();
      assert.equal(listed.terminals.length, 1);
    } finally { await termObserver.close(); }
    await termInput.focus();
    await page.keyboard.type('stty size > .paseo_term_size && echo PASEO_TERM_OK > .paseo_term_ok', { delay: 8 });
    await page.keyboard.press('Enter');
    const okPath = path.join(sandbox.root, 'project', '.paseo_term_ok');
    const sizePath = path.join(sandbox.root, 'project', '.paseo_term_size');
    const waitFile = async (filePath, predicate, ms = 8000) => {
      const deadline = Date.now() + ms;
      while (Date.now() < deadline) {
        try {
          const text = await readFile(filePath, 'utf8');
          if (predicate(text)) return text;
        } catch { /* wait for shell */ }
        await page.waitForTimeout(100);
      }
      throw new Error(`timeout waiting for ${path.basename(filePath)}`);
    };
    const okText = await waitFile(okPath, t => t.includes('PASEO_TERM_OK'));
    const sizeBefore = (await waitFile(sizePath, t => /^\d+\s+\d+/.test(t.trim()))).trim();
    await page.setViewportSize({ width: 960, height: 640 });
    await page.waitForTimeout(700);
    await termInput.focus();
    await page.keyboard.type('stty size > .paseo_term_size2', { delay: 8 });
    await page.keyboard.press('Enter');
    const sizeAfter = (await waitFile(path.join(sandbox.root, 'project', '.paseo_term_size2'), t => /^\d+\s+\d+/.test(t.trim()))).trim();
    assert(okText.includes('PASEO_TERM_OK'));
    assert.notEqual(sizeAfter, sizeBefore, `terminal resize must change PTY dimensions (${sizeBefore} -> ${sizeAfter})`);
    report.terminal_resize_verified = { before: sizeBefore, after: sizeAfter };
    await page.setViewportSize({ width: 1280, height: 900 });
    report.checks.push('terminal-input-resize');
    report.remaining = report.remaining.filter(item => item !== 'terminal-input-resize');

    step = 'stop-archive:switch-to-agent-tab';
    const agentTab = page.locator('[role="tab"], button').filter({ hasText: 'Agent' }).first();
    if (await agentTab.isVisible({ timeout: 2000 }).catch(() => false)) {
      await agentTab.click();
    } else {
      await page.getByText('Agent', { exact: true }).first().click({ force: true });
    }
    const composer = page.getByLabel('Message agent...');
    if (!await composer.isVisible({ timeout: 2500 }).catch(() => false)) {
      // Fallback: close the Terminal tab to return focus to the Agent tab
      await page.getByRole('button', { name: 'Close' }).last().click();
    }
    await composer.waitFor({ timeout: 10000 });
    step = 'stop-archive:interrupt-agent';
    await composer.fill('compat-hold');
    await page.getByRole('button', { name: 'Send message' }).click();
    await page.getByText('compat-reply:compat-hold').waitFor({ timeout: 10000 });
    const interruptBtn = page.getByRole('button', { name: /Interrupt agent|Stop agent/i });
    await interruptBtn.waitFor({ timeout: 5000 });
    await interruptBtn.click();
    const stopObserver = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    try {
      const deadline = Date.now() + 8000;
      let status = '';
      while (Date.now() < deadline) {
        status = (await stopObserver.fetchAgent(createdAgentId)).agent?.status ?? '';
        if (status === 'idle' || status === 'error') break;
        await page.waitForTimeout(150);
      }
      assert(status === 'idle' || status === 'error', `agent did not stop cleanly: ${status}`);
    } finally { await stopObserver.close(); }

    step = 'stop-archive:archive-workspace';
    const wsRow = page.getByRole('button', { name: /compat/i }).first();
    await wsRow.click({ button: 'right' });
    await page.getByRole('menuitem', { name: /Archive/i }).first().click();
    // Handle optional confirmation modal if present
    const confirmArchive = page.getByRole('button', { name: /^(Archive|Archive workspace)$/i }).last();
    if (await confirmArchive.isVisible({ timeout: 1500 }).catch(() => false)) {
      await confirmArchive.click();
    }
    const archiveObserver = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    try {
      const deadline = Date.now() + 10000;
      let archived = false;
      while (Date.now() < deadline) {
        const ws = (await archiveObserver.fetchWorkspaces()).entries;
        const terms = (await archiveObserver.listTerminals()).terminals;
        if (ws.every(entry => entry.id !== createdWorkspaceId) && terms.length === 0) {
          archived = true;
          break;
        }
        await page.waitForTimeout(200);
      }
      assert(archived, 'workspace archive via hosted UI did not archive workspace and reap terminal');
    } finally { await archiveObserver.close(); }
    report.checks.push('stop-archive');
    report.remaining = report.remaining.filter(item => item !== 'stop-archive');

    step = 'reconnect';
    const wsBeforeReload = report.allowed_websocket_attempts;
    await page.reload({ waitUntil: 'networkidle', timeout: 30000 });
    await page.getByText('project', { exact: true }).first().waitFor({ timeout: 15000 });
    const deadlineReconnect = Date.now() + 10000;
    while (report.allowed_websocket_attempts <= wsBeforeReload && Date.now() < deadlineReconnect) {
      await page.waitForTimeout(150);
    }
    assert(report.allowed_websocket_attempts > wsBeforeReload, 'reload must re-establish isolated websocket');
    assert.equal(issues.page_errors, 0, 'hosted page must have zero uncaught page errors');
    assert.equal(issues.response_5xx, 0, 'hosted page must have zero 5xx responses');
    report.checks.push('reconnect');
    report.remaining = report.remaining.filter(item => item !== 'reconnect');
    assert.deepEqual(report.remaining, []);
    report.status = 'passed';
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
    if (sidebar && page) {
      const counts = await page.evaluate(() => window.directoryCounts).catch(() => null);
      report.observed_directory_types = Object.keys(counts ?? {}).sort();
      if (report.observed_directory_types.some(key => key.startsWith('rpc_error:'))) report.status = 'failed';
    }
    if (page && report.checks.includes('workspace-ui-after-auth')) {
      const evidenceDir = path.join(ROOT, sidebar ? 'target/rp-3j' : 'target/cutover-official');
      await mkdir(evidenceDir, { recursive: true, mode: 0o700 });
      const png = path.join(sandbox.root, 'lifecycle.png');
      try {
        await page.screenshot({ path: png, mask: [page.locator('input, textarea, [contenteditable="true"]')] });
        const converted = await runProcess('python3', ['-c',
          'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2], "WEBP", quality=72)',
          png, path.join(evidenceDir, `${mode}.webp`)], { sandbox });
        assert.equal(converted.code, 0);
        report.screenshot = path.relative(ROOT, path.join(evidenceDir, `${mode}.webp`));
      } finally { await unlink(png).catch(() => {}); }
    }
    await Promise.allSettled(assetTasks);
    if (browser) await browser.close();
    try { await daemon?.close(); }
    finally { try { if (relay) await relay.stop(); } finally { await sandbox.cleanup(); } }
    for (const group of ['sent', 'received']) report.wire_types[group] = [...new Set(report.wire_types[group])];
  }
  return report;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  let report;
  try { report = await officialPage(process.argv[2], process.argv[3] ?? 'direct', process.argv.includes('--sidebar')); }
  catch { report = { status: 'failed', error_code: 'HOSTED_PAGE_SETUP_FAILED', ready_for_production: false }; }
  if (process.argv[4] === '--report' && process.argv[5]) await writeReport(process.argv[5], report);
  process.stdout.write(`${JSON.stringify(report)}\n`);
  if (report.status !== 'passed') process.exitCode = 2;
}
