#!/usr/bin/env node
// Explicit live runs only. Never imported by the offline verifier or Cargo tests.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { unlink } from 'node:fs/promises';
import { runProcess } from '../tests/node_compat/harness.mjs';
import { AGY, PI, TARGET, calls, isolated } from './live_fixture.mjs';

const origin = 'https://app.paseo.sh';
const [scenario, mode = 'direct'] = process.argv.slice(2);
const result = { scenario, mode, passed: false, stages_ms: {}, errors: { console: 0, page: 0, rpc: 0, unsupported: 0, http: 0 },
  network: { connected: 0, denied_ws: 0, denied_6767: 0, denied_http: 0 } };
let step = 'setup', start = performance.now();
function stage(next) {
  result.stages_ms[step] = Math.round(performance.now() - start);
  step = next;
  start = performance.now();
  console.log('stage', step);
}

async function screenshot(page, sandbox, file) {
  const png = join(sandbox.root, 'page.png');
  try {
    await page.screenshot({path: png, mask: [page.locator('input, textarea, [contenteditable="true"]')]});
    const converted = await runProcess('python3', ['-c', 'from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2], "WEBP", quality=72)', png, file], {sandbox});
    assert.equal(converted.code, 0);
  } finally { await unlink(png).catch(() => {}); }
}

async function openPage(browser, endpoint) {
  const context = await browser.newContext({ serviceWorkers: 'block', viewport: {width: 1280, height: 900} });
  context.setDefaultTimeout(10000);
  await context.grantPermissions(['local-network-access'], {origin});
  const net = result.network;
  await context.routeWebSocket('**', ws => {
    const url = new URL(ws.url());
    if (url.origin === `ws://${endpoint}` && !url.username && !url.password && url.port !== '6767') {
      net.connected++;
      ws.connectToServer();
    } else {
      net.denied_ws++;
      if (url.port === '6767') net.denied_6767++;
      ws.close();
    }
  });
  await context.route('**/*', route => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin === origin && request.method() === 'GET' && ['document','script','stylesheet','image','font','manifest','media','other'].includes(request.resourceType())) return route.continue();
    net.denied_http++;
    net.denied_type = request.resourceType();
    net.denied_official = url.origin === origin;
    net.denied_static = /\.(?:json|wasm|svg|woff2?|js|ttf|png)$/.test(url.pathname);
    if (url.port === '6767') net.denied_6767++;
    if (request.resourceType() === 'script' && url.hostname === 'static.cloudflareinsights.com') {
      net.analytics_suppressed = (net.analytics_suppressed ?? 0) + 1;
      return route.abort('aborted');
    }
    return route.abort();
  });
  // Count protocol events at the app's own JSON boundary, also after Noise decryption.
  await context.addInitScript(() => {
    const parse = JSON.parse, stringify = JSON.stringify;
    const counts = window.liveCounts = { hello: 0, offered: 0, advertised: 0, rpc: 0, unsupported: 0, directory: 0 };
    JSON.stringify = function (data, ...args) {
      if (data?.type === 'hello') {
        counts.hello++;
        if (data.capabilities?.frame_codecs?.includes('deflate-raw')) counts.offered++;
      }
      return stringify.call(this, data, ...args);
    };
    JSON.parse = function (...args) {
      const data = parse.apply(this, args);
      const msg = data?.type === 'session' ? data.message : data;
      if (msg?.type === 'rpc_error') counts.rpc++;
      if (msg?.payload?.code === 'UNSUPPORTED') counts.unsupported++;
      if (msg?.payload?.status === 'server_info' && msg.payload?.features?.frameCodecs?.includes('deflate-raw')) counts.advertised++;
      if (['fetch_agents_response','fetch_workspaces_response'].includes(msg?.type)) counts.directory++;
      return data;
    };
  });
  const page = await context.newPage();
  page.on('pageerror', () => result.errors.page++);
  page.on('console', msg => {
    if (msg.type() === 'error') {
      result.errors.console++;
      result.console_resource = msg.text().includes('Failed to load resource');
      result.console_integrity = msg.text().includes('integrity');
    }
  });
  page.on('response', async response => {
    if (response.status() >= 400) result.errors.http++;
    if (/\/web\/index-[a-f0-9]+\.js$/.test(new URL(response.url()).pathname)) {
      try { result.bundle_sha256 = createHash('sha256').update(await response.body()).digest('hex'); } catch { /* closed */ }
    }
  });
  await page.goto(origin, {waitUntil: 'networkidle', timeout: 40000});
  return page;
}

async function pair(page, {password, endpoint, offer}) {
  const text = value => page.getByText(value, {exact: true});
  await text('Direct connection').waitFor();
  result.hosted_version = /v\d+\.\d+\.\d+/.exec(await page.locator('body').innerText())?.[0];
  if (offer) {
    await text('Paste pairing link').click();
    await page.locator('textarea, input').first().fill(`${origin}/#offer=${Buffer.from(JSON.stringify(offer)).toString('base64url')}`);
    await text(/^(Connect|Pair|Add computer|Continue)$/).last().click();
    await text('Connect to this host?').waitFor();
    await text('Connect').last().click();
    await text('Password required').waitFor();
    await page.locator('input[type="password"]').last().fill(password);
    await text(/^(Pair|Connect)$/).last().click();
  } else {
    await text('Direct connection').click();
    await page.getByPlaceholder('localhost', {exact:true}).fill('127.0.0.1');
    const port = page.getByPlaceholder('6767', {exact:true});
    await port.fill(endpoint.split(':')[1]);
    await port.press('Tab');
    assert.equal(await port.inputValue(), endpoint.split(':')[1]);
    await page.getByPlaceholder('Optional', {exact:true}).fill(password);
    await page.getByPlaceholder('Optional', {exact:true}).press('Tab');
    await text('Connect').last().click();
  }
  await page.getByRole('button', {name:/Existing workspace/}).first().waitFor({timeout:15000});
  assert(result.network.connected > 0);
}

async function inspect({observer, cwd, cli}) {
  stage('release-cli-status');
  assert.equal((await cli('status')).code, 0);
  stage('catalog');
  for (const [provider, id] of [['pi', PI], ['antigravity', AGY]]) {
    const data = await observer.listProviderModels(provider, {cwd, timeout:20000});
    result[provider] = {models:data.models?.length, found:data.models?.some(m => m.id === id), error:!!data.error};
  }
  stage('seed');
  assert.equal((await observer.addProject(cwd)).error, null);
  const {workspace} = await observer.createWorkspace({source: {kind:'directory', path:cwd}, title:'Existing workspace'});
  const agent = await observer.createAgent({provider:'pi', model:PI, cwd, workspaceId:workspace.id, title:'Existing session'});
  assert.equal(agent.workspaceId, workspace.id);
}

async function exercise(fixture) {
  await inspect(fixture);
  stage('hosted-page');
  const { chromium } = await import('/tmp/rust-atool-playwright/node_modules/playwright/index.mjs');
  const browser = await chromium.launch({headless:true, executablePath:'/home/ubuntu/.cache/ms-playwright/chromium-1255/chrome-linux-arm64/chrome', env:{...fixture.sandbox.env, TMPDIR:'/tmp'}});
  let page, paired;
  try {
    result.browser = browser.version();
    page = await openPage(browser, fixture.endpoint);
    stage('pair');
    await pair(page, fixture);
    paired = true;
    stage('sidebar');
    await page.getByRole('button', {name:/Existing workspace/}).first().click();
    await page.getByText('Existing session', {exact:true}).first().waitFor();
    await page.getByLabel('Message agent...').waitFor();
    stage('picker');
    await page.getByRole('button', {name:/New workspace/i}).first().click();
    await page.waitForTimeout(600);
    await page.getByRole('button', {name:/Select model/i}).first().click();
    await page.waitForTimeout(1000);
    const body = await page.locator('body').innerText();
    result.pi_visible = /astra/i.test(body);
    result.agy_visible = /antigravity|hydrogen/i.test(body);
    if (result.agy_visible) await page.getByText('antigravity', {exact:true}).first().click();
    await page.waitForTimeout(400);
    result.hydrogen_visible = /Hydrogen Low/i.test(await page.locator('body').innerText());
    assert(result.pi.found && result.antigravity.found && result.pi_visible && result.hydrogen_visible);
  } finally {
    if (page) {
      result.frames = await page.evaluate(() => window.liveCounts).catch(() => null);
      if (paired) await screenshot(page, fixture.sandbox, join(TARGET,'inspect.webp')).catch(() => {});
    }
    await browser.close();
  }
}

try {
  assert(['probe'].includes(scenario));
  const before = await calls();
  await isolated(mode, exercise);
  assert.equal(await calls(), before);
  stage('complete');
  result.passed = true;
} catch (error) {
  result.failure = {step, kind:error.name, line:error.stack?.match(/live_(?:browser_e2e|fixture)\.mjs:\d+/)?.[0]};
  process.exitCode = 1;
}
result.agy_live_calls = await calls();
console.log(JSON.stringify(result));
