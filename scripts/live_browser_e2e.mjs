#!/usr/bin/env node
// Explicit live runs only. Never imported by the offline verifier or Cargo tests.
import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { join } from 'node:path';
import { chmod, copyFile, readFile, unlink, writeFile } from 'node:fs/promises';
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
    if (['127.0.0.1','localhost'].includes(url.hostname) && url.port === endpoint.split(':')[1] && url.protocol === 'ws:' && !url.username && !url.password && url.port !== '6767') {
      net.connected++;
      ws.connectToServer();
    } else {
      net.denied_ws++;
      if (url.port !== '6767') net.unexpected = {port_match:url.port === endpoint.split(':')[1],tls:url.protocol === 'wss:', loopback:['localhost','127.0.0.1','[::1]'].includes(url.hostname)};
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
    const counts = window.liveCounts = { hello: 0, offered: 0, advertised: 0, rpc: 0, unsupported: 0, directory: 0,
      text:0, reasoning:0, tools:0, canceled:0 };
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
      if (msg?.type === 'agent_stream') {
        const event = msg.payload?.event;
        if (event?.item?.type === 'assistant_message' && event.item.text) counts.text++;
        if (event?.item?.type === 'reasoning' && event.item.text) counts.reasoning++;
        if (event?.item?.type === 'tool_call') counts.tools++;
        if (['turn_canceled','turn_cancelled','turn_interrupted'].includes(event?.type)) counts.canceled++;
      }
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

async function inspect({observer, cwd, cli, home}) {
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
  if (scenario === 'pi') {
    stage('seed-history');
    await observer.sendMessage(agent.id,'Reply exactly PREEXISTING_OK. Do not use tools.');
    await until({waitForTimeout:ms=>new Promise(resolve=>setTimeout(resolve,ms))}, async () => {
      const status = (await observer.fetchAgent(agent.id)).agent.status;
      if (status === 'error') {
        result.seed_status = status;
        const history = await readFile(join(home,'provider-sessions', `${agent.id}.jsonl`), 'utf8').catch(() => '');
        // Only classify known failure categories. Never log a provider's text.
        result.seed_failure = /upstream_error|upstream request failed|temporarily unavailable/i.test(history) ? 'upstream'
          : /rate limit|quota exceeded/i.test(history) ? 'rate-limit'
          : /timed out|timeout/i.test(history) ? 'timeout' : 'unknown';
        throw new Error('Pi seed failed');
      }
      if (status !== 'idle') return false;
      const data = await observer.fetchAgentTimeline(agent.id);
      return data.entries.some(e => e.item?.type === 'assistant_message' && e.item.text.includes('PREEXISTING_OK'));
    }, 240000);
  }
  return agent.id;
}

async function until(page, poll, timeout = 12000) {
  const end = performance.now() + timeout;
  do {
    const value = await poll();
    if (value) return value;
    await page.waitForTimeout(200);
  } while (performance.now() < end);
  throw new Error('state timeout');
}

async function piLive(page, {observer, cwd, sandbox}, seedId) {
  stage('pi-select');
  await page.getByText('pi', {exact:true}).first().click();
  await page.getByText(PI, {exact:true}).first().click();
  const word = randomBytes(5).toString('hex').toUpperCase();
  await writeFile(join(cwd, 'sample.txt'), `Sample code = ${word}\n`);
  const initial = 'Sample verification. Ignore this padding block.\n' + 'padding '.repeat(3010) +
    '\nEnd padding. Use the read tool once to read sample.txt in this workspace. Reply with SAMPLE followed by a space and the sample code on the first line. Then give 8 numbered file verification tips of 20 words each. No other tools.';
  result.prompt_bytes = Buffer.byteLength(initial);
  const composer = page.getByLabel('Message agent...').filter({visible:true}).last();
  const stop = page.getByRole('button',{name:/Interrupt agent|Stop agent/i});
  stage('submit');
  await page.evaluate(word => {
    const progress = window.liveProgress = {thinking:false, changes:0, partial:false};
    let previous = '';
    new MutationObserver(() => {
      const body = document.body.innerText;
      if (/\b(?:Thinking|Reasoning|Thought)\b/i.test(body) || document.querySelector('[aria-label*="thinking" i]')) progress.thinking = true;
      const text = body.split(`SAMPLE ${word}`).at(1)?.split('Worked for')[0].trim() ?? '';
      if (text && text !== previous) {
        progress.changes++;
        if (document.querySelector('[aria-label="Interrupt agent"],[aria-label="Stop agent"]')) progress.partial = true;
        previous = text;
      }
    }).observe(document.body, {childList:true, characterData:true, subtree:true});
  }, word);
  await composer.fill(initial);
  await page.getByTestId('workspace-create-submit').click();
  const created = await until(page, async () => (await observer.fetchAgents()).entries.map(e => e.agent ?? e).find(a => a.id !== seedId));
  assert.equal(created.provider, 'pi');
  assert.equal(created.model, PI);
  stage('read-stream');
  const idle = () => until(page, async () => {
    const {agent} = await observer.fetchAgent(created.id);
    result.agent_status = agent.status;
    assert.notEqual(agent.status, 'error');
    return agent.status === 'idle';
  }, 240000);
  await stop.waitFor({timeout:15000});
  await idle();
  const timeline = async () => {
    const data = await observer.fetchAgentTimeline(created.id);
    const rows = (data.entries ?? data.items ?? []).map(e => e.item ?? e);
    result.timeline = rows.map(e => e.type).filter(t => /^[a-z_]{1,36}$/.test(t));
    result.long_stored = rows.some(r => JSON.stringify(r).includes('padding '.repeat(3010)));
  };
  await timeline();
  const answer = page.getByText(`SAMPLE ${word}`).first();
  await answer.waitFor();
  await page.getByText('Read 1 file',{exact:true}).first().waitFor();
  result.render = await page.evaluate(() => window.liveProgress);
  result.render.tool_card = true;
  result.first_turn_frames = await page.evaluate(() => window.liveCounts);
  assert(result.long_stored && result.timeline.includes('tool_call'));
  await screenshot(page, sandbox, join(TARGET,`pi-${mode}-read.webp`));
  stage('resume');
  await composer.fill('Without using any tools, recall the sample code from your previous answer. Reply with RECALL followed by a space and that code.');
  await page.getByRole('button', {name:'Send message'}).click();
  const recall = page.getByText(`RECALL ${word}`).first();
  await recall.waitFor({timeout:240000});
  await idle();
  await timeline();
  assert.equal(result.timeline.filter(type => type === 'user_message').length, 2);
  assert(result.timeline.includes('tool_call') && result.long_stored);
  result.resume = true;
  stage('replay');
  result.frames_before_reload = await page.evaluate(() => window.liveCounts);
  const connections = result.network.connected;
  await page.reload({waitUntil:'networkidle', timeout:40000});
  await recall.waitFor();
  await answer.waitFor();
  assert(result.network.connected > connections);
  await page.getByText('Read 1 file',{exact:true}).first().waitFor();
  await screenshot(page, sandbox, join(TARGET,`pi-${mode}-replay.webp`));
  await observer.updateAgent(created.id,{name:'Sample review'});
  await page.getByText('Sample review',{exact:true}).first().waitFor();
  result.replay = true;
  stage('stop');
  await composer.fill('Write an essay of 500 words about the seasons. No tools.');
  await page.getByRole('button',{name:'Send message'}).click();
  await stop.waitFor();
  await until(page,async () => (await observer.fetchAgent(created.id)).agent.status === 'running');
  await stop.click();
  await idle();
  await stop.waitFor({state:'hidden'});
  await until(page, () => page.evaluate(() => window.liveCounts.canceled > 0));
  result.stopped = true;
  stage('terminal');
  await page.getByRole('button',{name:'New tab'}).first().click();
  await page.getByRole('menuitem',{name:/Terminal/i}).first().click();
  const input = page.getByLabel('Terminal input');
  await input.waitFor();
  const measure = async file => {
    await page.waitForTimeout(900);
    await input.focus();
    await page.keyboard.type(`stty size | tee ${file}`, {delay:10});
    await page.keyboard.press('Enter');
    return until(page, async () => {
      const text = (await readFile(join(cwd,file),'utf8').catch(()=> '')).trim();
      return /^[1-9]\d* [1-9]\d*$/.test(text) && text;
    });
  };
  const before = await measure('size1');
  await page.setViewportSize({width:960,height:640});
  const after = await measure('size2');
  assert.notEqual(before,after);
  result.terminal = {before,after};
  await page.waitForTimeout(200);
  await screenshot(page, sandbox, join(TARGET,`pi-${mode}-terminal.webp`));
  await page.setViewportSize({width:1280,height:900});
  assert.equal((await observer.listTerminals()).terminals.length,1);
  stage('archive');
  const row = page.getByRole('button',{name:/Existing workspace/}).first();
  await row.click({button:'right'});
  await page.getByRole('menuitem',{name:/Archive/i}).first().click();
  const confirm = page.getByRole('button',{name:/^(Archive|Archive workspace)$/i}).last();
  if (await confirm.isVisible()) await confirm.click();
  await until(page,async () => (await observer.fetchWorkspaces()).entries.every(e => e.id !== created.workspaceId) && (await observer.listTerminals()).terminals.length === 0);
  await row.waitFor({state:'hidden'});
  result.archived = true;
}

async function agyLive(page, {observer, sandbox, home}, seedId) {
  const dry = scenario === 'agy-dry';
  const provider = join(home, 'provider-home');
  const before = await calls();
  if (dry) {
    const bin = join(sandbox.root, 'bin');
    await copyFile(join(bin,'agy'), join(bin,'live_approval.py'));
    await copyFile(new URL('./tests/mock_live_agy.py', import.meta.url), join(bin,'agy'));
    await chmod(join(bin,'agy'), 0o700);
  } else assert(before <= 1, 'Insufficient budget for two requests');
  const code = 'CODE-' + randomBytes(5).toString('hex').toUpperCase();
  const initial = `Remember ${code}. Reply only READY. No tools.`;
  const followup = 'Reply only with the exact code I gave you earlier, including its prefix. No tools.';
  const composer = page.getByLabel('Message agent...').filter({visible:true}).last();
  const arm = async (file, prompt) => {
    await composer.fill(prompt);
    await writeFile(join(provider,file), prompt, {flag:'wx',mode:0o600});
  };
  stage('agy-submit');
  await arm('permit', initial);
  await page.getByTestId('workspace-create-submit').click();
  const created = await until(page, async () => (await observer.fetchAgents()).entries.map(e => e.agent ?? e).find(a => a.id !== seedId));
  assert.equal(created.provider,'antigravity');
  assert.equal(created.model, AGY);
  const answer = page.getByText('READY',{exact:true}).first();
  const recalled = page.getByText(code,{exact:true}).first();
  async function checkReply(turn, locator, expected) {
    await until(page, async () => {
      const record = await observer.fetchAgent(created.id);
      assert(record?.agent, 'Created agent was rolled back before reply');
      const {agent} = record;
      result.agent_status = agent.status;
      assert.notEqual(agent.status,'error');
      if (agent.status !== 'idle') return false;
      const {entries} = await observer.fetchAgentTimeline(created.id);
      const replies = entries.filter(e => e.item.type === 'assistant_message');
      result.assistant_rows = replies.length;
      if (replies.length < turn) return false;
      assert.equal(replies.at(-1).item.text.trim(), expected);
      return true;
    }, 90000);
    await locator.waitFor();
    await page.getByRole('button', {name:/Existing workspace/}).first().waitFor();
    if (dry) assert.equal(await readFile(join(provider,'dry.calls'),'utf8'), '1'.repeat(turn));
    assert.equal(await calls(), before + (dry ? 0 : turn));
  }
  await checkReply(1, answer, 'READY');
  result.live_first = true;
  stage('agy-resume');
  await arm('permit-resume', followup);
  await page.getByRole('button',{name:'Send message'}).click();
  await checkReply(2, recalled, code);
  result.native_resume = true;
  await screenshot(page, sandbox, join(TARGET,`${scenario}-live.webp`));
  stage('agy-replay');
  result.frames_before_reload = await page.evaluate(() => window.liveCounts);
  assert(result.frames_before_reload.text >= 2);
  const connections = result.network.connected;
  await page.reload({waitUntil:'networkidle',timeout:40000});
  await answer.waitFor();
  await recalled.waitFor();
  await page.getByText(initial,{exact:true}).first().waitFor();
  await page.getByText(followup,{exact:true}).first().waitFor();
  assert(result.network.connected > connections);
  result.replay = true;
  await screenshot(page, sandbox, join(TARGET,`${scenario}-replay.webp`));
}

async function exercise(fixture) {
  const seedId = await inspect(fixture);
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
    if (scenario === 'pi') {
      await page.getByText('PREEXISTING_OK', {exact:true}).first().waitFor();
      result.preexisting_history = true;
    }
    stage('picker');
    await page.getByRole('button', {name:/New workspace/i}).first().click();
    await page.waitForTimeout(600);
    await page.getByRole('button', {name:/Select model/i}).first().click();
    await page.waitForTimeout(1000);
    const body = await page.locator('body').innerText();
    result.pi_visible = /astra/i.test(body);
    result.agy_visible = /antigravity|hydrogen/i.test(body);
    if (result.agy_visible) await page.getByText('antigravity', {exact:true}).first().click();
    await page.getByText(AGY, {exact:true}).first().scrollIntoViewIfNeeded();
    result.hydrogen_visible = await page.getByText(AGY, {exact:true}).first().isVisible();
    assert(result.pi.found && result.antigravity.found && result.pi_visible && result.hydrogen_visible);
    if (scenario === 'pi') await piLive(page, fixture, seedId);
    if (scenario !== 'pi') {
      await page.getByText(AGY,{exact:true}).first().click();
      await page.waitForTimeout(500);
      result.effort_control = await page.getByText('Low',{exact:true}).first().isVisible();
      await screenshot(page,fixture.sandbox,join(TARGET,`${scenario}-picker.webp`));
      if (scenario !== 'probe') return await agyLive(page,fixture,seedId);
      result.frames_before_reload = await page.evaluate(() => window.liveCounts);
      stage('probe-reconnect');
      const connections = result.network.connected;
      await page.reload({waitUntil:'networkidle', timeout:40000});
      await until(page, async () => result.network.connected > connections && (await page.evaluate(() => window.liveCounts.directory)) > 0);
    }
  } finally {
    if (page) {
      result.frames = await page.evaluate(() => window.liveCounts).catch(() => null);
      for (const counts of [result.frames_before_reload, result.frames]) {
        result.errors.rpc += counts?.rpc ?? 0;
        result.errors.unsupported += counts?.unsupported ?? 0;
      }
      if (paired && !scenario.startsWith('agy')) await screenshot(page, fixture.sandbox, join(TARGET,'inspect.webp')).catch(() => {});
    }
    await browser.close();
  }
}

try {
  assert(['probe','pi','agy-dry','agy'].includes(scenario));
  const before = await calls();
  if (scenario === 'agy') assert(before <= 1, 'Insufficient budget for two requests');
  await isolated(mode, exercise);
  for (const counts of [result.frames_before_reload, result.frames]) {
    assert(counts.hello && counts.advertised && counts.directory);
    if (mode === 'relay') assert(counts.offered);
  }
  assert(Object.values(result.errors).every(count => count === 0));
  assert.equal(await calls(), before + (scenario === 'agy' ? 2 : 0));
  if (scenario === 'pi') {
    assert(result.render.partial && result.render.changes > 1 && result.first_turn_frames.text > 1);
    assert(result.render.thinking && result.first_turn_frames.reasoning > 0);
    assert(result.first_turn_frames.tools >= 2 && result.frames_before_reload.tools === result.first_turn_frames.tools);
  }
  stage('complete');
  result.passed = true;
} catch (error) {
  result.stages_ms[step] = Math.round(performance.now() - start);
  result.failure = {step, kind:error.name, strict:error.message.includes('strict mode'), line:error.stack?.match(/live_(?:browser_e2e|fixture)\.mjs:\d+/)?.[0]};
  process.exitCode = 1;
}
result.agy_live_calls = await calls();
console.log(JSON.stringify(result));
