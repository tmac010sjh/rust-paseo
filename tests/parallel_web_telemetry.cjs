// Run with node tests/parallel_web_telemetry.cjs (requires Playwright on NODE_PATH).
// The fixture uses the real dashboard handler, a mock scheduler, and isolated Pi files.
const assert = require('node:assert/strict');
const {spawn, execFileSync} = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {once} = require('node:events');
const {randomBytes} = require('node:crypto');
const {chromium} = require('playwright');

const root = path.resolve(__dirname, '..');
const swarm = path.resolve(root, '../agent-swarm');
const app = '/app/rust-paseo/';
const output = path.join(root, 'target/wt-web-telemetry');
const fixture = `
from pathlib import Path
from types import SimpleNamespace
import json, os, sys
import launcher, pi_parallel_web as web
base = Path.cwd()
web.HTML_PAGE = launcher.patch_html(web.HTML_PAGE, launcher.load_ui_config(None, sys.argv[1]))
policy = web.WebAccessPolicy(credentials=os.urandom(32), one_proxy_secret=sys.stdin.buffer.readline().strip())
usage = web.token_usage_mod.TokenUsageTracker(base, log_dir=base, sessions_root=base/'sessions', start_thread=False)
class State:
    def snapshot_all_payload(self):
        data = json.loads((base/'state.json').read_bytes())
        supervisor.global_paused = data['global_paused']
        usage.refresh_once(now_epoch=1797177602)
        return data
supervisor = SimpleNamespace(cfg=SimpleNamespace(lock_model=True))
server = web.ThreadingHTTPServer(('127.0.0.1', 0), web.make_handler(supervisor, State(), policy, token_tracker=usage))
print(server.server_port, flush=True)
server.serve_forever()
`;

async function isolated(browser) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'parallel-web-'));
  const raw = path.join(tmp, 'raw', 'sample', 'round-001.jsonl');
  fs.mkdirSync(path.dirname(raw), {recursive: true});
  const state = {
    project_name: 'rust-paseo · 隔离验证', provider: 'mock', backend: 'pi', model: 'mock', thinking: 'max',
    started_at: '2026-12-13T14:00:00Z', updated_at: '2026-12-13T16:00:02+00:00',
    global_paused: false, counts: {total: 1, running: 1}, max_parallel: 1,
    recent_events: ['[15:59:59] [other] sample', '[16:00:01] [sample] keep [01:23:45]'],
    device_gate: {}, host_cpu_guardian: {}, log_dir: 'fixture',
    subprojects: [{id:'sample', name:'示例', status:'running', round_num:1, verify_cmd:'mock',
      last_verify_status:'✅ 通过（20:30:00）', current_activity:'巡检待命（下次 21:20 UTC）'}],
  };
  const save = () => fs.writeFileSync(path.join(tmp, 'state.json'), JSON.stringify(state));
  save();
  const gw = randomBytes(32).toString('hex');
  const proc = spawn('python3', ['-c', fixture, path.join(swarm, 'presets/rust-paseo.ui.json')], {
    cwd: tmp, env: {HOME:tmp, PATH:process.env.PATH, PYTHONPATH:path.join(swarm, 'engine')}, stdio:['pipe','pipe','inherit'],
  });
  proc.stdin.end(gw+'\n');
  try {
    const [port] = await Promise.race([once(proc.stdout,'data'), once(proc,'exit').then(() => {throw Error('fixture start');})]);
    const origin = `http://127.0.0.1:${Number(port)}`;
    const page = await browser.newPage({timezoneId: 'America/Los_Angeles'});
    const errors = [];
    page.on('pageerror', err => errors.push(err.name));
    page.on('response', res => { if(res.status() >= 400) errors.push(res.status()); });
    const anon = await page.request.get(origin+'/api/status');
    assert.equal(anon.status(), 401);
    await page.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin || !url.pathname.startsWith(app) || route.request().method() !== 'GET') {
        return route.abort();
      }
      const response = await route.fetch({url:origin+'/'+url.pathname.slice(app.length)+url.search,
        headers:{'X-One-Proxy-Secret':gw}, maxRedirects:0});
      await route.fulfill({response});
    });
    const response = await page.goto(origin+app);
    assert.equal(response.headers()['x-frame-options'], 'SAMEORIGIN');
    await page.locator('#dashboard').waitFor();
    const text = id => page.locator('#'+id).innerText();
    assert.match(await text('updatedBadge'), /北京时间.*2026-12-14 00:00:02/);
    assert.equal(await text('tokenStatusPill'), '1 项运行中 · 等待用量上报');
    assert.match(await text('cardsGrid'), /04:30:00 北京时间/);
    assert.match(await text('cardsGrid'), /下次 05:20 北京时间/);
    await page.locator('#eventFilter').selectOption('sample');
    assert.equal(await text('eventsBox'), '[00:00:01] [sample] keep [01:23:45]');
    assert.equal(await page.locator('#etaMainVal').count(), 1);
    const message = {role:'assistant', timestamp:Date.parse('2026-12-13T15:58:00Z'), durationMs:121000, usage:{totalTokens:321}};
    fs.writeFileSync(raw, ['message_update','message_end','turn_end'].map(type=>JSON.stringify({type,message})+'\n').join(''));
    await page.getByText('1 项运行中 · 近 1 分钟有用量', {exact:true}).waitFor({timeout:7000});
    await page.waitForFunction(() => document.querySelector('#tokenTotalDisplay').textContent === '321');
    assert.match(await text('tokenLastUsage'), /2026-12-14 00:00:01（北京时间）/);
    assert.equal(await text('tokenTodayVal'), '321');
    assert.equal(await text('eventsBox'), '[00:00:01] [sample] keep [01:23:45]');
    const screenshot = await page.locator('#tokenTelemetryBar').screenshot({type:'png'});
    execFileSync('convert', ['png:-','-resize','1440x1440>','-quality','72',path.join(output,'fixture.webp')], {input:screenshot});
    state.updated_at = '2026-12-14T00:01:00+08:00';
    state.global_paused = true;
    state.counts.running = 0;
    state.subprojects[0].status = 'paused';
    save();
    await page.locator('#tokenStatusPill').filter({hasText:'全局已暂停'}).waitFor({timeout:7000});
    assert.match(await text('updatedBadge'), /2026-12-14 00:01:00/);
    assert.equal(await text('tokenTotalDisplay'), '321');
    assert.deepEqual(errors, []);
    await page.close();
    return {mode:'fixture', ok:true, beijingMidnight:true, recentTokens:321, filter:true, paused:true, auth:true};
  } finally {
    proc.kill();
    fs.rmSync(tmp, {force:true, recursive:true});
  }
}

// Optional --portal verifies the deployed page, --baseline records the pre-deploy state.
async function portal(browser, baseline) {
  const origin = 'https://one.culab.top';
  const page = await browser.newPage({timezoneId:'America/Los_Angeles'});
  page.setDefaultTimeout(90000);
  const errors = [];
  page.on('pageerror', err => errors.push(err.name));
  const first = await page.goto(origin + app + 'api/status', {waitUntil:'domcontentloaded'});
  const anonymousStatus = first.request().redirectedFrom() ? (await first.request().redirectedFrom().response()).status() : first.status();
  assert.ok(anonymousStatus === 401 || (anonymousStatus === 302 && new URL(page.url()).pathname === '/login'));
  await page.goto(origin + app);
  assert.equal(new URL(page.url()).origin, origin);
  assert.equal(new URL(page.url()).pathname, '/login');
  await page.goto(origin + '/login#/rust-paseo');
  assert.equal(new URL(page.url()).origin, origin);
  const password = fs.readFileSync(path.join(os.homedir(), '.config/one-portal/password'), 'utf8').trim();
  const requests = [];
  page.on('requestfailed', r => {
    if (r.url() === origin + app + 'api/status') requests.push(r.failure()?.errorText);
  });
  page.on('response', r => {
    if (r.url().startsWith(origin + app) && r.status() >= 400) errors.push(r.status());
  });
  try {
    await page.locator('#password').fill(password);
    await page.locator('#submit').click();
    await page.locator('button[data-slug="rust-paseo"]').click();
    const frame = page.frameLocator('iframe[data-slug="rust-paseo"]');
    await frame.locator('#dashboard').waitFor({timeout:150000});
    const data = await frame.locator('#dashboard').evaluate(() => ({
      counts:lastState.counts, global_paused:lastState.global_paused, updated_at:lastState.updated_at,
      usageTimestamp:'last_usage_at' in lastState.token_usage,
      matchesUpdate:document.getElementById('updatedBadge').innerText.endsWith(
        new Date(Date.parse(lastState.updated_at) + 8*3600000).toISOString().slice(0,19).replace('T',' ')),
      matchesUsage:!!lastState.token_usage.last_usage_at && document.getElementById('tokenLastUsage')?.innerText.includes(
        new Date(Date.parse(lastState.token_usage.last_usage_at) + 8*3600000).toISOString().slice(0,19).replace('T',' ')),
    }));
    const updated = await frame.locator('#updatedBadge').innerText();
    const pill = await frame.locator('#tokenStatusPill').innerText();
    const withTime = updated.includes('北京时间');
    if (!baseline) {
      assert.ok(withTime && data.usageTimestamp && data.matchesUpdate && data.matchesUsage);
      assert.ok(!pill.includes('待机对齐'));
    }
    await frame.locator('#eventFilter').selectOption({index:1});
    await frame.locator('#eventFilter').selectOption('');
    assert.deepEqual(errors, []);
    return {mode:baseline?'baseline':'portal', ok:true, beijing:withTime, anonymousApi:anonymousStatus,
      ...data, requests};
  } catch (err) {
    console.error({requests,errors});
    throw err;
  } finally {
    await page.evaluate(() => fetch('/api/logout', {method:'POST',keepalive:true}).catch(()=>{})).catch(()=>{});
    await page.close();
  }
}

(async () => {
  fs.mkdirSync(output, {recursive:true});
  const browser = await chromium.launch({executablePath:process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH,
    args:['--disable-dev-shm-usage']});
  try {
    const baseline = process.argv.includes('--baseline');
    const result = baseline || process.argv.includes('--portal') ? await portal(browser, baseline) : await isolated(browser);
    const report = JSON.stringify(result,null,2)+'\n';
    fs.writeFileSync(path.join(output,result.mode+'.json'),report);
    console.log(report);
  } finally { await browser.close(); }
})().catch(err => { console.error(err.name, err.stack.split('\n').filter(x=>x.includes('parallel_web_telemetry.cjs')).join('\n')); process.exitCode=1; });
