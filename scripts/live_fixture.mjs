// W4.4 only. Never use production discovery, credentials for the daemon, or a default port.
import assert from 'node:assert/strict';
import { chmod, copyFile, mkdir, readFile, symlink, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { randomBytes } from 'node:crypto';
import { join } from 'node:path';
import { ROOT, assertEndpoint, makeSandbox, runProcess } from '../tests/node_compat/harness.mjs';
import { prepareProject } from '../tests/node_compat/integration.mjs';
import { startRustDaemon } from '../tests/node_compat/daemon.mjs';
import { connectClient } from '../tests/node_compat/oracle.mjs';
import { MockRelay, crypto } from './relay_bridge_harness.mjs';

export const TARGET = '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4d-live-browser-e2e';
export const PI = 'a-xc/gpt-6.3-astra';
export const AGY = 'gemini-4-hydrogen-low';
const latest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest';
const client = await import(`${latest}/node_modules/@getpaseo/client/dist/node/index.js`);
const bcrypt = createRequire(`${latest}/node_modules/@getpaseo/cli/package.json`)('bcryptjs');

export async function calls() {
  const ledger = await readFile(join(TARGET, 'agy.calls'), 'utf8').catch(error => {
    if (error.code === 'ENOENT') return '';
    throw error;
  });
  assert(/^1{0,3}$/.test(ledger));
  return ledger.length;
}

async function providers(sandbox) {
  const home = join(sandbox.env.PASEO_HOME, 'provider-home');
  const bin = join(sandbox.root, 'bin');
  const pi = join(home, '.pi/agent');
  const agy = join(home, '.gemini/antigravity-cli');
  for (const dir of [bin, pi, agy]) await mkdir(dir, { recursive: true, mode: 0o700 });
  // Private short-lived provider home. No host history, settings, extensions or tools.
  // Reconstruct just a-xc from Pi's provider store without loading host plugins.
  const config = async name => JSON.parse(await readFile(`/home/ubuntu/.pi/agent/${name}.json`, 'utf8'))['a-xc'];
  const source = await config('custom-providers');
  const models = (await config('models-store')).models.filter(m => m.id === 'gpt-6.3-astra');
  assert.equal(models.length, 1);
  await writeFile(join(pi, 'models.json'), JSON.stringify({providers:{'a-xc':{...source, models}}}), {mode:0o600});
  await writeFile(join(pi, 'auth.json'), JSON.stringify({'a-xc':await config('auth')}), {mode:0o600});
  const oauth = 'antigravity-oauth-token';
  await copyFile(join('/home/ubuntu/.gemini/antigravity-cli',oauth), join(agy,oauth));
  await chmod(join(agy,oauth), 0o600);
  await writeFile(join(home, 'rp-4d'), '');
  await writeFile(join(pi, 'settings.json'), JSON.stringify({ defaultProvider: 'a-xc', defaultModel: 'gpt-6.3-astra',
    retry: { enabled: true, maxRetries: 2 }, defaultThinkingLevel: 'medium' }));
  sandbox.env.PATH = `${bin}:/usr/bin:/bin`;
  await symlink(process.execPath, join(bin, 'node'));
  await writeFile(join(bin, 'pi'), '#!/bin/sh\nexec /home/ubuntu/.local/bin/pi --no-extensions --no-context-files --tools read "$@"\n', {mode: 0o700});
  await copyFile(join(ROOT, 'scripts/live_approval.py'), join(bin, 'agy'));
  await chmod(join(bin, 'agy'), 0o700);
  return ['--pi-binary', join(bin, 'pi'), '--claude-binary', join(bin, 'disabled'), '--codex-binary', join(bin, 'disabled')];
}

export async function isolated(mode, run) {
  assert(['direct', 'relay'].includes(mode));
  const sandbox = await makeSandbox();
  const home = sandbox.env.PASEO_HOME;
  const password = randomBytes(24).toString('base64url');
  let daemon, observer, relay, offer;
  try {
    await prepareProject(sandbox);
    const args = await providers(sandbox);
    const config = { daemon: { auth: { mode: 'nodeCompatible', password: await bcrypt.hash(password, 4) }, relay: { enabled: false } } };
    if (mode === 'relay') {
      relay = new MockRelay();
      await relay.start();
      assertEndpoint(relay.endpoint);
      const keys = crypto.generateKeyPair();
      const publicKeyB64 = crypto.exportPublicKey(keys.publicKey);
      await writeFile(join(home, 'server-id'), 'loopback-oracle\n');
      await writeFile(join(home, 'daemon-keypair.json'), JSON.stringify({ v: 2, publicKeyB64, secretKeyB64: crypto.exportSecretKey(keys.secretKey) }), { mode: 0o600 });
      config.daemon.relay = { enabled: true, endpoint: relay.endpoint, useTls: false,
        publicEndpoint: relay.endpoint, publicUseTls: false, requireProtectedSecurity: true };
      offer = { v: 2, serverId: 'loopback-oracle', daemonPublicKeyB64: publicKeyB64,
        relay: { endpoint: relay.endpoint, useTls: false }, minimumSecurityMode: 'protected' };
    }
    await writeFile(join(home, 'config.json'), JSON.stringify(config), { mode: 0o600 });
    daemon = await startRustDaemon(join(TARGET, 'release/paseo-daemon'), sandbox, args);
    if (relay) {
      relay.token = daemon.clientOptions.localCredential();
      relay.secrets = [password];
      await relay.controls.take();
    }
    observer = await connectClient({ client }, daemon.endpoint, daemon.clientOptions);
    const cli = (...args) => runProcess(join(TARGET, 'release/rust-paseo'),
      ['--home', home, ...args], {sandbox, timeoutMs: 90000});
    const cwd = join(sandbox.root, 'project');
    return await run({ sandbox, home, cwd, observer, cli, password, offer, endpoint: relay?.endpoint ?? daemon.endpoint });
  } finally {
    try { await observer?.close(); }
    finally {
      try { await daemon?.close(); }
      finally { try { await relay?.stop(); } finally { await sandbox.cleanup(); } }
    }
  }
}
