import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import path from 'node:path';
import { check, makeSandbox, withinDeadline } from './harness.mjs';
import { prepareProject, startControlledRust, PROMPT, until } from './integration.mjs';

// Reuse only W3.2's bounded loopback ciphertext router and installed Node crypto.
// This suite owns the daemon/home/environment and exercises actual lifecycle RPCs.
export async function exerciseProtectedRelay(reference, report, binary) {
  const { MockRelay, crypto, sdk, quiet } = await import('../../scripts/relay_bridge_harness.mjs');
  const sandbox = await makeSandbox();
  const relay = new MockRelay();
  let daemon, client, timeline;
  let publicKey;
  let securityMode;
  const open = () => {
    const connected = new sdk.DaemonClient({
      url: relay.url(), clientId: 'compat-strict-protected-relay', clientType: 'cli',
      localCredential: daemon.clientOptions.localCredential,
      webSocketFactory: url => new reference.ws.WebSocket(url),
      e2ee: { enabled: true, daemonPublicKeyB64: publicKey, minimumMode: 'protected', onSecurityMode: mode => { securityMode = mode; } },
      reconnect: { enabled: false }, connectTimeoutMs: 5000, livenessHeartbeat: false, logger: quiet,
    });
    return connected;
  };
  try {
    await check(report, 'node-sdk-relay.start-isolated-protected', async () => {
      await prepareProject(sandbox);
      await relay.start();
      const keys = crypto.generateKeyPair();
      publicKey = crypto.exportPublicKey(keys.publicKey);
      await writeFile(path.join(sandbox.env.PASEO_HOME, 'server-id'), 'loopback-oracle\n', { mode: 0o600 });
      await writeFile(path.join(sandbox.env.PASEO_HOME, 'daemon-keypair.json'), JSON.stringify({
        v: 2, publicKeyB64: publicKey, secretKeyB64: crypto.exportSecretKey(keys.secretKey),
      }), { mode: 0o600 });
      await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'), JSON.stringify({ daemon: { relay: {
        enabled: true, endpoint: relay.endpoint, useTls: false,
        publicEndpoint: relay.endpoint, publicUseTls: false, requireProtectedSecurity: true,
      } } }), { mode: 0o600 });
      daemon = await startControlledRust(binary, sandbox);
      relay.token = daemon.clientOptions.localCredential();
      relay.secrets = [PROMPT, 'compat-reply:'];
      await relay.controls.take();
      client = open();
      await withinDeadline(client.connect(), 7000);
      assert.equal(securityMode, 'protected');
    });
    const agent = await check(report, 'node-sdk-relay.create-prompt', async () => {
      const created = await withinDeadline(client.createAgent({ provider: 'claude', cwd: path.join(sandbox.root, 'project'),
        initialPrompt: PROMPT, idempotencyKey: 'compat-relay-create' }), 7000);
      assert.equal(created.provider, 'claude');
      return created;
    });
    await check(report, 'node-sdk-relay.timeline-stream-send', async () => {
      const frames = [];
      timeline = client.subscribeAgentTimeline(agent.id, message => frames.push(message));
      await withinDeadline(timeline.ready, 4000);
      await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'idle');
      await withinDeadline(client.sendMessage(agent.id, 'relay second turn'), 5000);
      await until(async () => frames, values => values.some(m => m.type === 'agent_stream'));
      const page = await until(() => client.fetchAgentTimeline(agent.id, { timeout: 2500 }),
        p => p.entries.some(e => e.item.text === 'compat-reply:relay second turn'));
      assert(page.entries.some(e => e.item.text === PROMPT));
      assert(page.entries.some(e => e.item.text === 'relay second turn'));
    });
    await check(report, 'node-sdk-relay.reconnect-history', async () => {
      timeline?.(); timeline = null;
      await client.close(); client = null;
      await relay.reconnect();
      client = open();
      await withinDeadline(client.connect(), 7000);
      assert.equal(securityMode, 'protected');
      assert.equal((await client.fetchAgent(agent.id)).agent.id, agent.id);
      const page = await client.fetchAgentTimeline(agent.id, { timeout: 2500 });
      assert(page.entries.some(e => e.item.text === PROMPT));
      await relay.pong();
    });
    await check(report, 'node-sdk-relay.stop-archive', async () => {
      await client.sendMessage(agent.id, 'compat-hold');
      await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'running');
      await withinDeadline(client.cancelAgent(agent.id), 6000);
      await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'idle');
      const archived = await client.archiveAgent(agent.id);
      assert.equal((await client.fetchAgent(agent.id)).agent.archivedAt, archived.archivedAt);
      assert.equal((await client.fetchAgents()).entries.length, 0);
      assert(relay.wireFrames > 30);
    });
    await client.close(); client = null;
    await check(report, 'node-sdk-relay.shutdown-reclaims-routes', async () => {
      await daemon.close(); daemon = null;
      assert.equal(relay.routes.size, 0);
      assert.equal(relay.wss.clients.size, 0);
    });
  } finally {
    timeline?.();
    await client?.close();
    try { await daemon?.close(); }
    finally { try { if (relay.wss) await relay.stop(); } finally { await sandbox.cleanup(); } }
  }
}
