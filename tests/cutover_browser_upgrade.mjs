#!/usr/bin/env node
// A strict Node WebSocket client enforces the same protocol selection as browsers.
// Test HTTP Upgrade only; never send bearer values or RPCs to a production target.
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { assertEndpoint, loadReference, makeSandbox, withinDeadline, writeReport } from './node_compat/harness.mjs';
import { prepareProject, startControlledRust, startNodeDaemon } from './node_compat/integration.mjs';
import { DAEMON } from './cutover_relay.mjs';

async function upgrade(reference, endpoint) {
  assertEndpoint(endpoint);
  const protocol = `paseo.bearer.${randomBytes(24).toString('base64url')}`;
  const observed = { http_status: null, requested_protocol_selected: false, opened: false };
  const ws = new reference.ws.WebSocket(`ws://${endpoint}/ws`, [protocol], { handshakeTimeout: 2000 });
  const ended = new Promise(resolve => {
    ws.on('upgrade', response => {
      observed.http_status = response.statusCode;
      observed.requested_protocol_selected = response.headers['sec-websocket-protocol'] === protocol;
    });
    ws.on('open', () => { observed.opened = true; ws.close(); });
    ws.on('error', () => { /* Underlying messages can contain protocol values. */ });
    ws.on('close', () => resolve(observed));
  });
  try { return await withinDeadline(ended, 3000); }
  finally { if (ws.readyState !== reference.ws.WebSocket.CLOSED) ws.terminate(); }
}

export async function browserUpgrade() {
  const reference = await loadReference();
  const results = {};
  for (const kind of ['node', 'rust']) {
    const sandbox = await makeSandbox();
    let daemon;
    try {
      await prepareProject(sandbox);
      daemon = kind === 'rust' ? await startControlledRust(DAEMON, sandbox) : await startNodeDaemon(reference, sandbox);
      results[kind] = await upgrade(reference, daemon.endpoint);
      assert.equal(results[kind].http_status, 101);
      daemon.assertHealthy();
    } finally {
      try { await daemon?.close(); } finally { await sandbox.cleanup(); }
    }
  }
  assert(results.node.opened && results.node.requested_protocol_selected, 'Node reference must negotiate the protocol');
  const matched = results.rust.opened && results.rust.requested_protocol_selected;
  return { schema_version: 1, scope: 'isolated_browser_websocket_upgrade', baseline_version: '0.18.2',
    status: matched ? 'passed' : 'blocked', ready_for_production: false, results,
    ...(matched ? {} : { error_code: 'RUST_WEBSOCKET_SUBPROTOCOL_NOT_SELECTED' }),
    measurement: 'HTTP Upgrade with one fresh synthetic paseo.bearer protocol; no hello/auth/RPC',
    excluded: ['password admission', 'Noise relay', 'production endpoints'] };
}
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  let report;
  try { report = await browserUpgrade(); }
  catch { report = { status: 'failed', error_code: 'UPGRADE_DIAGNOSTIC_FAILED', ready_for_production: false }; }
  if (process.argv[2] === '--report' && process.argv[3]) await writeReport(process.argv[3], report);
  process.stdout.write(`${JSON.stringify(report)}\n`);
  if (report.status !== 'passed') process.exitCode = 2;
}
