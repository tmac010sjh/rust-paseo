#!/usr/bin/env node
// W4.3 replays the independent W4.1 protected Noise lifecycle on this candidate.
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadReference, newReport, writeReport } from './node_compat/harness.mjs';
import { exerciseProtectedRelay } from './node_compat/relay.mjs';

export const DAEMON = '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack/release/paseo-daemon';
export async function relayRehearsal() {
  const report = newReport('cutover-protected-relay');
  report.scope = 'isolated_protected_noise_lifecycle';
  report.ready_for_production = false;
  report.pending = [];
  report.excluded = ['official hosted page', 'production relay', 'real models'];
  try {
    await exerciseProtectedRelay(await loadReference(), report, DAEMON);
    report.verified = ['protected Noise negotiation', 'ciphertext-only relay', 'create and prompt delivery',
      'timeline streaming and send', 'control reconnect and history', 'stop and archive', 'shutdown reclaims routes'];
  } catch {
    report.status = 'failed';
  }
  return report;
}
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const report = await relayRehearsal();
  if (process.argv[2] === '--report' && process.argv[3]) await writeReport(process.argv[3], report);
  process.stdout.write(`${JSON.stringify(report)}\n`);
  if (report.status !== 'passed') process.exitCode = 2;
}
