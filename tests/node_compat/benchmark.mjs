#!/usr/bin/env node
// PRD: docs/prd/rp-4a-node-client-compat-e2e.md §19.
// Three sequential pairs, same public SDK workload. No concurrent benchmark load.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { arch, cpus, loadavg, release } from 'node:os';
import { loadReference, makeSandbox, withinDeadline, writeReport } from './harness.mjs';
import { connectClient } from './oracle.mjs';
import { prepareProject, resolveBinaries, startControlledRust, startNodeDaemon, until } from './integration.mjs';

const median = values => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
const round = value => Math.round(value * 1000) / 1000;

async function memory(pid) {
  const status = await readFile(`/proc/${pid}/status`, 'utf8');
  const get = key => Number(new RegExp(`^${key}:\\s+(\\d+)`, 'm').exec(status)?.[1] ?? 0) / 1024;
  const tasks = await readdir(`/proc/${pid}/task`);
  const children = new Set();
  for (const task of tasks) {
    try {
      const value = (await readFile(`/proc/${pid}/task/${task}/children`, 'utf8')).trim();
      if (value) for (const child of value.split(/\s+/)) children.add(Number(child));
    } catch { /* A thread may finish between enumerating and reading. */ }
  }
  const own = { rssMiB: get('VmRSS'), hwmMiB: get('VmHWM') };
  let treeRssMiB = own.rssMiB;
  for (const child of children) {
    try { treeRssMiB += (await memory(child)).treeRssMiB; } catch { /* Reaped child. */ }
  }
  return { ...own, treeRssMiB, directChildren: children.size };
}

async function sample(reference, binary, kind, index) {
  const sandbox = await makeSandbox();
  let daemon, client;
  const statusLatencyMs = [];
  let startupMs, workloadMs;
  const memorySamples = [];
  try {
    await prepareProject(sandbox);
    let start = performance.now();
    daemon = kind === 'rust' ? await startControlledRust(binary, sandbox) : await startNodeDaemon(reference, sandbox);
    client = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    startupMs = performance.now() - start;
    memorySamples.push(await memory(daemon.pid));
    start = performance.now();
    for (let i = 0; i < 30; i++) {
      const tick = performance.now();
      const status = await client.getDaemonStatus({ includeProviders: false, timeout: 5000 });
      assert.equal(status.pid, daemon.pid);
      assert(Number.isFinite(Date.parse(status.startedAt)), 'status must not fall back to degraded PID metadata');
      statusLatencyMs.push(performance.now() - tick);
    }
    const project = (await client.addProject(path.join(sandbox.root, 'project'))).project;
    const workspace = (await withinDeadline(client.createWorkspace({ source: { kind: 'directory', path: path.join(sandbox.root, 'project') } }), 10000)).workspace;
    assert((await client.fetchWorkspaces()).entries.some(w => w.id === workspace.id));
    const agent = await withinDeadline(client.createAgent({ provider: 'claude', cwd: path.join(sandbox.root, 'project'), workspaceId: workspace.id,
      initialPrompt: 'Respond with exactly: benchmark-first', idempotencyKey: `benchmark-${index}` }), 10000);
    await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'idle', 10000);
    await withinDeadline(client.sendMessage(agent.id, 'Respond with exactly: benchmark-second'), 10000);
    const page = await until(() => client.fetchAgentTimeline(agent.id, { limit: 100, timeout: 5000 }),
      p => p.entries.some(e => e.item.type === 'assistant_message' && e.item.text?.endsWith('benchmark-second')), 10000);
    assert(page.entries.some(e => e.item.type === 'user_message' && e.item.text === 'Respond with exactly: benchmark-second'));
    await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'idle', 10000);
    await withinDeadline(client.sendMessage(agent.id, 'compat-hold'), 10000);
    await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'running');
    memorySamples.push(await memory(daemon.pid));
    await withinDeadline(client.cancelAgent(agent.id), 10000);
    await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'idle');
    await withinDeadline(client.archiveAgent(agent.id), 10000);
    assert.equal((await client.fetchAgents()).entries.length, 0);
    await client.archiveWorkspace(workspace.id);
    await client.removeProject(project.projectId);
    assert.equal((await client.listProjects()).projects.length, 0);
    workloadMs = performance.now() - start;
    memorySamples.push(await memory(daemon.pid));
    daemon.assertHealthy();
    return { round: index, kind, startupMs: round(startupMs), workloadMs: round(workloadMs),
      peakSampledDaemonRssMiB: round(Math.max(...memorySamples.map(s => s.rssMiB))),
      daemonHwmMiB: round(Math.max(...memorySamples.map(s => s.hwmMiB))),
      peakSampledProcessTreeRssMiB: round(Math.max(...memorySamples.map(s => s.treeRssMiB))),
      memorySamples: memorySamples.map(s => Object.fromEntries(Object.entries(s).map(([k, v]) => [k, round(v)]))),
      statusLatencyMs: statusLatencyMs.map(round) };
  } finally {
    await client?.close();
    try { await daemon?.close(); } finally { await sandbox.cleanup(); }
  }
}

export async function benchmark() {
  const reference = await loadReference();
  const binaries = await resolveBinaries('release');
  const report = {
    schemaVersion: 1, baselineVersion: '0.18.2', status: 'passed', profile: 'release', rounds: 3, sequential: true,
    scope: 'same strict 0.18.2 SDK; 30 serial status RPCs + project/workspace + deterministic Claude create/send/running cancel/archive lifecycle per daemon',
    order: ['rust,node', 'node,rust', 'rust,node'],
    isolation: 'fresh private worktree-local home and random loopback endpoint for every sample; no real model or production relay',
    memoryScope: 'Linux /proc VmRSS/VmHWM of daemon; process-tree RSS separately sums RSS including offline provider children (shared pages can be counted more than once). Three snapshots: ready, active held turn, workload end; sampled peak is not lifetime peak.',
    timingScope: 'startup includes test adapter and SDK handshake; workload excludes startup/cleanup; polling for deterministic completion is included. Node uses upstream in-memory provider, Rust an offline Claude RPC subprocess.',
    percentileScope: 'nearest-rank on 90 get_status RPCs per daemon; descriptive only, not a mixed-load P99 SLO or real-model speedup',
    source: { rustDaemonSha256: createHash('sha256').update(await readFile(binaries.daemon)).digest('hex') },
    environment: { architecture: arch(), kernel: release(), logicalCpus: cpus().length, node: process.version,
      referenceVersions: reference.versions, loadAverageBefore: loadavg().map(round) },
    samples: [],
  };
  for (let i = 1; i <= 3; i++) {
    for (const kind of i === 2 ? ['node', 'rust'] : ['rust', 'node']) {
      report.samples.push(await sample(reference, binaries.daemon, kind, i));
    }
  }
  const summary = kind => {
    const samples = report.samples.filter(s => s.kind === kind);
    const latencies = samples.flatMap(s => s.statusLatencyMs).sort((a, b) => a - b);
    const percentile = p => round(latencies[Math.ceil(p * latencies.length) - 1]);
    return {
      medianStartupMs: round(median(samples.map(s => s.startupMs))),
      medianWorkloadMs: round(median(samples.map(s => s.workloadMs))),
      medianDaemonRssMiB: round(median(samples.map(s => s.peakSampledDaemonRssMiB))),
      medianProcessTreeRssMiB: round(median(samples.map(s => s.peakSampledProcessTreeRssMiB))),
      statusRpcSamples: latencies.length, statusP50Ms: percentile(0.5), statusP95Ms: percentile(0.95), statusP99Ms: percentile(0.99),
    };
  };
  report.environment.loadAverageAfter = loadavg().map(round);
  report.summary = { rust: summary('rust'), node: summary('node') };
  const { rust, node } = report.summary;
  report.comparison = {
    workloadSpeedup: round(node.medianWorkloadMs / rust.medianWorkloadMs),
    workloadReductionPct: round((1 - rust.medianWorkloadMs / node.medianWorkloadMs) * 100),
    daemonRssReductionPct: round((1 - rust.medianDaemonRssMiB / node.medianDaemonRssMiB) * 100),
    processTreeRssReductionPct: round((1 - rust.medianProcessTreeRssMiB / node.medianProcessTreeRssMiB) * 100),
  };
  return report;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  let report;
  try { report = await benchmark(); }
  catch (error) { report = { status: 'failed', code: error.code ?? 'BENCHMARK_FAILED' }; process.exitCode = 1; }
  if (process.argv[2] === '--report' && process.argv[3]) await writeReport(process.argv[3], report);
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
}
