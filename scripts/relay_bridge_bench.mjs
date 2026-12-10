#!/usr/bin/env node
// Three SERIAL release measurements, comparing the SAME Rust daemon over local
// WS versus protected relay E2EE. Node client/mock RSS is deliberately excluded.
import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { fixture, JsonPeer, root } from './relay_bridge_harness.mjs';

const outputIndex = process.argv.indexOf('--output');
const output = outputIndex >= 0 ? process.argv[outputIndex + 1] : 'release-measurements.json';
assert(output && /^[a-z0-9-]+\.json$/.test(output), 'output must be a fixture basename');
const binary = process.env.PASEO_RELAY_DAEMON ?? resolve(process.env.CARGO_TARGET_DIR ?? '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge', 'release/paseo-daemon');
const nodeCompatible = process.argv.includes('--node-compatible');
const samples = 1000;
const concurrentClients = 50;
const requestsPerClient = 20;
const round = n => +n.toFixed(6);
function stats(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const percentile = p => sorted[Math.ceil(sorted.length * p) - 1];
  return { samples: values.length, p50_ms: round(percentile(.5)), p99_ms: round(percentile(.99)), max_ms: round(sorted.at(-1)) };
}
async function memory(pid) {
  const text = await readFile(`/proc/${pid}/status`, 'utf8');
  return { rss_kib: +text.match(/^VmRSS:\s+(\d+) kB$/m)[1], high_water_kib: +text.match(/^VmHWM:\s+(\d+) kB$/m)[1] };
}
async function measure(mode) {
  const wall = performance.now();
  const f = await fixture({ binary, relay: mode === 'protected_relay', ...(nodeCompatible ? { authConfig: { mode: 'nodeCompatible' } } : {}) });
  const peers = [];
  try {
    const idle = await memory(f.child.pid);
    const open = () => JsonPeer.open(f, { local: mode === 'local_ws', ...(nodeCompatible ? { token: null } : {}) });
    const peer = await open(); peers.push(peer);
    assert.equal(peer.initial.message.payload.status, 'server_info');
    const request = async client => {
      const begin = performance.now();
      const reply = await client.rpc({ type: 'project.list.request' });
      assert.equal(reply.type, 'project.list.response');
      return performance.now() - begin;
    };
    for (let i = 0; i < 100; i++) await request(peer);
    const sequential = [];
    const sequenceWall = performance.now();
    for (let i = 0; i < samples; i++) sequential.push(await request(peer));
    const sequentialWallMs = performance.now() - sequenceWall;
    // Connection setup is excluded from latency; fifty client streams each have
    // one outstanding RPC. Their startup is serial to avoid saturating admission.
    for (let i = 1; i < concurrentClients; i++) peers.push(await open());
    const connected = await memory(f.child.pid);
    let peakRss = connected.rss_kib;
    let sampling = Promise.resolve();
    const timer = setInterval(() => {
      // Chain reads: no concurrent sampler state or dangling /proc reads on stop.
      sampling = sampling.then(async () => { peakRss = Math.max(peakRss, (await memory(f.child.pid)).rss_kib); });
    }, 10);
    const batchWall = performance.now();
    let concurrent;
    try {
      concurrent = (await Promise.all(peers.map(async client => {
        const durations = [];
        for (let i = 0; i < requestsPerClient; i++) durations.push(await request(client));
        return durations;
      }))).flat();
    } finally { clearInterval(timer); await sampling; }
    const concurrentWallMs = performance.now() - batchWall;
    const after = await memory(f.child.pid);
    peakRss = Math.max(peakRss, after.rss_kib);
    if (f.mock) await f.mock.pong();
    await f.stop();
    return {
      mode, sequential: { ...stats(sequential), wall_ms: round(sequentialWallMs) },
      concurrent: { clients: concurrentClients, requests_per_client: requestsPerClient, ...stats(concurrent), wall_ms: round(concurrentWallMs) },
      daemon_memory: { idle_rss_kib: idle.rss_kib, fifty_clients_rss_kib: connected.rss_kib, sampled_peak_rss_kib: peakRss, after_rss_kib: after.rss_kib, high_water_kib: after.high_water_kib },
      total_wall_ms: round(performance.now() - wall),
      raw_rpc_ms: { sequential: sequential.map(round), concurrent_by_client: concurrent.map(round) },
    };
  } finally { await f.cleanup(); }
}
try {
  const rounds = [];
  for (let n = 1; n <= 3; n++) {
    const local = await measure('local_ws');
    const relay = await measure('protected_relay');
    rounds.push({ round: n, local, relay, comparison: {
      sequential_p50_overhead_ms: round(relay.sequential.p50_ms - local.sequential.p50_ms),
      sequential_p99_overhead_ms: round(relay.sequential.p99_ms - local.sequential.p99_ms),
      fifty_clients_rss_overhead_kib: relay.daemon_memory.fifty_clients_rss_kib - local.daemon_memory.fifty_clients_rss_kib,
    } });
    console.log(JSON.stringify({ round: n, local: { sequential: local.sequential, concurrent: local.concurrent, memory: local.daemon_memory }, relay: { sequential: relay.sequential, concurrent: relay.concurrent, memory: relay.daemon_memory } }));
  }
  const result = {
    execution_completed: true,
    scope: 'rp-3b loopback transport overhead; SAME release Rust daemon, local WS baseline vs protected relay',
    prd: 'docs/prd/rp-3b-daemon-relay-bridge.md',
    method: {
      admission: nodeCompatible ? 'explicit nodeCompatible, no password hash, no hello credential on local or relay' : 'strict default with synthetic localCredential',
      measured_rpc_total: 3 * 2 * (samples + concurrentClients * requestsPerClient),
      serial_rounds: 3, daemon_workers: 4, warmup_rpc: 100, sequential_rpc_per_mode_per_round: samples,
      concurrent_clients: concurrentClients, concurrent_requests_per_client: requestsPerClient,
      rpc: 'project.list.request on empty isolated home; one in-flight request per client',
      latency: 'Node performance.now from send through decrypted matching response; nearest-rank percentile, handshake excluded',
      rss: '/proc/<daemon-pid>/status; KiB; Node client and mock excluded; samples every 10ms during concurrent batch plus VmHWM',
      total_wall: 'spawn, hello, warmup, sequential, 50 connections, concurrent requests, SIGTERM; excludes temporary fixture cleanup',
      network: '127.0.0.1:0 only, WS loopback mock + protected Noise; TLS verified separately, not timed',
      excludes: ['Node daemon comparison', '5-minute mixed Provider/PTY load', 'model inference', 'official UI', 'production relay', 'TLS performance'],
    },
    rounds,
    observed_targets: {
      all_relay_concurrent_p99_below_50ms: rounds.every(r => r.relay.concurrent.p99_ms < 50),
      all_relay_fifty_clients_rss_below_35mib: rounds.every(r => r.relay.daemon_memory.fifty_clients_rss_kib < 35 * 1024),
      note: 'Observed flags report this narrow workload only, not full-product acceptance or a speedup claim.',
    },
  };
  await writeFile(join(root, 'crates/paseo-daemon/fixtures/relay-bridge', output), `${JSON.stringify(result, null, 2)}\n`);
  console.log(JSON.stringify(result.observed_targets));
} catch (error) {
  console.error('relay release measurement failed:', error.stack);
  process.exitCode = 1;
}
