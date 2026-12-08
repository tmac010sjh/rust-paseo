#!/usr/bin/env node
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
const root = process.env.PASEO_PI_ORACLE_ROOT ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server';
const pkg = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
assert.equal(pkg.version, '0.18.2');
const { parseToolArgs, mapToolDetail, parseToolResult, splitPiToolResultImages } = await import(pathToFileURL(join(root, 'dist/server/server/agent/providers/pi/tool-call-mapper.js')).href);
const corpus = JSON.parse(await readFile(new URL('../tests/fixtures/protocol_vectors.json', import.meta.url), 'utf8'));
const rounds = Number(process.argv[2] ?? 5000);
assert(rounds > 0);
let bytes = 0, events = 0;
const latencies = [];
const started = performance.now();
for (let round = 0; round < rounds; round++) {
  const t = performance.now();
  for (const [i, tool] of corpus.tools.entries()) {
    const { name, args, result: raw, isError } = tool;
    const callId = `c${i}`;
    const parsed = parseToolArgs(name, args);
    const { result } = splitPiToolResultImages(parseToolResult(raw));
    const base = { type: 'tool_call', callId, name };
    const start = { type: 'timeline', provider: 'pi', item: { ...base, detail: mapToolDetail(parsed, null), status: 'running', error: null } };
    const end = { type: 'timeline', provider: 'pi', item: { ...base, detail: mapToolDetail(parsed, result), status: isError ? 'failed' : 'completed', error: isError ? result : null } };
    for (const event of [start, end]) { bytes += Buffer.byteLength(JSON.stringify(event)); events++; }
  }
  latencies.push(performance.now() - t);
}
const elapsed_ms = performance.now() - started;
latencies.sort((a, b) => a - b);
console.log(JSON.stringify({ implementation: 'node-v0.18.2', rounds, tools_per_round: corpus.tools.length, events, serialized_bytes: bytes, elapsed_ms,
  p99_round_ms: latencies[Math.min(Math.floor(rounds * .99), rounds - 1)], scope: '21 tool lifecycles, argument/result mapping + JSON serialization; no image I/O, process spawn or models' }));
