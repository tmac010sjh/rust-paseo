#!/usr/bin/env node
// Pure-function Oracle against the installed baseline; no daemon or model calls.
import assert from 'node:assert/strict';
import { readFile, writeFile, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
const root = process.env.PASEO_PI_ORACLE_ROOT ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server';
const fixture = fileURLToPath(new URL('../tests/fixtures/', import.meta.url));
const isolated = await mkdtemp(join(tmpdir(), 'rp-pi-protocol-oracle-'));
process.env.HOME = isolated;
process.env.PASEO_HOME = join(isolated, '.paseo');
process.env.PI_CODING_AGENT_DIR = join(isolated, '.pi/agent');
process.env.PI_OFFLINE = '1';
try {
  const pkg = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  assert.equal(pkg.version, '0.18.2');
  const load = file => import(pathToFileURL(join(root, 'dist/server/server/agent/providers/pi', file)).href);
  const [{ parseToolArgs, mapToolDetail, parseToolResult, splitPiToolResultImages }, { PiRpcAgentSession }] = await Promise.all([load('tool-call-mapper.js'), load('agent.js')]);
  const input = JSON.parse(await readFile(join(fixture, 'protocol_vectors.json'), 'utf8'));
  const tools = input.tools.map(({ name, args, result: raw, isError }, i) => {
    const callId = `c${i}`;
    const parsed = parseToolArgs(name, args);
    const { result, images } = splitPiToolResultImages(parseToolResult(raw));
    const base = { type: 'tool_call', callId, name };
    return {
      start: { type: 'timeline', provider: 'pi', item: { ...base, detail: mapToolDetail(parsed, null), status: 'running', error: null } },
      end: { type: 'timeline', provider: 'pi', item: { ...base, detail: mapToolDetail(parsed, result), status: isError ? 'failed' : 'completed', error: isError ? result : null } },
      imageCount: images.length,
    };
  });
  const errors = input.errors.map(message => {
    let emitted;
    const ctx = {
      provider: 'pi',
      flushActiveAssistantContent() {}, pendingSteerSubmissions: [], clearNoTurnBuffers() {},
      turnMeter: { finish() { return []; }, reset() {} }, usagePoller: { stopTurn() {} }, emit(event) { emitted = event; },
    };
    PiRpcAgentSession.prototype.completeTurn.call(ctx, 'oracle-turn', [message]);
    return emitted;
  });
  const result = JSON.parse(JSON.stringify({ baseline: `${pkg.name}@${pkg.version}`, tools, errors }));
  const path = join(fixture, 'protocol_snapshot.json');
  if (process.argv.includes('--write')) await writeFile(path, JSON.stringify(result, null, 2) + '\n');
  else assert.deepEqual(result, JSON.parse(await readFile(path, 'utf8')));
  console.log(JSON.stringify({ baseline: result.baseline, tools: tools.length, errors: errors.length, result: 'matched' }));
} finally { await rm(isolated, { recursive: true, force: true }); }
