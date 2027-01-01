// Independent native agy headless Oracle. Source: official docs/cli/headless/.
// This driver projects result.response and terminal tool steps, independently of
// the Rust step/delta state machine. Only a temporary fake_agy is ever spawned.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { performance } from 'node:perf_hooks';

const [binary, home, count, shape] = process.argv.slice(2);
const turns = Number(count);
assert(Number.isSafeInteger(turns) && turns > 0);
assert(['stream', 'done_only'].includes(shape));
const started = performance.now();
const child = spawn(binary, ['--print=', '--input-format', 'stream-json', '--output-format', 'stream-json', '--mode', 'auto'], {
    cwd: home, env: { HOME: home, TMPDIR: home, XDG_CONFIG_HOME: home, XDG_DATA_HOME: home, XDG_CACHE_HOME: home,
        FAKE_AGY_SHAPE: shape, PYTHONDONTWRITEBYTECODE: '1' }, stdio: ['pipe', 'pipe', 'pipe'], detached: true,
});
// Only LF bytes delimit NDJSON, including JSON strings containing literal U+2028.
async function* ndjson(stream) {
    let pending = Buffer.alloc(0);
    for await (const chunk of stream) {
        pending = Buffer.concat([pending, chunk]);
        let newline;
        while ((newline = pending.indexOf(10)) !== -1) {
            const line = pending.subarray(0, newline).toString('utf8').replace(/\r$/, '');
            pending = pending.subarray(newline + 1);
            if (line) yield JSON.parse(line);
        }
    }
    assert.equal(pending.length, 0, 'truncated NDJSON');
}
child.stderr.resume();
const deadline = setTimeout(() => { process.kill(-child.pid, 'SIGKILL'); throw new Error('offline Oracle deadline'); }, 30000);
let sent;
let readyMs;
let exited = false;
let native;
let nativeCount = -1;
let toolSteps;
let results;
let streamed;
const summaries = [];
const latencies = [];
const exitedPromise = new Promise((resolve, reject) => {
    child.on('error', reject);
    child.on('exit', (code, signal) => { exited = true; resolve({ code, signal }); });
});
function sendTurn() {
    toolSteps = new Set(); results = new Set(); streamed = '';
    sent = performance.now();
    child.stdin.write(JSON.stringify({ event: 'user', message: { content: 'offline prompt' } }) + '\n');
}
try {
    for await (const frame of ndjson(child.stdout)) {
        if (frame.event === 'init') {
            assert.equal(frame.conversation_id, 'agy-native'); native = frame.conversation_id;
            readyMs = performance.now() - started; sendTurn();
        } else if (frame.event === 'step_update') {
            const step = frame.step_update;
            assert.equal(step.conversation_id, native);
            if (step.step_type === 'agent_response') streamed += step.text_delta ?? '';
            if (step.step_type === 'tool') {
                toolSteps.add(step.step_index);
                if (step.state === 'DONE') { assert.equal(step.tool_info.output, 'ok'); results.add(step.step_index); }
            }
        } else if (frame.event === 'result' && frame.result.num_turns > nativeCount) {
            const result = frame.result;
            assert.equal(result.status, 'SUCCESS'); assert.equal(result.conversation_id, native);
            assert.equal(streamed, result.response);
            nativeCount = result.num_turns;
            summaries.push({ text: result.response, thinking: '', tools: toolSteps.size,
                tool_results: results.size, permissions: 0, outcome: 'completed' });
            latencies.push(performance.now() - sent);
            if (summaries.length === turns) break;
            sendTurn();
        }
    }
    assert.equal(summaries.length, turns);
} finally {
    child.stdin.end();
    if (!exited) process.kill(-child.pid, 'SIGTERM');
    await exitedPromise;
    clearTimeout(deadline);
}
const elapsedMs = performance.now() - started;
const sorted = [...latencies].sort((a, b) => a - b);
const hwm = Number(readFileSync('/proc/self/status', 'utf8').match(/^VmHWM:\s+(\d+)/m)[1]);
console.log(JSON.stringify({ implementation: 'node_documented_protocol_oracle', shape, turns, summaries,
    ready_ms: readyMs, elapsed_ms: elapsedMs, p99_turn_ms: sorted[Math.ceil(turns * .99) - 1],
    latencies_ms: latencies, hwm_kib: hwm }));
