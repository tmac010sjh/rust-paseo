// Offline Oracle: actual installed Claude SDK + Paseo Codex RPC transport.
// Imports are read-only; the only executable spawned is the temporary Python peer.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { performance } from 'node:perf_hooks';
import path from 'node:path';

process.on('uncaughtException', error => {
    console.error(`${error.name}: ${error.message}`);
    process.exit(1);
});
const [provider, binary, home, count] = process.argv.slice(2);
const turns = Number(count);
assert(turns > 0);
const root = process.env.PASEO_NODE_MODULES;
assert(root, 'PASEO_NODE_MODULES must name the installed CLI node_modules');
const started = performance.now();
const summaries = [];
const latencies = [];
let readyMs = 0;
const quiet = new Proxy({}, { get: (_, key) => key === 'child' ? () => quiet : () => {} });
const deadline = setTimeout(() => { throw new Error('offline Oracle deadline'); }, 30000);

if (provider === 'claude') {
    const { query } = await import(pathToFileURL(path.join(root, '@anthropic-ai/claude-agent-sdk/sdk.mjs')));
    let nextTurn;
    let seenPermissions = 0;
    const gate = () => new Promise(resolve => { nextTurn = resolve; });
    async function* prompts() {
        for (let ordinal = 0; ordinal < turns; ordinal++) {
            const pending = gate();
            yield { type: 'user', session_id: '', parent_tool_use_id: null, message: { role: 'user', content: 'offline prompt' } };
            await pending;
        }
    }
    const q = query({ prompt: prompts(), options: {
        pathToClaudeCodeExecutable: binary, cwd: home, env: { ...process.env },
        includePartialMessages: true, permissionMode: 'default',
        canUseTool: async () => { seenPermissions++; return { behavior: 'allow', updatedInput: { command: 'echo allowed' } }; },
    } });
    let sent = performance.now();
    let lastAssistant;
    const results = new Set();
    try {
        for await (const frame of q) {
            if (process.env.W22_DEBUG) console.error(`frame:${frame.type}/${frame.subtype ?? ''}`);
            if (frame.type === 'system' && frame.subtype === 'init') readyMs = performance.now() - started;
            if (frame.type === 'assistant' && frame.parent_tool_use_id == null) lastAssistant = frame.message;
            if (frame.type !== 'result' || results.has(frame.uuid)) continue;
            results.add(frame.uuid);
            assert.equal(frame.is_error, false);
            const thinking = lastAssistant.content.filter(b => b.type === 'thinking').map(b => b.thinking).join('');
            const tools = new Set(lastAssistant.content.filter(b => b.type === 'tool_use').map(b => b.id)).size;
            summaries.push({ text: frame.result, thinking, tools, permissions: seenPermissions, outcome: 'completed' });
            latencies.push(performance.now() - sent);
            seenPermissions = 0;
            sent = performance.now();
            nextTurn();
            if (summaries.length === turns) break;
        }
    } finally { q.close(); }
} else {
    const { CodexAppServerClient } = await import(pathToFileURL(path.join(root, '@getpaseo/server/dist/server/server/agent/providers/codex/app-server-transport.js')));
    const child = spawn(binary, ['app-server'], { cwd: home, env: { ...process.env }, stdio: ['pipe', 'pipe', 'pipe'] });
    const client = new CodexAppServerClient(child, quiet);
    let current;
    let settle;
    let rejectTurn;
    let expectedTurn;
    let toolIds;
    client.setUnexpectedTerminationHandler(error => rejectTurn?.(error));
    client.setRequestHandler('item/commandExecution/requestApproval', async () => {
        current.permissions++;
        return { decision: 'accept' };
    });
    client.setNotificationHandler((method, params) => {
        if (!current) return;
        // The baseline AgentSession schemas permit absent threadId/turnId. Route
        // those to this transport's active root turn, but reject explicit strangers.
        if (params.threadId !== undefined && params.threadId !== 'codex-native') return;
        const nativeTurn = params.turnId ?? params.turn?.id;
        if (nativeTurn !== undefined && nativeTurn !== expectedTurn) return;
        if (method === 'item/agentMessage/delta') current.text += params.delta;
        if (method === 'item/reasoning/summaryTextDelta') current.thinking += params.delta;
        if (method === 'item/started') toolIds.add(params.item.id);
        if (method === 'turn/completed') {
            assert.equal(params.turn.status, 'completed');
            current.tools = toolIds.size;
            settle();
        }
    });
    try {
        await client.request('initialize', { clientInfo: { name: 'rust-paseo-oracle', version: '0.1.0' }, capabilities: { experimentalApi: true } }, 5000);
        client.notify('initialized', {});
        const thread = await client.request('thread/start', { cwd: home, approvalPolicy: 'on-request', approvalsReviewer: 'user', sandbox: 'workspace-write' }, 5000);
        assert.equal(thread.thread.id, 'codex-native');
        readyMs = performance.now() - started;
        for (let ordinal = 0; ordinal < turns; ordinal++) {
            current = { text: '', thinking: '', tools: 0, permissions: 0, outcome: 'completed' };
            expectedTurn = `native-turn-${ordinal + 1}`;
            toolIds = new Set();
            const terminal = new Promise((resolve, reject) => { settle = resolve; rejectTurn = reject; });
            const sent = performance.now();
            await client.request('turn/start', { threadId: thread.thread.id, cwd: home,
                input: [{ type: 'text', text: 'offline prompt', text_elements: [] }], approvalPolicy: 'on-request', approvalsReviewer: 'user',
                sandboxPolicy: { type: 'workspaceWrite', networkAccess: false, writableRoots: [], excludeSlashTmp: false, excludeTmpdirEnvVar: false } }, 5000);
            await terminal;
            latencies.push(performance.now() - sent);
            summaries.push(current);
            current = undefined;
        }
    } finally { await client.dispose(); }
}
clearTimeout(deadline);
assert.equal(summaries.length, turns);
latencies.sort((a, b) => a - b);
const hwm = Number(readFileSync('/proc/self/status', 'utf8').match(/^VmHWM:\s+(\d+)/m)[1]);
console.log(JSON.stringify({ provider, turns, summaries, ready_ms: readyMs, elapsed_ms: performance.now() - started,
    p99_turn_ms: latencies[Math.min(Math.ceil(turns * .99) - 1, turns - 1)],
    max_turn_ms: latencies[turns - 1], latencies_ms: latencies, hwm_kib: hwm }));
