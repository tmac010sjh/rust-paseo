#!/usr/bin/env node
/**
 * Offline differential oracle against @getpaseo/cli 0.18.2.
 * Reads original modules but removes imports before evaluation in a VM. Only pure
 * projections and list/inspect handlers with in-memory client stubs are invoked.
 * No upstream CLI process, socket, home directory or provider is opened.
 *
 * node scripts/cli_offline_oracle.mjs --update
 * node scripts/cli_offline_oracle.mjs --rust-json /tmp/rust-cli-oracle.json
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const args = process.argv.slice(2);
const options = { update: false };
for (let i = 0; i < args.length; i++) {
  if (args[i] === '--update') options.update = true;
  else if (['--rust-json', '--original-package', '--fixtures'].includes(args[i])) {
    if (!args[i + 1]) throw new Error(`Missing value for ${args[i]}`);
    options[args[i].slice(2)] = args[++i];
  } else throw new Error(`Unknown option: ${args[i]}`);
}
const fixturePath = options.fixtures ?? path.join(root, 'crates/paseo-cli/tests/fixtures/oracle_vectors.json');
const originalPackage = options['original-package'] ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli';
const pkg = JSON.parse(await readFile(path.join(originalPackage, 'package.json'), 'utf8'));
assert.equal(pkg.version, '0.18.2', 'Oracle module names and minified bindings are pinned to CLI 0.18.2');
const fixture = JSON.parse(await readFile(fixturePath, 'utf8'));
const chunks = path.join(originalPackage, 'dist/chunks');
const sources = new Map();
const sourceDigests = {};

async function source(name) {
  if (!sources.has(name)) {
    const text = await readFile(path.join(chunks, name), 'utf8');
    sourceDigests[name] = createHash('sha256').update(text).digest('hex');
    // The bundled modules have one createRequire preamble line. Never evaluate it.
    assert.match(text.split('\n')[0], /^import \{ createRequire /);
    const body = text.slice(text.indexOf('\n') + 1)
      .replace(/import[^;]*?from"[^"]*";/g, '')
      .replace(/import"[^"]*";/g, '')
      .replace(/export\{[^}]*\};/g, '');
    sources.set(name, body);
  }
  return sources.get(name);
}

function evaluate(body, expression, input, extras = {}) {
  const sandbox = {
    input,
    process: Object.freeze({ env: Object.freeze({ HOME: fixture.userHome }) }),
    Date: class extends Date { static now() { return Date.parse(fixture.now); } },
    ...extras,
  };
  return vm.runInNewContext(`${body}\n;(${expression})`, sandbox, { timeout: 2000 });
}

function listOptions(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i++) {
    switch (argv[i]) {
      case '--all': out.all = true; break;
      case '--global': out.global = true; break;
      case '--background': out.background = true; break;
      case '--label': (out.label ??= []).push(argv[++i]); break;
      case '--thinking': out.thinking = argv[++i]; break;
      default: throw new Error(`Unsupported fixture list option: ${argv[i]}`);
    }
  }
  return out;
}

async function original(test) {
  const input = structuredClone(test.input);
  const agent = fixture.agents[input.agentIndex];
  switch (test.kind) {
    case 'inspect': {
      const client = { fetchAgent: async () => ({ agent }), close: async () => {} };
      return evaluate(await source('chunk-ERESLTFI.js'),
        'C(input.id, {}, {}).then(result => result.schema.serialize(result.data[0]))',
        { id: agent.id }, { o: async () => client });
    }
    case 'run': {
      // This large chunk includes bundled schema validators. Extract the exact
      // original summary function to avoid evaluating unrelated initializers.
      const body = await source('chunk-J3FEDTBD.js');
      const matches = [...body.matchAll(/function q\(e,a\)\{return\{agentId:e\.id,[^\n]*?\}\}/g)];
      assert.equal(matches.length, 1, 'Original run summary function changed; re-review the baseline');
      return evaluate(matches[0][0], 'q(input)', agent);
    }
    case 'import':
      return evaluate(await source('chunk-ZY2I3PUH.js'), 'l(input)', agent);
    case 'list': {
      const client = { close: async () => {} };
      return evaluate(await source('chunk-BBMEPXH2.js'), 'T(input).then(result => result.data)',
        listOptions(input.args), {
          f: async () => client,
          h: async () => structuredClone(fixture.agents),
        });
    }
    case 'list_options':
      return evaluate(await source('chunk-BBMEPXH2.js'), 'y(input)', listOptions(input.args));
    case 'send':
      return evaluate(await source('chunk-PUM6NKOD.js'), 'v(input.agentId, input.receipt)', input);
    case 'workspace':
      return evaluate(await source('chunk-HELCKLNQ.js'), 'l(input)', input);
    case 'project':
      return evaluate(await source('project-C35ROK6W.js'), 'l(input)', input);
    case 'logs':
      return JSON.parse(evaluate(await source('chunk-JQ45ALSL.js'),
        '_(input.agentId, input.items.filter(item => g(item, input.filter)), input.tail)', input));
    default: throw new Error(`Unknown fixture kind: ${test.kind}`);
  }
}

const actual = [];
for (const test of fixture.cases) {
  const value = JSON.parse(JSON.stringify(await original(test)));
  if (options.update) test.expected = value;
  else assert.deepEqual(value, test.expected, `Original source disagrees with golden: ${test.name}`);
  actual.push({ name: test.name, actual: value });
}
if (options.update) {
  fixture.sourceDigests = sourceDigests;
  await writeFile(fixturePath, `${JSON.stringify(fixture, null, 2)}\n`);
} else {
  assert.deepEqual(sourceDigests, fixture.sourceDigests, 'Original source bytes changed; review before updating fixtures');
}
if (options['rust-json']) {
  const rust = JSON.parse(await readFile(options['rust-json'], 'utf8'));
  assert.deepEqual(rust, actual, 'Rust projections differ from original CLI');
}
console.log(JSON.stringify({
  baseline: fixture.baseline,
  cases: actual.length,
  golden: 'pass',
  rust: options['rust-json'] ? 'pass' : 'not-run',
  transport: 'offline-in-memory-stubs',
  sourceDigests,
}, null, 2));
