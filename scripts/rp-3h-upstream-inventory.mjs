#!/usr/bin/env node
// Read-only public-contract inventory. Imports protocol schemas only; never starts
// a daemon, connects a socket, or instantiates a provider. --check is offline.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile, readdir, mkdir, writeFile } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const repo = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const args = process.argv.slice(2);
assert(args.length === 1 && ['--write', '--check'].includes(args[0]), 'usage: rp-3h-upstream-inventory.mjs --write|--check');
const oldRoot = process.env.PASEO_UPSTREAM_OLD ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo';
const newRoot = process.env.PASEO_UPSTREAM_NEW ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const oldCli = resolve(oldRoot, '../..');
const outputDir = join(repo, 'tests/fixtures/rp-3h-v021');
const hash = value => createHash('sha256').update(value).digest('hex');
const encode = value => JSON.stringify(value, null, 2) + '\n';
const excluded = /^(?:chat\/|schedule\/|loop\/|speech\.|plugin\.|browser\.|hub\.|tunnel\.|network\.|dictation_|voice_|audio_|transcription_|set_voice_mode|register_push_token|push\.|activity_log$|diagnostics\.|daemon\.(?:tailscale|update)|provider\.installation\.|provider\.usage\.|usage\.|read_project_config_|write_project_config_|file_|fs\.|project\.github\.|workspace\.github\.|pull_request_timeline_|list_available_editors_|open_in_editor_|agent\.skills\.)/;

// Structural schema DAG: child schemas are represented by their own SHA-256.
// Retain defaults, refinements, transforms and passthrough/strip policy instead
// of flattening unrepresentable Zod constructs to permissive JSON Schema.
function schemaGraph() {
  const memo = new WeakMap();
  const active = new WeakSet();
  const nodes = {};
  function data(value) {
    if (value === undefined) return { undefined: true };
    if (typeof value === 'function') return { function: String(value) };
    if (value instanceof RegExp) return { pattern: value.source, flags: value.flags };
    if (typeof value === 'bigint') return { bigint: value.toString() };
    if (typeof value === 'number' && !Number.isFinite(value)) return { number: String(value) };
    if (Array.isArray(value)) return value.map(data);
    if (value && typeof value === 'object') {
      if (value._def) return { schema: visit(value) };
      if (value._zod?.def) return data(value._zod.def);
      return Object.fromEntries(Object.keys(value).sort().map(key => [key, data(value[key])]));
    }
    return value;
  }
  function visit(schema) {
    if (memo.has(schema)) return memo.get(schema);
    if (active.has(schema)) return 'recursive-schema';
    active.add(schema);
    const def = data(schema._def);
    active.delete(schema);
    const id = hash(JSON.stringify(def));
    memo.set(schema, id);
    nodes[id] = def;
    return id;
  }
  return { visit, nodes };
}
function unwrap(schema) {
  const seen = new Set();
  while (schema?._def && !seen.has(schema)) {
    seen.add(schema);
    const d = schema._def;
    if (d.innerType) schema = d.innerType;
    else if (d.type === 'pipe') schema = d.in;
    else break;
  }
  return schema;
}
function fields(schema, graph) {
  const shape = unwrap(schema)?.shape;
  return shape ? Object.fromEntries(Object.entries(shape).sort(([a], [b]) => a.localeCompare(b)).map(([key, value]) => [key, graph.visit(value)])) : null;
}
function delta(before, after) {
  return {
    added: Object.keys(after).filter(key => !(key in before)).sort(),
    removed: Object.keys(before).filter(key => !(key in after)).sort(),
    changed: Object.keys(after).filter(key => key in before && JSON.stringify(before[key]) !== JSON.stringify(after[key])).sort(),
  };
}
async function files(root, prefix = '') {
  const out = {};
  for (const entry of (await readdir(join(root, prefix), { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name))) {
    if (entry.name === 'node_modules') continue;
    const name = join(prefix, entry.name);
    if (entry.isDirectory()) Object.assign(out, await files(root, name));
    else if (/\.(?:m?js|cjs)$/.test(entry.name)) out[name] = hash(await readFile(join(root, name)));
  }
  return out;
}
async function load(root, version, cliRoot) {
  const packages = {};
  for (const name of ['protocol', 'relay', 'client', 'server', 'cli']) {
    const location = name === 'cli' ? cliRoot : join(root, name);
    const pkg = JSON.parse(await readFile(join(location, 'package.json'), 'utf8'));
    assert.equal(pkg.version, version, `read-only ${name} baseline`);
    const runtime = await files(join(location, 'dist'));
    packages[name] = { version: pkg.version, package_sha256: hash(await readFile(join(location, 'package.json'))), runtime_files: runtime };
  }
  const m = await import(pathToFileURL(join(root, 'protocol/dist/messages.js')).href);
  const hosts = await import(pathToFileURL(join(root, 'protocol/dist/hosts.js')).href);
  const { CLIENT_CAPS: clientCaps } = await import(pathToFileURL(join(root, 'protocol/dist/client-capabilities.js')).href);
  const graph = schemaGraph();
  const schemas = {};
  for (const [name, schema] of Object.entries({ ...hosts, ...m }).sort(([a], [b]) => a.localeCompare(b))) {
    if (schema?._def) schemas[name] = graph.visit(schema);
  }
  const tags = {};
  for (const [direction, schema] of [['in', m.SessionInboundMessageSchema], ['out', m.SessionOutboundMessageSchema]]) {
    for (const option of schema.options) {
      const tag = option.shape.type.value;
      assert(!tags[tag], `duplicate wire tag ${tag}`);
      tags[tag] = { direction, scope: excluded.test(tag) ? 'excluded_by_existing_core_profile' : 'core_review', hash: graph.visit(option), fields: fields(option, graph) };
    }
  }
  const featureShape = unwrap(unwrap(m.ServerInfoStatusPayloadSchema).shape.features).shape;
  const features = Object.fromEntries(Object.entries(featureShape).sort(([a], [b]) => a.localeCompare(b)).map(([name, schema]) => [name, graph.visit(schema)]));
  const client = await readFile(join(root, 'client/dist/daemon-client-core.js'), 'utf8');
  const methodMatches = [...client.matchAll(/^    (?:async )?([A-Za-z_$][\w$]*)\([^\n]*\) \{/gm)];
  const methods = Object.fromEntries(methodMatches.map((match, n) => [match[1], hash(client.slice(match.index, methodMatches[n + 1]?.index ?? client.length))]));
  const server = await readFile(join(root, 'server/dist/server/server/session.js'), 'utf8');
  const inboundTypes = new Set(Object.keys(tags).filter(tag => tags[tag].direction === 'in'));
  const dispatch = [...new Set([...server.matchAll(/case "([^"]+)":/g)].map(match => match[1]))].filter(tag => inboundTypes.has(tag)).sort();
  // Static CLI strings avoid executing bundled command actions or initialization.
  const cliStrings = { commands: new Set(), options: new Set(), arguments: new Set() };
  for (const file of Object.keys(packages.cli.runtime_files)) {
    const text = await readFile(join(cliRoot, 'dist', file), 'utf8');
    for (const match of text.matchAll(/\.(command|option|requiredOption|argument)\(\s*("(?:[^"\\]|\\.)*")/g)) {
      const value = JSON.parse(match[2]);
      cliStrings[match[1] === 'command' ? 'commands' : match[1] === 'argument' ? 'arguments' : 'options'].add(value);
    }
  }
  return { m, graph, schemas, tags, features, clientCaps, packages, methods, dispatch, cli: Object.fromEntries(Object.entries(cliStrings).map(([name, values]) => [name, [...values].sort()])) };
}
const before = await load(oldRoot, '0.18.2', oldCli);
const after = await load(newRoot, '0.21.0', join(newRoot, 'cli'));
const runtime = {};
for (const name of Object.keys(before.packages)) {
  const a = before.packages[name], b = after.packages[name];
  runtime[name] = { before_version: a.version, after_version: b.version, before_package_sha256: a.package_sha256, after_package_sha256: b.package_sha256, before_runtime_sha256: hash(JSON.stringify(a.runtime_files)), after_runtime_sha256: hash(JSON.stringify(b.runtime_files)), before_files: Object.keys(a.runtime_files).length, after_files: Object.keys(b.runtime_files).length, ...delta(a.runtime_files, b.runtime_files) };
}
const tagDelta = delta(before.tags, after.tags);
const inventory = {
  format: 1,
  purpose: 'read-only contract inventory; core_review is not a supported feature declaration',
  versions: ['0.18.2', '0.21.0'],
  limits: ['Schema fingerprints include function source and are change indicators, not semantic equivalence proofs.', 'CLI strings are a static inventory; command hierarchy and action semantics require the isolated help/SDK/CLI oracle.', 'Runtime manifests exclude nested node_modules, declarations, source maps and non-JavaScript assets.', 'Existing core-profile exclusions also exclude chat, schedule and loop; all excluded tags remain listed for audit.'],
  packages: runtime,
  protocol: { before_exported_schema_count: Object.keys(before.schemas).length, after_exported_schema_count: Object.keys(after.schemas).length, exports: delta(before.schemas, after.schemas), before_message_count: Object.keys(before.tags).length, after_message_count: Object.keys(after.tags).length, message_delta: tagDelta, changed_messages: Object.fromEntries([...tagDelta.added, ...tagDelta.removed, ...tagDelta.changed].sort().map(tag => [tag, { before: before.tags[tag] ?? null, after: after.tags[tag] ?? null }])), feature_delta: delta(before.features, after.features), client_capability_delta: delta(before.clientCaps, after.clientCaps), before_client_capabilities: before.clientCaps, after_client_capabilities: after.clientCaps, before_features: Object.keys(before.features), after_features: Object.keys(after.features) },
  sdk: { before_methods: Object.keys(before.methods).sort(), after_methods: Object.keys(after.methods).sort(), ...delta(before.methods, after.methods) },
  daemon: { dispatch_added: after.dispatch.filter(tag => !before.dispatch.includes(tag)), dispatch_removed: before.dispatch.filter(tag => !after.dispatch.includes(tag)) },
  cli: Object.fromEntries(Object.keys(before.cli).map(key => [key, { before: before.cli[key], after: after.cli[key], added: after.cli[key].filter(value => !before.cli[key].includes(value)), removed: before.cli[key].filter(value => !after.cli[key].includes(value)) }])),
};

const selected = [
  'FetchWorkspaceRequestMessageSchema', 'FetchWorkspaceResponseMessageSchema',
  'WorkspaceArchiveListRequestSchema', 'WorkspaceArchiveListResponseSchema', 'ArchivedWorkspacePayloadSchema',
  'FetchAgentsRequestMessageSchema', 'FetchAgentHistoryRequestMessageSchema', 'FetchRecentProviderSessionsRequestMessageSchema', 'FetchWorkspacesRequestMessageSchema',
  'AgentQueueSyncRequestMessageSchema', 'AgentQueueSyncResponseMessageSchema', 'AgentQueueUpdateMessageSchema',
  'AgentQueueWithdrawRequestMessageSchema', 'AgentQueueWithdrawResponseMessageSchema', 'AgentQueuePromoteRequestMessageSchema', 'AgentQueuePromoteResponseMessageSchema', 'QueuedAgentMessagePayloadSchema',
  'AgentProviderSwitchRequestSchema', 'AgentProviderSwitchResponseMessageSchema', 'AgentTimelineRewindMessageSchema', 'AgentTimelineRetirementSchema',
  'AgentTimelineItemPayloadSchema', 'FetchAgentTimelineResponseMessageSchema', 'WSHelloRejectedMessageSchema', 'ServerInfoStatusPayloadSchema',
  'DaemonAuthPasswordSetRequestSchema', 'DaemonAuthPasswordSetResponseSchema', 'DaemonClientsListRequestSchema', 'DaemonClientsListResponseSchema', 'DaemonClientsChangedSchema', 'WSHelloMessageSchema',
  'MutableDaemonToolsConfigSchema', 'MutableDaemonConfigPatchSchema', 'CreateAgentRequestMessageSchema', 'WorkspaceScriptTunnelOpenRequestSchema', 'WorkspaceScriptTunnelCloseRequestSchema', 'WorkspaceScriptTunnelOpenResponseMessageSchema', 'WorkspaceScriptTunnelCloseResponseMessageSchema',
];
const graph = schemaGraph();
const roots = Object.fromEntries(selected.map(name => {
  assert(after.m[name]?._def, `missing selected schema ${name}`);
  return [name, { hash: graph.visit(after.m[name]), fields: fields(after.m[name], graph) }];
}));
const contracts = { format: 1, reference: '@getpaseo/protocol@0.21.0', meaning: 'Frozen public Zod DAG; schema edges are SHA-256 identifiers, not arbitrary JSON placeholders.', roots, nodes: Object.fromEntries(Object.entries(graph.nodes).sort(([a], [b]) => a.localeCompare(b))) };
const cases = JSON.parse(await readFile(join(outputDir, 'cases.json'), 'utf8'));
const fixtureResults = [];
for (const fixture of cases) {
  const results = {};
  for (const [version, source] of [['0.18.2', before], ['0.21.0', after]]) {
    const schema = source.m[fixture.schema];
    const result = schema?.safeParse(fixture.input);
    const value = !schema ? { available: false } : result.success ? { available: true, success: true, output: result.data } : { available: true, success: false, issues: result.error.issues.map(issue => ({ code: issue.code, path: issue.path })) };
    if (version === '0.21.0') assert.equal(value.success, fixture.valid, fixture.name);
    results[version] = value;
  }
  fixtureResults.push({ name: fixture.name, schema: fixture.schema, results });
}
for (const [name, content] of Object.entries({ 'inventory.json': inventory, 'contracts.json': contracts, 'oracle-results.json': fixtureResults })) {
  const text = encode(content);
  if (args[0] === '--check') assert.equal(await readFile(join(outputDir, name), 'utf8'), text, `${name} drifted; review upstream before regenerating`);
  else { await mkdir(outputDir, { recursive: true }); await writeFile(join(outputDir, name), text); }
}
console.log(JSON.stringify({ ok: true, mode: args[0], versions: inventory.versions, messages: [inventory.protocol.before_message_count, inventory.protocol.after_message_count], added_messages: tagDelta.added.length, changed_messages: tagDelta.changed.length, removed_messages: tagDelta.removed.length, selected_contracts: selected.length, fixture_cases: cases.length, relay_changed_files: runtime.relay.changed, network: false, production_access: false }));
