#!/usr/bin/env node
/** Read-only oracle exporter. Run from any directory; see ../README.md. */
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { readFile, writeFile, mkdir } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const crate = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const args = process.argv.slice(2);
const checkOnly = args.includes('--check');
const positional = args.filter(arg => arg !== '--check');
if (positional.length > 1 || positional.some(arg => arg.startsWith('--'))) {
  throw new Error('Usage: export-oracle.mjs [--check] [protocol-dist-directory]');
}
const dist = resolve(positional[0] ?? '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/protocol/dist');
const pkg = JSON.parse(await readFile(resolve(dist, '../package.json'), 'utf8'));
if (pkg.version !== '0.21.0') throw new Error(`Expected protocol 0.21.0, got ${pkg.version}`);
const m = await import(pathToFileURL(resolve(dist, 'messages.js')));
const hosts = await import(pathToFileURL(resolve(dist, 'hosts.js')));
const browser = await import(pathToFileURL(resolve(dist, 'browser-automation/rpc-schemas.js')));
const require = createRequire(resolve(dist, '../package.json'));
const { z } = require('zod');
const zodPackagePath = require.resolve('zod/package.json');
const zodPackage = JSON.parse(await readFile(zodPackagePath, 'utf8'));
const stringLengthUnit = z.string().max(1).safeParse('😀').success && !z.string().min(2).safeParse('😀').success
  ? 'unicode_code_points'
  : !z.string().max(1).safeParse('😀').success && z.string().min(2).safeParse('😀').success
    ? 'utf16'
    : null;
if (!stringLengthUnit) throw new Error('Unmapped Zod string length semantics');
const exports = { ...hosts, ...m };

// Explicit exclusions define the core profile. Do not infer wire names from Rust names.
const excluded = /^(?:chat\/|schedule\/|loop\/|speech\.|plugin\.|browser\.|hub\.|tunnel\.|network\.|dictation_|voice_|audio_|transcription_|set_voice_mode|register_push_token|push\.|activity_log$|diagnostics\.|daemon\.(?:tailscale|update)|provider\.installation\.|provider\.usage\.|usage\.|write_project_config_|file_|fs\.|project\.github\.|workspace\.github\.|pull_request_timeline_|list_available_editors_|open_in_editor_)/;
function core(s) {
  const wire = s.shape.type.value;
  if (wire === 'schedule/list' || wire === 'schedule/list/response') return true;
  return !excluded.test(wire) && !wire.startsWith('agent.skills.');
}
const inbound = m.SessionInboundMessageSchema.options.filter(core);
// The core profile has no project script/config reader. Accept the official
// request and export only the no-config branch used by this daemon. The full
// custom-refined PaseoConfigRaw schema is outside the core profile.
const outbound = m.SessionOutboundMessageSchema.options.filter(core).map(schema => {
  if (schema.shape.type.value !== 'read_project_config_response') return schema;
  const empty = schema.shape.payload.options[0].extend({ config: z.null(), revision: z.null() });
  return schema.extend({ payload: empty });
});
const sessionIn = z.discriminatedUnion('type', inbound);
const sessionOut = z.discriminatedUnion('type', outbound);
const wrappedIn = z.object({ type: z.literal('session'), message: sessionIn });
const wrappedOut = z.object({ type: z.literal('session'), message: sessionOut });
const client = z.discriminatedUnion('type', [m.WSPingMessageSchema, m.WSHelloMessageSchema, m.WSTunnelHelloMessageSchema, m.WSRecordingStateMessageSchema, wrappedIn]);
const daemon = z.discriminatedUnion('type', [m.WSPongMessageSchema, wrappedOut, m.WSHelloRejectedMessageSchema]);
const roots = {
  ClientMessage: client,
  DaemonMessage: daemon,
  ClientSessionMessage: sessionIn,
  DaemonSessionMessage: sessionOut,
  Hello: m.WSHelloMessageSchema,
  HelloRejected: m.WSHelloRejectedMessageSchema,
  ServerInfo: m.ServerInfoStatusPayloadSchema,
  AgentSnapshot: m.AgentSnapshotPayloadSchema,
  AgentSessionConfig: m.CreateAgentRequestMessageSchema.shape.config,
  AgentCapabilities: m.AgentSnapshotPayloadSchema.shape.capabilities,
  AgentStatus: m.AgentStatusSchema,
  ProjectCreateDirectoryErrorCode: m.ProjectCreateDirectoryErrorCodeSchema,
  CheckoutError: m.CheckoutStatusResponseSchema.shape.payload.options[0].shape.error.unwrap(),
  CheckoutErrorCode: m.CheckoutStatusResponseSchema.shape.payload.options[0].shape.error.unwrap().shape.code,
  ParsedDiffFile: m.CheckoutDiffGetResponseSchema.shape.payload.shape.files.element,
  TerminalInfo: m.ListTerminalsResponseSchema.shape.payload.shape.terminals.element,
  AgentListItem: m.AgentListItemPayloadSchema,
  AgentTimelineItem: m.AgentTimelineItemPayloadSchema,
  AgentStreamEvent: m.AgentStreamEventPayloadSchema,
  AgentTimelineEntry: m.AgentTimelineEntryPayloadSchema,
  WorkspaceDescriptor: m.WorkspaceDescriptorPayloadSchema,
  ProjectDescriptor: m.WorkspaceProjectDescriptorPayloadSchema,
  KnownStatusPayload: m.KnownStatusPayloadSchema,
  AgentAttachment: m.AgentAttachmentSchema,
  LegacySendAgentMessage: m.SendAgentMessageSchema,
  LegacyAgentList: m.AgentListMessageSchema,
  DiffEndpoint: m.DiffEndpointSchema,
  DiffError: m.DiffErrorSchema,
  TerminalState: m.TerminalStateSchema,
  HostSummary: hosts.HostSummarySchema,
  TunnelHandshakeResponse: m.WSTunnelHandshakeResponseSchema,
};

const names = new Map();
const clean = name => name.replace(/Schema$/, '').replace(/Message$/, '').replace(/Payload$/, '');
for (const [name, schema] of Object.entries(roots)) names.set(schema, name);
for (const [name, schema] of Object.entries(exports)) {
  if (schema?._def && !names.has(schema) && !['SessionInboundMessageSchema', 'SessionOutboundMessageSchema', 'WSInboundMessageSchema', 'WSOutboundMessageSchema', 'WSSessionInboundSchema', 'WSSessionOutboundSchema'].includes(name)) names.set(schema, clean(name));
}
names.set(wrappedIn, 'ClientSessionEnvelope');
names.set(wrappedOut, 'DaemonSessionEnvelope');

const nodes = [], ids = new Map(), sourceSchemas = [];
function visit(s) {
  if (ids.has(s)) return ids.get(s);
  const id = nodes.length;
  ids.set(s, id); nodes.push(null); sourceSchemas.push(s);
  const d = s._def;
  const n = { kind: d.type };
  // Zod 4 treats an unwrapped z.unknown() as a required object property,
  // even though the schema alone accepts undefined. Probe the property context.
  const missing = z.object({ value: s }).safeParse({});
  if (missing.success && missing.data.value === undefined) n.missing = true;
  switch (d.type) {
    case 'object':
      n.fields = Object.entries(d.shape).map(([key, value]) => [key, visit(value)]);
      if (d.catchall) n.catchall = visit(d.catchall);
      break;
    case 'union': n.options = d.options.map(visit); if (d.discriminator) n.discriminator = d.discriminator; break;
    case 'array': n.element = visit(d.element); break;
    case 'record': n.key = visit(d.keyType); n.value = visit(d.valueType); break;
    case 'optional': case 'nullable': case 'default': case 'catch': case 'prefault':
      n.inner = visit(d.innerType);
      if (d.type === 'default' || d.type === 'prefault') n.value = d.defaultValue;
      if (d.type === 'catch') n.value = d.catchValue({});
      break;
    case 'literal': n.values = d.values; break;
    case 'enum': n.values = Object.values(d.entries); break;
    case 'intersection': n.left = visit(d.left); n.right = visit(d.right); break;
    case 'lazy': n.kind = 'alias'; n.inner = visit(d.getter()); break;
    case 'pipe': {
      n.inner = visit(d.in);
      const fn = String(d.out._def.transform);
      if (fn.includes('normalizeAgentAttachments')) {
        n.transform = 'attachments'; n.item = visit(m.AgentAttachmentSchema);
      } else if (fn.includes('supportedCommands')) {
        n.transform = 'browser_commands'; n.commands = browser.BROWSER_AUTOMATION_COMMAND_NAMES;
      } else if (fn.includes('contextKind')) n.transform = 'text_attachment';
      else if (fn.includes('worktreeRoot: null')) n.transform = 'checkout_null';
      else if (fn.includes('worktreeRoot: value.worktreeRoot')) n.transform = 'checkout_root';
      else if (fn.includes('workspaceDirectory:')) n.transform = 'workspace_directory';
      else if (fn.includes('hostname: payload.hostname')) n.transform = 'server_info';
      else if (fn.includes('typeof value !== "string"')) n.transform = 'trim_or_null';
      else if (fn.includes('ServerCapabilitiesSchema.safeParse')) { n.transform = 'capabilities'; n.output = visit(m.ServerCapabilitiesSchema); }
      else if (fn.includes('value ?? null')) n.transform = 'nullish';
      else throw new Error(`Unmapped transform: ${names.get(s)} ${fn}`);
      break;
    }
    case 'string': case 'number': case 'boolean': case 'null': case 'unknown': case 'undefined': case 'never': break;
    default: throw new Error(`Unmapped schema kind ${d.type} (${names.get(s)})`);
  }
  const checks = [...(d.checks ?? [])].map(c => c._zod.def);
  if (d.check === 'string_format') checks.unshift(d);
  if (checks.length) n.checks = checks.map(c => {
    switch (c.check) {
      case 'min_length': return { kind: 'min_length', value: c.minimum };
      case 'max_length': return { kind: 'max_length', value: c.maximum };
      case 'greater_than': case 'less_than': return { kind: c.check, value: c.value, inclusive: c.inclusive };
      case 'number_format':
        if (c.format !== 'safeint') throw new Error(`Unmapped number format ${c.format}`);
        n.integer = true; return { kind: 'safeint' };
      case 'string_format':
        if (c.pattern) return { kind: 'pattern', pattern: c.pattern.source, flags: c.pattern.flags };
        // This core profile has only regex formats; fail if scope changes.
        throw new Error(`Unmapped string format ${c.format}`);
      case 'overwrite':
        if (String(c.tx) !== '(input) => input.trim()') throw new Error(`Unmapped overwrite ${c.tx}`);
        return { kind: 'trim' };
      default: throw new Error(`Unmapped refinement ${c.check}`);
    }
  });
  nodes[id] = n;
  return id;
}
for (const s of Object.values(roots)) visit(s);
for (const s of [...inbound, ...outbound]) visit(s);

// Structural deduplication keeps shared payloads small even when Zod cloned them.
const fingerprintCache = new Map();
function fingerprint(id) {
  if (fingerprintCache.has(id)) return fingerprintCache.get(id);
  const n = nodes[id];
  const clone = { ...n };
  for (const k of ['inner', 'element', 'key', 'left', 'right', 'item', 'output', 'catchall']) if (n[k] !== undefined) clone[k] = fingerprint(n[k]);
  if (n.kind === 'record') clone.value = fingerprint(n.value);
  if (n.fields) clone.fields = n.fields.map(([k, v]) => [k, fingerprint(v)]);
  if (n.options) clone.options = n.options.map(fingerprint);
  const hash = createHash('sha256').update(JSON.stringify(clone)).digest('hex');
  fingerprintCache.set(id, hash); return hash;
}
const pascal = value => String(value).replace(/([a-z])([A-Z])/g, '$1_$2').split(/[^a-zA-Z0-9]+/).filter(Boolean).map(s => s[0].toUpperCase() + (s === s.toUpperCase() ? s.slice(1).toLowerCase() : s.slice(1))).join('');
const snake = value => value.replace(/([A-Z]+)([A-Z][a-z])/g, '$1_$2').replace(/([a-z0-9])([A-Z])/g, '$1_$2').replaceAll('-', '_').toLowerCase();
const keywords = new Set('abstract as async await become box break const continue crate do dyn else enum extern false final fn for gen if impl in let loop macro match mod move mut override priv pub ref return self Self static struct super trait true try type typeof union unsafe unsized use virtual where while yield'.split(' '));
const rustField = value => keywords.has(value) ? (['self', 'Self', 'super', 'crate'].includes(value) ? `${value}_` : `r#${value}`) : value;
const preferredNames = new Map();
for (const [s, name] of names) if (ids.has(s) && !preferredNames.has(fingerprint(ids.get(s)))) preferredNames.set(fingerprint(ids.get(s)), name);
const definitions = [], emitted = new Map(), usedNames = new Set(['Optional', 'Nullable', 'True', 'False', 'JsonValue']);
function uniqueName(hint) {
  let name = pascal(hint); if (/^[0-9]/.test(name)) name = `Value${name}`;
  const original = name; let index = 2;
  while (usedNames.has(name)) name = original + index++;
  usedNames.add(name); return name;
}
function type(id, hint) {
  let n = nodes[id];
  switch (n.kind) {
    case 'string': return 'String';
    case 'number': return n.integer ? 'i64' : 'f64';
    case 'boolean': return 'bool';
    case 'unknown': return 'JsonValue';
    case 'null': case 'undefined': case 'never': return '()';
    case 'optional': case 'default': case 'catch': case 'prefault': case 'alias': return type(n.inner, hint);
    case 'nullable': {
      const inner = type(n.inner, hint); return inner.startsWith('Nullable<') ? inner : `Nullable<${inner}>`;
    }
    case 'array': return `Vec<${type(n.element, hint + 'Item')}>`;
    case 'record': return `BTreeMap<String, ${type(n.value, hint + 'Value')}>`;
    case 'pipe':
      switch (n.transform) {
        case 'attachments': return `Vec<${type(n.item, 'AgentAttachment')}>`;
        case 'trim_or_null': return 'Nullable<String>';
        case 'capabilities': return type(n.output, hint);
        case 'nullish': { const inner = type(n.inner, hint); return inner.startsWith('Nullable<') ? inner : `Nullable<${inner}>`; }
        default:
          if (nodes[n.inner].kind === 'object') {
            n = nodes[n.inner]; // Keep this pipe's id: Deserialize must apply its transform.
            break;
          }
          return type(n.inner, preferredNames.get(fingerprint(id)) ?? hint);
      }
      break;
    case 'literal':
      if (typeof n.values[0] === 'boolean') return n.values[0] ? 'True' : 'False';
      break;
  }
  const key = fingerprint(id);
  if (emitted.has(key)) return emitted.get(key);
  const name = uniqueName(preferredNames.get(key) ?? hint);
  emitted.set(key, name);
  if (n.kind === 'enum' || n.kind === 'literal') {
    if (!n.values.every(v => typeof v === 'string')) throw new Error(`Non-string literal ${name}`);
    const used = new Set();
    definitions.push(`wire_literals! { ${name} {\n${n.values.map(v => {
      let variant = pascal(v); if (/^[0-9]/.test(variant)) variant = 'Value' + variant;
      if (used.has(variant)) throw new Error(`Duplicate variant ${name}.${variant}`); used.add(variant);
      return `    ${JSON.stringify(v)} => ${variant},`;
    }).join('\n')}\n} }`);
  } else if (n.kind === 'object') {
    const fields = n.fields.map(([key, child]) => {
      let ty = type(child, name + pascal(key));
      if (nodes[child].missing) ty = `Optional<${ty}>`;
      const attrs = [`#[serde(rename = ${JSON.stringify(key)})]`];
      if (nodes[child].missing) attrs.push('#[serde(default, skip_serializing_if = "Optional::is_missing")]');
      return `    ${attrs.join(' ')}\n    ${rustField(snake(key))}: ${ty},`;
    });
    if (n.catchall !== undefined && nodes[n.catchall].kind !== 'never') {
      fields.push(`    #[serde(flatten)]\n    extra: BTreeMap<String, ${type(n.catchall, name + 'Extra')}>,`);
    }
    definitions.push(`wire_struct! { ${name}, ${id}, {\n${fields.join('\n')}\n} }`);
  } else if (n.kind === 'union') {
    const discriminated = n.discriminator && n.options.every(child => nodes[child].kind === 'object');
    if (discriminated) {
      definitions.push(`wire_messages! { ${name}, ${JSON.stringify(n.discriminator)}, {\n${n.options.map(child => {
        const tag = nodes[child].fields.find(([key]) => key === n.discriminator)[1];
        const value = nodes[tag].values[0];
        return `    ${JSON.stringify(value)} => ${pascal(value)}(${type(child, name + pascal(value))}),`;
      }).join('\n')}\n} }`);
    } else {
      definitions.push(`wire_union! { ${name}, ${id}, {\n${n.options.map((child, i) => `    Variant${i + 1}(${type(child, name + 'Variant' + (i + 1))}),`).join('\n')}\n} }`);
    }
  } else if (n.kind === 'intersection') {
    definitions.push(`wire_struct! { ${name}, ${id}, {\n    #[serde(flatten)]\n    left: ${type(n.left, name + 'Left')},\n    #[serde(flatten)]\n    right: ${type(n.right, name + 'Right')},\n} }`);
  } else throw new Error(`Cannot generate type for ${n.kind}`);
  return name;
}
const aliases = [];
for (const [name, s] of Object.entries(roots)) {
  const ty = type(ids.get(s), name);
  if (ty !== name) aliases.push(`pub type ${name} = ${ty};`);
}
// Emit standalone public request/response types, including structs otherwise referenced only by enum.
for (const s of [...inbound, ...outbound]) type(ids.get(s), names.get(s));

// Fixtures are parsed by the actual installed Zod exports, never by the Rust model.
function sample(id, full = false, depth = 0) {
  if (depth > 30) throw new Error(`Fixture recursion at ${id}`);
  const n = nodes[id];
  switch (n.kind) {
    case 'optional': if (!full) return undefined; return sample(n.inner, full, depth + 1);
    case 'default': case 'prefault': return full ? sample(n.inner, full, depth + 1) : undefined;
    case 'catch': case 'alias': return sample(n.inner, full, depth + 1);
    case 'nullable': return full ? sample(n.inner, full, depth + 1) : null;
    case 'null': return null;
    case 'undefined': return undefined;
    case 'unknown': return full ? { future: ['opaque', 1, null] } : null;
    case 'boolean': return true;
    case 'literal': case 'enum': return n.values[0];
    case 'number': {
      let value = 1;
      for (const c of n.checks ?? []) if (c.kind === 'greater_than') value = Math.max(value, c.value + (c.inclusive ? 0 : 1));
      return value;
    }
    case 'string': {
      const pattern = (n.checks ?? []).find(c => c.kind === 'pattern')?.pattern;
      if (pattern) {
        if (pattern.includes('wks_')) return 'wks_0123456789abcdef';
        if (pattern.includes('[1-8]') || pattern.includes('{13,}') || pattern.includes('{8}-')) return '12345678-1234-4234-8234-123456789abc';
        if (pattern.includes('^#')) return '#aabbcc';
        if (pattern.includes('^@e')) return '@e1';
        if (pattern.includes('{40,64}')) return 'a'.repeat(40);
        if (pattern.includes('T(')) return '2026-01-02T03:04:05Z';
        if (pattern.includes('\\/')) return 'example/resource';
      }
      return 'example';
    }
    case 'array': {
      const minimum = (n.checks ?? []).find(c => c.kind === 'min_length')?.value ?? 0;
      return Array.from({ length: Math.max(full ? 1 : 0, minimum) }, () => sample(n.element, full, depth + 1));
    }
    case 'record': return full ? { example: sample(n.value, full, depth + 1) } : {};
    case 'object': return Object.fromEntries(n.fields.map(([k, child]) => [k, sample(child, full, depth + 1)]).filter(([, v]) => v !== undefined));
    case 'union': return sample(n.options[0], full, depth + 1);
    case 'intersection': return { ...sample(n.left, full, depth + 1), ...sample(n.right, full, depth + 1) };
    case 'pipe':
      if (n.transform === 'browser_commands') return [n.commands[0]];
      if (n.transform === 'attachments') return full ? [sample(n.item, full, depth + 1), { type: 'future' }, null] : null;
      if (n.transform === 'trim_or_null') return full ? '  example  ' : null;
      if (n.transform === 'capabilities') return sample(n.output, full, depth + 1);
      return sample(n.inner, full, depth + 1);
    default: throw new Error(`No fixture for ${n.kind}`);
  }
}
function json(value) { return JSON.parse(JSON.stringify(value)); }
const fixtures = [];
function fixture(name, schema, input, label) {
  input = json(input); // Fixtures represent JSON wire values, not JS-only undefined.
  const parsed = schema.safeParse(input);
  if (!parsed.success) throw new Error(`Invalid fixture ${name}/${label}: ${JSON.stringify(parsed.error.issues)}\n${JSON.stringify(input)}`);
  fixtures.push({ schema: name, case: label, input: json(input), expected: json(parsed.data) });
}
const fixtureRoots = new Map(Object.entries(roots));
for (const s of [...inbound, ...outbound]) fixtureRoots.set(type(ids.get(s), names.get(s)), s);
for (const [name, s] of fixtureRoots) {
  const id = ids.get(s);
  fixture(name, s, sample(id), 'minimal');
  fixture(name, s, sample(id, true), 'populated');
  let base = s; while (['optional', 'nullable', 'pipe'].includes(base._def.type)) base = base._def.innerType ?? base._def.in;
  if (base._def.type === 'union') {
    for (const [index, alternative] of base.options.entries()) {
      fixture(name, s, sample(ids.get(alternative), true), `variant-${index + 1}`);
    }
  }
}
// Exercise every admitted tag through the complete public WebSocket envelope.
for (const [direction, schemas, upstream] of [
  ['ClientMessage', inbound, m.WSInboundMessageSchema],
  ['DaemonMessage', outbound, m.WSOutboundMessageSchema],
]) {
  for (const schema of schemas) {
    for (const full of [false, true]) {
      fixture(direction, upstream, { type: 'session', message: sample(ids.get(schema), full) }, `${schema.shape.type.value}-${full ? 'populated' : 'minimal'}-envelope`);
    }
  }
}
// Every reachable union branch is tested independently as well as through message envelopes.
for (let id = 0; id < nodes.length; id++) {
  if (!['union', 'pipe', 'object', 'enum'].includes(nodes[id].kind)) continue;
  const ty = type(id, names.get(sourceSchemas[id]) ?? `WireType${id}`);
  if (/[<>, ]/.test(ty)) continue;
  fixtureRoots.set(ty, sourceSchemas[id]);
  if (nodes[id].kind === 'union') {
    for (const [index, child] of nodes[id].options.entries()) fixture(ty, sourceSchemas[id], sample(child, true), `nested-variant-${index + 1}`);
  }
  if (nodes[id].kind === 'enum') {
    for (const value of nodes[id].values) fixture(ty, sourceSchemas[id], value, `enum-${value}`);
  }
}
const negatives = [];
function probe(name, schema, input, label) {
  input = json(input);
  const result = schema.safeParse(input);
  if (result.success) fixtures.push({ schema: name, case: label, input, expected: json(result.data) });
  else negatives.push({ schema: name, case: label, input });
}
function unwrapped(id) {
  while (['optional', 'nullable', 'default', 'catch', 'prefault', 'alias', 'pipe'].includes(nodes[id].kind)) id = nodes[id].inner;
  return nodes[id];
}
for (const [name, s] of fixtureRoots) {
  const id = ids.get(s), n = unwrapped(id);
  if (n.kind === 'enum') {
    for (const invalid of ['future-enum-value', null, 1]) probe(name, s, invalid, `invalid-enum-${JSON.stringify(invalid)}`);
  }
  if (n.kind !== 'object') continue;
  const input = sample(id, true);
  // Deliberately ask Zod whether unknown properties are stripped or retained.
  probe(name, s, { ...input, future_extension: { preserved: true } }, 'unknown-object-property');
  for (const [field, child] of n.fields) {
    probe(name, s, { ...input, [field]: { invalid: true } }, `wrong-type-${field}`);
    probe(name, s, { ...input, [field]: null }, `null-${field}`);
    const missing = { ...input }; delete missing[field];
    const parsedMissing = s.safeParse(missing);
    if (!parsedMissing.success) negatives.push({ schema: name, case: `missing-${field}`, input: json(missing) });
    else if (parsedMissing.data[field] !== undefined) fixtures.push({ schema: name, case: `default-for-missing-${field}`, input: json(missing), expected: json(parsedMissing.data) });
    const scalar = unwrapped(child);
    if (scalar.kind === 'number') {
      const values = new Set([-1, 0, 0.5, Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER + 1]);
      for (const check of scalar.checks ?? []) {
        if (['greater_than', 'less_than'].includes(check.kind)) for (const offset of [-1, 0, 1]) values.add(check.value + offset);
      }
      for (const value of values) probe(name, s, { ...input, [field]: value }, `number-${field}-${value}`);
    }
    if (scalar.kind === 'string') {
      probe(name, s, { ...input, [field]: '' }, `empty-string-${field}`);
      for (const check of scalar.checks ?? []) {
        // Do not create 100 MiB base64 upload fixtures. The limit remains in schema.json.
        if (!['min_length', 'max_length'].includes(check.kind) || check.value > 16384) continue;
        for (const offset of [-1, 0, 1]) {
          const length = Math.max(0, check.value + offset);
          probe(name, s, { ...input, [field]: 'x'.repeat(length) }, `length-${field}-${length}`);
        }
      }
    }
  }
}
// Focused edge cases use the public upstream exports as the oracle too.
function edge(name, input, label) {
  const schema = ({ ClientMessage: m.WSInboundMessageSchema, DaemonMessage: m.WSOutboundMessageSchema, ClientSessionMessage: m.SessionInboundMessageSchema, DaemonSessionMessage: m.SessionOutboundMessageSchema })[name] ?? roots[name];
  probe(name, schema, input, label);
}
const hello = { type: 'hello', clientId: 'test-cli', clientType: 'cli', protocolVersion: 1 };
edge('ClientMessage', { ...hello, clientId: '' }, 'empty-client-id');
edge('ClientMessage', { ...hello, protocolVersion: 1.5 }, 'fractional-protocol-version');
edge('ClientMessage', { ...hello, protocolVersion: Number.MAX_SAFE_INTEGER }, 'max-safe-integer');
edge('ClientMessage', { ...hello, protocolVersion: Number.MAX_SAFE_INTEGER + 1 }, 'unsafe-integer');
edge('ClientMessage', { ...hello, extra: 'stripped', capabilities: { future_cap: { enabled: true } } }, 'future-capability');
edge('ClientMessage', { ...hello, capabilities: JSON.parse('{"__proto__":42,"constructor":false,"prototype":7,"future":{"__proto__":{"preserved":true}}}') }, 'passthrough-prototype-key');
edge('ClientSessionMessage', { type: 'hosts.add.request', requestId: 'r', input: { connection: 'example', metadata: JSON.parse('{"__proto__":{"ignored":true},"constructor":"kept","prototype":"kept"}') } }, 'record-prototype-key-before-value-validation');
edge('AgentSessionConfig', { provider: 'pi', cwd: '/tmp/test-only', providerOptions: JSON.parse('{"__proto__":42,"normal":{"__proto__":{"preserved":true}}}') }, 'record-prototype-key-with-opaque-value');
edge('DaemonMessage', { type: 'session', message: { type: 'status', payload: JSON.parse('{"status":"future","__proto__":42,"nested":{"__proto__":1}}') } }, 'status-prototype-key-with-opaque-value');
edge('ClientMessage', { ...hello, capabilities: { voice: null } }, 'null-optional-bool');
edge('ClientMessage', { ...hello, capabilities: { browser_host: { supportedCommands: [browser.BROWSER_AUTOMATION_COMMAND_NAMES[0], 'future.command', browser.BROWSER_AUTOMATION_COMMAND_NAMES[0]] } } }, 'filtered-browser-capabilities');
edge('ClientMessage', { ...hello, capabilities: { browser_host: { supportedCommands: ['future.command'] } } }, 'unknown-browser-capability-only');
edge('ClientMessage', { ...hello, auth: { kind: 'future', token: 'test-only' } }, 'unknown-auth-kind');
for (const reason of ['password_required', 'incorrect_password', 'incompatible_protocol', 'future_reason']) edge('DaemonMessage', { type: 'hello.rejected', reason, accepts: ['password'] }, 'hello-rejection-' + reason);
for (const limit of [0, 1, 200, 201, -1, 1.5]) edge('ClientSessionMessage', { type: 'fetch_agents_request', requestId: 'r', page: { limit } }, 'page-limit-' + limit);
for (const count of [128, 129, 256, 257]) edge('ClientSessionMessage', { type: 'hosts.update.request', requestId: 'r', registrationId: 'host', patch: { label: '😀'.repeat(count) } }, 'unicode-label-' + count);
edge('ClientSessionMessage', { type: 'hosts.update.request', requestId: 'r', registrationId: 'host', patch: { label: 'a\u0300'.repeat(129) } }, 'combining-code-point-boundary');
for (const label of [undefined, null, '', 7]) edge('ClientSessionMessage', { type: 'hosts.update.request', requestId: 'r', registrationId: 'host', patch: { ...(label === undefined ? {} : { label }) } }, 'nullable-label-' + String(label));
for (const id of ['wks_0123456789abcdef', 'bad-id', 'wks_0123456789abcdef\n']) edge('ClientSessionMessage', { type: 'workspace.create.request', requestId: 'r', workspaceId: id, source: { kind: 'directory', path: '/tmp/test-only' } }, 'workspace-id-' + JSON.stringify(id));
for (const id of ['12345678-1234-4234-8234-123456789abc', 'not-a-uuid', '12345678-1234-4234-8234-123456789abc\n']) edge('ClientSessionMessage', { type: 'agent.create.request', requestId: 'r', agentId: id, config: { provider: 'pi', cwd: '/tmp/test-only' } }, 'agent-id-' + JSON.stringify(id));
for (const rows of [0, 1, -1, 1.5]) edge('ClientSessionMessage', { type: 'create_terminal_request', requestId: 'r', cwd: '/tmp/test-only', size: { rows, cols: 80 } }, 'terminal-rows-' + rows);
edge('ClientSessionMessage', { type: 'send_agent_message_request', requestId: 'r', agentId: 'a', text: 'hello', attachments: [null, { type: 'future' }, { type: 'text', mimeType: 'text/plain', text: 'context', contextKind: 'unknown' }, { type: 'text', mimeType: 'text/plain', text: 'history', contextKind: 'chat_history' }] }, 'legacy-attachments-filter');
edge('ClientSessionMessage', { type: 'agent.create.request', requestId: 'r', config: { provider: 'future-provider', cwd: '/tmp/test-only', title: '\ufeff  title  \ufeff', providerOptions: { arbitrary: [false, null, 1] } } }, 'open-provider-and-trimmed-title');
edge('ClientSessionMessage', { type: 'set_daemon_config_request', requestId: 'r', config: { browserTools: {} } }, 'optional-wrapper-preserves-inner-default');
edge('DaemonSessionMessage', { type: 'rpc_error', payload: { requestId: 'r', error: 'failure', code: 'future_error_code' } }, 'open-rpc-error-code');
edge('ServerInfo', { status: 'server_info', serverId: '\ufeff id \ufeff', hostname: '  host  ', version: 123, capabilities: { invalid: true }, future: 'preserved' }, 'server-info-normalization');
edge('ServerInfo', { status: 'server_info', serverId: '\u0085' }, 'ecmascript-trim-excludes-nel');
edge('ServerInfo', { status: 'server_info', serverId: '\ufeff \ufeff' }, 'empty-server-id-after-trim');
const workspace = sample(ids.get(roots.WorkspaceDescriptor));
edge('WorkspaceDescriptor', workspace, 'old-workspace-field-backfill');
edge('DaemonSessionMessage', { type: 'list_terminals_response', payload: { requestId: 'r', terminals: [{ id: 't', name: 'shell', cwd: '/tmp/test-only', createdAt: '2026-01-01', activity: { state: 'future', attentionReason: 'future', changedAt: 0 } }] } }, 'terminal-activity-fallback');
const schemaRoots = {};
const typeFixtures = [];
for (const [name, s] of fixtureRoots) {
  const id = ids.get(s), ty = type(id, name);
  schemaRoots[name] = id;
  if (!/[<>, ]/.test(ty)) typeFixtures.push(`        ${JSON.stringify(name)} => round_trip::<${ty}>(input),`);
}
const rust = `// @generated by tools/export-oracle.mjs from @getpaseo/protocol ${pkg.version}.\n// Edit the exporter or support code, then regenerate; do not hand-edit.\nuse std::collections::BTreeMap;\nuse serde_json::Value as JsonValue;\nuse crate::{Optional, Nullable, True, False};\n\npub const ORACLE_ZOD_VERSION: &str = ${JSON.stringify(zodPackage.version)};\npub const ORACLE_STRING_LENGTH_UNIT: &str = ${JSON.stringify(stringLengthUnit)};\n\n${definitions.join('\n\n')}\n\n${aliases.join('\n')}\n\n#[cfg(test)]\npub(crate) fn fixture_round_trip(name: &str, input: serde_json::Value) -> Result<serde_json::Value, serde_json::Error> {\n    fn round_trip<T: serde::de::DeserializeOwned + serde::Serialize>(input: serde_json::Value) -> Result<serde_json::Value, serde_json::Error> {\n        serde_json::from_value::<T>(input).and_then(serde_json::to_value)\n    }\n    match name {\n${typeFixtures.join('\n')}\n        _ => unreachable!("unknown oracle fixture schema: {name}"),\n    }\n}\n`;
const hashes = {};
async function hashSource(path) {
  if (hashes[path]) return;
  const source = await readFile(resolve(dist, path), 'utf8');
  hashes[path] = createHash('sha256').update(source).digest('hex');
  for (const match of source.matchAll(/(?:from\s*|import\s*)["'](\.[^"']+\.js)["']/g)) {
    const dependency = resolve(dist, dirname(path), match[1]).slice(dist.length + 1);
    await hashSource(dependency);
  }
}
await hashSource('messages.js');
for (const path of ['package.json', 'v4/core/checks.js', 'v4/core/schemas.js', 'v4/core/util.js', 'v4/core/parse.js']) {
  hashes[`dependency:zod/${path}`] = createHash('sha256').update(await readFile(resolve(dirname(zodPackagePath), path))).digest('hex');
}
const manifest = { baseline: pkg.version, oracle_zod_version: zodPackage.version, string_length_unit: stringLengthUnit, source_sha256: hashes, client_session_types: inbound.map(s => s.shape.type.value), daemon_session_types: outbound.map(s => s.shape.type.value), schema_nodes: nodes.length, positive_fixtures: fixtures.length, negative_fixtures: negatives.length };
const staleArtifacts = [];
async function writeChanged(path, content) {
  const previous = await readFile(path, 'utf8').catch(error => {
    if (error.code === 'ENOENT') return null;
    throw error;
  });
  if (previous !== content) {
    if (checkOnly) staleArtifacts.push(path.slice(crate.length + 1));
    else await writeFile(path, content);
  }
}
if (!checkOnly) await mkdir(resolve(crate, 'tests/fixtures'), { recursive: true });
const formattedRust = execFileSync('rustfmt', ['--edition', '2024', '--emit', 'stdout'], { input: rust, encoding: 'utf8' });
await writeChanged(resolve(crate, 'src/generated.rs'), formattedRust);
await writeChanged(resolve(crate, 'src/schema.json'), JSON.stringify({ string_length_unit: stringLengthUnit, roots: schemaRoots, nodes }) + '\n');
const goldenText = `{
  "manifest": ${JSON.stringify(manifest, null, 2)},
  "fixtures": [
${fixtures.map(f => '    ' + JSON.stringify(f)).join(',\n')}
  ],
  "negatives": [
${negatives.map(f => '    ' + JSON.stringify(f)).join(',\n')}
  ]
}\n`;
await writeChanged(resolve(crate, 'tests/fixtures/golden.json'), goldenText);
if (staleArtifacts.length) throw new Error(`Stale oracle artifacts: ${staleArtifacts.join(', ')}. Regenerate without --check.`);
console.log(JSON.stringify({ ...manifest, generated_types: emitted.size }, null, 2));
