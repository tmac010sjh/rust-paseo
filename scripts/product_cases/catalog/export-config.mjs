// The persisted file, resolved RPC snapshot, accepted patch and live reload
// table are four different interfaces. No traffic or daemon home is read.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';

const base = resolve(process.argv[2]);
const load = name => import(pathToFileURL(resolve(base, name)));
const {PersistedConfigSchema} = await load('server/dist/server/server/persisted-config.js');
const {MutableDaemonConfigSchema, MutableDaemonConfigPatchSchema} = await load('protocol/dist/messages.js');
const rows = [];

// Walk named objects only. Union, map and array contents are separate value
// semantics, not paths with invented indices or user-supplied map keys.
function describe(schema) {
  if (['optional', 'default', 'nullable', 'prefault'].includes(schema.type)) {
    return schema.type + '<' + describe(schema.unwrap()) + '>';
  }
  switch (schema.type) {
    case 'pipe': return `pipe<${describe(schema.in)},${describe(schema.out)}>`;
    case 'transform': return 'transform';
    case 'array': return 'array<' + describe(schema.element) + '>';
    case 'record': return `record<${describe(schema.keyType)},${describe(schema.valueType)}>`;
    case 'union': return schema.options.map(describe).join('|');
    case 'literal': return JSON.stringify(schema.value);
    case 'enum': return schema.options.map(JSON.stringify).join('|');
    case 'object': case 'boolean': case 'string': case 'number': case 'unknown': return schema.type;
    default: throw Error('unreviewed config schema type: ' + schema.type);
  }
}

function walk(surface, object, prefix = '', containers = []) {
  assert.equal(object.type, 'object');
  for (const [key, field] of Object.entries(object.shape)) {
    assert.match(key, /^[a-zA-Z$][\w$-]*$/);
    const path = prefix + key;
    let schema = field;
    while (['optional', 'default', 'nullable', 'prefault'].includes(schema.type)) schema = schema.unwrap();
    if (schema.type === 'pipe' && schema.out.type === 'transform') schema = schema.in;
    if (schema.type === 'object' && Object.keys(schema.shape).length) {
      walk(surface, schema, path + '.', [...containers, describe(field)]);
    } else {
      rows.push({surface, path, type: describe(field), containers});
    }
  }
}
walk('persisted', PersistedConfigSchema);
walk('read', MutableDaemonConfigSchema);
walk('patch', MutableDaemonConfigPatchSchema);

// These two constants are not exported. The pinned source uses literal string
// arrays; parse only that grammar, without evaluating arbitrary package text.
const source = readFileSync(resolve(base, 'server/dist/server/server/daemon-config-store.js'), 'utf8');
function constant(name, start, end) {
  const parts = source.split(`const ${name} = ${start}[\n`);
  assert.equal(parts.length, 2);
  const body = parts[1].split(`\n]${end};`)[0];
  assert.ok(body.endsWith(','));
  return JSON.parse('[' + body.slice(0, -1) + ']');
}
const paths = constant('RELOADABLE_PATHS', '', '');
const mappings = constant('PERSISTED_TO_MUTABLE_PATH', 'new Map(', ')');
assert.deepEqual(paths, mappings.map(pair => pair[0]));
for (const pair of mappings) {
  assert.equal(pair.length, 2);
  rows.push({surface: 'reload', path: pair[0], target: pair[1]});
}
process.stdout.write(JSON.stringify(rows));
