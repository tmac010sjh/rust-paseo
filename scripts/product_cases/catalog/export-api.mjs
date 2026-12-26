// Public declaration graph. Do not import runtime entry points or infer methods
// from observed RPCs. Resolve re-exports to their *declaring* symbols.
import {createRequire} from 'node:module';
import {existsSync, readdirSync, readFileSync, realpathSync} from 'node:fs';
import {relative, resolve} from 'node:path';

const base = realpathSync(process.argv[2]);
// The legacy mirror nests this runtime under the CLI rather than beside it.
const ts = createRequire(resolve(base, 'server/package.json'))('typescript');
if (ts.version !== '5.9.3') throw Error('unreviewed declaration parser');
const entries = new Map();
const rows = new Map();
const aliases = new Map();
for (const pkg of ['client', 'server', 'relay']) {
  const manifest = JSON.parse(readFileSync(resolve(base, pkg, 'package.json'), 'utf8'));
  for (const [key, target] of Object.entries(manifest.exports)) {
    if (key.startsWith('./internal/')) continue;
    if (!target.types || key.includes('*')) throw Error('unexpected public export');
    const entry = pkg + key.slice(1);
    if (!existsSync(resolve(base, pkg, target.types)) || !existsSync(resolve(base, pkg, target.default))) {
      const id = `${pkg}:missing:${key}`;
      rows.set(id, {id, file: pkg + '/package.json', kind: 'missing-export', entries: [entry],
        signatures: [target.types, target.default]});
    } else entries.set(entry, resolve(base, pkg, target.types));
  }
}
// Expand the public protocol subpaths, including nested names matched by ./*.
// Exact keys override the wildcard. network-tunnel also has an /index alias.
const protocol = resolve(base, 'protocol');
const paths = JSON.parse(readFileSync(resolve(protocol, 'package.json'), 'utf8')).exports;
const wildcard = paths['./*'];
if (wildcard?.types !== './dist/*.d.ts' || wildcard.default !== './dist/*.js') {
  throw Error('unreviewed protocol subpath pattern');
}
const subpaths = new Set(Object.keys(paths).filter(k => k !== './*'));
for (const file of readdirSync(resolve(protocol, 'dist'), {recursive: true})) {
  const match = /^(.*)\.(?:d\.ts|js)$/.exec(file);
  if (match) subpaths.add('./' + match[1]);
}
for (const key of [...subpaths].sort()) {
  if (!key.startsWith('./') || key.includes('*')) throw Error('unexpected protocol export');
  const target = paths[key] ?? wildcard;
  const declaration = resolve(protocol, target.types.replace('*', key.slice(2)));
  const runtime = resolve(protocol, target.default.replace('*', key.slice(2)));
  if (!existsSync(declaration) || !existsSync(runtime)) throw Error('unpaired protocol export ' + key);
  entries.set('protocol' + key.slice(1), declaration);
}
const options = {noLib: true, types: [], skipLibCheck: true, module: ts.ModuleKind.ESNext,
  moduleResolution: ts.ModuleResolutionKind.Bundler};
const host = ts.createCompilerHost(options);
const read = host.getSourceFile.bind(host);
// The public surface must not depend on ambient @types in the checkout.
host.getSourceFile = (name, ...args) => name.startsWith(base + '/') && name.endsWith('.d.ts')
  ? read(name, ...args) : undefined;
const program = ts.createProgram([...entries.values()], options, host);
const checker = program.getTypeChecker();
function add(entry, owner, member, kind, decl) {
  const file = relative(base, decl.getSourceFile().fileName);
  const name = member ? `${owner}.${member}` : owner;
  const id = `${file.split('/')[0]}:${name}`;
  const signature = decl.getText().replace(/\s+/g, ' ');
  const row = rows.get(id) ?? {id, file, kind, entries: [], signatures: []};
  if (row.file !== file || row.kind !== kind) throw Error(`ambiguous symbol ${id}`);
  if (!row.entries.includes(entry)) row.entries.push(entry);
  if (!row.signatures.includes(signature)) row.signatures.push(signature);
  rows.set(id, row);
}
function members(entry, name, body) {
  for (const m of body.members) {
    if (ts.getCombinedModifierFlags(m) & (ts.ModifierFlags.Private | ts.ModifierFlags.Protected)) continue;
    if (m.name && ts.isPrivateIdentifier(m.name)) continue;
    const key = m.name?.getText();
    if (ts.isConstructorDeclaration(m)) add(entry, name, 'constructor', 'constructor', m);
    else if (ts.isMethodDeclaration(m) || ts.isMethodSignature(m)) add(entry, name, key, 'method', m);
    else if (ts.isGetAccessor(m) || ts.isSetAccessor(m)) add(entry, name, key, 'accessor', m);
    else if (ts.isPropertySignature(m) || ts.isPropertyDeclaration(m)) {
      if (m.type && ts.isTypeLiteralNode(m.type)) members(entry, name + '.' + key, m.type);
      else if (callable(m)) add(entry, name, key, 'callable-property', m);
    }
  }
}
function callable(decl) {
  const type = checker.getTypeAtLocation(decl);
  return type.getCallSignatures().length > 0;
}
function exportedType(entry, name, type) {
  if (ts.isParenthesizedTypeNode(type)) exportedType(entry, name, type.type);
  else if (ts.isIntersectionTypeNode(type)) {
    for (const part of type.types) exportedType(entry, name, part);
  } else if (ts.isTypeLiteralNode(type)) members(entry, name, type);
  else if (ts.isFunctionTypeNode(type)) add(entry, name, null, 'callback', type);
}
for (const [entry, path] of entries) {
  const file = program.getSourceFile(path);
  const mod = checker.getSymbolAtLocation(file);
  if (!mod || file.parseDiagnostics.length) throw Error(`unresolved entry ${entry}`);
  for (const symbol of checker.getExportsOfModule(mod)) {
    const target = symbol.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(symbol) : symbol;
    if (!target.declarations) throw Error(`unresolved export ${entry}:${symbol.name}`);
    for (const d of target.declarations) {
      // Protocol paths can expose both names of a renamed class. Other packages
      // only expose the public form (e.g. the relay default and server PID test).
      const name = entry.startsWith('protocol/') ? target.name : symbol.name;
      if (name !== symbol.name) {
        const key = relative(base, d.getSourceFile().fileName).split('/')[0] + ':' + name;
        const names = aliases.get(key) ?? new Set();
        names.add(entry + ':' + symbol.name);
        aliases.set(key, names);
      }
      if (ts.isFunctionDeclaration(d)) add(entry, name, null, 'function', d);
      else if (ts.isClassDeclaration(d) || ts.isInterfaceDeclaration(d)) members(entry, name, d);
      else if (ts.isTypeAliasDeclaration(d)) exportedType(entry, name, d.type);
      else if (ts.isVariableDeclaration(d)) {
        if (d.type && ts.isTypeLiteralNode(d.type)) members(entry, name, d.type);
        else if (callable(d)) add(entry, name, null, 'function', d);
      }
    }
  }
}
for (const row of rows.values()) {
  const names = aliases.get(row.id.split('.')[0]);
  if (names) row.aliases = [...names];
}
process.stdout.write(JSON.stringify([...rows.values()]));
