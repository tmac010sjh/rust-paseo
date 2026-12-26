// Read the v0.21.0 *bundled* Commander registrations; no application actions,
// no writes to upstream or to the reviewed snapshot. Both chunk imports are
// version-specific and protected by the package digest in common/oracle.py.
import {createHash} from 'node:crypto';
import {pathToFileURL} from 'node:url';
import {resolve} from 'node:path';

const dist = pathToFileURL(resolve(process.argv[2], 'cli/dist') + '/');
const {a: Command} = await import(new URL('chunks/chunk-K6XS4FEV.js', dist));
const {runCli} = await import(new URL('run.js', dist));

async function registration(argv) {
  let tree;
  const parse = Command.prototype.parseAsync;
  try {
    Command.prototype.parseAsync = async function () {
      if (tree) throw Error('multiple roots');
      tree = this;
    };
    if (await runCli(argv) !== 0 || tree?.name() !== 'paseo') throw Error('missing root');
    return tree;
  } finally {
    Command.prototype.parseAsync = parse;
  }
}

function value(spec) {
  // Keep parser changes visible even where flags/choices didn't change.
  return {
    description: spec.description,
    required: spec.required,
    variadic: Boolean(spec.variadic),
    choices: spec.argChoices,
    default: spec.defaultValue,
    parser: spec.parseArg && createHash('sha256').update(String(spec.parseArg)).digest('hex'),
  };
}

function option(o) {
  return {
    flags: o.flags, key: o.attributeName(), ...value(o),
    optional: o.optional, mandatory: o.mandatory, negate: o.negate, hidden: o.hidden,
    preset: o.presetArg, env: o.envVar, conflicts: o.conflictsWith, implies: o.implied,
  };
}

// Intern repeated declarations, not their uses: --home on two paths still
// constitutes two separately addressable parameter contracts.
const options = {};
function optionRef(o) {
  const spec = option(o);
  let ref = o.long;
  for (let i = 2; Object.hasOwn(options, ref); i++) {
    if (JSON.stringify(options[ref]) === JSON.stringify(spec)) return ref;
    ref = `${o.long}#${i}`;
  }
  options[ref] = spec;
  return ref;
}

const commands = [];
function collect(cmd, path) {
  commands.push({
    path, description: cmd.description(), hidden: Boolean(cmd._hidden), aliases: cmd.aliases(),
    action: Boolean(cmd._actionHandler), excess: cmd._allowExcessArguments,
    unknown: cmd._allowUnknownOption, positional: cmd._enablePositionalOptions,
    passThrough: cmd._passThroughOptions, defaultCommand: cmd._defaultCommandName,
    help: cmd._getHelpOption()?.flags, helpCommand: cmd._getHelpCommand()?.name(),
    args: cmd.registeredArguments.map(a => ({name: a.name(), ...value(a)})),
    options: cmd.options.map(optionRef),
  });
  // Root children here are only lazy stubs. Walk the real children below.
  if (path.length) for (const sub of cmd.commands) collect(sub, [...path, sub.name()]);
}

const root = await registration(['--help']);
collect(root, []);
for (const stub of root.commands) {
  const name = stub.name();
  const loaded = await registration([name, '--help']);
  const cmd = loaded.commands.find(c => c.name() === name);
  // createSpeechCommand() really is an empty command in speech-WMDMIGPG.js.
  if (!cmd || (name !== 'speech' && !cmd.commands.length && !cmd._actionHandler)) {
    throw Error(`unloaded ${name}`);
  }
  collect(cmd, [name]);
}
process.stdout.write(JSON.stringify({commands, options}));
