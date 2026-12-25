// Run only the two reviewed, self-contained Metro factories. Never load the UI entry point.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';

const sha = data => createHash('sha256').update(data).digest('hex');
const reviewed = [
  [595, 671, 'a1c2c9b6a4705824bc5b7f178b159a1116a2a92e5dd287fdb49a3052653d2de0', []],
  [2868, 3363, 'a4e8f2124da7918d31ab0ed617dc2e5848d6ef9950e8778e67142472de788ad7', null],
  [2872, 3367, 'c3ef5a8f14231655b16d3adcb14649eb82fa3e913c3491f1f77a1bedeb41d5f7', [595]],
];

function replay() {
  const bundle = readFileSync(process.argv[2]);
  const digest = sha(bundle);
  if (digest !== '7b38b023eebd340439db045eaabfcdd343c398d073aee1a77a7104ee8c6e5ba2') {
    throw Error('unreviewed bundle');
  }
  const lines = bundle.toString('utf8').split('\n');
  const modules = new Map();
  const sources = [];
  for (const [id, number, expected, dependencies] of reviewed) {
    const line = lines[number - 1];
    if (sha(line) !== expected) throw Error('unreviewed factory');
    sources.push({ id, line: number, sha256: expected, executed: dependencies !== null });
    if (dependencies === null) continue; // Manager: source provenance only, no React/store runtime.
    const register = (factory, actual, deps) => {
      if (actual !== id || modules.has(id) || JSON.stringify(deps) !== JSON.stringify(dependencies)) {
        throw Error('factory mismatch');
      }
      const requireDependency = key => {
        if (!dependencies.includes(key) || !modules.has(key)) throw Error('unexpected dependency');
        return modules.get(key);
      };
      const exports = {};
      factory(undefined, requireDependency, undefined, undefined, undefined, exports, deps);
      modules.set(id, exports);
    };
    runInNewContext(line, { __d: register }, { timeout: 1000, contextCodeGeneration: { strings: false, wasm: false } });
  }
  const { HostWorkspaceLabelReplica } = modules.get(2872);
  const { pages, events, runs } = JSON.parse(readFileSync(0, 'utf8'));
  const results = runs.map(steps => {
    const replica = new HostWorkspaceLabelReplica();
    return steps.map(key => {
      if (Object.hasOwn(pages, key)) {
        replica.applyList(pages[key]);
        return { snapshot: replica.snapshot() };
      }
      if (!Object.hasOwn(events, key)) throw Error('unknown replay step');
      return { accepted: replica.applyUpdate(events[key]), snapshot: replica.snapshot() };
    });
  });
  return { sha256: digest, modules: sources, results };
}

try {
  process.stdout.write(JSON.stringify(replay()));
} catch {
  // Never emit bundle text, absolute paths or raw input.
  process.stderr.write('Label replica source or replay failed validation.\n');
  process.exitCode = 2;
}
