// Private worker of verify.mjs. No SDK frames, exception messages or paths over IPC.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { cases, fixture } from './git.mjs';
import { loadOracle, logger, upstream } from './oracle.mjs';
import { compare, divergence, idFor, receipt, timedOut, valid } from './report.mjs';

const results = [];
let step = 'setup', reconnected = false, statusReads = 0;
function mark(name) {
  step = name;
  process.send({ step });
}
async function bounded(work) {
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DOMException('Deadline', 'TimeoutError')), 6000);
    })]);
  } finally { clearTimeout(timer); }
}

function unchanged({ repo, after, row }) {
  const fault = divergence(after, after, repo.snapshot());
  if (fault) {
    Object.assign(row, fault, { rechecked: false });
    throw new Error('delayed write');
  }
}

async function run() {
  const root = process.cwd(), listen = process.argv[2];
  assert.match(root, /^\/tmp\/rp-10g-switch-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(listen)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[a-zA-Z0-9_-]{43}$/);
  mark('load');
  const reference = await loadOracle();
  const require = createRequire(join(upstream, 'client/package.json'));
  const { createHostClient } = await import(require.resolve('@getpaseo/client/node'));
  const { DaemonRpcError } = await import(require.resolve('@getpaseo/client'));
  const probes = [];
  for (const spec of cases) {
    mark(`oracle.${spec.name}`);
    const control = await reference(spec);
    mark(`fixture.${spec.name}`);
    const repo = fixture(spec, 'sdk');
    assert.deepEqual(repo.before, control.before);
    probes.push({ spec, repo, control });
  }

  let serverId;
  for (const phase of ['initial', 'reconnect']) {
    mark(`${phase}.connect`);
    const client = createHostClient(listen, {
      clientId: 'rp-10g-switch', clientType: 'cli', localCredential: () => credential,
      connectTimeoutMs: 4500, reconnect: { enabled: false }, livenessHeartbeat: false, logger,
    });
    try {
      await bounded(() => client.connect());
      assert.equal(client.getConnectionState().status, 'connected');
      const info = client.getLastServerInfoMessage();
      assert.ok(info.serverId?.trim());
      serverId ??= info.serverId;
      assert.equal(info.serverId, serverId);
      if (phase === 'reconnect') reconnected = true;
      for (const probe of probes) {
        const { repo, spec, control } = probe;
        if (phase === 'initial') {
          mark(idFor(spec));
          assert.deepEqual(repo.snapshot(), control.before);
          let payload, error;
          try {
            payload = await bounded(() => client.checkoutSwitchBranch(repo.target, spec.branch, idFor(spec)));
          } catch (e) { error = e; }
          const response = receipt(spec, repo.target, payload, error, DaemonRpcError);
          probe.after = repo.snapshot();
          probe.row = compare(spec, control, response, probe.after);
          results.push(probe.row);
          if (response.reply === 'timeout') throw error;
          assert.ok(valid(spec, probe.row));
        } else {
          mark(`reconnect.${spec.name}`);
          unchanged(probe);
          for (const tree of ['target', 'side']) {
            const cwd = repo[tree], state = probe.after[tree];
            const requestId = `rp10g-status-${spec.name}-${tree}`;
            const status = await bounded(() => client.getCheckoutStatus(cwd, { requestId }));
            const expected = { requestId, cwd, repoRoot: cwd, mainRepoRoot: cwd === repo.main ? null : repo.main,
              isGit: true, currentBranch: state.branch, isDirty: state.status.length > 0, hasRemote: false, error: null };
            for (const [key, value] of Object.entries(expected)) assert.equal(status[key], value, key);
            statusReads++;
          }
        }
      }
      mark(`${phase}.ping`);
      await bounded(() => client.ping());
    } finally {
      await bounded(() => client.close());
      assert.equal(client.getConnectionState().status, 'disposed');
    }
  }
  for (const probe of probes) {
    mark(`final.${probe.spec.name}`);
    unchanged(probe);
    probe.row.rechecked = true;
  }
  assert.equal(statusReads, cases.length * 2);
}

if (!process.send) process.exitCode = 1;
else {
  let failure;
  try { await run(); } catch (error) {
    const line = error?.stack?.match(/(git|scenario|report|oracle)\.mjs:(\d+):/);
    failure = { step, reason: timedOut(error) ? 'timeout' : 'failed', location: line && `${line[1]}:${line[2]}` };
  }
  process.send({ results, failure, reconnected, statusReads }, () => process.exit(failure ? 1 : 0));
}
