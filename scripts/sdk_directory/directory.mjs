// Run by verify.mjs with a private cwd and an explicit, already bound endpoint.
import assert from 'node:assert/strict';
import { mkdir, readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const manifest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client/package.json';
let phase = 'sdk';
class DirectoryFailure extends Error {}
async function check(label, work) {
  phase = label;
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DirectoryFailure('timeout')), 6000);
    })]);
  } finally { clearTimeout(timer); }
}

function row({ id, title, name, workspaceDirectory }) {
  assert.ok(typeof id === 'string' && id.trim());
  return { id, title, name, workspaceDirectory };
}

function fullPage({ entries, pageInfo }) {
  // The fixture has at most two active workspaces. Never compare a partial page.
  assert.equal(pageInfo.hasMore, false);
  assert.equal(pageInfo.nextCursor, null);
  if (pageInfo.totalCount !== undefined) assert.equal(pageInfo.totalCount, entries.length);
  const rows = new Map();
  for (const entry of entries) {
    if (rows.has(entry.id)) throw new DirectoryFailure('duplicate-id');
    rows.set(entry.id, row(entry));
  }
  return rows;
}

async function run() {
  const { name, version } = JSON.parse(await readFile(manifest, 'utf8'));
  assert.equal(name, '@getpaseo/client');
  assert.equal(version, '0.21.0');
  const require = createRequire(manifest);
  const { createHostClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/node')));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-7l-directory-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const token = (await readFile(join(root, 'daemon/local-credential'), 'utf8')).trim();
  assert.match(token, /^[a-zA-Z0-9_-]{43}$/);
  const clients = new Set();
  async function connect(clientId) {
    const client = createHostClient(endpoint, {
      clientId, clientType: 'cli', localCredential: () => token, connectTimeoutMs: 4000,
      reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    clients.add(client);
    await client.connect();
    return client;
  }

  let subscription, detach;
  try {
    const reader = await check('subscriber', () => connect('directory-reader'));
    const writer = await check('writer', () => connect('directory-writer'));
    const expected = new Map(), changed = new Map(), removed = new Set();
    let view, fault, updates = 0, wake = Promise.withResolvers();
    const notify = () => { wake.resolve(); wake = Promise.withResolvers(); };
    // The SDK catches observer exceptions. Propagate them into the main check.
    const fail = error => { fault ??= error; notify(); };
    const healthy = () => { if (fault) throw fault; };
    await check('subscribe', async () => {
      subscription = reader.observeWorkspaces();
      detach = subscription.subscribe({
        snapshot(page) {
          try {
            assert.equal(view, undefined, 'unrequested resnapshot');
            view = fullPage(page);
            assert.equal(view.size, 0);
          } catch (error) { fail(error); }
        },
        update({ type, payload }) {
          try {
            assert.equal(type, 'workspace_update');
            assert.equal(payload.subscriptionId, subscription.subscriptionId);
            const id = payload.kind === 'upsert' ? payload.workspace.id : payload.id;
            if (removed.has(id)) throw new DirectoryFailure('archived-id');
            // Compare the complete event, not just the displayed fields: a
            // metadata-only upsert is not a replay of the preceding update.
            if (isDeepStrictEqual(changed.get(id)?.payload, payload)) {
              throw new DirectoryFailure('duplicate-update');
            }
            if (payload.kind === 'upsert') {
              view.set(id, row(payload.workspace));
            } else {
              assert.equal(payload.kind, 'remove');
              assert.ok(view.delete(id), 'unknown or repeated removal');
              removed.add(id);
            }
            changed.set(id, { revision: ++updates, payload });
            notify();
          } catch (error) { fail(error); }
        },
        error: fail,
      });
      const initial = await subscription.ready;
      healthy();
      assert.ok(initial.subscriptionId && initial.subscriptionId === subscription.subscriptionId);
      assert.deepEqual(view, expected);
    });

    const barriers = [];
    async function reconcile(step) {
      await check(`${step}.snapshot`, async () => {
        const fresh = await connect(`snapshot-${step}`);
        const page = await fresh.fetchWorkspaces();
        assert.ok(page.subscriptionId == null);
        const snapshot = fullPage(page);
        await fresh.close();
        clients.delete(fresh);
        await reader.ping();
        healthy();
        assert.deepEqual(snapshot, expected);
        assert.deepEqual(view, snapshot);
        barriers.push({ step, active: view.size });
      });
    }
    async function mutate(step, write) {
      const before = updates;
      const id = await check(`${step}.receipt`, write);
      // An update can beat the RPC response. Its generation must still be newer
      // than this write, and it must confirm the exact row (or its removal).
      await check(`${step}.update`, async () => {
        healthy();
        while ((changed.get(id)?.revision ?? 0) <= before || !isDeepStrictEqual(view.get(id), expected.get(id))) {
          await wake.promise;
          healthy();
        }
        assert.deepEqual(view, expected);
      });
      await reconcile(step);
      return id;
    }
    function create(slot, title) {
      return mutate(`create-${slot}`, async () => {
        const path = join(root, slot);
        await mkdir(path);
        const result = await writer.createWorkspace({ source: { kind: 'directory', path }, title });
        assert.equal(result.error, null);
        assert.ok(!result.agent);
        const { id } = result.workspace;
        if (expected.has(id) || removed.has(id)) throw new DirectoryFailure('reused-id');
        const wanted = { id, title, name: title, workspaceDirectory: path };
        assert.deepEqual(row(result.workspace), wanted);
        expected.set(id, wanted);
        return id;
      });
    }
    function rename(step, id, title) {
      return mutate(step, async () => {
        assert.equal((await writer.setWorkspaceTitle(id, title)).title, title);
        expected.set(id, { ...expected.get(id), title, name: title });
        return id;
      });
    }
    function archive(step, id) {
      return mutate(step, async () => {
        const result = await writer.archiveWorkspace(id);
        assert.equal(result.error, null);
        assert.equal(result.workspaceId, id);
        assert.ok(Number.isFinite(Date.parse(result.archivedAt)));
        assert.ok(expected.delete(id));
        return id;
      });
    }

    await reconcile('initial');
    const a = await create('a', '同名目录');
    const b = await create('b', '同名目录');
    assert.notEqual(a, b);
    await rename('rename-a', a, 'Renamed');
    await rename('rename-b', b, 'Renamed');
    await archive('archive-a', a);
    await rename('rename-survivor', b, 'Survivor');
    await archive('archive-b', b);
    assert.equal(removed.size, 2);
    await check('release', () => subscription.release());
    healthy();
    return { passed: true, sdk: version, updates, barriers, archived: removed.size };
  } finally {
    detach?.();
    await Promise.all([...clients].map(client => client.close()));
  }
}

try {
  console.log(JSON.stringify(await run()));
} catch (error) {
  // Only our own static reason codes are safe; SDK/assertion messages can contain data.
  if (error instanceof DirectoryFailure) phase += `.${error.message}`;
  console.log(JSON.stringify({ passed: false, phase }));
  process.exitCode = 1;
}
