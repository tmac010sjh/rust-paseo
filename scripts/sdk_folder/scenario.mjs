// Execute only from verify.mjs in the temporary root, with the daemon already listening.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { changes, differences, diskView, loadOracle, manifest, offlineView, version } from './tree.mjs';

const results = [];
let phase = 'setup';
class Timeout extends Error {}
async function bounded(work) {
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Timeout()), 4000);
    })]);
  } finally { clearTimeout(timer); }
}

async function loadSdk() {
  const require = createRequire(manifest('client'));
  manifest('protocol');
  const load = pkg => import(pathToFileURL(require.resolve(`@getpaseo/${pkg}`)));
  const { createHostClient } = await load('client/node');
  const { DaemonRpcError } = await load('client');
  const { FileExplorerRequestSchema } = await load('protocol/messages');
  return { createHostClient, DaemonRpcError, FileExplorerRequestSchema };
}

async function observe(client, sdk, cwd, path, requestId) {
  const type = 'file_explorer_request';
  sdk.FileExplorerRequestSchema.parse({ type, mode: 'list', cwd, path, requestId });
  // listDirectory unwraps the directory and throws a plain Error on payload.error.
  // Observe the official response too, so a transport exception cannot pass as ENOENT.
  let response;
  const off = client.on('file_explorer_response', ({ payload }) => {
    if (payload.requestId === requestId) response = payload;
  });
  try {
    let listing;
    try {
      listing = await bounded(() => client.listDirectory(cwd, path, requestId));
    } catch (error) {
      if (error instanceof sdk.DaemonRpcError && error.requestId === requestId &&
          error.requestType === type && ['INVALID_REQUEST', 'UNSUPPORTED_REQUEST'].includes(error.code)) {
        assert.equal(response, undefined);
        return { rejection: error.code };
      }
      if (!response?.error?.startsWith('ENOENT:') || error.message !== response.error) throw error;
      listing = null;
    }
    assert.equal(response.cwd, cwd);
    assert.equal(response.mode, 'list');
    assert.equal(response.path, path);
    assert.equal(response.file, null);
    assert.deepEqual(response.directory, listing);
    if (listing !== null) assert.equal(response.error, null);
    return { listing };
  } finally { off(); }
}

async function run() {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-9j-folder-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.HOME, root);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const endpoint = process.argv[2];
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);
  phase = 'load';
  const sdk = await loadSdk();
  const list = await loadOracle();
  const client = sdk.createHostClient(endpoint, {
    clientId: 'rp-9j-sdk-folder', clientType: 'cli', localCredential: () => credential,
    connectTimeoutMs: 5000, reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  const cwd = join(root, '文件 树');
  try {
    phase = 'connect';
    await bounded(() => client.connect());
    assert.ok(client.getLastServerInfoMessage().serverId);
    phase = 'fixture';
    for (const check of changes(cwd)) {
      const { step, path, names } = check;
      phase = `disk.${step}`;
      const disk = diskView(cwd, check);
      const row = { step, path, disk: names?.length ?? null, status: 'pending' };
      results.push(row);
      phase = `offline.${step}`;
      const offline = await bounded(() => offlineView(list, cwd, path));
      const referenceDiff = differences(disk, offline);
      if (Object.keys(referenceDiff).length) {
        row.reference_diff = referenceDiff;
        row.status = 'deviation';
        throw new Error('offline mismatch');
      }
      row.offline = offline?.entries.map(e => e.name) ?? null;
      if (disk) row.filtered = names.filter(name => !row.offline.includes(name));
      phase = `sdk.${step}`;
      const { rejection, listing } = await observe(client, sdk, cwd, path, `rp-9j-${step}`);
      if (rejection) {
        row.status = 'rejected';
        row.code = rejection;
      } else {
        const diff = differences(offline, listing);
        if (Object.keys(diff).length) {
          row.status = 'deviation';
          row.diff = diff;
        } else row.status = listing === null ? 'missing' : 'success';
      }
      phase = 'fixture';
    }
    assert.equal(results.length, 18);
    phase = 'close';
  } finally { await bounded(() => client.close()); }
}

let failure;
try { await run(); } catch (error) {
  const status = error instanceof Timeout ? 'timeout' : 'error';
  if (results.at(-1)?.status === 'pending') results.at(-1).status = status;
  failure = { phase, status };
}
const count = status => results.filter(row => row.status === status).length;
const sdk_successes = count('success');
const rejections = count('rejected');
const compatible = !failure && sdk_successes === 16 && count('missing') === 2;
const verdict = count('deviation') ? 'deviation' : failure ? failure.status :
  compatible ? 'compatible' : sdk_successes ? 'partial' : 'rejected';
console.log(JSON.stringify({ verification_complete: !failure, compatible, verdict, sdk: version,
  method: 'listDirectory', sdk_successes, rejections, results, failure }));
if (failure || verdict === 'deviation') process.exitCode = 1;
