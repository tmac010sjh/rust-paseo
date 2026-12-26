// Serve a real local test instance for the bundled CLI's --home resolution.
// No address or credential supplied by the calling user is accepted.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';

async function main() {
  const [base, version] = process.argv.slice(2);
  const root = process.cwd();
  const home = join(root, '.paseo');
  assert.match(root, /^\/tmp\/rp13b-list-[a-z0-9_]+$/);
  assert.equal(process.env.PASEO_HOME, home);
  assert.ok(['0.21.0', '0.18.2'].includes(version));
  assert.equal(JSON.parse(readFileSync(join(base, 'server/package.json'))).version, version);
  const load = name => import(pathToFileURL(join(base, 'server/dist/server/server', name)));
  const {createTestPaseoDaemon} = await load('test-utils/paseo-daemon.js');
  const {acquirePidLock, releasePidLock} = await load('pid-lock.js');
  const peer = await createTestPaseoDaemon({paseoHomeRoot: root, cleanup: false,
    listen: '127.0.0.1', listenPort: 0, relayEnabled: false, hostnames: [],
    mcpEnabled: false, pluginsEnabled: false, resumeOnStartup: false});
  try {
    assert.equal(peer.paseoHome, home);
    assert.ok(Number.isInteger(peer.port) && peer.port > 0 && peer.port <= 65535 && peer.port !== 6767);
    const listen = '127.0.0.1:' + peer.port;
    await acquirePidLock(home, listen);
    try {
      const stop = new Promise(resolve => process.once('SIGTERM', resolve));
      process.stdout.write(JSON.stringify({pid: process.pid, action: 'started', home, listen}));
      await stop;
    } finally { await releasePidLock(home); }
  } finally { await peer.close(); }
}
main().catch(() => { process.exitCode = 2; });
