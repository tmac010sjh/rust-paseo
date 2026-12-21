#!/usr/bin/env node
// P3 metadata-only Oracle; imports a read-only upstream parser, no daemon/model.
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const upstream = resolve(process.argv[2] ??
  '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo');
const { getPidLockInfo } = await import(pathToFileURL(
  join(upstream, 'server/dist/server/server/pid-lock.js')).href);
const { version } = JSON.parse(await readFile(join(upstream, 'server/package.json'), 'utf8'));
const home = await mkdtemp(join(tmpdir(), 'p3-pid-oracle-'));
try {
  const expected = {
    pid: process.pid,
    startedAt: '2026-12-16T00:00:00.000Z',
    hostname: 'p3-offline-fixture',
    uid: process.getuid(),
    listen: '127.0.0.1:0', // Metadata only: never bound or contacted.
    serverId: 'p3-offline-server',
  };
  for (const enabled of [false, true]) {
    await writeFile(join(home, 'paseo.pid'), JSON.stringify({
      ...expected,
      processStartTicks: '123',
      ...(enabled ? { unixSocket: join(home, 'published.sock') } : {}),
    }), { mode: 0o600 });
    const observed = await getPidLockInfo(home);
    assert.deepEqual(observed, expected,
      'upstream must accept Rust metadata and ignore optional Rust extensions');
  }
  console.log(JSON.stringify({ passed: true, upstream_server_version: version,
    cases: ['legacy_pid', 'pid_with_unixSocket'],
    scope: 'read-only parser with synthetic temporary metadata; no daemon or provider' }));
} finally {
  await rm(home, { recursive: true, force: true });
}
