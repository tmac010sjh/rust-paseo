#!/usr/bin/env node
// Explicit positive control for the checker; never a fallback for the Rust CLI.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { isolated } from './verify.mjs';
import { compare } from './scenario.mjs';

if (process.send) {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-8u-file-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.PASEO_HOME, join(root, '.paseo'));
  const pkg = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
  assert.equal(JSON.parse(readFileSync(join(pkg, 'package.json'))).version, '0.21.0');
  const { createTestPaseoDaemon } = await import(`${pkg}/dist/server/server/test-utils/paseo-daemon.js`);
  const instance = await createTestPaseoDaemon({
    paseoHomeRoot: root, cleanup: false, listen: '127.0.0.1', listenPort: 0,
    relayEnabled: false, hostnames: [], mcpEnabled: false, pluginsEnabled: false,
  });
  let result;
  try {
    assert.equal(instance.paseoHome, process.env.PASEO_HOME);
    result = await compare(`127.0.0.1:${instance.port}`);
  } finally { await instance.close(); }
  process.send(result);
} else {
  const reference = await isolated(new URL(import.meta.url));
  console.log(JSON.stringify({ reference }));
  if (!reference.compatible || reference.comparisons !== 7) process.exitCode = 1;
}
