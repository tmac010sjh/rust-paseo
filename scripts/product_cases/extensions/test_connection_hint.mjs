import assert from 'node:assert/strict';
import test from 'node:test';
import {checkedIndex} from './connection_hint.mjs';

const marker = '<script>window.__PASEO_INITIAL_DAEMON_CONNECTION__=';
const address = '127.0.0.1:15970';
const fields = '"listen":"127.0.0.1:15970","useTls":false,"label":"node-a"';
const script = marker + '{' + fields + '}</script>';
const html = '<html>rp13l</html>';

test('bind both dynamic fields and retain all remaining page bytes', () => {
  const first = checkedIndex(script + html, address, 'node-a');
  const other = script.replace('15970','35555').replace('node-a','node-b');
  assert.equal(first, checkedIndex(other + html, '127.0.0.1:35555', 'node-b'));
  assert.equal(first, marker + '{"listen":"$listen","useTls":false,"label":"$hostname"}</script>' + html);
  const tail = html + 'node-a ' + address;
  assert.ok(checkedIndex(script + tail, address, 'node-a').endsWith(tail));
  assert.equal(first, checkedIndex(script.replace('node-a', 'ab\\u003C\\u0026\\u003E') + html,
    address, 'ab<&>'));
});

test('reject ambiguous or unexpected connection scripts before normalization', () => {
  for (const bad of ['', script + script, ' ' + script, script.replace('</script>', ''),
    script.replace('15970','15971'), script.replace('node-a','node-b'),
    script.replace('false','true'), script.replace('false','0'), script.replace(',"label":"node-a"',''),
    script.replace(fields, fields + ',"label":"node-a"'), script.replace(fields, fields + ',"other":null'),
    script.replace(fields, '"label":"node-a","listen":"127.0.0.1:15970","useTls":false')]) {
    assert.throws(() => checkedIndex(bad + html, address, 'node-a'), /connection hint/);
  }
});
