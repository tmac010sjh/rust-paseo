import assert from 'node:assert/strict';

const marker = '<script>window.__PASEO_INITIAL_DAEMON_CONNECTION__=';

// Both server versions prepend a single inline script to our headless fixture.
// Match the exact wire form, including key order, escaping and the closing tag.
// A JSON parse alone would silently accept a duplicate key.
function prefix(listen, label) {
  const json = JSON.stringify({listen, useTls:false, label})
    .replaceAll('<', '\\u003C').replaceAll('>', '\\u003E').replaceAll('&', '\\u0026');
  return marker + json + '</script>';
}

export function checkedIndex(body, address, host) {
  const expected = prefix(address, host);
  assert.ok(body.startsWith(expected) && !body.includes(marker, expected.length),
    'missing, mismatched or repeated initial connection hint');
  return prefix('$listen', '$hostname') + body.slice(expected.length);
}
