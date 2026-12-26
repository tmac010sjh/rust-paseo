// Inspect actual Zod union membership, not a regex on type suffixes or captures.
import {createRequire} from 'node:module';
import {pathToFileURL} from 'node:url';
import {resolve} from 'node:path';
import {readFileSync, realpathSync} from 'node:fs';

// Node resolves the real package path even when its parent is the latest symlink.
const base = realpathSync(process.argv[2]);
const server = file => readFileSync(resolve(base, 'server/dist/server/server', file), 'utf8');
const fromServer = createRequire(resolve(base, 'server/dist/server/server/messages.js'));
if (fromServer.resolve('@getpaseo/protocol/messages') !== resolve(base, 'protocol/dist/messages.js') ||
    !server('messages.js').includes('export * from "@getpaseo/protocol/messages";') ||
    !server('websocket-server.js').includes('safeParseSkippingUnknownVariants(WSInboundMessageSchema,')) {
  throw Error('server protocol binding changed');
}
const messages = await import(pathToFileURL(resolve(base, 'protocol/dist/messages.js')));
const unions = {
  'session.in': 'SessionInboundMessageSchema',
  'session.out': 'SessionOutboundMessageSchema',
  'ws.in': 'WSInboundMessageSchema',
  'ws.out': 'WSOutboundMessageSchema',
  'tunnel.out': 'WSTunnelHandshakeResponseSchema',
};

function requestIds(schema, path = '') {
  if (schema.type === 'union') return schema.options.flatMap(s => requestIds(s, path));
  if (['prefault', 'optional'].includes(schema.type)) return requestIds(schema.unwrap(), path);
  if (schema.type === 'intersection') {
    const left = requestIds(schema.def.left, path);
    const right = requestIds(schema.def.right, path);
    if (right.every(x => x === 'absent')) return left;
    if (left.every(x => x === 'absent')) return right;
    throw Error('overlapping requestId intersection');
  }
  if (schema.type !== 'object') throw Error(`unexpected payload type ${schema.type}`);
  const {requestId, payload} = schema.shape;
  if (requestId) {
    if (requestId.type === 'string') return [path + 'requestId'];
    if (requestId.type === 'optional' && requestId.unwrap().type === 'string') {
      return [path + 'requestId?'];
    }
    if (requestId.type === 'default' && requestId.def.defaultValue === '' &&
        requestId.unwrap().type === 'optional' && requestId.unwrap().unwrap().type === 'string') {
      return [path + 'requestId?=empty'];
    }
    throw Error(`unknown requestId type ${requestId.type}`);
  }
  return !path && payload ? requestIds(payload, 'payload.') : ['absent'];
}

const rows = [];
for (const [layer, name] of Object.entries(unions)) {
  for (const variant of messages[name].options) {
    const type = variant.shape.type.value;
    if (!type) throw Error(`nonliteral discriminator in ${name}`);
    rows.push({layer, type, ids: requestIds(variant), fields: Object.keys(variant.shape)});
  }
}
process.stdout.write(JSON.stringify(rows));
