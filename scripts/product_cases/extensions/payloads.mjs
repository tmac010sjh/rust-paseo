// Independently retain every variant, including repeated shapes and intersections.
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
const file = join(process.argv[2], 'protocol/dist/messages.js');
const {SessionOutboundMessageSchema} = await import(pathToFileURL(file));
function shapes(schema) {
  switch (schema.type) {
    case 'optional': case 'default': case 'prefault': case 'nullable': return shapes(schema.unwrap());
    case 'object': return [Object.keys(schema.shape).sort()];
    case 'union': return schema.options.flatMap(shapes);
    case 'intersection': return shapes(schema.def.left).flatMap(a =>
      shapes(schema.def.right).map(b => [...new Set([...a, ...b])].sort()));
    default: throw Error('unreviewed payload variant');
  }
}
console.log(JSON.stringify(SessionOutboundMessageSchema.options.map(m =>
  [m.shape.type.value, m.shape.payload ? shapes(m.shape.payload) : null])));
