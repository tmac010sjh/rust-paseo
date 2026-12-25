// Run only inside the isolated schema probe. Never load a home or materialize defaults.
import { pathToFileURL } from "node:url";

const { PersistedConfigSchema, getPersistedConfigValue } = await import(pathToFileURL(process.argv[2]));
const paths = Object.create(null);
const empty = Object.freeze(Object.create(null));

function visit(schema, path) {
  // Follow configPathParts through inputs, not the output of transforms. Do
  // not descend into array elements or invent keys for dynamic records.
  while (["optional", "default", "pipe"].includes(schema.type)) {
    schema = schema.type === "pipe" ? schema.in : schema.unwrap();
  }
  if (path) {
    if (Object.hasOwn(paths, path) || getPersistedConfigValue(empty, path) !== undefined) {
      throw new Error("unexpected result from empty configuration");
    }
    paths[path] = schema.type;
  }
  // The upstream resolver takes the first object variant declaring each segment.
  const keys = new Set();
  for (const variant of schema.type === "union" ? schema.options : [schema]) {
    if (variant.type !== "object") continue;
    for (const [name, child] of Object.entries(variant.shape)) {
      if (keys.has(name)) continue;
      if (!name || name.includes(".")) throw new Error("non-segment key");
      keys.add(name);
      visit(child, path ? `${path}.${name}` : name);
    }
  }
}

visit(PersistedConfigSchema, "");
process.stdout.write(JSON.stringify(paths));
