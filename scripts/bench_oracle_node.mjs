#!/usr/bin/env node
// Oracle only: resolve the requested read-only schema from the matching CLI.
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";

try {
  const root = path.resolve(process.argv[2]);
  const cliPackage = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
  const require = createRequire(path.join(root, "package.json"));
  const entry = require.resolve("@getpaseo/protocol/messages");
  const protocolPackage = JSON.parse(fs.readFileSync(
    path.resolve(path.dirname(entry), "../package.json"), "utf8"));
  const version = process.argv.includes("--latest") ? "0.21.0" : "0.18.2";
  if (cliPackage.name !== "@getpaseo/cli" || protocolPackage.name !== "@getpaseo/protocol"
      || cliPackage.version !== version || protocolPackage.version !== version) {
    throw new Error("baseline_version_mismatch");
  }
  const { SessionInboundMessageSchema, WSOutboundMessageSchema } = await import(pathToFileURL(entry).href);
  const outbound = process.argv.includes("--outbound");
  for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    if (!line.trim()) continue;
    // Outbound mode decodes the actual text frame emitted by Local or the
    // decrypted relay frame, including the session envelope.
    const { id, message, wire } = JSON.parse(line);
    const value = outbound ? JSON.parse(wire) : message;
    const parsed = (outbound ? WSOutboundMessageSchema : SessionInboundMessageSchema).safeParse(value);
    const result = { id, accepted: parsed.success };
    if (parsed.success) result.normalized = parsed.data;
    process.stdout.write(`${JSON.stringify(result)}\n`);
  }
} catch {
  // Fixed error code: no filesystem, runtime environment or schema payload dump.
  process.stderr.write("node_oracle_failed\n");
  process.exitCode = 1;
}
